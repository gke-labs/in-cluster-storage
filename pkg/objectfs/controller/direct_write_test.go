/*
Copyright 2026 Google LLC

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controller

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/blob"
	walclient "github.com/gke-labs/in-cluster-storage/pkg/wal/client"
	"google.golang.org/protobuf/proto"
)

type directWriteCountingStream struct {
	durabilityCountingStream
	flushCount atomic.Int64
}

func (s *directWriteCountingStream) Flush(ctx context.Context) error {
	s.flushCount.Add(1)
	return s.durabilityCountingStream.Flush(ctx)
}

func createDirectWriteVolume(t *testing.T, ctx context.Context, server *Server, volumeID string, params map[string]string) *Volume {
	t.Helper()
	if _, err := NewCSIController(server).CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name: volumeID,
		VolumeCapabilities: []*csi.VolumeCapability{
			{AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER}},
		},
		Parameters: params,
	}); err != nil {
		t.Fatalf("CreateVolume(%s) failed: %v", volumeID, err)
	}
	volume, err := server.getOrCreateVolume(ctx, volumeID)
	if err != nil {
		t.Fatalf("getOrCreateVolume(%s) failed: %v", volumeID, err)
	}
	return volume
}

func mustCreateFile(t *testing.T, ctx context.Context, server *Server, volumeID, name string) uint64 {
	t.Helper()
	response, err := server.CreateFile(ctx, &pb.CreateFileRequest{
		VolumeId:    volumeID,
		ParentInode: 1,
		Name:        name,
		Mode:        0644,
	})
	if err != nil || response.GetError() != 0 {
		t.Fatalf("CreateFile(%s) failed: err=%v code=%d", name, err, response.GetError())
	}
	return response.GetAttr().GetInode().GetIno()
}

func closeTestServer(t *testing.T, server *Server) {
	t.Helper()
	if err := server.Close(); err != nil && !errors.Is(err, context.Canceled) {
		t.Errorf("server.Close failed: %v", err)
	}
}

func mustWriteFileDirect(t *testing.T, ctx context.Context, server *Server, volumeID string, inodeID uint64, offset int64, data []byte) *pb.WriteFileResponse {
	t.Helper()
	response, err := server.WriteFile(ctx, &pb.WriteFileRequest{
		VolumeId: volumeID,
		Inode:    inodeID,
		Offset:   offset,
		Data:     data,
	})
	if err != nil || response.GetError() != 0 {
		t.Fatalf("WriteFile(inode=%d, offset=%d) failed: err=%v code=%d", inodeID, offset, err, response.GetError())
	}
	return response
}

func TestDirectWrite_InlineAndPromotion(t *testing.T) {
	for _, durability := range []string{"local", "none"} {
		t.Run(durability, func(t *testing.T) {
			ctx := t.Context()
			backend := &packPutRejectingBackend{ObjectStorageBackend: NewMemoryBackend(), blockedPrefix: "packs/"}
			server := NewTestServer(t, backend)
			defer closeTestServer(t, server)

			volumeID := "vol-direct-inline-" + durability
			volume := createDirectWriteVolume(t, ctx, server, volumeID, map[string]string{
				"blob-durability":     durability,
				"metadata-durability": "barrier",
			})

			eventChannel := server.broadcaster.Subscribe(volumeID)
			defer server.broadcaster.Unsubscribe(volumeID, eventChannel)

			inodeID := mustCreateFile(t, ctx, server, volumeID, "inline.txt")
			<-eventChannel

			firstWrite := mustWriteFileDirect(t, ctx, server, volumeID, inodeID, 0, bytes.Repeat([]byte("A"), 512))
			if firstWrite.GetStreamPosition() == 0 {
				t.Fatalf("WriteFile pos=%d, want pos>0", firstWrite.GetStreamPosition())
			}
			select {
			case event := <-eventChannel:
				if event.GetEventType() != pb.WatchEventType_EVENT_MODIFIED || event.GetStreamPosition() != firstWrite.GetStreamPosition() {
					t.Fatalf("unexpected event type=%v pos=%d", event.GetEventType(), event.GetStreamPosition())
				}
			case <-time.After(2 * time.Second):
				t.Fatal("timed out waiting for EVENT_MODIFIED")
			}

			mustWriteFileDirect(t, ctx, server, volumeID, inodeID, 256, bytes.Repeat([]byte("B"), 256))
			volume.stagingMu.Lock()
			packCount := len(volume.packs)
			volume.stagingMu.Unlock()
			if packCount != 0 || volume.UnuploadedPackBytes() != 0 {
				t.Fatalf("expected zero pack I/O for inline writes, got packs=%d unuploaded=%d",
					packCount, volume.UnuploadedPackBytes())
			}

			wantInline := append(bytes.Repeat([]byte("A"), 256), bytes.Repeat([]byte("B"), 256)...)
			assertReadFileMatches(t, ctx, server, volumeID, inodeID, wantInline)

			// Extend past maxInlineLen and write in chunk 1: chunk 0 must promote to a sha256 chunk row.
			const targetSize = 2 * 64 * 1024
			if response, err := server.TruncateFile(ctx, &pb.TruncateFileRequest{
				VolumeId: volumeID,
				Inode:    inodeID,
				Size:     targetSize,
			}); err != nil || response.GetError() != 0 {
				t.Fatalf("TruncateFile failed: err=%v code=%d", err, response.GetError())
			}
			const patchOffset = 64*1024 + 500
			patch := []byte("PROMOTED")
			mustWriteFileDirect(t, ctx, server, volumeID, inodeID, patchOffset, patch)

			wantPromoted := make([]byte, targetSize)
			copy(wantPromoted[:len(wantInline)], wantInline)
			copy(wantPromoted[patchOffset:], patch)
			assertReadFileMatches(t, ctx, server, volumeID, inodeID, wantPromoted)
		})
	}
}

func TestDirectWrite_BarrierHandlersAndExplicitFsync(t *testing.T) {
	for _, durability := range []string{"local", "none"} {
		t.Run(durability, func(t *testing.T) {
			ctx := t.Context()
			isLocal := durability == "local"
			stream := &directWriteCountingStream{}
			localBackend := newBlockingPackPutBackend()
			rejectBackend := &packPutRejectingBackend{ObjectStorageBackend: NewMemoryBackend(), blockedPrefix: "packs/"}
			var backend ObjectStorageBackend = rejectBackend
			if isLocal {
				localBackend.blockPackPuts()
				backend = localBackend
			}

			server := NewTestServer(t, backend,
				WithServerStreamFactory(func(string) (walclient.Stream, error) { return stream, nil }),
				WithServerDurability(walclient.Permanent),
				WithServerSyncCoalesceWindow(10*time.Minute),
			)
			defer func() {
				if isLocal {
					localBackend.unblockPackPuts()
				}
				closeTestServer(t, server)
			}()

			volumeID := "vol-direct-barrier-" + durability
			_ = createDirectWriteVolume(t, ctx, server, volumeID, map[string]string{
				"blob-durability":     durability,
				"metadata-durability": "barrier",
				"consistency":         "close-to-open",
			})
			inodeID := mustCreateFile(t, ctx, server, volumeID, "data.bin")

			waitsBefore := stream.waitCount.Load()
			flushesBefore := stream.flushCount.Load()

			payload := makeIncompressiblePayload(128*1024, 42)
			writeResponse := mustWriteFileDirect(t, ctx, server, volumeID, inodeID, 0, payload)
			if writeResponse.GetStreamPosition() == 0 {
				t.Fatalf("WriteFile pos=%d, want pos>0", writeResponse.GetStreamPosition())
			}

			// Non-blocking CLOSE Fsync and all non-fsync handlers must see committed state without WAL waits.
			if response, err := server.Fsync(ctx, &pb.FsyncRequest{
				VolumeId: volumeID, Inode: inodeID, Blocking: false, Trigger: pb.FsyncRequest_SYNC_TRIGGER_CLOSE,
			}); err != nil || response.GetError() != 0 {
				t.Fatalf("CLOSE Fsync failed: err=%v code=%d", err, response.GetError())
			}

			if attr, err := server.GetAttr(ctx, &pb.GetAttrRequest{VolumeId: volumeID, Inode: inodeID}); err != nil || attr.GetAttr().GetInode().GetSize() != int64(len(payload)) {
				t.Fatalf("GetAttr mismatch: size=%d err=%v", attr.GetAttr().GetInode().GetSize(), err)
			}
			if openResponse, err := server.Open(ctx, &pb.OpenRequest{VolumeId: volumeID, Inode: inodeID}); err != nil || openResponse.GetAttr().GetInode().GetSize() != int64(len(payload)) {
				t.Fatalf("Open mismatch: size=%d err=%v", openResponse.GetAttr().GetInode().GetSize(), err)
			}
			if stats, err := server.GetVolumeStats(ctx, &pb.GetVolumeStatsRequest{VolumeId: volumeID}); err != nil || stats.GetUsedBytes() < int64(len(payload)) {
				t.Fatalf("GetVolumeStats used=%d err=%v", stats.GetUsedBytes(), err)
			}

			manifest, err := server.GetManifest(ctx, &pb.GetManifestRequest{VolumeId: volumeID, Inode: inodeID})
			if err != nil || len(manifest.GetChunkSha256()) != 2 || len(manifest.GetChunkPackTimeUnixNano()) != 2 {
				t.Fatalf("GetManifest chunks=%d packTimes=%d err=%v", len(manifest.GetChunkSha256()), len(manifest.GetChunkPackTimeUnixNano()), err)
			}
			chunkSHAs := append([][]byte(nil), manifest.GetChunkSha256()...)
			chunkPackTimes := append([]int64(nil), manifest.GetChunkPackTimeUnixNano()...)

			assertReadFileMatches(t, ctx, server, volumeID, inodeID, payload)

			if response, err := server.SetAttr(ctx, &pb.SetAttrRequest{VolumeId: volumeID, Inode: inodeID, Mode: proto.Uint32(0600)}); err != nil || response.GetError() != 0 {
				t.Fatalf("SetAttr failed: err=%v code=%d", err, response.GetError())
			}
			if response, err := server.PunchHole(ctx, &pb.PunchHoleRequest{VolumeId: volumeID, Inode: inodeID, Offset: 1024, Length: 4096, KeepSize: true}); err != nil || response.GetError() != 0 {
				t.Fatalf("PunchHole failed: err=%v code=%d", err, response.GetError())
			}
			wantAfterPunch := append([]byte(nil), payload...)
			clear(wantAfterPunch[1024 : 1024+4096])
			assertReadFileMatches(t, ctx, server, volumeID, inodeID, wantAfterPunch)

			if stream.waitCount.Load() != waitsBefore || stream.flushCount.Load() != flushesBefore {
				t.Fatalf("expected 0 WAL waits/flushes in BARRIER mode, got waits=%d flushes=%d",
					stream.waitCount.Load()-waitsBefore, stream.flushCount.Load()-flushesBefore)
			}

			// Explicit blocking Fsync seals open pack, flushes WAL, and on LOCAL waits for object-store upload.
			fsyncDone := make(chan error, 1)
			go func() {
				response, fsyncErr := server.Fsync(ctx, &pb.FsyncRequest{
					VolumeId: volumeID, Inode: inodeID, Blocking: true, Trigger: pb.FsyncRequest_SYNC_TRIGGER_CLIENT_REQUEST,
				})
				if fsyncErr == nil && response.GetError() != 0 {
					fsyncErr = fmt.Errorf("fsync code %d", response.GetError())
				}
				fsyncDone <- fsyncErr
			}()
			if isLocal {
				localBackend.waitForPackPutEntered(t)
				localBackend.unblockPackPuts()
			}
			if err := <-fsyncDone; err != nil {
				t.Fatalf("explicit Fsync failed: %v", err)
			}
			if stream.waitCount.Load() == waitsBefore || stream.flushCount.Load() == flushesBefore {
				t.Fatal("expected explicit Fsync to wait and flush permanent WAL stream")
			}

			if isLocal {
				coldStore := blob.NewStore(localBackend, 0)
				for i, sha := range chunkSHAs {
					if chunkPackTimes[i] <= 0 {
						t.Fatalf("chunk %d packTimeUnixNano = %d, want > 0", i, chunkPackTimes[i])
					}
					digest, ok, shaErr := sha256FromBytes(sha)
					if shaErr != nil || !ok {
						t.Fatalf("chunk %d sha len = %d (ok=%v err=%v), want 32", i, len(sha), ok, shaErr)
					}
					blobStream, getErr := coldStore.GetBlobByPackTime(ctx, volumeID, digest, chunkPackTimes[i])
					if getErr != nil {
						t.Fatalf("cold GetBlobByPackTime(chunk %d) failed: %v", i, getErr)
					}
					if closeErr := blobStream.Close(); closeErr != nil {
						t.Fatalf("blobStream.Close failed: %v", closeErr)
					}
				}
				verifyPackTimesInSealedRanges(t, ctx, localBackend, volumeID, chunkPackTimes)
			} else if rejectBackend.packPutCount.Load() != 0 {
				t.Fatalf("NONE pack PutObject count = %d, want 0", rejectBackend.packPutCount.Load())
			}
		})
	}
}

func verifyPackTimesInSealedRanges(t *testing.T, ctx context.Context, backend ObjectStorageBackend, volumeID string, packTimes []int64) {
	t.Helper()
	var ranges [][2]int64
	for obj, err := range backend.ListObjects(ctx, "", "packs/"+volumeID+"/") {
		if err != nil {
			t.Fatalf("ListObjects failed: %v", err)
		}
		if first, last, _, ok := blob.ParsePackFileName(path.Base(obj.Key)); ok {
			ranges = append(ranges, [2]int64{first, last})
		}
	}
	for i, packTime := range packTimes {
		matched := false
		for _, packRange := range ranges {
			if packTime >= packRange[0] && packTime <= packRange[1] {
				matched = true
				break
			}
		}
		if !matched {
			t.Fatalf("chunk %d packTimeUnixNano=%d outside sealed pack ranges %v", i, packTime, ranges)
		}
	}
}

func TestDirectWrite_ConcurrentRMWAndUnrelatedInodeIsolation(t *testing.T) {
	t.Run("SameInodeNoLostUpdate", func(t *testing.T) {
		ctx := t.Context()
		server := NewTestServer(t, NewMemoryBackend(), WithServerSyncCoalesceWindow(10*time.Minute))
		defer closeTestServer(t, server)

		volumeID := "vol-direct-rmw-same"
		createLocalDurabilityVolume(t, ctx, server, volumeID)
		inodeID := mustCreateFile(t, ctx, server, volumeID, "shared.bin")

		initial := bytes.Repeat([]byte{0xEE}, 64*1024)
		mustWriteFileDirect(t, ctx, server, volumeID, inodeID, 0, initial)

		const writers, stride = 16, 256
		var wg sync.WaitGroup
		for i := range writers {
			wg.Add(1)
			go func(index int) {
				defer wg.Done()
				mustWriteFileDirect(t, ctx, server, volumeID, inodeID, int64(index*stride), bytes.Repeat([]byte{byte(index + 1)}, stride))
			}(i)
		}
		wg.Wait()

		want := append([]byte(nil), initial...)
		for i := range writers {
			copy(want[i*stride:(i+1)*stride], bytes.Repeat([]byte{byte(i + 1)}, stride))
		}
		assertReadFileMatches(t, ctx, server, volumeID, inodeID, want)
	})

	t.Run("UnrelatedInodesDoNotBlockOnBaseChunkGet", func(t *testing.T) {
		ctx := t.Context()
		entered, release := make(chan struct{}), make(chan struct{})
		server := NewTestServer(t, newGatedGetBackend(NewMemoryBackend(), entered, release), WithServerSyncCoalesceWindow(10*time.Minute))
		defer closeTestServer(t, server)

		volumeID := "vol-direct-rmw-isolated"
		volume := createLocalDurabilityVolume(t, ctx, server, volumeID)
		inodeA := mustCreateFile(t, ctx, server, volumeID, "a.bin")
		inodeB := mustCreateFile(t, ctx, server, volumeID, "b.bin")

		mustWriteFileDirect(t, ctx, server, volumeID, inodeA, 0, makeIncompressiblePayload(64*1024, 1))
		if _, err := server.Fsync(ctx, &pb.FsyncRequest{VolumeId: volumeID, Inode: inodeA, Blocking: true, Trigger: pb.FsyncRequest_SYNC_TRIGGER_CLIENT_REQUEST}); err != nil {
			t.Fatalf("Fsync A failed: %v", err)
		}
		volume.evictAllUploadedPacksForTest()

		writeADone := make(chan error, 1)
		go func() {
			_, err := server.WriteFile(ctx, &pb.WriteFileRequest{VolumeId: volumeID, Inode: inodeA, Offset: 100, Data: []byte("PATCH")})
			writeADone <- err
		}()
		<-entered

		// Unrelated inode B must complete immediately while A is blocked fetching chunk 0.
		mustWriteFileDirect(t, ctx, server, volumeID, inodeB, 0, []byte("inline"))
		mustWriteFileDirect(t, ctx, server, volumeID, inodeB, 0, makeIncompressiblePayload(64*1024, 2))

		close(release)
		if err := <-writeADone; err != nil {
			t.Fatalf("WriteFile A failed: %v", err)
		}
	})
}

func TestDirectWrite_SealingTriggersAndCrashRecovery(t *testing.T) {
	t.Run("TimerConsolidatesSmallFileBurst", func(t *testing.T) {
		ctx := t.Context()
		backend := NewMemoryBackend()
		server := NewTestServer(t, backend, WithServerSyncCoalesceWindow(10*time.Minute))
		defer closeTestServer(t, server)

		volumeID := "vol-direct-burst"
		volume := createDirectWriteVolume(t, ctx, server, volumeID, map[string]string{
			"blob-durability": "local", "metadata-durability": "barrier",
		})
		for i := range 100 {
			inodeID := mustCreateFile(t, ctx, server, volumeID, fmt.Sprintf("f-%03d.bin", i))
			mustWriteFileDirect(t, ctx, server, volumeID, inodeID, 0, makeIncompressiblePayload(8*1024, uint64(i+1)))
			if response, err := server.Fsync(ctx, &pb.FsyncRequest{
				VolumeId: volumeID, Inode: inodeID, Blocking: false, Trigger: pb.FsyncRequest_SYNC_TRIGGER_CLOSE,
			}); err != nil || response.GetError() != 0 {
				t.Fatalf("CLOSE Fsync failed: err=%v code=%d", err, response.GetError())
			}
		}

		// All 100 files must consolidate into a single open pack with the seal timer armed.
		volume.stagingMu.Lock()
		activeEntries := 0
		if volume.activePack != nil {
			activeEntries = volume.activePack.Count()
		}
		timerArmed := volume.openPackSealTimer != nil
		if timerArmed {
			volume.openPackSealTimer.Reset(10 * time.Millisecond)
		}
		volume.stagingMu.Unlock()
		if activeEntries != 100 || !timerArmed {
			t.Fatalf("expected 100 entries in single open pack with armed timer, got entries=%d timerArmed=%v", activeEntries, timerArmed)
		}

		waitForLocalUploadsComplete(t, volume)
		if count := countVolumePacksInBackend(t, ctx, backend, volumeID); count != 1 {
			t.Fatalf("100 small files produced %d packs, want 1", count)
		}
	})

	t.Run("ByteCapAndCancelledSealCaller", func(t *testing.T) {
		ctx := t.Context()
		backend := NewMemoryBackend()
		server := NewTestServer(t, backend, WithServerSyncCoalesceWindow(10*time.Minute))
		defer closeTestServer(t, server)

		volumeID := "vol-direct-caps-cancel"
		volume := createLocalDurabilityVolume(t, ctx, server, volumeID)
		volume.limits.maxPackBytes = 160 * 1024

		inodeID := mustCreateFile(t, ctx, server, volumeID, "capped.bin")
		payload := makeIncompressiblePayload(3*64*1024, 7)
		mustWriteFileDirect(t, ctx, server, volumeID, inodeID, 0, payload)

		// Byte cap seals pack 1 eagerly without Fsync.
		deadline := time.Now().Add(10 * time.Second)
		for time.Now().Before(deadline) && countVolumePacksInBackend(t, ctx, backend, volumeID) < 1 {
			time.Sleep(20 * time.Millisecond)
		}
		if count := countVolumePacksInBackend(t, ctx, backend, volumeID); count < 1 {
			t.Fatalf("expected eager byte-cap seal upload, got %d packs", count)
		}

		// Calling sealOpenLocalPack with an already-cancelled ctx must still finish sealing
		// the remaining open pack on v.uploadContext and upload it (never orphan it).
		cancelledCtx, cancel := context.WithCancel(ctx)
		cancel()
		if err := volume.sealOpenLocalPack(cancelledCtx, pb.BlobDurability_BLOB_DURABILITY_LOCAL); err != nil && !errors.Is(err, context.Canceled) {
			t.Fatalf("sealOpenLocalPack unexpected error: %v", err)
		}

		waitForLocalUploadsComplete(t, volume)
		if count := countVolumePacksInBackend(t, ctx, backend, volumeID); count < 2 {
			t.Fatalf("expected detached pack to finish sealing and upload after caller cancellation, got %d packs", count)
		}
		assertReadFileMatches(t, ctx, server, volumeID, inodeID, payload)
	})

	t.Run("CrashRestartRecoversUnsealedOpenPack", func(t *testing.T) {
		ctx := t.Context()
		const volumeID = "vol-direct-unsealed-restart"
		backend := &toggleablePackPutBackend{ObjectStorageBackend: NewMemoryBackend()}
		backend.failPackPut.Store(true)
		metadataDirectory := t.TempDir()

		server1 := NewTestServer(t, backend, WithServerMetadataDir(metadataDirectory), WithServerSyncCoalesceWindow(10*time.Minute))
		createLocalDurabilityVolume(t, ctx, server1, volumeID)
		inodeID := mustCreateFile(t, ctx, server1, volumeID, "unsealed.bin")
		payload := makeIncompressiblePayload(128*1024, 77)
		mustWriteFileDirect(t, ctx, server1, volumeID, inodeID, 0, payload)
		if err := server1.Close(); err != nil {
			t.Fatalf("server1.Close failed: %v", err)
		}

		server2 := NewTestServer(t, backend, WithServerMetadataDir(metadataDirectory))
		defer func() {
			if err := server2.Close(); err != nil && !errors.Is(err, context.Canceled) {
				t.Errorf("server2.Close failed: %v", err)
			}
		}()
		volume2, err := server2.getOrCreateVolume(ctx, volumeID)
		if err != nil {
			t.Fatalf("getOrCreateVolume failed: %v", err)
		}
		// WriteFile metadata was gated behind the un-uploaded pack, so the reopened
		// volume must not expose chunks referencing the un-uploaded pack (file stays empty).
		assertReadFileMatches(t, ctx, server2, volumeID, inodeID, nil)
		backend.failPackPut.Store(false)
		waitForLocalUploadsComplete(t, volume2)
		if count := countVolumePacksInBackend(t, ctx, backend, volumeID); count != 1 {
			t.Fatalf("backend pack count after restart recovery = %d, want 1", count)
		}
	})
}

type keyedGateBackend struct {
	ObjectStorageBackend
	mu       sync.Mutex
	armed    bool
	entered  chan struct{}
	release  chan struct{}
	putCalls atomic.Int64
}

func (b *keyedGateBackend) PutObject(ctx context.Context, volumeID, key string, stream blob.ByteStream) (blob.ObjectVersion, error) {
	if bytes.HasSuffix([]byte(key), []byte(".pack")) {
		b.putCalls.Add(1)
		b.mu.Lock()
		gateNow := b.armed
		if gateNow {
			b.armed = false
		}
		entered, release := b.entered, b.release
		b.mu.Unlock()
		if gateNow {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
				return blob.ObjectVersion{}, ctx.Err()
			}
		}
	}
	return b.ObjectStorageBackend.PutObject(ctx, volumeID, key, stream)
}

func TestDirectWrite_ObjectStore_InlineZeroPutsAndPromotion(t *testing.T) {
	ctx := t.Context()
	backend := newRecordingBackend(NewMemoryBackend())
	server := NewTestServer(t, backend)
	defer closeTestServer(t, server)

	volumeID := "vol-direct-object-store-inline"
	volume := createDirectWriteVolume(t, ctx, server, volumeID, map[string]string{
		"blob-durability": "object-store",
	})
	if volume.BlobDurability() != pb.BlobDurability_BLOB_DURABILITY_OBJECT_STORE {
		t.Fatalf("BlobDurability = %v, want OBJECT_STORE", volume.BlobDurability())
	}

	eventChannel := server.broadcaster.Subscribe(volumeID)
	defer server.broadcaster.Unsubscribe(volumeID, eventChannel)

	inodeID := mustCreateFile(t, ctx, server, volumeID, "inline.txt")
	<-eventChannel

	firstWrite := mustWriteFileDirect(t, ctx, server, volumeID, inodeID, 0, bytes.Repeat([]byte("A"), 512))
	if firstWrite.GetStreamPosition() == 0 {
		t.Fatalf("WriteFile pos=%d, want pos>0", firstWrite.GetStreamPosition())
	}
	select {
	case event := <-eventChannel:
		if event.GetEventType() != pb.WatchEventType_EVENT_MODIFIED || event.GetStreamPosition() != firstWrite.GetStreamPosition() {
			t.Fatalf("unexpected event type=%v pos=%d, want EVENT_MODIFIED pos=%d",
				event.GetEventType(), event.GetStreamPosition(), firstWrite.GetStreamPosition())
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for EVENT_MODIFIED on inline WriteFile")
	}

	mustWriteFileDirect(t, ctx, server, volumeID, inodeID, 256, bytes.Repeat([]byte("B"), 256))
	if count := backend.getPackCount(); count != 0 {
		t.Fatalf("inline WriteFile on OBJECT_STORE uploaded %d packs, want 0", count)
	}

	wantInline := append(bytes.Repeat([]byte("A"), 256), bytes.Repeat([]byte("B"), 256)...)
	assertReadFileMatches(t, ctx, server, volumeID, inodeID, wantInline)

	// Extend past maxInlineLen and write into chunk 1: chunk 0 must promote and upload in 1 pack.
	const targetSize = 2 * 64 * 1024
	if response, err := server.TruncateFile(ctx, &pb.TruncateFileRequest{
		VolumeId: volumeID,
		Inode:    inodeID,
		Size:     targetSize,
	}); err != nil || response.GetError() != 0 {
		t.Fatalf("TruncateFile failed: err=%v code=%d", err, response.GetError())
	}
	const patchOffset = 64*1024 + 500
	patch := []byte("PROMOTED-OBJ")
	promotedWrite := mustWriteFileDirect(t, ctx, server, volumeID, inodeID, patchOffset, patch)
	if promotedWrite.GetStreamPosition() == 0 {
		t.Fatalf("promoted WriteFile pos=%d, want pos>0", promotedWrite.GetStreamPosition())
	}
	if count := backend.getPackCount(); count != 1 {
		t.Fatalf("chunked promotion WriteFile uploaded %d packs, want 1", count)
	}

	wantPromoted := make([]byte, targetSize)
	copy(wantPromoted[:len(wantInline)], wantInline)
	copy(wantPromoted[patchOffset:], patch)
	assertReadFileMatches(t, ctx, server, volumeID, inodeID, wantPromoted)
}

func TestDirectWrite_ObjectStore_AllOperationsObserveWithoutFsync(t *testing.T) {
	ctx := t.Context()
	backend := NewMemoryBackend()
	bufferDirectory := t.TempDir()
	_, walTarget, cleanupWAL := startTestWalBufferServer(t, bufferDirectory)
	defer cleanupWAL()

	server := NewTestServer(t, backend, WithServerWAL(t.TempDir(), walTarget, walclient.Witness))
	defer closeTestServer(t, server)

	volumeID := "vol-direct-object-store-ops"
	volume := createDirectWriteVolume(t, ctx, server, volumeID, map[string]string{
		"blob-durability": "object-store",
	})

	eventChannel := server.broadcaster.Subscribe(volumeID)
	defer server.broadcaster.Unsubscribe(volumeID, eventChannel)

	inodeID := mustCreateFile(t, ctx, server, volumeID, "file.bin")
	<-eventChannel

	const chunkSize = 64 * 1024
	payload := makeIncompressiblePayload(2*chunkSize+1234, 42)
	writeResponse := mustWriteFileDirect(t, ctx, server, volumeID, inodeID, 0, payload)
	if writeResponse.GetStreamPosition() == 0 {
		t.Fatalf("WriteFile pos=%d, want pos>0", writeResponse.GetStreamPosition())
	}
	select {
	case event := <-eventChannel:
		if event.GetEventType() != pb.WatchEventType_EVENT_MODIFIED || event.GetStreamPosition() != writeResponse.GetStreamPosition() {
			t.Fatalf("EVENT_MODIFIED mismatch: type=%v pos=%d want=%d",
				event.GetEventType(), event.GetStreamPosition(), writeResponse.GetStreamPosition())
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for EVENT_MODIFIED on chunked WriteFile")
	}

	// 1. GetAttr
	attrResponse, err := server.GetAttr(ctx, &pb.GetAttrRequest{VolumeId: volumeID, Inode: inodeID})
	if err != nil || attrResponse.GetError() != 0 || attrResponse.GetAttr().GetInode().GetSize() != int64(len(payload)) {
		t.Fatalf("GetAttr: err=%v code=%d size=%d want=%d", err, attrResponse.GetError(), attrResponse.GetAttr().GetInode().GetSize(), len(payload))
	}

	// 2. Lookup
	lookupResponse, err := server.Lookup(ctx, &pb.LookupRequest{VolumeId: volumeID, ParentInode: 1, Name: "file.bin"})
	if err != nil || lookupResponse.GetError() != 0 || lookupResponse.GetAttr().GetInode().GetSize() != int64(len(payload)) {
		t.Fatalf("Lookup: err=%v code=%d size=%d want=%d", err, lookupResponse.GetError(), lookupResponse.GetAttr().GetInode().GetSize(), len(payload))
	}

	// 3. ReadDir
	readDirResponse, err := server.ReadDir(ctx, &pb.ReadDirRequest{VolumeId: volumeID, Inode: 1})
	if err != nil || readDirResponse.GetError() != 0 {
		t.Fatalf("ReadDir: err=%v code=%d", err, readDirResponse.GetError())
	}
	foundInDir := false
	for _, entry := range readDirResponse.GetEntries() {
		if entry.GetName() == "file.bin" && entry.GetInode().GetSize() == int64(len(payload)) {
			foundInDir = true
		}
	}
	if !foundInDir {
		t.Fatalf("ReadDir did not observe committed file.bin size %d", len(payload))
	}

	// 4. ReadFile
	assertReadFileMatches(t, ctx, server, volumeID, inodeID, payload)

	// 5. GetManifest
	manifestResponse, err := server.GetManifest(ctx, &pb.GetManifestRequest{VolumeId: volumeID, Inode: inodeID})
	if err != nil || manifestResponse.GetError() != 0 || len(manifestResponse.GetChunkSha256()) != 3 || manifestResponse.GetTotalSize() != int64(len(payload)) {
		t.Fatalf("GetManifest: err=%v code=%d chunks=%d size=%d", err, manifestResponse.GetError(), len(manifestResponse.GetChunkSha256()), manifestResponse.GetTotalSize())
	}

	// 6. Open
	openResponse, err := server.Open(ctx, &pb.OpenRequest{VolumeId: volumeID, Inode: inodeID})
	if err != nil || openResponse.GetError() != 0 || openResponse.GetAttr().GetInode().GetSize() != int64(len(payload)) {
		t.Fatalf("Open: err=%v code=%d size=%d", err, openResponse.GetError(), openResponse.GetAttr().GetInode().GetSize())
	}
	if releaseResponse, err := server.Release(ctx, &pb.ReleaseRequest{VolumeId: volumeID, Inode: inodeID, Fh: openResponse.GetFh()}); err != nil || releaseResponse.GetError() != 0 {
		t.Fatalf("Release: err=%v code=%d", err, releaseResponse.GetError())
	}

	// 7. SetAttr
	newMode := uint32(0600)
	setAttrResponse, err := server.SetAttr(ctx, &pb.SetAttrRequest{VolumeId: volumeID, Inode: inodeID, Mode: &newMode})
	if err != nil || setAttrResponse.GetError() != 0 || setAttrResponse.GetAttr().GetInode().GetSize() != int64(len(payload)) || setAttrResponse.GetAttr().GetInode().GetMode()&0777 != 0600 {
		t.Fatalf("SetAttr: err=%v code=%d size=%d mode=%o", err, setAttrResponse.GetError(), setAttrResponse.GetAttr().GetInode().GetSize(), setAttrResponse.GetAttr().GetInode().GetMode())
	}

	// 8. SetXAttr & 9. RemoveXAttr
	if response, err := server.SetXAttr(ctx, &pb.SetXAttrRequest{VolumeId: volumeID, Inode: inodeID, Name: "user.tag", Value: []byte("v1")}); err != nil || response.GetError() != 0 {
		t.Fatalf("SetXAttr: err=%v code=%d", err, response.GetError())
	}
	if response, err := server.GetXAttr(ctx, &pb.GetXAttrRequest{VolumeId: volumeID, Inode: inodeID, Name: "user.tag"}); err != nil || response.GetError() != 0 || string(response.GetValue()) != "v1" {
		t.Fatalf("GetXAttr: err=%v code=%d val=%q", err, response.GetError(), string(response.GetValue()))
	}
	if response, err := server.RemoveXAttr(ctx, &pb.RemoveXAttrRequest{VolumeId: volumeID, Inode: inodeID, Name: "user.tag"}); err != nil || response.GetError() != 0 {
		t.Fatalf("RemoveXAttr: err=%v code=%d", err, response.GetError())
	}

	// 10. Link
	linkResponse, err := server.Link(ctx, &pb.LinkRequest{VolumeId: volumeID, OldInode: inodeID, NewParentInode: 1, NewName: "file-link.bin"})
	if err != nil || linkResponse.GetError() != 0 || linkResponse.GetAttr().GetInode().GetSize() != int64(len(payload)) {
		t.Fatalf("Link: err=%v code=%d size=%d", err, linkResponse.GetError(), linkResponse.GetAttr().GetInode().GetSize())
	}

	// 11. Rename
	if response, err := server.Rename(ctx, &pb.RenameRequest{VolumeId: volumeID, OldParentInode: 1, OldName: "file.bin", NewParentInode: 1, NewName: "file-renamed.bin"}); err != nil || response.GetError() != 0 {
		t.Fatalf("Rename: err=%v code=%d", err, response.GetError())
	}
	assertReadFileMatches(t, ctx, server, volumeID, inodeID, payload)

	// 12. PunchHole (middle chunk)
	if response, err := server.PunchHole(ctx, &pb.PunchHoleRequest{VolumeId: volumeID, Inode: inodeID, Offset: chunkSize, Length: chunkSize, KeepSize: true}); err != nil || response.GetError() != 0 {
		t.Fatalf("PunchHole: err=%v code=%d", err, response.GetError())
	}
	wantAfterPunch := append([]byte(nil), payload...)
	clear(wantAfterPunch[chunkSize : 2*chunkSize])
	assertReadFileMatches(t, ctx, server, volumeID, inodeID, wantAfterPunch)

	// 13. GrowFile
	grownSize := int64(len(payload)) + 4096
	if growAttr, err := volume.GrowFile(ctx, inodeID, grownSize); err != nil || growAttr.GetInode().GetSize() != grownSize {
		t.Fatalf("GrowFile: err=%v size=%d want=%d", err, growAttr.GetInode().GetSize(), grownSize)
	}
	wantAfterGrow := append(wantAfterPunch, make([]byte, 4096)...)
	assertReadFileMatches(t, ctx, server, volumeID, inodeID, wantAfterGrow)

	// 14. TruncateFile
	truncatedSize := int64(chunkSize + 100)
	if response, err := server.TruncateFile(ctx, &pb.TruncateFileRequest{VolumeId: volumeID, Inode: inodeID, Size: truncatedSize}); err != nil || response.GetError() != 0 || response.GetAttr().GetInode().GetSize() != truncatedSize {
		t.Fatalf("TruncateFile: err=%v code=%d size=%d want=%d", err, response.GetError(), response.GetAttr().GetInode().GetSize(), truncatedSize)
	}
	wantAfterTruncate := wantAfterGrow[:truncatedSize]
	assertReadFileMatches(t, ctx, server, volumeID, inodeID, wantAfterTruncate)

	// 15. CreateFile (existing file with Truncate: true) on a second written file
	inode2 := mustCreateFile(t, ctx, server, volumeID, "create-trunc.bin")
	mustWriteFileDirect(t, ctx, server, volumeID, inode2, 0, makeIncompressiblePayload(16*1024, 99))
	createTruncateResponse, err := server.CreateFile(ctx, &pb.CreateFileRequest{
		VolumeId:    volumeID,
		ParentInode: 1,
		Name:        "create-trunc.bin",
		Mode:        0644,
		Truncate:    true,
	})
	if err != nil || createTruncateResponse.GetError() != 0 || createTruncateResponse.GetAttr().GetInode().GetSize() != 0 {
		t.Fatalf("CreateFile(Truncate): err=%v code=%d size=%d", err, createTruncateResponse.GetError(), createTruncateResponse.GetAttr().GetInode().GetSize())
	}

	// Verify durability across controller restart WITHOUT ever calling Fsync.
	if err := server.Close(); err != nil {
		t.Fatalf("server.Close failed: %v", err)
	}
	server2 := NewTestServer(t, backend, WithServerWAL(t.TempDir(), walTarget, walclient.Witness))
	defer closeTestServer(t, server2)
	assertReadFileMatches(t, ctx, server2, volumeID, inodeID, wantAfterTruncate)
}

func TestDirectWrite_ObjectStore_UploadBeforeMetadataAndConcurrency(t *testing.T) {
	t.Run("BlobsUploadedBeforeMetadataAndUnrelatedInodesNotBlocked", func(t *testing.T) {
		ctx := t.Context()
		entered, release := make(chan struct{}), make(chan struct{})
		backend := &keyedGateBackend{
			ObjectStorageBackend: NewMemoryBackend(),
			entered:              entered,
			release:              release,
		}
		server := NewTestServer(t, backend)
		defer closeTestServer(t, server)

		volumeID := "vol-direct-object-store-gate"
		createDirectWriteVolume(t, ctx, server, volumeID, map[string]string{"blob-durability": "object-store"})

		inodeA := mustCreateFile(t, ctx, server, volumeID, "a.bin")
		inodeB := mustCreateFile(t, ctx, server, volumeID, "b.bin")
		initialA := []byte("initial-a")
		mustWriteFileDirect(t, ctx, server, volumeID, inodeA, 0, initialA)

		backend.mu.Lock()
		backend.armed = true
		backend.mu.Unlock()

		newPayloadA := makeIncompressiblePayload(128*1024, 11)
		writeADone := make(chan error, 1)
		go func() {
			response, err := server.WriteFile(ctx, &pb.WriteFileRequest{
				VolumeId: volumeID,
				Inode:    inodeA,
				Offset:   0,
				Data:     newPayloadA,
			})
			if err != nil {
				writeADone <- err
				return
			}
			if response.GetError() != 0 {
				writeADone <- fmt.Errorf("errno %d", response.GetError())
				return
			}
			writeADone <- nil
		}()

		select {
		case <-entered:
		case err := <-writeADone:
			t.Fatalf("WriteFile A completed before PutObject gate: %v", err)
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for WriteFile A PutObject gate")
		}

		// Strict OBJECT_STORE invariant: while PutObject is still in flight, metadata must NOT reference the new chunks.
		attrA, err := server.GetAttr(ctx, &pb.GetAttrRequest{VolumeId: volumeID, Inode: inodeA})
		if err != nil || attrA.GetAttr().GetInode().GetSize() != int64(len(initialA)) {
			t.Fatalf("GetAttr A during upload = (size=%d, err=%v), want size=%d", attrA.GetAttr().GetInode().GetSize(), err, len(initialA))
		}
		assertReadFileMatches(t, ctx, server, volumeID, inodeA, initialA)

		// Unrelated inode B (both inline and chunked) must complete immediately without blocking on inode A's upload.
		payloadB := makeIncompressiblePayload(16*1024, 22)
		mustWriteFileDirect(t, ctx, server, volumeID, inodeB, 0, []byte("inline-b"))
		mustWriteFileDirect(t, ctx, server, volumeID, inodeB, 0, payloadB)
		assertReadFileMatches(t, ctx, server, volumeID, inodeB, payloadB)

		close(release)
		select {
		case err := <-writeADone:
			if err != nil {
				t.Fatalf("WriteFile A failed after gate release: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for WriteFile A to finish")
		}
		assertReadFileMatches(t, ctx, server, volumeID, inodeA, newPayloadA)
	})

	t.Run("FailedUploadLeavesMetadataUnchanged", func(t *testing.T) {
		ctx := t.Context()
		backend := newRecordingBackend(NewMemoryBackend())
		server := NewTestServer(t, backend)
		defer closeTestServer(t, server)

		volumeID := "vol-direct-object-store-fail"
		createDirectWriteVolume(t, ctx, server, volumeID, map[string]string{"blob-durability": "object-store"})

		inodeID := mustCreateFile(t, ctx, server, volumeID, "fail.bin")
		initial := makeIncompressiblePayload(16*1024, 33)
		mustWriteFileDirect(t, ctx, server, volumeID, inodeID, 0, initial)

		backend.mu.Lock()
		backend.failPut = true
		backend.mu.Unlock()

		response, err := server.WriteFile(ctx, &pb.WriteFileRequest{
			VolumeId: volumeID,
			Inode:    inodeID,
			Offset:   0,
			Data:     makeIncompressiblePayload(128*1024, 44),
		})
		if err == nil && response.GetError() == 0 {
			t.Fatal("expected WriteFile to fail when PutObject fails")
		}

		backend.mu.Lock()
		backend.failPut = false
		backend.mu.Unlock()

		// Metadata and readable content must still reflect the previous committed state.
		assertReadFileMatches(t, ctx, server, volumeID, inodeID, initial)
	})

	t.Run("ConcurrentSameInodePartialWritesSerializeWithoutLostUpdates", func(t *testing.T) {
		ctx := t.Context()
		backend := NewMemoryBackend()
		server := NewTestServer(t, backend)
		defer closeTestServer(t, server)

		volumeID := "vol-direct-object-store-rmw"
		createDirectWriteVolume(t, ctx, server, volumeID, map[string]string{"blob-durability": "object-store"})

		inodeID := mustCreateFile(t, ctx, server, volumeID, "concurrent.bin")
		// Initialize file > maxInlineLen so all concurrent partial writes exercise chunked RMW + PutBlobs.
		base := make([]byte, 64*1024)
		mustWriteFileDirect(t, ctx, server, volumeID, inodeID, 0, base)

		const workers = 8
		const stride = 256
		var wg sync.WaitGroup
		errorChannel := make(chan error, workers)
		for workerIndex := range workers {
			wg.Add(1)
			go func(worker int) {
				defer wg.Done()
				segment := bytes.Repeat([]byte{byte('A' + worker)}, stride)
				response, err := server.WriteFile(ctx, &pb.WriteFileRequest{
					VolumeId: volumeID,
					Inode:    inodeID,
					Offset:   int64(worker * stride),
					Data:     segment,
				})
				if err != nil {
					errorChannel <- err
					return
				}
				if response.GetError() != 0 {
					errorChannel <- fmt.Errorf("worker %d errno %d", worker, response.GetError())
				}
			}(workerIndex)
		}
		wg.Wait()
		close(errorChannel)
		for err := range errorChannel {
			t.Fatalf("concurrent WriteFile failed: %v", err)
		}

		want := make([]byte, 64*1024)
		for workerIndex := range workers {
			copy(want[workerIndex*stride:(workerIndex+1)*stride], bytes.Repeat([]byte{byte('A' + workerIndex)}, stride))
		}
		assertReadFileMatches(t, ctx, server, volumeID, inodeID, want)
	})
}

func TestDirectWrite_ObjectStore_LocalPackCacheHitAndLRUEviction(t *testing.T) {
	ctx := t.Context()
	clock := &testClock{now: time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)}
	backend := newRecordingBackend(NewMemoryBackend())
	// Target holds two 128 KiB packs (~256 KiB + small headers) but not three (~384 KiB).
	const targetBytes int64 = 270 * 1024
	server := NewTestServer(t, backend,
		WithServerClock(clock),
		WithServerLocalPackCacheTargetBytes(targetBytes),
	)
	defer closeTestServer(t, server)

	volumeID := "vol-direct-object-store-pack-cache"
	volume := createDirectWriteVolume(t, ctx, server, volumeID, map[string]string{
		"blob-durability": "object-store",
	})

	inode1 := mustCreateFile(t, ctx, server, volumeID, "file1.bin")
	inode2 := mustCreateFile(t, ctx, server, volumeID, "file2.bin")
	inode3 := mustCreateFile(t, ctx, server, volumeID, "file3.bin")

	const payloadSize = 2 * 64 * 1024
	payload1 := makeIncompressiblePayload(payloadSize, 101)
	payload2 := makeIncompressiblePayload(payloadSize, 102)
	payload3 := makeIncompressiblePayload(payloadSize, 103)

	// Write file 1: pack must be uploaded, retained locally, and accounted in LocalPackCacheBytes.
	mustWriteFileDirect(t, ctx, server, volumeID, inode1, 0, payload1)
	if got := backend.getPackCount(); got != 1 {
		t.Fatalf("uploaded pack count = %d, want 1", got)
	}
	diskBytes1 := uploadedPackBytesOnDisk(t, volume)
	if diskBytes1 == 0 {
		t.Fatal("expected uploaded OBJECT_STORE pack to be retained on local disk")
	}
	if got := server.Stats().LocalPackCacheBytes; got != diskBytes1 {
		t.Fatalf("LocalPackCacheBytes = %d, want %d", got, diskBytes1)
	}

	// Read file 1 immediately: must serve from local disk with zero backend.GetObject calls.
	assertReadFileMatches(t, ctx, server, volumeID, inode1, payload1)
	if got := backend.getPackGetCount(); got != 0 {
		t.Fatalf("backend pack GetObject count after local cached read = %d, want 0", got)
	}

	// Advance clock and write file 2: total stays under targetBytes, so both packs stay cached.
	clock.Advance(10 * time.Minute)
	mustWriteFileDirect(t, ctx, server, volumeID, inode2, 0, payload2)
	diskBytes12 := uploadedPackBytesOnDisk(t, volume)
	if got := server.Stats().LocalPackCacheBytes; got != diskBytes12 {
		t.Fatalf("LocalPackCacheBytes after 2nd write = %d, want %d", got, diskBytes12)
	}
	if diskBytes12 > targetBytes {
		t.Fatalf("expected two packs (%d bytes) to fit within targetBytes (%d)", diskBytes12, targetBytes)
	}

	// Advance clock and read file 1 again so file 1 has a newer LRU timestamp than file 2.
	clock.Advance(10 * time.Minute)
	assertReadFileMatches(t, ctx, server, volumeID, inode1, payload1)
	if got := backend.getPackGetCount(); got != 0 {
		t.Fatalf("backend pack GetObject count after second cached read = %d, want 0", got)
	}

	// Advance clock and write file 3: pushes LocalPackCacheBytes over targetBytes and triggers
	// background packCacheEvictor to LRU-evict pack 2 (least recently read).
	clock.Advance(10 * time.Minute)
	mustWriteFileDirect(t, ctx, server, volumeID, inode3, 0, payload3)

	deadline := time.Now().Add(5 * time.Second)
	for server.Stats().LocalPackCacheBytes > targetBytes {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for packCacheEvictor to reduce LocalPackCacheBytes (%d) <= %d",
				server.Stats().LocalPackCacheBytes, targetBytes)
		}
		time.Sleep(10 * time.Millisecond)
	}

	volume.stagingMu.Lock()
	_, pack1Exists := volume.packs[1]
	_, pack2Exists := volume.packs[2]
	_, pack3Exists := volume.packs[3]
	volume.stagingMu.Unlock()
	if !pack1Exists || pack2Exists || !pack3Exists {
		t.Fatalf("unexpected LRU eviction state: pack1=%v pack2=%v pack3=%v, want true/false/true",
			pack1Exists, pack2Exists, pack3Exists)
	}
	if got, want := server.Stats().LocalPackCacheBytes, uploadedPackBytesOnDisk(t, volume); got != want {
		t.Fatalf("LocalPackCacheBytes after eviction = %d, want on-disk %d", got, want)
	}

	// Retained packs (file 1 and file 3) still serve locally with zero backend.GetObject calls.
	assertReadFileMatches(t, ctx, server, volumeID, inode1, payload1)
	assertReadFileMatches(t, ctx, server, volumeID, inode3, payload3)
	if got := backend.getPackGetCount(); got != 0 {
		t.Fatalf("backend pack GetObject count for retained packs = %d, want 0", got)
	}

	// Evicted pack (file 2) seamlessly falls back to backend.GetObject.
	assertReadFileMatches(t, ctx, server, volumeID, inode2, payload2)
	if got := backend.getPackGetCount(); got == 0 {
		t.Fatal("expected evicted pack read to fetch from backend.GetObject")
	}
}

func TestDirectWrite_ObjectStore_LocalPackCacheSharedPathsAndRecovery(t *testing.T) {
	ctx := t.Context()
	clock := &testClock{now: time.Date(2026, 12, 20, 14, 0, 0, 0, time.UTC)}
	memoryBackend := NewMemoryBackend()
	backend := newRecordingBackend(memoryBackend)
	metadataDir := t.TempDir()
	server := NewTestServer(t, backend,
		WithServerClock(clock),
		WithServerMetadataDir(metadataDir),
	)

	volumeID := "vol-direct-object-store-shared-cache"
	volume := createDirectWriteVolume(t, ctx, server, volumeID, map[string]string{
		"blob-durability": "object-store",
	})

	// 1. CreateFile with chunked initial content retains uploaded pack locally.
	initialPayload := makeIncompressiblePayload(2*64*1024+1024, 201)
	createResp, err := server.CreateFile(ctx, &pb.CreateFileRequest{
		VolumeId:       volumeID,
		ParentInode:    1,
		Name:           "created.bin",
		Mode:           0644,
		InitialContent: initialPayload,
	})
	if err != nil || createResp.GetError() != 0 {
		t.Fatalf("CreateFile failed: err=%v code=%d", err, createResp.GetError())
	}
	createdInode := createResp.GetAttr().GetInode().GetIno()
	if got, want := server.Stats().LocalPackCacheBytes, uploadedPackBytesOnDisk(t, volume); got == 0 || got != want {
		t.Fatalf("LocalPackCacheBytes after CreateFile = %d, want non-zero on-disk %d", got, want)
	}
	assertReadFileMatches(t, ctx, server, volumeID, createdInode, initialPayload)
	if got := backend.getPackGetCount(); got != 0 {
		t.Fatalf("backend pack GetObject count after CreateFile read = %d, want 0", got)
	}

	// 2. TruncateFile mid-chunk retains uploaded truncated chunk pack locally.
	clock.Advance(time.Minute)
	truncatedSize := int64(64*1024 + 512)
	truncResp, err := server.TruncateFile(ctx, &pb.TruncateFileRequest{
		VolumeId: volumeID,
		Inode:    createdInode,
		Size:     truncatedSize,
	})
	if err != nil || truncResp.GetError() != 0 {
		t.Fatalf("TruncateFile failed: err=%v code=%d", err, truncResp.GetError())
	}
	wantAfterTrunc := append([]byte(nil), initialPayload[:truncatedSize]...)
	assertReadFileMatches(t, ctx, server, volumeID, createdInode, wantAfterTrunc)
	if got := backend.getPackGetCount(); got != 0 {
		t.Fatalf("backend pack GetObject count after TruncateFile read = %d, want 0", got)
	}

	// 3. PunchHole partial chunk retains uploaded modified chunk pack locally.
	clock.Advance(time.Minute)
	punchResp, err := server.PunchHole(ctx, &pb.PunchHoleRequest{
		VolumeId: volumeID,
		Inode:    createdInode,
		Offset:   1024,
		Length:   2048,
		KeepSize: true,
	})
	if err != nil || punchResp.GetError() != 0 {
		t.Fatalf("PunchHole failed: err=%v code=%d", err, punchResp.GetError())
	}
	wantAfterPunch := append([]byte(nil), wantAfterTrunc...)
	clear(wantAfterPunch[1024 : 1024+2048])
	assertReadFileMatches(t, ctx, server, volumeID, createdInode, wantAfterPunch)
	if got := backend.getPackGetCount(); got != 0 {
		t.Fatalf("backend pack GetObject count after PunchHole read = %d, want 0", got)
	}

	// 4. Duplicate writes with identical payload at the same clock timestamp must not double-count cache bytes.
	clock.Advance(time.Minute)
	dupInode1 := mustCreateFile(t, ctx, server, volumeID, "dup1.bin")
	dupInode2 := mustCreateFile(t, ctx, server, volumeID, "dup2.bin")
	dupPayload := makeIncompressiblePayload(64*1024, 202)
	mustWriteFileDirect(t, ctx, server, volumeID, dupInode1, 0, dupPayload)
	bytesAfterFirstDup := server.Stats().LocalPackCacheBytes
	mustWriteFileDirect(t, ctx, server, volumeID, dupInode2, 0, dupPayload)
	if got := server.Stats().LocalPackCacheBytes; got != bytesAfterFirstDup {
		t.Fatalf("LocalPackCacheBytes after identical pack write = %d, want unchanged %d", got, bytesAfterFirstDup)
	}
	if got, want := server.Stats().LocalPackCacheBytes, uploadedPackBytesOnDisk(t, volume); got != want {
		t.Fatalf("LocalPackCacheBytes = %d, want on-disk %d", got, want)
	}

	// 5. Close resets LocalPackCacheBytes to 0 while preserving verified sealed packs for restart recovery.
	if err := server.Close(); err != nil {
		t.Fatalf("server.Close failed: %v", err)
	}
	if got := server.Stats().LocalPackCacheBytes; got != 0 {
		t.Fatalf("LocalPackCacheBytes after Close = %d, want 0", got)
	}

	blockingBackend := &blockingPackGetBackend{ObjectStorageBackend: memoryBackend, emptyPacks: true}
	server2 := NewTestServer(t, blockingBackend, WithServerMetadataDir(metadataDir))
	defer closeTestServer(t, server2)

	if _, err := server2.getOrCreateVolume(ctx, volumeID); err != nil {
		t.Fatalf("getOrCreateVolume(server2) failed: %v", err)
	}
	if server2.Stats().LocalPackCacheBytes == 0 {
		t.Fatal("expected recovered OBJECT_STORE packs to populate LocalPackCacheBytes after restart")
	}
	assertReadFileMatches(t, ctx, server2, volumeID, createdInode, wantAfterPunch)
	assertReadFileMatches(t, ctx, server2, volumeID, dupInode1, dupPayload)
	if got := blockingBackend.packGetCount.Load(); got != 0 {
		t.Fatalf("backend pack GetObject count after restart recovery = %d, want 0", got)
	}
}
