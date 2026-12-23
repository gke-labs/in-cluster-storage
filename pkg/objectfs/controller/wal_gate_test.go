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
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/crypto/aead"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/blob"
	walclient "github.com/gke-labs/in-cluster-storage/pkg/wal/client"
	"google.golang.org/protobuf/proto"
)

// orderingEventRecorder captures strict chronological ordering between
// pack object-store uploads and WAL stream.Append calls.
type orderingEventRecorder struct {
	mu     sync.Mutex
	events []string
}

func (r *orderingEventRecorder) record(event string) {
	r.mu.Lock()
	r.events = append(r.events, event)
	r.mu.Unlock()
}

func (r *orderingEventRecorder) snapshot() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]string, len(r.events))
	copy(out, r.events)
	return out
}

type orderedPackGateBackend struct {
	ObjectStorageBackend
	recorder *orderingEventRecorder

	mu          sync.Mutex
	blockPuts   bool
	putEntered  chan struct{}
	putRelease  chan struct{}
	packPutDone atomic.Int64
}

func newOrderedPackGateBackend(recorder *orderingEventRecorder) *orderedPackGateBackend {
	return &orderedPackGateBackend{
		ObjectStorageBackend: NewMemoryBackend(),
		recorder:             recorder,
		blockPuts:            true,
		putEntered:           make(chan struct{}, 16),
		putRelease:           make(chan struct{}),
	}
}

func (b *orderedPackGateBackend) unblock() {
	b.mu.Lock()
	if b.blockPuts {
		b.blockPuts = false
		close(b.putRelease)
	}
	b.mu.Unlock()
}

func (b *orderedPackGateBackend) pause() {
	b.mu.Lock()
	if !b.blockPuts {
		b.blockPuts = true
		b.putRelease = make(chan struct{})
	}
	b.mu.Unlock()
}

func (b *orderedPackGateBackend) waitPutEntered(t *testing.T) {
	t.Helper()
	select {
	case <-b.putEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for pack PutObject to enter backend")
	}
}

func (b *orderedPackGateBackend) PutObject(ctx context.Context, volumeID, key string, data blob.ByteStream) (blob.ObjectVersion, error) {
	isPack := strings.HasPrefix(key, "packs/") && strings.HasSuffix(key, ".pack")
	if isPack {
		b.mu.Lock()
		blocked := b.blockPuts
		release := b.putRelease
		b.mu.Unlock()
		if blocked {
			select {
			case b.putEntered <- struct{}{}:
			default:
			}
			select {
			case <-release:
			case <-ctx.Done():
				return blob.ObjectVersion{}, ctx.Err()
			}
		}
	}
	version, err := b.ObjectStorageBackend.PutObject(ctx, volumeID, key, data)
	if err == nil && isPack {
		b.packPutDone.Add(1)
		if b.recorder != nil {
			b.recorder.record("pack_uploaded")
		}
	}
	return version, err
}

// observingWALStream wraps a walclient.Stream to record every Append sequence and
// optionally inject a terminal error on the next Append.
type observingWALStream struct {
	walclient.Stream
	recorder *orderingEventRecorder

	mu        sync.Mutex
	seqs      []uint64
	injectErr error
}

func newObservingWALStream(base walclient.Stream, recorder *orderingEventRecorder) *observingWALStream {
	return &observingWALStream{
		Stream:   base,
		recorder: recorder,
	}
}

func (s *observingWALStream) Append(ctx context.Context, payload []byte) (uint64, error) {
	s.mu.Lock()
	injected := s.injectErr
	s.mu.Unlock()
	if injected != nil {
		return 0, injected
	}
	seq, err := s.Stream.Append(ctx, payload)
	if err != nil {
		return 0, err
	}
	s.mu.Lock()
	s.seqs = append(s.seqs, seq)
	s.mu.Unlock()
	if s.recorder != nil {
		s.recorder.record("wal_append")
	}
	return seq, nil
}

func (s *observingWALStream) appendedSeqs() []uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]uint64, len(s.seqs))
	copy(out, s.seqs)
	return out
}

func (s *observingWALStream) setInjectError(err error) {
	s.mu.Lock()
	s.injectErr = err
	s.mu.Unlock()
}

func TestWALGate_WriteFileGatedUntilPackUploadAndOrderedFIFO(t *testing.T) {
	ctx := t.Context()
	const volumeID = "vol-wal-gate-fifo"

	recorder := &orderingEventRecorder{}
	backend := newOrderedPackGateBackend(recorder)
	defer backend.unblock()

	var observed *observingWALStream
	server := NewTestServer(t, backend,
		WithServerSyncCoalesceWindow(10*time.Minute),
		WithServerStreamFactory(func(vid string) (walclient.Stream, error) {
			stream := newObservingWALStream(&durabilityCountingStream{}, recorder)
			if vid == volumeID {
				observed = stream
			}
			return stream, nil
		}),
	)
	volume := createLocalDurabilityVolume(t, ctx, server, volumeID)

	// Create empty file before chunked write; this has no local pack so it appends immediately.
	inodeID := mustCreateFile(t, ctx, server, volumeID, "data.bin")
	seqsBeforeWrite := observed.appendedSeqs()
	if len(seqsBeforeWrite) == 0 {
		t.Fatal("expected CreateFile WAL records before chunked WriteFile")
	}
	headBeforeWrite := seqsBeforeWrite[len(seqsBeforeWrite)-1]

	// Chunked WriteFile appends to an open local pack whose upload is paused.
	payload := makeIncompressiblePayload(128*1024, 17)
	writeResp := mustWriteFileDirect(t, ctx, server, volumeID, inodeID, 0, payload)
	writePos := writeResp.GetStreamPosition()
	if writePos <= headBeforeWrite {
		t.Fatalf("WriteFile StreamPosition = %d, want > %d", writePos, headBeforeWrite)
	}

	// Follow-up pure metadata ops (Mkdir, CreateFile, SetAttr) must also stay queued behind the pack.
	mkdirResp, err := server.Mkdir(ctx, &pb.MkdirRequest{
		VolumeId:    volumeID,
		ParentInode: 1,
		Name:        "after-write",
		Mode:        0755,
	})
	if err != nil || mkdirResp.GetError() != 0 {
		t.Fatalf("Mkdir failed: err=%v code=%d", err, mkdirResp.GetError())
	}
	secondInode := mustCreateFile(t, ctx, server, volumeID, "after.txt")
	if attrResp, err := server.SetAttr(ctx, &pb.SetAttrRequest{
		VolumeId: volumeID,
		Inode:    secondInode,
		Mode:     proto.Uint32(0600),
	}); err != nil || attrResp.GetError() != 0 {
		t.Fatalf("SetAttr failed: err=%v code=%d", err, attrResp.GetError())
	}
	finalPos := volume.Position()
	if finalPos <= writePos {
		t.Fatalf("final volume Position = %d, want > %d", finalPos, writePos)
	}

	// Reads and lookups must immediately observe all committed writes from in-memory state.
	assertReadFileMatches(t, ctx, server, volumeID, inodeID, payload)
	if lookupResp, err := server.Lookup(ctx, &pb.LookupRequest{
		VolumeId: volumeID, ParentInode: 1, Name: "after-write",
	}); err != nil || lookupResp.GetError() != 0 {
		t.Fatalf("Lookup(after-write) failed: err=%v code=%d", err, lookupResp.GetError())
	}

	// Seal the pack so the uploader actually enters PutObject and pauses there;
	// zero gated metadata records may have reached v.stream yet.
	if err := volume.sealOpenLocalPack(ctx, pb.BlobDurability_BLOB_DURABILITY_LOCAL); err != nil {
		t.Fatalf("sealOpenLocalPack failed: %v", err)
	}
	backend.waitPutEntered(t)

	if gotSeqs := observed.appendedSeqs(); len(gotSeqs) != len(seqsBeforeWrite) {
		t.Fatalf("v.stream received %d records while pack upload was paused, want %d (no gated records)",
			len(gotSeqs), len(seqsBeforeWrite))
	}
	if safePos := volume.SafeSnapshotPosition(); safePos > headBeforeWrite {
		t.Fatalf("SafeSnapshotPosition = %d while records are gated, want <= %d", safePos, headBeforeWrite)
	}

	// Record event count right before unblocking so we can prove pack_uploaded precedes all gated wal_appends.
	eventsBeforeUnblock := len(recorder.snapshot())
	backend.unblock()

	if err := volume.Fsync(ctx, inodeID); err != nil {
		t.Fatalf("Fsync failed after unblocking pack upload: %v", err)
	}

	// Verify strict ordering: pack_uploaded must appear before every newly appended WAL record.
	eventsAfter := recorder.snapshot()[eventsBeforeUnblock:]
	if len(eventsAfter) < 2 || eventsAfter[0] != "pack_uploaded" {
		t.Fatalf("expected pack_uploaded before gated wal_append events, got %v", eventsAfter)
	}

	// Verify exact contiguous sequence numbers matching in-memory lastCommitSeq.
	allSeqs := observed.appendedSeqs()
	if gotLast := allSeqs[len(allSeqs)-1]; gotLast != finalPos {
		t.Fatalf("last appended WAL seq = %d, want %d", gotLast, finalPos)
	}
	for i := 1; i < len(allSeqs); i++ {
		if allSeqs[i] != allSeqs[i-1]+1 {
			t.Fatalf("non-contiguous WAL sequence at index %d: %d -> %d", i, allSeqs[i-1], allSeqs[i])
		}
	}
	if safePos := volume.SafeSnapshotPosition(); safePos != finalPos {
		t.Fatalf("SafeSnapshotPosition after drain = %d, want %d", safePos, finalPos)
	}
}

func TestWALGate_PutBlobsPathsGatedBehindPackUpload(t *testing.T) {
	ctx := t.Context()
	const volumeID = "vol-wal-gate-putblobs"

	recorder := &orderingEventRecorder{}
	backend := newOrderedPackGateBackend(recorder)
	defer backend.unblock()

	var observed *observingWALStream
	server := NewTestServer(t, backend,
		WithServerSyncCoalesceWindow(10*time.Minute),
		WithServerStreamFactory(func(vid string) (walclient.Stream, error) {
			stream := newObservingWALStream(&durabilityCountingStream{}, recorder)
			if vid == volumeID {
				observed = stream
			}
			return stream, nil
		}),
	)
	volume := createLocalDurabilityVolume(t, ctx, server, volumeID)

	// 1. CreateFile with chunked initial content (putBlobsLocalLocked).
	initialPayload := makeIncompressiblePayload(128*1024, 31)
	seqsBefore := len(observed.appendedSeqs())
	createResp, err := testCreateFile(ctx, server, volumeID, "/initial.bin", 0644, initialPayload, 0, 0)
	if err != nil || createResp.GetError() != 0 {
		t.Fatalf("CreateFile(initial) failed: err=%v code=%d", err, createResp.GetError())
	}
	inodeID := createResp.GetAttr().GetInode().GetIno()
	backend.waitPutEntered(t)
	if got := len(observed.appendedSeqs()); got != seqsBefore {
		t.Fatalf("CreateFile(chunked) appended %d WAL records before pack upload, want 0", got-seqsBefore)
	}
	assertReadFileMatches(t, ctx, server, volumeID, inodeID, initialPayload)
	backend.unblock()
	if err := volume.Fsync(ctx, inodeID); err != nil {
		t.Fatalf("Fsync after CreateFile failed: %v", err)
	}

	// 2. TruncateFile mid-chunk (putBlobsLocalLocked).
	backend.pause()
	seqsBefore = len(observed.appendedSeqs())
	if resp, err := server.TruncateFile(ctx, &pb.TruncateFileRequest{
		VolumeId: volumeID,
		Inode:    inodeID,
		Size:     70 * 1024,
	}); err != nil || resp.GetError() != 0 {
		t.Fatalf("TruncateFile failed: err=%v code=%d", err, resp.GetError())
	}
	backend.waitPutEntered(t)
	if got := len(observed.appendedSeqs()); got != seqsBefore {
		t.Fatalf("TruncateFile appended %d WAL records before pack upload, want 0", got-seqsBefore)
	}
	backend.unblock()
	if err := volume.Fsync(ctx, inodeID); err != nil {
		t.Fatalf("Fsync after TruncateFile failed: %v", err)
	}

	// 3. PunchHole partial chunk (putBlobsLocalLocked).
	backend.pause()
	seqsBefore = len(observed.appendedSeqs())
	if resp, err := server.PunchHole(ctx, &pb.PunchHoleRequest{
		VolumeId: volumeID,
		Inode:    inodeID,
		Offset:   1024,
		Length:   4096,
		KeepSize: true,
	}); err != nil || resp.GetError() != 0 {
		t.Fatalf("PunchHole failed: err=%v code=%d", err, resp.GetError())
	}
	backend.waitPutEntered(t)
	if got := len(observed.appendedSeqs()); got != seqsBefore {
		t.Fatalf("PunchHole appended %d WAL records before pack upload, want 0", got-seqsBefore)
	}
	backend.unblock()
	if err := volume.Stop(ctx); err != nil {
		t.Fatalf("Stop after PunchHole failed: %v", err)
	}

	allSeqs := observed.appendedSeqs()
	if gotLast := allSeqs[len(allSeqs)-1]; gotLast != volume.Position() {
		t.Fatalf("last WAL seq = %d, want %d", gotLast, volume.Position())
	}
}

func TestWALGate_CrashBeforeUploadLeavesZeroDanglingMetadataAndDiscardsAheadLocalIndex(t *testing.T) {
	ctx := t.Context()
	const volumeID = "vol-wal-gate-crash-local"

	backend := newOrderedPackGateBackend(nil)
	backend.unblock()
	walDir := t.TempDir()
	metadataDir := t.TempDir()

	// Phase 1: Use local-only WAL (!isRemoteWAL) so we test both zero WAL leakage
	// and local SQLite index rejection when its position exceeds v.stream's local watermark.
	server1 := NewTestServer(t, backend,
		WithServerWAL(walDir, "", walclient.Local),
		WithServerMetadataDir(metadataDir),
		WithServerSyncCoalesceWindow(10*time.Minute),
	)
	volume1 := createLocalDurabilityVolume(t, ctx, server1, volumeID)

	payloadA := makeIncompressiblePayload(128*1024, 51)
	inodeA := createWriteAndFsyncFile(t, ctx, server1, volumeID, "/durable.bin", payloadA)
	walHeadAfterA, _, _ := volume1.stream.Watermarks()

	// Pause uploads, write File B (un-fsynced), and force metadataView to flush to local SQLite
	// so the local SQLite index advances ahead of v.stream's local watermark.
	backend.pause()
	payloadB := makeIncompressiblePayload(128*1024, 52)
	createB, err := testCreateFile(ctx, server1, volumeID, "/unuploaded.bin", 0644, payloadB, 0, 0)
	if err != nil || createB.GetError() != 0 {
		t.Fatalf("CreateFile(unuploaded) failed: err=%v code=%d", err, createB.GetError())
	}
	backend.waitPutEntered(t)
	if err := volume1.metadataView.Flush(ctx); err != nil {
		t.Fatalf("metadataView.Flush failed: %v", err)
	}
	if idxPos := volume1.metadataView.Position(); idxPos <= walHeadAfterA {
		t.Fatalf("expected local SQLite index pos (%d) > WAL head (%d)", idxPos, walHeadAfterA)
	}
	if walHeadNow, _, _ := volume1.stream.Watermarks(); walHeadNow != walHeadAfterA {
		t.Fatalf("v.stream local watermark advanced during paused upload: got %d, want %d", walHeadNow, walHeadAfterA)
	}

	// Simulate crash/close without Fsync or Stop.
	if err := server1.Close(); err != nil {
		t.Fatalf("server1.Close failed: %v", err)
	}

	// Phase 2: Reopen on the SAME metadataDir and walDir (!isRemoteWAL).
	// The ahead local SQLite index must be discarded and rebuilt from v.stream;
	// /unuploaded.bin must not exist in metadata, while /durable.bin remains intact.
	backend.unblock()
	server2 := NewTestServer(t, backend,
		WithServerWAL(walDir, "", walclient.Local),
		WithServerMetadataDir(metadataDir),
	)
	lookupB, err := server2.Lookup(ctx, &pb.LookupRequest{
		VolumeId:    volumeID,
		ParentInode: 1,
		Name:        "unuploaded.bin",
	})
	if err != nil {
		t.Fatalf("Lookup(unuploaded.bin) RPC error: %v", err)
	}
	if lookupB.GetError() != int32(syscall.ENOENT) {
		t.Fatalf("Lookup(unuploaded.bin) error = %d, want ENOENT (%d)", lookupB.GetError(), syscall.ENOENT)
	}
	assertReadFileMatches(t, ctx, server2, volumeID, inodeA, payloadA)
}

func TestWALGate_BackpressureAndTerminalStreamError(t *testing.T) {
	ctx := t.Context()

	t.Run("BackpressureBlocksUntilPackUploads", func(t *testing.T) {
		const volumeID = "vol-wal-gate-backpressure"
		backend := newOrderedPackGateBackend(nil)
		defer backend.unblock()

		server := NewTestServer(t, backend, WithServerSyncCoalesceWindow(10*time.Minute))
		volume := createLocalDurabilityVolume(t, ctx, server, volumeID)
		volume.walGate.Load().SetMaxQueuedBytes(128)

		inodeID := mustCreateFile(t, ctx, server, volumeID, "bp.bin")
		// First chunked write queues > 128 bytes of WAL records behind the paused local pack.
		mustWriteFileDirect(t, ctx, server, volumeID, inodeID, 0, makeIncompressiblePayload(64*1024, 61))

		// Next metadata mutation must block in checkBackpressureLocked (which also triggers eager pack seal).
		mkdirDone := make(chan error, 1)
		go func() {
			resp, err := server.Mkdir(ctx, &pb.MkdirRequest{
				VolumeId:    volumeID,
				ParentInode: 1,
				Name:        "blocked-dir",
				Mode:        0755,
			})
			if err == nil && resp.GetError() != 0 {
				err = syscall.Errno(resp.GetError())
			}
			mkdirDone <- err
		}()

		backend.waitPutEntered(t)
		select {
		case err := <-mkdirDone:
			t.Fatalf("Mkdir completed before pack upload cleared WAL gate backpressure: %v", err)
		case <-time.After(50 * time.Millisecond):
		}

		backend.unblock()
		select {
		case err := <-mkdirDone:
			if err != nil {
				t.Fatalf("Mkdir failed after unblocking pack upload: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for Mkdir to unblock after pack upload")
		}
	})

	t.Run("TerminalStreamErrorWakesWaitersCleanly", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			err  error
		}{
			{name: "NotLeaderError", err: &walclient.NotLeaderError{}},
			{name: "DegradedError", err: &walclient.DegradedError{Cause: errors.New("disk full")}},
			{name: "ErrClosed", err: walclient.ErrClosed},
		} {
			t.Run(tc.name, func(t *testing.T) {
				volumeID := "vol-wal-gate-err-" + strings.ToLower(tc.name)
				backend := newOrderedPackGateBackend(nil)
				defer backend.unblock()

				var observed *observingWALStream
				server := NewTestServer(t, backend,
					WithServerSyncCoalesceWindow(10*time.Minute),
					WithServerStreamFactory(func(vid string) (walclient.Stream, error) {
						stream := newObservingWALStream(&durabilityCountingStream{}, nil)
						if vid == volumeID {
							observed = stream
						}
						return stream, nil
					}),
				)
				volume := createLocalDurabilityVolume(t, ctx, server, volumeID)
				inodeID := mustCreateFile(t, ctx, server, volumeID, "fail.bin")
				mustWriteFileDirect(t, ctx, server, volumeID, inodeID, 0, makeIncompressiblePayload(64*1024, 71))

				observed.setInjectError(tc.err)
				fsyncDone := make(chan error, 1)
				go func() {
					fsyncDone <- volume.Fsync(ctx, inodeID)
				}()

				backend.waitPutEntered(t)
				backend.unblock()

				select {
				case err := <-fsyncDone:
					if !errors.Is(err, tc.err) {
						t.Fatalf("Fsync err = %v, want wrapping %v", err, tc.err)
					}
				case <-time.After(5 * time.Second):
					t.Fatalf("timed out waiting for Fsync to surface %v", tc.err)
				}
			})
		}
	})
}

func TestWALGate_EncryptedActiveDEKRotationDoesNotDeadlock(t *testing.T) {
	ctx := t.Context()
	const volumeID = "vol-wal-gate-dek-rotate"

	clock := &testClock{now: time.Date(2026, 12, 23, 0, 0, 0, 0, time.UTC)}
	backend := newOrderedPackGateBackend(nil)
	defer backend.unblock()

	provider, err := aead.NewFileKeyProvider("kek-v1", map[string][aead.KeySize]byte{
		"kek-v1": makeTestEncryptionKEK(0x42),
	})
	if err != nil {
		t.Fatalf("NewFileKeyProvider: %v", err)
	}
	server := NewTestServer(t, backend,
		WithServerClock(clock),
		WithServerKeyProvider(provider),
		WithServerSyncCoalesceWindow(10*time.Minute),
	)
	volume := createLocalDurabilityVolume(t, ctx, server, volumeID)

	// WriteFile bootstraps K1, writes local pack P1, and gates its metadata behind P1.
	inodeID := mustCreateFile(t, ctx, server, volumeID, "secret.bin")
	payload := makeIncompressiblePayload(128*1024, 81)
	mustWriteFileDirect(t, ctx, server, volumeID, inodeID, 0, payload)

	firstKeyID, _, err := volume.ActiveDEK(ctx)
	if err != nil || firstKeyID == "" {
		t.Fatalf("initial ActiveDEK failed: keyID=%q err=%v", firstKeyID, err)
	}

	// Expire K1 while P1 is still open and unuploaded, then trigger ActiveDEK rotation.
	// ActiveDEK must seal P1, allow uploadPackFile(P1) to encrypt with durable K1,
	// drain P1's metadata and K2 in strict order, and return K2 without deadlocking.
	clock.Advance(defaultDEKMaxAge + time.Hour)
	rotateDone := make(chan struct {
		keyID string
		err   error
	}, 1)
	go func() {
		keyID, _, rotErr := volume.ActiveDEK(ctx)
		rotateDone <- struct {
			keyID string
			err   error
		}{keyID: keyID, err: rotErr}
	}()

	backend.waitPutEntered(t)
	backend.unblock()

	select {
	case res := <-rotateDone:
		if res.err != nil {
			t.Fatalf("ActiveDEK rotation failed: %v", res.err)
		}
		if res.keyID == "" || res.keyID == firstKeyID {
			t.Fatalf("expected rotated keyID != %q, got %q", firstKeyID, res.keyID)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for ActiveDEK rotation (possible deadlock)")
	}

	// Verify data decrypts cleanly and encryption keys are present in SDS.
	assertReadFileMatches(t, ctx, server, volumeID, inodeID, payload)
	if err := volume.Fsync(ctx, inodeID); err != nil {
		t.Fatalf("Fsync failed: %v", err)
	}
}
