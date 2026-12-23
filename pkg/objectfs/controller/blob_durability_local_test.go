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
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/blob"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// toggleablePackPutBackend wraps an ObjectStorageBackend and rejects PutObject
// calls for pack/blob keys while failPackPut is true.
type toggleablePackPutBackend struct {
	ObjectStorageBackend
	failPackPut  atomic.Bool
	packPutFails atomic.Int64
}

func (b *toggleablePackPutBackend) PutObject(ctx context.Context, volumeID, key string, data blob.ByteStream) (blob.ObjectVersion, error) {
	if b.failPackPut.Load() && (strings.HasPrefix(key, "packs/") || strings.HasPrefix(key, "blobs/")) {
		b.packPutFails.Add(1)
		return blob.ObjectVersion{}, errors.New("simulated object store pack upload outage")
	}
	return b.ObjectStorageBackend.PutObject(ctx, volumeID, key, data)
}

func makeIncompressiblePayload(size int, seed uint64) []byte {
	output := make([]byte, size)
	var state [8]byte
	for offset := 0; offset < size; offset += 32 {
		binary.LittleEndian.PutUint64(state[:], seed+uint64(offset))
		sum := sha256.Sum256(state[:])
		copy(output[offset:], sum[:])
	}
	return output
}

func createLocalDurabilityVolume(t *testing.T, ctx context.Context, server *Server, volumeID string) *Volume {
	t.Helper()
	csiController := NewCSIController(server)
	if _, err := csiController.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name: volumeID,
		VolumeCapabilities: []*csi.VolumeCapability{
			{AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER}},
		},
		Parameters: map[string]string{
			"blob-durability":     "local",
			"metadata-durability": "barrier",
		},
	}); err != nil {
		t.Fatalf("CreateVolume(%s, local) failed: %v", volumeID, err)
	}
	volume, err := server.getOrCreateVolume(ctx, volumeID)
	if err != nil {
		t.Fatalf("getOrCreateVolume(%s) failed: %v", volumeID, err)
	}
	return volume
}

func createWriteAndSealLocalFile(t *testing.T, ctx context.Context, server *Server, volume *Volume, volumeID, filePath string, payload []byte) uint64 {
	t.Helper()
	createResponse, err := testCreateFile(ctx, server, volumeID, filePath, 0644, nil, 0, 0)
	if err != nil || createResponse.GetError() != 0 {
		t.Fatalf("CreateFile(%s) failed: err=%v code=%d", filePath, err, createResponse.GetError())
	}
	inodeID := createResponse.GetAttr().GetInode().GetIno()
	writeResponse, err := server.WriteFile(ctx, &pb.WriteFileRequest{
		VolumeId: volumeID,
		Inode:    inodeID,
		Offset:   0,
		Data:     payload,
	})
	if err != nil || writeResponse.GetError() != 0 {
		t.Fatalf("WriteFile(%s) failed: err=%v code=%d", filePath, err, writeResponse.GetError())
	}
	if err := volume.sealOpenLocalPack(ctx, pb.BlobDurability_BLOB_DURABILITY_LOCAL); err != nil {
		t.Fatalf("sealOpenLocalPack(%s) failed: %v", filePath, err)
	}
	return inodeID
}

func createWriteAndFsyncFile(t *testing.T, ctx context.Context, server *Server, volumeID, filePath string, payload []byte) uint64 {
	t.Helper()
	createResponse, err := testCreateFile(ctx, server, volumeID, filePath, 0644, nil, 0, 0)
	if err != nil || createResponse.GetError() != 0 {
		t.Fatalf("CreateFile(%s) failed: err=%v code=%d", filePath, err, createResponse.GetError())
	}
	inodeID := createResponse.GetAttr().GetInode().GetIno()
	writeResponse, err := server.WriteFile(ctx, &pb.WriteFileRequest{
		VolumeId: volumeID,
		Inode:    inodeID,
		Offset:   0,
		Data:     payload,
	})
	if err != nil || writeResponse.GetError() != 0 {
		t.Fatalf("WriteFile(%s) failed: err=%v code=%d", filePath, err, writeResponse.GetError())
	}
	fsyncResponse, err := server.Fsync(ctx, &pb.FsyncRequest{
		VolumeId: volumeID,
		Inode:    inodeID,
		Blocking: true,
	})
	if err != nil || fsyncResponse.GetError() != 0 {
		t.Fatalf("Fsync(%s) failed: err=%v code=%d", filePath, err, fsyncResponse.GetError())
	}
	return inodeID
}

func assertReadFileMatches(t *testing.T, ctx context.Context, server *Server, volumeID string, inodeID uint64, expected []byte) {
	t.Helper()
	readResponse, err := server.ReadFile(ctx, &pb.ReadFileRequest{
		VolumeId: volumeID,
		Inode:    inodeID,
		Offset:   0,
		Size:     int64(len(expected)),
	})
	if err != nil || readResponse.GetError() != 0 {
		t.Fatalf("ReadFile(inode=%d) failed: err=%v code=%d", inodeID, err, readResponse.GetError())
	}
	if !bytes.Equal(readResponse.GetData(), expected) {
		t.Fatalf("ReadFile(inode=%d) data mismatch (got %d bytes, want %d)", inodeID, len(readResponse.GetData()), len(expected))
	}
}

func countVolumePacksInBackend(t *testing.T, ctx context.Context, backend ObjectStorageBackend, volumeID string) int {
	t.Helper()
	count := 0
	for _, err := range backend.ListObjects(ctx, "", "packs/"+volumeID+"/") {
		if err != nil {
			t.Fatalf("ListObjects failed: %v", err)
		}
		count++
	}
	return count
}

func waitForLocalUploadsComplete(t *testing.T, volume *Volume) {
	t.Helper()
	volume.stagingMu.Lock()
	defer volume.stagingMu.Unlock()
	deadlineTimer := time.AfterFunc(15*time.Second, func() {
		volume.stagingMu.Lock()
		volume.syncCond.Broadcast()
		volume.stagingMu.Unlock()
	})
	defer deadlineTimer.Stop()

	deadline := time.Now().Add(15 * time.Second)
	for {
		pendingCount := 0
		for _, info := range volume.packs {
			if info != nil && info.localDurable && info.state != packUploaded {
				pendingCount++
			}
		}
		if volume.unuploadedPackBytes == 0 && pendingCount == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for local uploads to complete (unuploadedPackBytes=%d, pendingPacks=%d)",
				volume.unuploadedPackBytes, pendingCount)
		}
		volume.syncCond.Wait()
	}
}

func TestBlobDurabilityLocal_SyncDuringOutageAndBackgroundRecovery(t *testing.T) {
	ctx := t.Context()
	const volumeID = "vol-local-outage-recovery"
	const perVolumeStagingLimit = 256 * 1024

	backend := &toggleablePackPutBackend{ObjectStorageBackend: NewMemoryBackend()}
	backend.failPackPut.Store(true)

	server := NewTestServer(t, backend,
		WithServerMaxStagingBytes(perVolumeStagingLimit),
		WithServerLocalPackCacheTargetBytes(1),
	)
	volume := createLocalDurabilityVolume(t, ctx, server, volumeID)

	payload := makeIncompressiblePayload(192*1024, 1)
	inodeID := createWriteAndSealLocalFile(t, ctx, server, volume, volumeID, "/local.bin", payload)

	if packCount := countVolumePacksInBackend(t, ctx, backend, volumeID); packCount != 0 {
		t.Fatalf("backend pack count during outage = %d, want 0", packCount)
	}

	// ReadFile, GetManifest, and GetBlob must serve exact bytes from the local pack.
	assertReadFileMatches(t, ctx, server, volumeID, inodeID, payload)

	manifestResponse, err := server.GetManifest(ctx, &pb.GetManifestRequest{VolumeId: volumeID, Inode: inodeID})
	if err != nil || manifestResponse.GetError() != 0 {
		t.Fatalf("GetManifest during outage failed: err=%v code=%d", err, manifestResponse.GetError())
	}
	if len(manifestResponse.GetChunkSha256()) != 3 {
		t.Fatalf("GetManifest chunks = %d, want 3", len(manifestResponse.GetChunkSha256()))
	}
	var firstPackTime int64
	if len(manifestResponse.GetChunkPackTimeUnixNano()) > 0 {
		firstPackTime = manifestResponse.GetChunkPackTimeUnixNano()[0]
	}
	blobStream := &testGetBlobServer{ctx: ctx}
	if err := server.GetBlob(&pb.GetBlobRequest{
		VolumeId:         volumeID,
		Sha256:           manifestResponse.GetChunkSha256()[0],
		PackTimeUnixNano: firstPackTime,
	}, blobStream); err != nil {
		t.Fatalf("GetBlob during outage failed: %v", err)
	}
	if gotChunk := bytes.Join(blobStream.chunks, nil); !bytes.Equal(gotChunk, payload[:64*1024]) {
		t.Fatalf("GetBlob chunk 0 mismatch (got %d bytes, want %d)", len(gotChunk), 64*1024)
	}

	// Unuploaded pack must remain pinned against the pack cache evictor and count
	// toward staging limits until upload succeeds.
	unuploadedBytes := volume.UnuploadedPackBytes()
	if unuploadedBytes <= 0 {
		t.Fatalf("UnuploadedPackBytes = %d, want > 0", unuploadedBytes)
	}
	stats := server.Stats()
	if stats.LocalStagingBytes != unuploadedBytes {
		t.Fatalf("LocalStagingBytes = %d, want %d", stats.LocalStagingBytes, unuploadedBytes)
	}
	if stats.LocalPackCacheBytes != 0 {
		t.Fatalf("LocalPackCacheBytes = %d, want 0 while pack is unuploaded", stats.LocalPackCacheBytes)
	}

	server.runPackCacheEvictionPass(ctx)
	assertReadFileMatches(t, ctx, server, volumeID, inodeID, payload)

	// Exceeding max-staging-bytes while the unuploaded pack is pinned must return ENOSPC.
	secondCreate, err := testCreateFile(ctx, server, volumeID, "/overflow.bin", 0644, nil, 0, 0)
	if err != nil || secondCreate.GetError() != 0 {
		t.Fatalf("CreateFile overflow failed: err=%v code=%d", err, secondCreate.GetError())
	}
	overflowInode := secondCreate.GetAttr().GetInode().GetIno()
	overflowWrite, err := server.WriteFile(ctx, &pb.WriteFileRequest{
		VolumeId: volumeID,
		Inode:    overflowInode,
		Offset:   0,
		Data:     makeIncompressiblePayload(128*1024, 2),
	})
	if err != nil {
		t.Fatalf("WriteFile overflow RPC error: %v", err)
	}
	if overflowWrite.GetError() != int32(syscall.ENOSPC) {
		t.Fatalf("WriteFile overflow error = %d, want ENOSPC (%d)", overflowWrite.GetError(), syscall.ENOSPC)
	}

	// Recover the object store: background uploader must upload the pack and
	// release the staging budget. Even after local cache eviction, ReadFile must
	// serve the exact bytes from object storage.
	backend.failPackPut.Store(false)
	waitForLocalUploadsComplete(t, volume)

	if packCount := countVolumePacksInBackend(t, ctx, backend, volumeID); packCount != 1 {
		t.Fatalf("backend pack count after recovery = %d, want 1", packCount)
	}
	if remaining := volume.UnuploadedPackBytes(); remaining != 0 {
		t.Fatalf("UnuploadedPackBytes after upload = %d, want 0", remaining)
	}
	if stats := server.Stats(); stats.LocalStagingBytes != 0 {
		t.Fatalf("LocalStagingBytes after upload = %d, want 0", stats.LocalStagingBytes)
	}

	server.runPackCacheEvictionPass(ctx)
	assertReadFileMatches(t, ctx, server, volumeID, inodeID, payload)

	// Previously rejected write now succeeds once staging budget is released.
	retryWrite, err := server.WriteFile(ctx, &pb.WriteFileRequest{
		VolumeId: volumeID,
		Inode:    overflowInode,
		Offset:   0,
		Data:     makeIncompressiblePayload(128*1024, 2),
	})
	if err != nil || retryWrite.GetError() != 0 {
		t.Fatalf("WriteFile after recovery failed: err=%v code=%d", err, retryWrite.GetError())
	}
}

func TestBlobDurabilityLocal_RecoverAndUploadAfterRestart(t *testing.T) {
	ctx := t.Context()
	const volumeID = "vol-local-restart-recovery"

	backend := &toggleablePackPutBackend{ObjectStorageBackend: NewMemoryBackend()}
	backend.failPackPut.Store(true)
	metadataDirectory := t.TempDir()

	// Phase 1: write and seal local pack while object store is failing, then close before upload completes.
	server1 := NewTestServer(t, backend, WithServerMetadataDir(metadataDirectory))
	volume1 := createLocalDurabilityVolume(t, ctx, server1, volumeID)
	payload := makeIncompressiblePayload(128*1024, 10)
	inodeID := createWriteAndSealLocalFile(t, ctx, server1, volume1, volumeID, "/survive.bin", payload)

	if packCount := countVolumePacksInBackend(t, ctx, backend, volumeID); packCount != 0 {
		t.Fatalf("backend pack count before close = %d, want 0", packCount)
	}
	if err := server1.Close(); err != nil {
		t.Fatalf("server1.Close failed: %v", err)
	}

	// Phase 2: reopen on the same metadataDirectory while object store is still failing.
	// Un-uploaded WriteFile metadata was gated behind pack upload and never entered v.stream,
	// while legacy sealed local pack recovery still recovers and uploads the pack file on disk.
	server2 := NewTestServer(t, backend, WithServerMetadataDir(metadataDirectory))
	volume2, err := server2.getOrCreateVolume(ctx, volumeID)
	if err != nil {
		t.Fatalf("getOrCreateVolume(server2) failed: %v", err)
	}

	assertReadFileMatches(t, ctx, server2, volumeID, inodeID, nil)
	if volume2.UnuploadedPackBytes() <= 0 || server2.Stats().LocalStagingBytes <= 0 {
		t.Fatalf("expected recovered unuploaded pack to count toward staging budget, got vol=%d server=%d",
			volume2.UnuploadedPackBytes(), server2.Stats().LocalStagingBytes)
	}

	// Recover object store: recovered pack finishes uploading in the background.
	backend.failPackPut.Store(false)
	waitForLocalUploadsComplete(t, volume2)

	if packCount := countVolumePacksInBackend(t, ctx, backend, volumeID); packCount != 1 {
		t.Fatalf("backend pack count after restart upload = %d, want 1", packCount)
	}
	if volume2.UnuploadedPackBytes() != 0 || server2.Stats().LocalStagingBytes != 0 {
		t.Fatalf("expected staging budget released after upload, got vol=%d server=%d",
			volume2.UnuploadedPackBytes(), server2.Stats().LocalStagingBytes)
	}
}

func TestBlobDurabilityLocal_LostLocalPackBeforeUploadReturnsError(t *testing.T) {
	ctx := t.Context()
	const volumeID = "vol-local-lost-pack"

	backend := &toggleablePackPutBackend{ObjectStorageBackend: NewMemoryBackend()}
	metadataDirectory := t.TempDir()

	server1 := NewTestServer(t, backend, WithServerMetadataDir(metadataDirectory))
	volume1 := createLocalDurabilityVolume(t, ctx, server1, volumeID)

	// File A: written and uploaded to object storage before outage.
	payloadA := makeIncompressiblePayload(128*1024, 100)
	inodeA := createWriteAndFsyncFile(t, ctx, server1, volumeID, "/uploaded.bin", payloadA)
	waitForLocalUploadsComplete(t, volume1)

	// Block pack uploads, then write File B (local only, never uploaded) and close without Fsync.
	backend.failPackPut.Store(true)
	payloadB := makeIncompressiblePayload(128*1024, 200)
	inodeB := createWriteAndSealLocalFile(t, ctx, server1, volume1, volumeID, "/unuploaded.bin", payloadB)
	if err := server1.Close(); err != nil {
		t.Fatalf("server1.Close failed: %v", err)
	}

	// Reopen on an empty localStorageDir (staging directory wiped before File B's pack uploaded).
	backend.failPackPut.Store(false)
	server2 := NewTestServer(t, backend, WithServerMetadataDir(t.TempDir()))

	// Because WriteFile metadata was gated behind pack upload, File B has zero FileChunk
	// references to the un-uploaded pack (reads cleanly as empty, never EIO/dangling metadata).
	assertReadFileMatches(t, ctx, server2, volumeID, inodeB, nil)

	chunkBDigest := sha256.Sum256(payloadB[:64*1024])
	missingStream := &testGetBlobServer{ctx: ctx}
	if err := server2.GetBlob(&pb.GetBlobRequest{
		VolumeId: volumeID,
		Sha256:   chunkBDigest[:],
	}, missingStream); status.Code(err) != codes.NotFound {
		t.Fatalf("GetBlob(unuploaded) code = %v, want NotFound (err=%v)", status.Code(err), err)
	}

	// File A (already uploaded) remains readable.
	assertReadFileMatches(t, ctx, server2, volumeID, inodeA, payloadA)
}

// blockingPackPutBackend wraps an ObjectStorageBackend and holds pack/blob
// PutObject calls open until unblockPackPuts is called or ctx ends.
type blockingPackPutBackend struct {
	ObjectStorageBackend
	mu             sync.Mutex
	block          chan struct{}
	packPutEntered chan struct{}
}

func newBlockingPackPutBackend() *blockingPackPutBackend {
	return &blockingPackPutBackend{
		ObjectStorageBackend: NewMemoryBackend(),
		block:                make(chan struct{}),
		packPutEntered:       make(chan struct{}, 16),
	}
}

func (b *blockingPackPutBackend) blockPackPuts() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.block == nil {
		b.block = make(chan struct{})
	}
}

func (b *blockingPackPutBackend) unblockPackPuts() {
	b.mu.Lock()
	block := b.block
	b.block = nil
	b.mu.Unlock()
	if block != nil {
		close(block)
	}
}

func (b *blockingPackPutBackend) waitForPackPutEntered(t *testing.T) {
	t.Helper()
	select {
	case <-b.packPutEntered:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for background pack upload to enter PutObject")
	}
}

func (b *blockingPackPutBackend) PutObject(ctx context.Context, volumeID, key string, data blob.ByteStream) (blob.ObjectVersion, error) {
	if strings.HasPrefix(key, "packs/") || strings.HasPrefix(key, "blobs/") {
		b.mu.Lock()
		block := b.block
		b.mu.Unlock()
		if block != nil {
			select {
			case b.packPutEntered <- struct{}{}:
			default:
			}
			select {
			case <-block:
			case <-ctx.Done():
				return blob.ObjectVersion{}, ctx.Err()
			}
		}
	}
	return b.ObjectStorageBackend.PutObject(ctx, volumeID, key, data)
}

func TestBlobDurabilityLocal_ExplicitFsyncWaitsForObjectStoreUpload(t *testing.T) {
	ctx := t.Context()
	const volumeID = "vol-local-explicit-fsync"

	backend := newBlockingPackPutBackend()
	defer backend.unblockPackPuts()
	server := NewTestServer(t, backend)
	volume := createLocalDurabilityVolume(t, ctx, server, volumeID)

	payload := makeIncompressiblePayload(128*1024, 300)
	createResponse, err := testCreateFile(ctx, server, volumeID, "/client.bin", 0644, nil, 0, 0)
	if err != nil || createResponse.GetError() != 0 {
		t.Fatalf("CreateFile failed: err=%v code=%d", err, createResponse.GetError())
	}
	inodeID := createResponse.GetAttr().GetInode().GetIno()

	writeResponse, err := server.WriteFile(ctx, &pb.WriteFileRequest{
		VolumeId: volumeID,
		Inode:    inodeID,
		Offset:   0,
		Data:     payload,
	})
	if err != nil || writeResponse.GetError() != 0 {
		t.Fatalf("WriteFile failed: err=%v code=%d", err, writeResponse.GetError())
	}

	// Non-blocking CLOSE sync must return immediately while PutObject is blocked.
	closeResponse, err := server.Fsync(ctx, &pb.FsyncRequest{
		VolumeId: volumeID,
		Inode:    inodeID,
		Blocking: false,
		Trigger:  pb.FsyncRequest_SYNC_TRIGGER_CLOSE,
	})
	if err != nil || closeResponse.GetError() != 0 {
		t.Fatalf("non-blocking CLOSE Fsync failed: err=%v code=%d", err, closeResponse.GetError())
	}
	backend.waitForPackPutEntered(t)
	if packCount := countVolumePacksInBackend(t, ctx, backend, volumeID); packCount != 0 {
		t.Fatalf("backend pack count while blocked = %d, want 0", packCount)
	}

	// Blocking SYNC_TRIGGER_CLIENT_REQUEST Fsync must block until PutObject completes
	// and fail promptly if ctx is cancelled.
	cancelCtx, cancel := context.WithCancel(ctx)
	cancelledDone := make(chan error, 1)
	go func() {
		_, fsyncErr := server.Fsync(cancelCtx, &pb.FsyncRequest{
			VolumeId: volumeID,
			Inode:    inodeID,
			Blocking: true,
			Trigger:  pb.FsyncRequest_SYNC_TRIGGER_CLIENT_REQUEST,
		})
		cancelledDone <- fsyncErr
	}()

	select {
	case fsyncErr := <-cancelledDone:
		t.Fatalf("blocking client Fsync returned before PutObject unblocked: %v", fsyncErr)
	case <-time.After(100 * time.Millisecond):
	}

	cancel()
	select {
	case fsyncErr := <-cancelledDone:
		if status.Code(fsyncErr) != codes.Canceled {
			t.Fatalf("cancelled blocking client Fsync code = %v, want Canceled (err=%v)", status.Code(fsyncErr), fsyncErr)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for cancelled blocking client Fsync to return")
	}

	// A blocking client Fsync without cancellation completes once PutObject unblocks.
	clientDone := make(chan error, 1)
	go func() {
		response, fsyncErr := server.Fsync(ctx, &pb.FsyncRequest{
			VolumeId: volumeID,
			Inode:    inodeID,
			Blocking: true,
			Trigger:  pb.FsyncRequest_SYNC_TRIGGER_CLIENT_REQUEST,
		})
		if fsyncErr == nil && response.GetError() != 0 {
			fsyncErr = syscall.Errno(response.GetError())
		}
		clientDone <- fsyncErr
	}()

	select {
	case fsyncErr := <-clientDone:
		t.Fatalf("blocking client Fsync returned while PutObject still blocked: %v", fsyncErr)
	case <-time.After(100 * time.Millisecond):
	}

	backend.unblockPackPuts()
	select {
	case fsyncErr := <-clientDone:
		if fsyncErr != nil {
			t.Fatalf("blocking client Fsync failed after unblock: %v", fsyncErr)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for blocking client Fsync after unblock")
	}
	if packCount := countVolumePacksInBackend(t, ctx, backend, volumeID); packCount != 1 {
		t.Fatalf("backend pack count after client Fsync = %d, want 1", packCount)
	}

	// Packs written via TruncateFile (putBlobs) must also be waited on by Volume.Fsync.
	backend.blockPackPuts()
	truncateResponse, err := server.TruncateFile(ctx, &pb.TruncateFileRequest{
		VolumeId: volumeID,
		Inode:    inodeID,
		Size:     96 * 1024,
	})
	if err != nil || truncateResponse.GetError() != 0 {
		t.Fatalf("TruncateFile failed: err=%v code=%d", err, truncateResponse.GetError())
	}
	backend.waitForPackPutEntered(t)

	truncateFsyncDone := make(chan error, 1)
	go func() {
		truncateFsyncDone <- volume.Fsync(ctx, inodeID)
	}()

	select {
	case fsyncErr := <-truncateFsyncDone:
		t.Fatalf("Volume.Fsync returned before TruncateFile pack uploaded: %v", fsyncErr)
	case <-time.After(100 * time.Millisecond):
	}

	backend.unblockPackPuts()
	select {
	case fsyncErr := <-truncateFsyncDone:
		if fsyncErr != nil {
			t.Fatalf("Volume.Fsync after TruncateFile failed: %v", fsyncErr)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for Volume.Fsync after TruncateFile")
	}
	if packCount := countVolumePacksInBackend(t, ctx, backend, volumeID); packCount != 2 {
		t.Fatalf("backend pack count after TruncateFile Fsync = %d, want 2", packCount)
	}

	// PunchHole must stay local-only while PutObject is blocked (including its
	// internal pre-punch sync and modified boundary chunk pack), and Volume.Fsync
	// waits for those packs once unblocked.
	backend.blockPackPuts()
	punchWriteResponse, err := server.WriteFile(ctx, &pb.WriteFileRequest{
		VolumeId: volumeID,
		Inode:    inodeID,
		Offset:   0,
		Data:     makeIncompressiblePayload(8*1024, 325),
	})
	if err != nil || punchWriteResponse.GetError() != 0 {
		t.Fatalf("WriteFile before PunchHole failed: err=%v code=%d", err, punchWriteResponse.GetError())
	}
	if _, err := volume.PunchHole(ctx, inodeID, 1024, 4096, true); err != nil {
		t.Fatalf("PunchHole blocked or failed while PutObject was blocked: %v", err)
	}
	backend.waitForPackPutEntered(t)
	if packCount := countVolumePacksInBackend(t, ctx, backend, volumeID); packCount != 2 {
		t.Fatalf("backend pack count while PunchHole packs blocked = %d, want 2", packCount)
	}

	punchFsyncDone := make(chan error, 1)
	go func() {
		punchFsyncDone <- volume.Fsync(ctx, inodeID)
	}()

	select {
	case fsyncErr := <-punchFsyncDone:
		t.Fatalf("Volume.Fsync returned before PunchHole packs uploaded: %v", fsyncErr)
	case <-time.After(100 * time.Millisecond):
	}

	backend.unblockPackPuts()
	select {
	case fsyncErr := <-punchFsyncDone:
		if fsyncErr != nil {
			t.Fatalf("Volume.Fsync after PunchHole failed: %v", fsyncErr)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for Volume.Fsync after PunchHole")
	}
	if packCount := countVolumePacksInBackend(t, ctx, backend, volumeID); packCount != 4 {
		t.Fatalf("backend pack count after PunchHole Fsync = %d, want 4", packCount)
	}

	// Blocking SYNC_TRIGGER_CLIENT_REQUEST Fsync directly after WriteFile (real-sync
	// path) also waits for the newly sealed pack to upload before returning.
	backend.blockPackPuts()
	directCreateResponse, err := testCreateFile(ctx, server, volumeID, "/direct.bin", 0644, nil, 0, 0)
	if err != nil || directCreateResponse.GetError() != 0 {
		t.Fatalf("CreateFile(/direct.bin) failed: err=%v code=%d", err, directCreateResponse.GetError())
	}
	directInodeID := directCreateResponse.GetAttr().GetInode().GetIno()
	directWriteResponse, err := server.WriteFile(ctx, &pb.WriteFileRequest{
		VolumeId: volumeID,
		Inode:    directInodeID,
		Offset:   0,
		Data:     makeIncompressiblePayload(128*1024, 350),
	})
	if err != nil || directWriteResponse.GetError() != 0 {
		t.Fatalf("WriteFile(/direct.bin) failed: err=%v code=%d", err, directWriteResponse.GetError())
	}

	directDone := make(chan error, 1)
	go func() {
		response, fsyncErr := server.Fsync(ctx, &pb.FsyncRequest{
			VolumeId: volumeID,
			Inode:    directInodeID,
			Blocking: true,
			Trigger:  pb.FsyncRequest_SYNC_TRIGGER_CLIENT_REQUEST,
		})
		if fsyncErr == nil && response.GetError() != 0 {
			fsyncErr = syscall.Errno(response.GetError())
		}
		directDone <- fsyncErr
	}()

	backend.waitForPackPutEntered(t)
	select {
	case fsyncErr := <-directDone:
		t.Fatalf("direct blocking client Fsync returned while PutObject still blocked: %v", fsyncErr)
	case <-time.After(100 * time.Millisecond):
	}

	backend.unblockPackPuts()
	select {
	case fsyncErr := <-directDone:
		if fsyncErr != nil {
			t.Fatalf("direct blocking client Fsync failed after unblock: %v", fsyncErr)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for direct blocking client Fsync after unblock")
	}
	if packCount := countVolumePacksInBackend(t, ctx, backend, volumeID); packCount != 5 {
		t.Fatalf("backend pack count after direct client Fsync = %d, want 5", packCount)
	}
}

func TestBlobDurabilityLocal_CreateSnapshotWaitsForUploadsAndRestoresCleanly(t *testing.T) {
	ctx := t.Context()
	const volumeID = "vol-local-snapshot"

	backend := newBlockingPackPutBackend()
	defer backend.unblockPackPuts()
	server1 := NewTestServer(t, backend, WithServerMetadataDir(t.TempDir()))
	volume1 := createLocalDurabilityVolume(t, ctx, server1, volumeID)

	payload := makeIncompressiblePayload(128*1024, 400)
	createResponse, err := testCreateFile(ctx, server1, volumeID, "/snap.bin", 0644, nil, 0, 0)
	if err != nil || createResponse.GetError() != 0 {
		t.Fatalf("CreateFile failed: err=%v code=%d", err, createResponse.GetError())
	}
	inodeID := createResponse.GetAttr().GetInode().GetIno()

	writeResponse, err := server1.WriteFile(ctx, &pb.WriteFileRequest{
		VolumeId: volumeID,
		Inode:    inodeID,
		Offset:   0,
		Data:     payload,
	})
	if err != nil || writeResponse.GetError() != 0 {
		t.Fatalf("WriteFile failed: err=%v code=%d", err, writeResponse.GetError())
	}

	closeResponse, err := server1.Fsync(ctx, &pb.FsyncRequest{
		VolumeId: volumeID,
		Inode:    inodeID,
		Blocking: false,
		Trigger:  pb.FsyncRequest_SYNC_TRIGGER_CLOSE,
	})
	if err != nil || closeResponse.GetError() != 0 {
		t.Fatalf("CLOSE Fsync failed: err=%v code=%d", err, closeResponse.GetError())
	}
	backend.waitForPackPutEntered(t)

	snapshotDone := make(chan error, 1)
	go func() {
		_, snapshotErr := server1.CreateSnapshot(ctx, &pb.CreateSnapshotRequest{
			VolumeId: volumeID,
			Name:     "snap-local",
		})
		snapshotDone <- snapshotErr
	}()

	select {
	case snapshotErr := <-snapshotDone:
		t.Fatalf("CreateSnapshot completed while pack upload was still blocked: %v", snapshotErr)
	case <-time.After(100 * time.Millisecond):
	}
	snapshotPrefix := "streams/" + volume1.StreamID().String() + "/snapshots/"
	for entry, listErr := range backend.ListObjects(ctx, "", snapshotPrefix) {
		if listErr != nil {
			t.Fatalf("ListObjects(%q) failed: %v", snapshotPrefix, listErr)
		}
		t.Fatalf("snapshot object %q published before pack upload completed", entry.Key)
	}

	backend.unblockPackPuts()
	select {
	case snapshotErr := <-snapshotDone:
		if snapshotErr != nil {
			t.Fatalf("CreateSnapshot failed after unblock: %v", snapshotErr)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for CreateSnapshot after unblock")
	}

	if packCount := countVolumePacksInBackend(t, ctx, backend, volumeID); packCount != 1 {
		t.Fatalf("backend pack count after CreateSnapshot = %d, want 1", packCount)
	}
	if err := server1.Close(); err != nil {
		t.Fatalf("server1.Close failed: %v", err)
	}

	// Open the volume on a fresh controller with an empty local directory so reads
	// must load metadata from the published snapshot and blobs from object storage.
	server2 := NewTestServer(t, backend, WithServerMetadataDir(t.TempDir()))
	assertReadFileMatches(t, ctx, server2, volumeID, inodeID, payload)
}

func TestBlobDurabilityLocal_FlushToBackendWaitsForUploads(t *testing.T) {
	ctx := t.Context()
	const volumeID = "vol-local-flush-backend"

	backend := newBlockingPackPutBackend()
	defer backend.unblockPackPuts()
	server1 := NewTestServer(t, backend, WithServerMetadataDir(t.TempDir()))
	volume1 := createLocalDurabilityVolume(t, ctx, server1, volumeID)

	payload := makeIncompressiblePayload(128*1024, 450)
	createResponse, err := testCreateFile(ctx, server1, volumeID, "/flush.bin", 0644, nil, 0, 0)
	if err != nil || createResponse.GetError() != 0 {
		t.Fatalf("CreateFile failed: err=%v code=%d", err, createResponse.GetError())
	}
	inodeID := createResponse.GetAttr().GetInode().GetIno()

	writeResponse, err := server1.WriteFile(ctx, &pb.WriteFileRequest{
		VolumeId: volumeID,
		Inode:    inodeID,
		Offset:   0,
		Data:     payload,
	})
	if err != nil || writeResponse.GetError() != 0 {
		t.Fatalf("WriteFile failed: err=%v code=%d", err, writeResponse.GetError())
	}

	flushDone := make(chan error, 1)
	go func() {
		flushDone <- volume1.FlushToBackend(ctx)
	}()

	backend.waitForPackPutEntered(t)
	select {
	case flushErr := <-flushDone:
		t.Fatalf("FlushToBackend completed while pack upload was still blocked: %v", flushErr)
	case <-time.After(100 * time.Millisecond):
	}
	snapshotPrefix := "streams/" + volume1.StreamID().String() + "/snapshots/"
	for entry, listErr := range backend.ListObjects(ctx, "", snapshotPrefix) {
		if listErr != nil {
			t.Fatalf("ListObjects(%q) failed: %v", snapshotPrefix, listErr)
		}
		t.Fatalf("FlushToBackend published snapshot object %q before pack upload completed", entry.Key)
	}

	backend.unblockPackPuts()
	select {
	case flushErr := <-flushDone:
		if flushErr != nil {
			t.Fatalf("FlushToBackend failed after unblock: %v", flushErr)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for FlushToBackend after unblock")
	}
	if packCount := countVolumePacksInBackend(t, ctx, backend, volumeID); packCount != 1 {
		t.Fatalf("backend pack count after FlushToBackend = %d, want 1", packCount)
	}
	if err := server1.Close(); err != nil {
		t.Fatalf("server1.Close failed: %v", err)
	}

	server2 := NewTestServer(t, backend, WithServerMetadataDir(t.TempDir()))
	assertReadFileMatches(t, ctx, server2, volumeID, inodeID, payload)
}

func TestBlobDurabilityNone_FlushAllSkipsSnapshotAndUpload(t *testing.T) {
	ctx := t.Context()
	const volumeID = "vol-none-no-flush-snapshot"

	backend := NewMemoryBackend()
	server := NewTestServer(t, backend)
	csiController := NewCSIController(server)
	if _, err := csiController.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name: volumeID,
		VolumeCapabilities: []*csi.VolumeCapability{
			{AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER}},
		},
		Parameters: map[string]string{"blob-durability": "none"},
	}); err != nil {
		t.Fatalf("CreateVolume(none) failed: %v", err)
	}
	volume, err := server.getOrCreateVolume(ctx, volumeID)
	if err != nil {
		t.Fatalf("getOrCreateVolume failed: %v", err)
	}

	payload := makeIncompressiblePayload(128*1024, 500)
	createWriteAndFsyncFile(t, ctx, server, volumeID, "/ephemeral.bin", payload)

	// FlushAll / FlushToBackend must succeed on NONE volumes without uploading
	// local packs or publishing periodic snapshots.
	if err := server.FlushAll(ctx); err != nil {
		t.Fatalf("FlushAll on NONE volume failed: %v", err)
	}

	if packCount := countVolumePacksInBackend(t, ctx, backend, volumeID); packCount != 0 {
		t.Fatalf("backend pack count after FlushAll on NONE volume = %d, want 0", packCount)
	}

	pointers, err := volume.ListSnapshots(ctx)
	if err != nil {
		t.Fatalf("ListSnapshots failed: %v", err)
	}
	if len(pointers) != 0 {
		t.Fatalf("ListSnapshots count on NONE volume = %d, want 0", len(pointers))
	}
	snapshotPrefix := "streams/" + volume.StreamID().String() + "/snapshots/"
	for entry, listErr := range backend.ListObjects(ctx, "", snapshotPrefix) {
		if listErr != nil {
			t.Fatalf("ListObjects(%q) failed: %v", snapshotPrefix, listErr)
		}
		t.Fatalf("unexpected snapshot object %q published for NONE volume", entry.Key)
	}
}

func TestBlobDurabilityLocal_StopDrainsPendingUploads(t *testing.T) {
	ctx := t.Context()
	const volumeID = "vol-local-stop-drain"

	backend := newBlockingPackPutBackend()
	defer backend.unblockPackPuts()
	server := NewTestServer(t, backend)
	volume := createLocalDurabilityVolume(t, ctx, server, volumeID)

	payload := makeIncompressiblePayload(128*1024, 600)
	createResponse, err := testCreateFile(ctx, server, volumeID, "/drain.bin", 0644, nil, 0, 0)
	if err != nil || createResponse.GetError() != 0 {
		t.Fatalf("CreateFile failed: err=%v code=%d", err, createResponse.GetError())
	}
	inodeID := createResponse.GetAttr().GetInode().GetIno()

	writeResponse, err := server.WriteFile(ctx, &pb.WriteFileRequest{
		VolumeId: volumeID,
		Inode:    inodeID,
		Offset:   0,
		Data:     payload,
	})
	if err != nil || writeResponse.GetError() != 0 {
		t.Fatalf("WriteFile failed: err=%v code=%d", err, writeResponse.GetError())
	}

	closeResponse, err := server.Fsync(ctx, &pb.FsyncRequest{
		VolumeId: volumeID,
		Inode:    inodeID,
		Blocking: false,
		Trigger:  pb.FsyncRequest_SYNC_TRIGGER_CLOSE,
	})
	if err != nil || closeResponse.GetError() != 0 {
		t.Fatalf("CLOSE Fsync failed: err=%v code=%d", err, closeResponse.GetError())
	}
	backend.waitForPackPutEntered(t)

	// Stop respects ctx cancellation while uploads are blocked.
	cancelCtx, cancel := context.WithCancel(ctx)
	cancelStopDone := make(chan error, 1)
	go func() {
		cancelStopDone <- volume.Stop(cancelCtx)
	}()

	select {
	case stopErr := <-cancelStopDone:
		t.Fatalf("Stop returned while pack upload was still blocked: %v", stopErr)
	case <-time.After(100 * time.Millisecond):
	}

	cancel()
	select {
	case stopErr := <-cancelStopDone:
		if !errors.Is(stopErr, context.Canceled) {
			t.Fatalf("cancelled Stop err = %v, want wrapping context.Canceled", stopErr)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for cancelled Stop to return")
	}

	// Retrying Stop drains pending uploads and returns nil once PutObject unblocks.
	stopDone := make(chan error, 1)
	go func() {
		stopDone <- volume.Stop(ctx)
	}()

	select {
	case stopErr := <-stopDone:
		t.Fatalf("Stop completed before PutObject unblocked: %v", stopErr)
	case <-time.After(100 * time.Millisecond):
	}

	backend.unblockPackPuts()
	select {
	case stopErr := <-stopDone:
		if stopErr != nil {
			t.Fatalf("Stop failed after unblock: %v", stopErr)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for Stop after unblock")
	}

	if packCount := countVolumePacksInBackend(t, ctx, backend, volumeID); packCount != 1 {
		t.Fatalf("backend pack count after Stop = %d, want 1", packCount)
	}
	if remaining := volume.UnuploadedPackBytes(); remaining != 0 {
		t.Fatalf("UnuploadedPackBytes after Stop = %d, want 0", remaining)
	}
}
