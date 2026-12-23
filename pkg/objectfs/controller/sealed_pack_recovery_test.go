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
	"errors"
	"fmt"
	"io"
	"iter"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/blob"
	"github.com/gke-labs/in-cluster-storage/pkg/objectstore"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/klog/v2"
)

// blockingPackGetBackend rejects GetObject calls for pack keys so tests can
// prove reads are served directly from recovered local sealed packs.
type blockingPackGetBackend struct {
	ObjectStorageBackend
	packGetCount atomic.Int64
	emptyPacks   bool
}

func (b *blockingPackGetBackend) GetObject(ctx context.Context, volumeID, key string, offset, length int64, writer io.Writer) (objectstore.ObjectVersion, error) {
	if strings.HasPrefix(key, "packs/") {
		b.packGetCount.Add(1)
		if b.emptyPacks {
			return objectstore.ObjectVersion{}, objectstore.ErrNotFound
		}
		return objectstore.ObjectVersion{}, fmt.Errorf("unexpected object-store GetObject for pack %s", key)
	}
	return b.ObjectStorageBackend.GetObject(ctx, volumeID, key, offset, length, writer)
}

func (b *blockingPackGetBackend) ListObjects(ctx context.Context, volumeID, prefix string) iter.Seq2[objectstore.ObjectEntry, error] {
	if b.emptyPacks && strings.HasPrefix(prefix, "packs/") {
		return func(func(objectstore.ObjectEntry, error) bool) {}
	}
	return b.ObjectStorageBackend.ListObjects(ctx, volumeID, prefix)
}

func TestSealedPackRecovery_SurvivesCloseAndServesLocally(t *testing.T) {
	ctx := t.Context()
	backend := NewMemoryBackend()
	metadataDirectory := t.TempDir()
	volumeID := "vol-sealed-pack-recovery"
	payload := bytes.Repeat([]byte("sealed-pack-recovery-payload-"), 6000)

	// Phase 1: create a multi-chunk file on a LOCAL volume, sync to seal and upload the pack, then Close.
	server1 := NewTestServer(t, backend,
		WithServerMetadataDir(metadataDirectory),
		WithServerBlobDurability(pb.BlobDurability_BLOB_DURABILITY_LOCAL),
		WithServerSyncCoalesceWindow(10*time.Minute),
	)
	volume1, err := server1.getOrCreateVolume(ctx, volumeID)
	if err != nil {
		t.Fatalf("getOrCreateVolume(server1): %v", err)
	}
	stagingDirectory := volume1.stagingDir

	createResponse, err := testCreateFile(ctx, server1, volumeID, "/recovered.bin", 0644, nil, 0, 0)
	if err != nil || createResponse.GetError() != 0 {
		t.Fatalf("CreateFile: err=%v code=%d", err, createResponse.GetError())
	}
	inodeID := createResponse.GetAttr().GetInode().GetIno()

	writeResponse, err := server1.WriteFile(ctx, &pb.WriteFileRequest{
		VolumeId: volumeID,
		Inode:    inodeID,
		Offset:   0,
		Data:     payload,
	})
	if err != nil || writeResponse.GetError() != 0 {
		t.Fatalf("WriteFile: err=%v code=%d", err, writeResponse.GetError())
	}
	fsyncResponse, err := server1.Fsync(ctx, &pb.FsyncRequest{
		VolumeId: volumeID,
		Inode:    inodeID,
		Blocking: true,
		Trigger:  pb.FsyncRequest_SYNC_TRIGGER_CLIENT_REQUEST,
	})
	if err != nil || !fsyncResponse.GetSuccess() {
		t.Fatalf("Fsync: err=%v code=%d", err, fsyncResponse.GetError())
	}

	manifestResponse, err := server1.GetManifest(ctx, &pb.GetManifestRequest{
		VolumeId: volumeID,
		Inode:    inodeID,
	})
	if err != nil || manifestResponse.GetError() != 0 || len(manifestResponse.GetChunkSha256()) == 0 {
		t.Fatalf("GetManifest: err=%v code=%d chunks=%d", err, manifestResponse.GetError(), len(manifestResponse.GetChunkSha256()))
	}

	// Verify deterministic pack-key filename on disk before Close.
	sealedEntries, err := os.ReadDir(stagingDirectory)
	if err != nil {
		t.Fatalf("ReadDir(staging) before Close: %v", err)
	}
	if len(sealedEntries) != 1 {
		t.Fatalf("expected 1 sealed pack in staging dir, got %d", len(sealedEntries))
	}
	sealedName := sealedEntries[0].Name()
	first, last, hash, ok := blob.ParsePackFileName(sealedName)
	if !ok || sealedName != blob.PackFileName(time.Unix(0, first), time.Unix(0, last), hash) {
		t.Fatalf("expected canonical sealed pack filename, got %q", sealedName)
	}
	sealedPath := filepath.Join(stagingDirectory, sealedName)

	// Close server1; sealed pack must survive on disk and cache byte counter must return to 0.
	if err := server1.Close(); err != nil {
		t.Fatalf("server1.Close: %v", err)
	}
	if _, err := os.Stat(sealedPath); err != nil {
		t.Fatalf("expected sealed pack %s to survive Close: %v", sealedPath, err)
	}
	if cacheBytes := server1.Stats().LocalPackCacheBytes; cacheBytes != 0 {
		t.Fatalf("server1 LocalPackCacheBytes after Close = %d, want 0", cacheBytes)
	}

	// Plant an unsealed scratch pack and a temp file in stagingDir before restart.
	unsealedScratchPath := filepath.Join(stagingDirectory, "pack-0000000000000099.pack")
	unsealedPack, err := blob.NewIncrementalPack(ctx, unsealedScratchPath, 4)
	if err != nil {
		t.Fatalf("NewIncrementalPack(unsealed): %v", err)
	}
	if _, err := unsealedPack.Append(ctx, []byte("unsealed-bytes")); err != nil {
		t.Fatalf("Append(unsealed): %v", err)
	}
	if err := unsealedPack.Close(); err != nil {
		t.Fatalf("Close(unsealed): %v", err)
	}
	tempFilePath := filepath.Join(stagingDirectory, "stray.tmp")
	if err := os.WriteFile(tempFilePath, []byte("temp"), 0644); err != nil {
		t.Fatalf("WriteFile(temp): %v", err)
	}

	// Phase 2: open a fresh Server on the same metadataDirectory with pack object-store reads blocked
	// and remote packs hidden so reads can only succeed from the recovered local sealed pack.
	blockingBackend := &blockingPackGetBackend{ObjectStorageBackend: backend, emptyPacks: true}
	server2 := NewTestServer(t, blockingBackend, WithServerMetadataDir(metadataDirectory))
	defer func() {
		if closeErr := server2.Close(); closeErr != nil {
			t.Errorf("server2.Close: %v", closeErr)
		}
	}()

	if _, err := server2.getOrCreateVolume(ctx, volumeID); err != nil {
		t.Fatalf("getOrCreateVolume(server2): %v", err)
	}

	// Unsealed scratch pack and temp file must be removed; sealed pack must remain and be accounted.
	if _, err := os.Stat(unsealedScratchPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected unsealed scratch pack %s to be removed on startup, stat err=%v", unsealedScratchPath, err)
	}
	if _, err := os.Stat(tempFilePath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected temp file %s to be removed on startup, stat err=%v", tempFilePath, err)
	}
	if _, err := os.Stat(sealedPath); err != nil {
		t.Fatalf("expected sealed pack %s to remain after startup: %v", sealedPath, err)
	}
	if server2.Stats().LocalPackCacheBytes == 0 {
		t.Fatal("expected recovered sealed pack bytes to be tracked in LocalPackCacheBytes")
	}

	// Verify ReadFile serves directly from the recovered local sealed pack.
	readResponse, err := server2.ReadFile(ctx, &pb.ReadFileRequest{
		VolumeId: volumeID,
		Inode:    inodeID,
		Offset:   0,
		Size:     int64(len(payload)),
	})
	if err != nil || readResponse.GetError() != 0 {
		t.Fatalf("ReadFile after restart: err=%v code=%d", err, readResponse.GetError())
	}
	if !bytes.Equal(readResponse.GetData(), payload) {
		t.Fatal("ReadFile content mismatch after sealed pack recovery")
	}

	// Verify GetBlob serves every chunk directly from the recovered local sealed pack.
	var assembled []byte
	for i, chunkSHA := range manifestResponse.GetChunkSha256() {
		var packTime int64
		if i < len(manifestResponse.GetChunkPackTimeUnixNano()) {
			packTime = manifestResponse.GetChunkPackTimeUnixNano()[i]
		}
		stream := &testGetBlobServer{ctx: ctx}
		if err := server2.GetBlob(&pb.GetBlobRequest{
			VolumeId:         volumeID,
			Sha256:           chunkSHA,
			PackTimeUnixNano: packTime,
		}, stream); err != nil {
			t.Fatalf("GetBlob chunk %d after restart: %v", i, err)
		}
		assembled = append(assembled, bytes.Join(stream.chunks, nil)...)
	}
	if !bytes.Equal(assembled, payload) {
		t.Fatal("GetBlob assembled bytes mismatch after sealed pack recovery")
	}
	if got := blockingBackend.packGetCount.Load(); got != 0 {
		t.Fatalf("expected 0 object-store pack reads after recovery, got %d", got)
	}
}

func TestSealedPackRecovery_TamperedPackLoggedAndNotRegistered(t *testing.T) {
	ctx := t.Context()
	backend := NewMemoryBackend()
	metadataDirectory := t.TempDir()
	volumeID := "vol-tampered-pack-recovery"
	payload := bytes.Repeat([]byte("tampered-pack-recovery-data-"), 5000)

	server1 := NewTestServer(t, backend,
		WithServerMetadataDir(metadataDirectory),
		WithServerBlobDurability(pb.BlobDurability_BLOB_DURABILITY_LOCAL),
		WithServerSyncCoalesceWindow(10*time.Minute),
	)
	volume1, err := server1.getOrCreateVolume(ctx, volumeID)
	if err != nil {
		t.Fatalf("getOrCreateVolume(server1): %v", err)
	}
	stagingDirectory := volume1.stagingDir

	createResponse, err := testCreateFile(ctx, server1, volumeID, "/tampered.bin", 0644, nil, 0, 0)
	if err != nil || createResponse.GetError() != 0 {
		t.Fatalf("CreateFile: err=%v code=%d", err, createResponse.GetError())
	}
	inodeID := createResponse.GetAttr().GetInode().GetIno()

	if writeResponse, err := server1.WriteFile(ctx, &pb.WriteFileRequest{
		VolumeId: volumeID,
		Inode:    inodeID,
		Offset:   0,
		Data:     payload,
	}); err != nil || writeResponse.GetError() != 0 {
		t.Fatalf("WriteFile: err=%v code=%d", err, writeResponse.GetError())
	}
	if fsyncResponse, err := server1.Fsync(ctx, &pb.FsyncRequest{
		VolumeId: volumeID,
		Inode:    inodeID,
		Blocking: true,
		Trigger:  pb.FsyncRequest_SYNC_TRIGGER_CLIENT_REQUEST,
	}); err != nil || !fsyncResponse.GetSuccess() {
		t.Fatalf("Fsync: err=%v code=%d", err, fsyncResponse.GetError())
	}

	manifestResponse, err := server1.GetManifest(ctx, &pb.GetManifestRequest{
		VolumeId: volumeID,
		Inode:    inodeID,
	})
	if err != nil || manifestResponse.GetError() != 0 || len(manifestResponse.GetChunkSha256()) == 0 {
		t.Fatalf("GetManifest: err=%v code=%d", err, manifestResponse.GetError())
	}
	if err := server1.Close(); err != nil {
		t.Fatalf("server1.Close: %v", err)
	}

	// Corrupt a payload byte in the preserved sealed pack file so its SHA-256 no longer matches its filename.
	entries, err := os.ReadDir(stagingDirectory)
	if err != nil || len(entries) != 1 {
		t.Fatalf("expected 1 sealed pack in %s, got entries=%d err=%v", stagingDirectory, len(entries), err)
	}
	sealedPath := filepath.Join(stagingDirectory, entries[0].Name())
	packBytes, err := os.ReadFile(sealedPath)
	if err != nil {
		t.Fatalf("ReadFile(%s): %v", sealedPath, err)
	}
	packBytes[len(packBytes)-1] ^= 0xff
	if err := os.WriteFile(sealedPath, packBytes, 0644); err != nil {
		t.Fatalf("WriteFile(%s): %v", sealedPath, err)
	}

	// Capture klog output while opening a fresh server on the same metadataDirectory.
	var logBuffer syncBuffer
	klog.LogToStderr(false)
	klog.SetOutput(&logBuffer)
	defer func() {
		klog.LogToStderr(true)
		klog.SetOutput(os.Stderr)
	}()

	// Hide packs from object storage so reads cannot fall back to the remote copy.
	emptyPackBackend := &blockingPackGetBackend{ObjectStorageBackend: backend, emptyPacks: true}
	server2 := NewTestServer(t, emptyPackBackend, WithServerMetadataDir(metadataDirectory))
	defer func() {
		if closeErr := server2.Close(); closeErr != nil {
			t.Errorf("server2.Close: %v", closeErr)
		}
	}()

	if _, err := server2.getOrCreateVolume(ctx, volumeID); err != nil {
		t.Fatalf("expected volume open to succeed despite tampered sealed pack, got: %v", err)
	}
	klog.Flush()
	if !strings.Contains(logBuffer.String(), "skipping corrupt or mismatched sealed pack on volume open") {
		t.Fatalf("expected corrupt/mismatched sealed pack error to be logged, got logs: %q", logBuffer.String())
	}
	if server2.Stats().LocalPackCacheBytes != 0 {
		t.Fatalf("expected tampered pack not to be counted in LocalPackCacheBytes, got %d", server2.Stats().LocalPackCacheBytes)
	}

	// Reads must fail rather than returning corrupted bytes from the tampered local pack.
	stream := &testGetBlobServer{ctx: ctx}
	var packTime int64
	if len(manifestResponse.GetChunkPackTimeUnixNano()) > 0 {
		packTime = manifestResponse.GetChunkPackTimeUnixNano()[0]
	}
	if err := server2.GetBlob(&pb.GetBlobRequest{
		VolumeId:         volumeID,
		Sha256:           manifestResponse.GetChunkSha256()[0],
		PackTimeUnixNano: packTime,
	}, stream); err == nil {
		t.Fatal("expected GetBlob to fail for unregistered tampered pack, got nil")
	}

	readResponse, err := server2.ReadFile(ctx, &pb.ReadFileRequest{
		VolumeId: volumeID,
		Inode:    inodeID,
		Offset:   0,
		Size:     int64(len(payload)),
	})
	if err == nil && readResponse.GetError() == 0 {
		t.Fatal("expected ReadFile to fail for unregistered tampered pack, got success")
	}
}

func TestSealedPackRecovery_NoneVolumeRemovesPacksOnClose(t *testing.T) {
	ctx := t.Context()
	backend := NewMemoryBackend()
	metadataDirectory := t.TempDir()
	volumeID := "vol-none-close-cleanup"

	server := NewTestServer(t, backend,
		WithServerMetadataDir(metadataDirectory),
		WithServerBlobDurability(pb.BlobDurability_BLOB_DURABILITY_NONE),
	)
	volume, err := server.getOrCreateVolume(ctx, volumeID)
	if err != nil {
		t.Fatalf("getOrCreateVolume: %v", err)
	}
	stagingDirectory := volume.stagingDir

	createResponse, err := testCreateFile(ctx, server, volumeID, "/ephemeral.bin", 0644, nil, 0, 0)
	if err != nil || createResponse.GetError() != 0 {
		t.Fatalf("CreateFile: err=%v code=%d", err, createResponse.GetError())
	}
	inodeID := createResponse.GetAttr().GetInode().GetIno()
	if writeResponse, err := server.WriteFile(ctx, &pb.WriteFileRequest{
		VolumeId: volumeID,
		Inode:    inodeID,
		Offset:   0,
		Data:     bytes.Repeat([]byte("ephemeral-"), 10000),
	}); err != nil || writeResponse.GetError() != 0 {
		t.Fatalf("WriteFile: err=%v code=%d", err, writeResponse.GetError())
	}
	if fsyncResponse, err := server.Fsync(ctx, &pb.FsyncRequest{
		VolumeId: volumeID,
		Inode:    inodeID,
		Blocking: true,
	}); err != nil || !fsyncResponse.GetSuccess() {
		t.Fatalf("Fsync: err=%v code=%d", err, fsyncResponse.GetError())
	}

	if err := server.Close(); err != nil {
		t.Fatalf("server.Close: %v", err)
	}
	if _, err := os.Stat(stagingDirectory); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected staging directory %s to be removed on Close for NONE volume, stat err=%v", stagingDirectory, err)
	}
}

func TestSealedPackRecovery_FailedObjectStoreUploadNotPreserved(t *testing.T) {
	ctx := t.Context()
	backend := NewMemoryBackend()
	rejectingBackend := &packPutRejectingBackend{ObjectStorageBackend: backend}
	metadataDirectory := t.TempDir()
	volumeID := "vol-failed-object-store-upload"
	payload := bytes.Repeat([]byte("failed-upload-chunk-"), 5000)

	server1 := NewTestServer(t, rejectingBackend,
		WithServerMetadataDir(metadataDirectory),
		WithServerBlobDurability(pb.BlobDurability_BLOB_DURABILITY_OBJECT_STORE),
	)
	volume1, err := server1.getOrCreateVolume(ctx, volumeID)
	if err != nil {
		t.Fatalf("getOrCreateVolume(server1): %v", err)
	}
	stagingDirectory := volume1.stagingDir

	createResponse, err := testCreateFile(ctx, server1, volumeID, "/failed.bin", 0644, nil, 0, 0)
	if err != nil || createResponse.GetError() != 0 {
		t.Fatalf("CreateFile: err=%v code=%d", err, createResponse.GetError())
	}
	inodeID := createResponse.GetAttr().GetInode().GetIno()

	writeResponse, err := server1.WriteFile(ctx, &pb.WriteFileRequest{
		VolumeId: volumeID,
		Inode:    inodeID,
		Offset:   0,
		Data:     payload,
	})
	if err == nil && writeResponse.GetError() == 0 {
		t.Fatal("expected WriteFile to fail when pack PutObject fails on OBJECT_STORE")
	}

	// Failed OBJECT_STORE WriteFile must not leave any canonical pack file in stagingDir.
	entriesBeforeClose, err := os.ReadDir(stagingDirectory)
	if err != nil {
		t.Fatalf("ReadDir(staging) before Close: %v", err)
	}
	for _, entry := range entriesBeforeClose {
		if _, _, _, isCanonical := blob.ParsePackFileName(entry.Name()); isCanonical {
			t.Fatalf("expected failed OBJECT_STORE pack not to be renamed to canonical key %q", entry.Name())
		}
	}

	// Close must remove the non-durable failed pack file.
	if err := server1.Close(); err != nil {
		t.Fatalf("server1.Close: %v", err)
	}
	entriesAfterClose, err := os.ReadDir(stagingDirectory)
	if err != nil {
		t.Fatalf("ReadDir(staging) after Close: %v", err)
	}
	if len(entriesAfterClose) != 0 {
		t.Fatalf("expected failed OBJECT_STORE pack to be removed on Close, found %d entries", len(entriesAfterClose))
	}

	// Reopening on the same metadataDirectory must not recover any pack as packUploaded.
	server2 := NewTestServer(t, backend, WithServerMetadataDir(metadataDirectory))
	defer func() {
		if closeErr := server2.Close(); closeErr != nil {
			t.Errorf("server2.Close: %v", closeErr)
		}
	}()

	volume2, err := server2.getOrCreateVolume(ctx, volumeID)
	if err != nil {
		t.Fatalf("getOrCreateVolume(server2): %v", err)
	}
	if cacheBytes := server2.Stats().LocalPackCacheBytes; cacheBytes != 0 {
		t.Fatalf("expected LocalPackCacheBytes = 0 after failed upload reopen, got %d", cacheBytes)
	}
	volume2.stagingMu.Lock()
	recoveredCount := len(volume2.packs)
	volume2.stagingMu.Unlock()
	if recoveredCount != 0 {
		t.Fatalf("expected 0 recovered packs after failed upload reopen, got %d", recoveredCount)
	}

	firstChunkDigest := sha256.Sum256(payload[:64*1024])
	stream := &testGetBlobServer{ctx: ctx}
	err = server2.GetBlob(&pb.GetBlobRequest{
		VolumeId: volumeID,
		Sha256:   firstChunkDigest[:],
	}, stream)
	if status.Code(err) != codes.NotFound {
		t.Fatalf("GetBlob for failed-upload chunk code = %v, want NotFound (err=%v)", status.Code(err), err)
	}
}

func TestUnsealedPackRecovery_LocalVolumeDiscardsScratchPacks(t *testing.T) {
	ctx := t.Context()
	const volumeID = "vol-local-unsealed-discard"

	baseBackend := NewMemoryBackend()
	backend := &toggleablePackPutBackend{ObjectStorageBackend: baseBackend}
	metadataDirectory := t.TempDir()

	server1 := NewTestServer(t, backend, WithServerMetadataDir(metadataDirectory))
	stagingDirectory := createLocalDurabilityVolume(t, ctx, server1, volumeID).stagingDir
	if err := server1.Close(); err != nil {
		t.Fatalf("server1.Close: %v", err)
	}

	// Plant an unsealed pack with a torn tail, an empty pack, a truncated pack, and a stray file.
	unsealedPath := filepath.Join(stagingDirectory, "pack-0000000000000001.pack")
	unsealedPack, err := blob.NewIncrementalPack(ctx, unsealedPath, 8)
	if err != nil {
		t.Fatalf("NewIncrementalPack: %v", err)
	}
	payload1 := makeIncompressiblePayload(8*1024, 101)
	entry1, err := unsealedPack.Append(ctx, payload1)
	if err != nil {
		t.Fatalf("Append(1): %v", err)
	}
	if err := unsealedPack.Close(); err != nil {
		t.Fatalf("unsealedPack.Close: %v", err)
	}
	emptyPath := filepath.Join(stagingDirectory, "pack-0000000000000002.pack")
	emptyPack, err := blob.NewIncrementalPack(ctx, emptyPath, 4)
	if err != nil {
		t.Fatalf("NewIncrementalPack(empty): %v", err)
	}
	if err := emptyPack.Close(); err != nil {
		t.Fatalf("emptyPack.Close: %v", err)
	}
	corruptPath := filepath.Join(stagingDirectory, "pack-0000000000000003.pack")
	strayPath := filepath.Join(stagingDirectory, "stray.tmp")
	for _, item := range []struct{ path, data string }{{corruptPath, "truncated"}, {strayPath, "stray"}} {
		if err := os.WriteFile(item.path, []byte(item.data), 0644); err != nil {
			t.Fatalf("WriteFile(%s): %v", item.path, err)
		}
	}

	// Reopen: all unsealed scratch/stray files must be discarded on BLOB_DURABILITY_LOCAL.
	server2 := NewTestServer(t, backend, WithServerMetadataDir(metadataDirectory))
	defer func() {
		if closeErr := server2.Close(); closeErr != nil {
			t.Errorf("server2.Close: %v", closeErr)
		}
	}()
	volume2, err := server2.getOrCreateVolume(ctx, volumeID)
	if err != nil {
		t.Fatalf("getOrCreateVolume(server2): %v", err)
	}

	dirEntries, err := os.ReadDir(stagingDirectory)
	if err != nil || len(dirEntries) != 0 {
		t.Fatalf("stagingDir entries = %d (err=%v), want 0 after discarding unsealed scratch files", len(dirEntries), err)
	}
	if volume2.UnuploadedPackBytes() != 0 {
		t.Fatalf("UnuploadedPackBytes = %d, want 0", volume2.UnuploadedPackBytes())
	}
	stream := &testGetBlobServer{ctx: ctx}
	if err := server2.GetBlob(&pb.GetBlobRequest{VolumeId: volumeID, Sha256: entry1.SHA256[:]}, stream); status.Code(err) != codes.NotFound {
		t.Fatalf("GetBlob(discarded) code = %v, want NotFound (err=%v)", status.Code(err), err)
	}
	if packCount := countVolumePacksInBackend(t, ctx, baseBackend, volumeID); packCount != 0 {
		t.Fatalf("backend pack count = %d, want 0", packCount)
	}
}

func TestOpenLocalPackPromotion_RecordsOpenedToSealedRange(t *testing.T) {
	ctx := t.Context()
	const volumeID = "vol-open-pack-promote-range"
	openedAt := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	writeTime, sealedAt := openedAt.Add(3*time.Second), openedAt.Add(10*time.Second)

	backend := NewMemoryBackend()
	server := NewTestServer(t, backend, WithServerClock(&testClock{now: openedAt}))
	defer func() {
		if closeErr := server.Close(); closeErr != nil {
			t.Errorf("server.Close: %v", closeErr)
		}
	}()
	volume := createLocalDurabilityVolume(t, ctx, server, volumeID)

	volume.stagingMu.Lock()
	volume.nextPackID++
	packID := volume.nextPackID
	packPath := volume.scratchPackPath(packID)
	openKey := "local/" + volumeID + "/" + filepath.Base(packPath)
	pack, err := blob.NewIncrementalPack(ctx, packPath, 4)
	if err != nil {
		volume.stagingMu.Unlock()
		t.Fatalf("NewIncrementalPack: %v", err)
	}
	volume.packs[packID] = &packInfo{pack: pack, state: packNotStarted, openKey: openKey, openedAt: openedAt}
	volume.blobStore.RegisterOpenLocalPack(openKey, pack)
	payload := []byte("open-pack-range-promoted-payload")
	entry, err := pack.Append(ctx, payload)
	if err != nil {
		volume.stagingMu.Unlock()
		t.Fatalf("Append: %v", err)
	}
	volume.blobStore.RegisterOpenPackEntry(openKey, entry)
	volume.stagingMu.Unlock()

	stream := &testGetBlobServer{ctx: ctx}
	if err := server.GetBlob(&pb.GetBlobRequest{VolumeId: volumeID, Sha256: entry.SHA256[:], PackTimeUnixNano: writeTime.UnixNano()}, stream); err != nil {
		t.Fatalf("GetBlob while open: %v", err)
	}
	if !bytes.Equal(bytes.Join(stream.chunks, nil), payload) {
		t.Fatal("GetBlob while open payload mismatch")
	}

	volume.stagingMu.Lock()
	if err := pack.Seal(ctx); err != nil {
		volume.stagingMu.Unlock()
		t.Fatalf("Seal: %v", err)
	}
	volume.packs[packID].sealedAt = sealedAt
	volume.stagingMu.Unlock()
	if err := volume.persistLocalPack(ctx, packID); err != nil {
		t.Fatalf("persistLocalPack: %v", err)
	}
	// Before PutObject succeeds, the pack stays at its scratch path (key == "") so an
	// unclean restart never mistakes an un-uploaded pack for an already-uploaded cache pack.
	volume.stagingMu.Lock()
	if preUploadKey := volume.packs[packID].key; preUploadKey != "" {
		volume.stagingMu.Unlock()
		t.Fatalf("pre-upload info.key = %q, want empty", preUploadKey)
	}
	volume.startPackUploadLocked(packID, pb.BlobDurability_BLOB_DURABILITY_LOCAL)
	volume.stagingMu.Unlock()

	waitForLocalUploadsComplete(t, volume)
	volume.stagingMu.Lock()
	sealedKey, remainingOpenKey := volume.packs[packID].key, volume.packs[packID].openKey
	volume.stagingMu.Unlock()
	if remainingOpenKey != "" {
		t.Fatalf("info.openKey = %q, want empty after upload", remainingOpenKey)
	}
	first, last, _, ok := blob.ParsePackFileName(filepath.Base(sealedKey))
	if !ok || first != openedAt.UnixNano() || last != sealedAt.UnixNano() {
		t.Fatalf("promoted key %q range = [%d, %d] (ok=%v), want [%d, %d]", sealedKey, first, last, ok, openedAt.UnixNano(), sealedAt.UnixNano())
	}

	coldStream, err := blob.NewStore(backend, blob.DefaultLargeBlobThreshold).GetBlobByPackTime(ctx, volumeID, entry.SHA256, writeTime.UnixNano())
	if err != nil {
		t.Fatalf("coldStore.GetBlobByPackTime: %v", err)
	}
	got, readErr := io.ReadAll(coldStream)
	if closeErr := coldStream.Close(); readErr != nil || closeErr != nil || !bytes.Equal(got, payload) {
		t.Fatalf("coldStore read mismatch: read=%v close=%v", readErr, closeErr)
	}
}
