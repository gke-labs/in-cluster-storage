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
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/blob"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// packPutRejectingBackend wraps an ObjectStorageBackend, counting and rejecting
// PutObject calls for pack keys matching blockedPrefix (or all pack keys if empty).
type packPutRejectingBackend struct {
	ObjectStorageBackend
	blockedPrefix string
	packPutCount  atomic.Int64
}

func (b *packPutRejectingBackend) PutObject(ctx context.Context, volumeID, key string, data blob.ByteStream) (blob.ObjectVersion, error) {
	isPack := strings.HasPrefix(key, "packs/") || strings.HasPrefix(key, "blobs/")
	if isPack && (b.blockedPrefix == "" || strings.HasPrefix(key, b.blockedPrefix)) {
		b.packPutCount.Add(1)
		return blob.ObjectVersion{}, errors.New("pack uploads are blocked for test")
	}
	return b.ObjectStorageBackend.PutObject(ctx, volumeID, key, data)
}

func TestCSIBlobDurabilityParameter(t *testing.T) {
	ctx := t.Context()
	server := NewTestServer(t, NewMemoryBackend())
	csiController := NewCSIController(server)

	makeRequest := func(name string, parameters map[string]string) *csi.CreateVolumeRequest {
		return &csi.CreateVolumeRequest{
			Name: name,
			VolumeCapabilities: []*csi.VolumeCapability{
				{AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER}},
			},
			Parameters: parameters,
		}
	}

	// Unset defaults to LOCAL while stored stays UNSPECIFIED.
	if _, err := csiController.CreateVolume(ctx, makeRequest("vol-blob-default", nil)); err != nil {
		t.Fatalf("CreateVolume default failed: %v", err)
	}
	defaultVolume, err := server.getOrCreateVolume(ctx, "vol-blob-default")
	if err != nil {
		t.Fatalf("getOrCreateVolume default failed: %v", err)
	}
	if defaultVolume.BlobDurability() != pb.BlobDurability_BLOB_DURABILITY_LOCAL {
		t.Fatalf("default effective BlobDurability = %v, want LOCAL", defaultVolume.BlobDurability())
	}
	if defaultVolume.StoredBlobDurability() != pb.BlobDurability_BLOB_DURABILITY_UNSPECIFIED {
		t.Fatalf("default stored BlobDurability = %v, want UNSPECIFIED", defaultVolume.StoredBlobDurability())
	}

	// Explicit "object-store" is persisted.
	if _, err := csiController.CreateVolume(ctx, makeRequest("vol-blob-object-store", map[string]string{"blob-durability": "object-store"})); err != nil {
		t.Fatalf("CreateVolume object-store failed: %v", err)
	}
	objectStoreVolume, err := server.getOrCreateVolume(ctx, "vol-blob-object-store")
	if err != nil {
		t.Fatalf("getOrCreateVolume object-store failed: %v", err)
	}
	if objectStoreVolume.StoredBlobDurability() != pb.BlobDurability_BLOB_DURABILITY_OBJECT_STORE {
		t.Fatalf("object-store stored BlobDurability = %v, want OBJECT_STORE", objectStoreVolume.StoredBlobDurability())
	}

	// Explicit "none" is persisted, idempotent on retry, and rejects conflicting re-create.
	if _, err := csiController.CreateVolume(ctx, makeRequest("vol-blob-none", map[string]string{"blob-durability": "none"})); err != nil {
		t.Fatalf("CreateVolume none failed: %v", err)
	}
	noneVolume, err := server.getOrCreateVolume(ctx, "vol-blob-none")
	if err != nil {
		t.Fatalf("getOrCreateVolume none failed: %v", err)
	}
	if noneVolume.BlobDurability() != pb.BlobDurability_BLOB_DURABILITY_NONE || noneVolume.StoredBlobDurability() != pb.BlobDurability_BLOB_DURABILITY_NONE {
		t.Fatalf("none volume durability = (%v, %v), want (NONE, NONE)", noneVolume.BlobDurability(), noneVolume.StoredBlobDurability())
	}
	if _, err := csiController.CreateVolume(ctx, makeRequest("vol-blob-none", map[string]string{"blob-durability": "none"})); err != nil {
		t.Fatalf("idempotent CreateVolume none failed: %v", err)
	}
	if _, err := csiController.CreateVolume(ctx, makeRequest("vol-blob-none", map[string]string{"blob-durability": "object-store"})); status.Code(err) != codes.AlreadyExists {
		t.Fatalf("conflicting CreateVolume code = %v, want AlreadyExists (err=%v)", status.Code(err), err)
	}
	if noneVolume.StoredBlobDurability() != pb.BlobDurability_BLOB_DURABILITY_NONE {
		t.Fatalf("stored BlobDurability changed after conflict: got %v", noneVolume.StoredBlobDurability())
	}

	// Explicit "local" is persisted, idempotent on retry, and rejects conflicting re-create.
	if _, err := csiController.CreateVolume(ctx, makeRequest("vol-blob-local", map[string]string{"blob-durability": "local"})); err != nil {
		t.Fatalf("CreateVolume local failed: %v", err)
	}
	localVolume, err := server.getOrCreateVolume(ctx, "vol-blob-local")
	if err != nil {
		t.Fatalf("getOrCreateVolume local failed: %v", err)
	}
	if localVolume.BlobDurability() != pb.BlobDurability_BLOB_DURABILITY_LOCAL || localVolume.StoredBlobDurability() != pb.BlobDurability_BLOB_DURABILITY_LOCAL {
		t.Fatalf("local volume durability = (%v, %v), want (LOCAL, LOCAL)", localVolume.BlobDurability(), localVolume.StoredBlobDurability())
	}
	if _, err := csiController.CreateVolume(ctx, makeRequest("vol-blob-local", map[string]string{"blob-durability": "local"})); err != nil {
		t.Fatalf("idempotent CreateVolume local failed: %v", err)
	}
	if _, err := csiController.CreateVolume(ctx, makeRequest("vol-blob-local", map[string]string{"blob-durability": "object-store"})); status.Code(err) != codes.AlreadyExists {
		t.Fatalf("conflicting CreateVolume local code = %v, want AlreadyExists (err=%v)", status.Code(err), err)
	}

	// Unknown value is rejected with InvalidArgument and does not create the volume.
	if _, err := csiController.CreateVolume(ctx, makeRequest("vol-blob-invalid", map[string]string{"blob-durability": "bogus"})); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("CreateVolume invalid code = %v, want InvalidArgument (err=%v)", status.Code(err), err)
	}

	// ListVolumes reports persisted blob durability and excludes rejected volumes.
	listResponse, err := server.ListVolumes(ctx, &pb.ListVolumesRequest{})
	if err != nil {
		t.Fatalf("ListVolumes failed: %v", err)
	}
	gotByID := make(map[string]pb.BlobDurability, len(listResponse.GetVolumes()))
	for _, info := range listResponse.GetVolumes() {
		gotByID[info.GetVolumeId()] = info.GetBlobDurability()
	}
	if gotByID["vol-blob-none"] != pb.BlobDurability_BLOB_DURABILITY_NONE {
		t.Fatalf("ListVolumes vol-blob-none BlobDurability = %v, want NONE", gotByID["vol-blob-none"])
	}
	if gotByID["vol-blob-local"] != pb.BlobDurability_BLOB_DURABILITY_LOCAL {
		t.Fatalf("ListVolumes vol-blob-local BlobDurability = %v, want LOCAL", gotByID["vol-blob-local"])
	}
	if _, exists := gotByID["vol-blob-invalid"]; exists {
		t.Fatal("rejected invalid volume should not have been created")
	}
}

func TestBlobDurabilityNone_MultiChunkWriteFsyncReadAndEvictor(t *testing.T) {
	ctx := t.Context()
	const noneVolumeID = "vol-ephemeral-none"
	const durableVolumeID = "vol-durable-object-store"

	backend := &packPutRejectingBackend{
		ObjectStorageBackend: NewMemoryBackend(),
		blockedPrefix:        "packs/" + noneVolumeID + "/",
	}
	server := NewTestServer(t, backend)
	csiController := NewCSIController(server)

	if _, err := csiController.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name: noneVolumeID,
		VolumeCapabilities: []*csi.VolumeCapability{
			{AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER}},
		},
		Parameters: map[string]string{"blob-durability": "none"},
	}); err != nil {
		t.Fatalf("CreateVolume none failed: %v", err)
	}
	if _, err := csiController.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name: durableVolumeID,
		VolumeCapabilities: []*csi.VolumeCapability{
			{AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER}},
		},
		Parameters: map[string]string{"blob-durability": "local"},
	}); err != nil {
		t.Fatalf("CreateVolume durable local failed: %v", err)
	}

	// Write a 3-chunk file (192 KiB > default 64 KiB chunk size) and fsync.
	const chunkSize = 64 * 1024
	payload := make([]byte, 3*chunkSize)
	for i := range payload {
		payload[i] = byte((i*31 + 17) % 251)
	}

	createResponse, err := server.CreateFile(ctx, &pb.CreateFileRequest{
		VolumeId:    noneVolumeID,
		ParentInode: 1,
		Name:        "multi-chunk.bin",
		Mode:        0644,
	})
	if err != nil || createResponse.GetError() != 0 {
		t.Fatalf("CreateFile failed: err=%v code=%d", err, createResponse.GetError())
	}
	inodeID := createResponse.GetAttr().GetInode().GetIno()

	writeResponse, err := server.WriteFile(ctx, &pb.WriteFileRequest{
		VolumeId: noneVolumeID,
		Inode:    inodeID,
		Offset:   0,
		Data:     payload,
	})
	if err != nil || writeResponse.GetError() != 0 {
		t.Fatalf("WriteFile failed: err=%v code=%d", err, writeResponse.GetError())
	}

	fsyncResponse, err := server.Fsync(ctx, &pb.FsyncRequest{
		VolumeId: noneVolumeID,
		Inode:    inodeID,
		Blocking: true,
	})
	if err != nil || fsyncResponse.GetError() != 0 {
		t.Fatalf("Fsync failed: err=%v code=%d", err, fsyncResponse.GetError())
	}

	if got := backend.packPutCount.Load(); got != 0 {
		t.Fatalf("pack PutObject calls for BLOB_DURABILITY_NONE volume = %d, want 0", got)
	}

	// Verify ReadFile returns exact written bytes.
	readResponse, err := server.ReadFile(ctx, &pb.ReadFileRequest{
		VolumeId: noneVolumeID,
		Inode:    inodeID,
		Offset:   0,
		Size:     int64(len(payload)),
	})
	if err != nil || readResponse.GetError() != 0 {
		t.Fatalf("ReadFile failed: err=%v code=%d", err, readResponse.GetError())
	}
	if !bytes.Equal(readResponse.GetData(), payload) {
		t.Fatalf("ReadFile data mismatch: got %d bytes", len(readResponse.GetData()))
	}

	// Verify GetManifest + GetBlob returns exact written bytes for every chunk.
	manifestResponse, err := server.GetManifest(ctx, &pb.GetManifestRequest{
		VolumeId: noneVolumeID,
		Inode:    inodeID,
	})
	if err != nil || manifestResponse.GetError() != 0 {
		t.Fatalf("GetManifest failed: err=%v code=%d", err, manifestResponse.GetError())
	}
	if len(manifestResponse.GetChunkSha256()) != 3 {
		t.Fatalf("GetManifest chunk count = %d, want 3", len(manifestResponse.GetChunkSha256()))
	}

	readViaGetBlob := func() []byte {
		t.Helper()
		var assembled []byte
		for i, hash := range manifestResponse.GetChunkSha256() {
			var packTime int64
			if i < len(manifestResponse.GetChunkPackTimeUnixNano()) {
				packTime = manifestResponse.GetChunkPackTimeUnixNano()[i]
			}
			stream := &testGetBlobServer{ctx: ctx}
			if err := server.GetBlob(&pb.GetBlobRequest{
				VolumeId:         noneVolumeID,
				Sha256:           hash,
				PackTimeUnixNano: packTime,
			}, stream); err != nil {
				t.Fatalf("GetBlob chunk %d failed: %v", i, err)
			}
			assembled = append(assembled, bytes.Join(stream.chunks, nil)...)
		}
		return assembled
	}
	if !bytes.Equal(readViaGetBlob(), payload) {
		t.Fatal("GetBlob assembled bytes mismatch before eviction pass")
	}

	// Verify BLOB_DURABILITY_NONE packs are not counted in LocalPackCacheBytes and
	// are not evicted even when another volume pushes the pack cache over target.
	if got := server.Stats().LocalPackCacheBytes; got != 0 {
		t.Fatalf("LocalPackCacheBytes after NONE sync = %d, want 0", got)
	}
	durableVolume, err := server.getOrCreateVolume(ctx, durableVolumeID)
	if err != nil {
		t.Fatalf("getOrCreateVolume durable failed: %v", err)
	}
	_ = createAndUploadPack(t, server, durableVolume, "/durable.bin", 0, 1)
	if server.Stats().LocalPackCacheBytes <= 0 {
		t.Fatal("expected durable volume upload to increase LocalPackCacheBytes")
	}
	setLocalPackCacheTargetBytesForTest(server, 1)
	server.runPackCacheEvictionPass(ctx)

	noneVolume, err := server.getOrCreateVolume(ctx, noneVolumeID)
	if err != nil {
		t.Fatalf("getOrCreateVolume none failed: %v", err)
	}
	noneVolume.stagingMu.Lock()
	nonePackCount := len(noneVolume.packs)
	noneVolume.stagingMu.Unlock()
	if nonePackCount == 0 {
		t.Fatal("BLOB_DURABILITY_NONE local pack was unexpectedly evicted")
	}

	// Re-read via both ReadFile and GetBlob after eviction pass.
	readAfterEvict, err := server.ReadFile(ctx, &pb.ReadFileRequest{
		VolumeId: noneVolumeID,
		Inode:    inodeID,
		Offset:   0,
		Size:     int64(len(payload)),
	})
	if err != nil || readAfterEvict.GetError() != 0 || !bytes.Equal(readAfterEvict.GetData(), payload) {
		t.Fatalf("ReadFile after eviction failed or mismatched: err=%v code=%d", err, readAfterEvict.GetError())
	}
	if !bytes.Equal(readViaGetBlob(), payload) {
		t.Fatal("GetBlob assembled bytes mismatch after eviction pass")
	}
	if got := backend.packPutCount.Load(); got != 0 {
		t.Fatalf("pack PutObject calls after eviction = %d, want 0", got)
	}
}

func TestBlobDurabilityNone_DeleteVolumePreservesSharedDurableBlob(t *testing.T) {
	ctx := t.Context()
	const durableVolumeID = "vol-shared-durable"
	const noneVolumeID = "vol-shared-none"

	server := NewTestServer(t, NewMemoryBackend())
	csiController := NewCSIController(server)

	createVolume := func(volumeID string, parameters map[string]string) {
		t.Helper()
		if _, err := csiController.CreateVolume(ctx, &csi.CreateVolumeRequest{
			Name: volumeID,
			VolumeCapabilities: []*csi.VolumeCapability{
				{AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER}},
			},
			Parameters: parameters,
		}); err != nil {
			t.Fatalf("CreateVolume(%s) failed: %v", volumeID, err)
		}
	}

	writeAndFsync := func(volumeID, name string, data []byte) uint64 {
		t.Helper()
		createResponse, err := server.CreateFile(ctx, &pb.CreateFileRequest{
			VolumeId:    volumeID,
			ParentInode: 1,
			Name:        name,
			Mode:        0644,
		})
		if err != nil || createResponse.GetError() != 0 {
			t.Fatalf("CreateFile(%s, %s) failed: err=%v code=%d", volumeID, name, err, createResponse.GetError())
		}
		inodeID := createResponse.GetAttr().GetInode().GetIno()
		writeResponse, err := server.WriteFile(ctx, &pb.WriteFileRequest{
			VolumeId: volumeID,
			Inode:    inodeID,
			Offset:   0,
			Data:     data,
		})
		if err != nil || writeResponse.GetError() != 0 {
			t.Fatalf("WriteFile(%s, %s) failed: err=%v code=%d", volumeID, name, err, writeResponse.GetError())
		}
		fsyncResponse, err := server.Fsync(ctx, &pb.FsyncRequest{
			VolumeId: volumeID,
			Inode:    inodeID,
			Blocking: true,
		})
		if err != nil || fsyncResponse.GetError() != 0 {
			t.Fatalf("Fsync(%s, %s) failed: err=%v code=%d", volumeID, name, err, fsyncResponse.GetError())
		}
		return inodeID
	}

	createVolume(durableVolumeID, map[string]string{"blob-durability": "object-store"})
	createVolume(noneVolumeID, map[string]string{"blob-durability": "none"})

	const chunkSize = 64 * 1024
	sharedChunk := bytes.Repeat([]byte{0xAB}, chunkSize)
	uniqueChunk := bytes.Repeat([]byte{0xCD}, chunkSize)
	sharedDigest := sha256.Sum256(sharedChunk)
	uniqueDigest := sha256.Sum256(uniqueChunk)

	// Write the shared chunk to the durable volume first, then write both the
	// shared chunk and a unique chunk to the NONE volume so RegisterLocalPack
	// overwrites shaToLocation[sharedSHA] with the NONE volume's ephemeral pack.
	durableInode := writeAndFsync(durableVolumeID, "shared.bin", sharedChunk)
	nonePayload := append(append([]byte(nil), sharedChunk...), uniqueChunk...)
	_ = writeAndFsync(noneVolumeID, "ephemeral.bin", nonePayload)

	// Delete the NONE volume, closing it and removing its local-only pack from blobStore.
	if _, err := server.DeleteVolume(ctx, &pb.DeleteVolumeRequest{VolumeId: noneVolumeID}); err != nil {
		t.Fatalf("DeleteVolume(%s) failed: %v", noneVolumeID, err)
	}

	// Fallback GetBlob without a pack-time hint must still serve the shared chunk from the durable volume.
	sharedStream := &testGetBlobServer{ctx: ctx}
	if err := server.GetBlob(&pb.GetBlobRequest{Sha256: sharedDigest[:]}, sharedStream); err != nil {
		t.Fatalf("GetBlob(shared) without pack-time hint failed after deleting NONE volume: %v", err)
	}
	if !bytes.Equal(bytes.Join(sharedStream.chunks, nil), sharedChunk) {
		t.Fatal("GetBlob(shared) returned mismatched bytes")
	}

	// Durable volume ReadFile must also continue serving the shared chunk.
	readResponse, err := server.ReadFile(ctx, &pb.ReadFileRequest{
		VolumeId: durableVolumeID,
		Inode:    durableInode,
		Offset:   0,
		Size:     int64(len(sharedChunk)),
	})
	if err != nil || readResponse.GetError() != 0 || !bytes.Equal(readResponse.GetData(), sharedChunk) {
		t.Fatalf("ReadFile(durable) failed or mismatched: err=%v code=%d", err, readResponse.GetError())
	}

	// A blob unique to the deleted NONE volume must return codes.NotFound (not codes.Internal).
	uniqueStream := &testGetBlobServer{ctx: ctx}
	err = server.GetBlob(&pb.GetBlobRequest{Sha256: uniqueDigest[:]}, uniqueStream)
	if status.Code(err) != codes.NotFound {
		t.Fatalf("GetBlob(unique) code = %v, want NotFound (err=%v)", status.Code(err), err)
	}
}

func TestBlobDurabilityNone_CreateSnapshotUploadsAndRestores(t *testing.T) {
	ctx := t.Context()
	const volumeID = "vol-none-snapshot"
	const cloneVolumeID = "vol-none-snapshot-clone"

	backend := NewMemoryBackend()
	server1 := NewTestServer(t, backend, WithServerMetadataDir(t.TempDir()))
	csiController := NewCSIController(server1)
	if _, err := csiController.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name: volumeID,
		VolumeCapabilities: []*csi.VolumeCapability{
			{AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER}},
		},
		Parameters: map[string]string{"blob-durability": "none"},
	}); err != nil {
		t.Fatalf("CreateVolume(none) failed: %v", err)
	}
	volume1, err := server1.getOrCreateVolume(ctx, volumeID)
	if err != nil {
		t.Fatalf("getOrCreateVolume failed: %v", err)
	}
	// Lower maxPackBytes so multi-chunk writes trigger eager async sealing
	// (sealNonePackAsyncLocked) alongside an open local pack.
	volume1.stagingMu.Lock()
	volume1.limits.maxPackBytes = 128 * 1024
	volume1.stagingMu.Unlock()

	inlinePayload := []byte("inline snapshot data")
	if createResp, err := testCreateFile(ctx, server1, volumeID, "/inline.txt", 0644, inlinePayload, 0, 0); err != nil || createResp.GetError() != 0 {
		t.Fatalf("CreateFile(/inline.txt) failed: err=%v code=%d", err, createResp.GetError())
	}

	putBlobsPayload := makeIncompressiblePayload(96*1024, 610)
	if createResp, err := testCreateFile(ctx, server1, volumeID, "/putblobs.bin", 0644, putBlobsPayload, 0, 0); err != nil || createResp.GetError() != 0 {
		t.Fatalf("CreateFile(/putblobs.bin) failed: err=%v code=%d", err, createResp.GetError())
	}

	// Write enough incompressible chunks without calling Fsync so both an eagerly
	// sealed pack (async) and an open local pack hold live data before CreateSnapshot.
	openPackPayload := makeIncompressiblePayload(256*1024, 620)
	openFileResp, err := testCreateFile(ctx, server1, volumeID, "/openpack.bin", 0644, nil, 0, 0)
	if err != nil || openFileResp.GetError() != 0 {
		t.Fatalf("CreateFile(/openpack.bin) failed: err=%v code=%d", err, openFileResp.GetError())
	}
	openFileInode := openFileResp.GetAttr().GetInode().GetIno()
	if writeResp, err := server1.WriteFile(ctx, &pb.WriteFileRequest{
		VolumeId: volumeID,
		Inode:    openFileInode,
		Offset:   0,
		Data:     openPackPayload,
	}); err != nil || writeResp.GetError() != 0 {
		t.Fatalf("WriteFile(/openpack.bin) failed: err=%v code=%d", err, writeResp.GetError())
	}

	// Normal writes must not upload any packs to object storage before CreateSnapshot.
	if packCount := countVolumePacksInBackend(t, ctx, backend, volumeID); packCount != 0 {
		t.Fatalf("backend pack count before CreateSnapshot = %d, want 0", packCount)
	}

	snapResp, err := server1.CreateSnapshot(ctx, &pb.CreateSnapshotRequest{
		VolumeId: volumeID,
		Name:     "snap-1",
	})
	if err != nil {
		t.Fatalf("CreateSnapshot(snap-1) failed: %v", err)
	}
	if snapResp.GetSnapshotName() != "snap-1" {
		t.Fatalf("CreateSnapshot name = %q, want %q", snapResp.GetSnapshotName(), "snap-1")
	}

	uploadedPacksAfterSnap1 := countVolumePacksInBackend(t, ctx, backend, volumeID)
	if uploadedPacksAfterSnap1 < 2 {
		t.Fatalf("backend pack count after CreateSnapshot = %d, want >= 2", uploadedPacksAfterSnap1)
	}
	if server1.Stats().LocalPackCacheBytes <= 0 {
		t.Fatal("expected uploaded snapshot packs to be tracked in LocalPackCacheBytes")
	}

	// A second snapshot with no new writes must not re-upload already-uploaded packs.
	if _, err := server1.CreateSnapshot(ctx, &pb.CreateSnapshotRequest{
		VolumeId: volumeID,
		Name:     "snap-2",
	}); err != nil {
		t.Fatalf("CreateSnapshot(snap-2) failed: %v", err)
	}
	if packCount := countVolumePacksInBackend(t, ctx, backend, volumeID); packCount != uploadedPacksAfterSnap1 {
		t.Fatalf("backend pack count after second snapshot without writes = %d, want %d", packCount, uploadedPacksAfterSnap1)
	}

	// Post-snapshot writes remain local-only even across Fsync and FlushAll.
	postSnapPayload := makeIncompressiblePayload(96*1024, 630)
	postSnapInode := createWriteAndFsyncFile(t, ctx, server1, volumeID, "/after-snap.bin", postSnapPayload)
	if err := server1.FlushAll(ctx); err != nil {
		t.Fatalf("FlushAll after snapshot failed: %v", err)
	}
	if packCount := countVolumePacksInBackend(t, ctx, backend, volumeID); packCount != uploadedPacksAfterSnap1 {
		t.Fatalf("backend pack count after post-snapshot Fsync+FlushAll = %d, want %d", packCount, uploadedPacksAfterSnap1)
	}

	// Pack cache eviction may evict uploaded snapshot packs (backed by object
	// storage) while keeping un-uploaded post-snapshot packLocalOnly packs intact.
	setLocalPackCacheTargetBytesForTest(server1, 1)
	server1.runPackCacheEvictionPass(ctx)
	if got := server1.Stats().LocalPackCacheBytes; got != 0 {
		t.Fatalf("LocalPackCacheBytes after eviction pass = %d, want 0", got)
	}
	assertReadFileMatches(t, ctx, server1, volumeID, openFileInode, openPackPayload)
	assertReadFileMatches(t, ctx, server1, volumeID, postSnapInode, postSnapPayload)

	// Overwrite /openpack.bin and verify RestoreSnapshot restores snap-1 bytes from object storage.
	overwrittenPayload := makeIncompressiblePayload(64*1024, 640)
	if writeResp, err := server1.WriteFile(ctx, &pb.WriteFileRequest{
		VolumeId: volumeID,
		Inode:    openFileInode,
		Offset:   0,
		Data:     overwrittenPayload,
	}); err != nil || writeResp.GetError() != 0 {
		t.Fatalf("overwrite WriteFile(/openpack.bin) failed: err=%v code=%d", err, writeResp.GetError())
	}
	if _, err := server1.RestoreSnapshot(ctx, &pb.RestoreSnapshotRequest{
		VolumeId:     volumeID,
		SnapshotName: "snap-1",
	}); err != nil {
		t.Fatalf("RestoreSnapshot(snap-1) failed: %v", err)
	}
	assertReadFileMatches(t, ctx, server1, volumeID, openFileInode, openPackPayload)

	if err := server1.Close(); err != nil {
		t.Fatalf("server1.Close failed: %v", err)
	}

	// Open a fresh controller with an empty local metadata directory so all
	// metadata and blobs must come from object storage.
	server2 := NewTestServer(t, backend, WithServerMetadataDir(t.TempDir()))
	if err := server2.CreateVolumeFromSnapshot(ctx, cloneVolumeID, volumeID, "snap-1"); err != nil {
		t.Fatalf("CreateVolumeFromSnapshot failed: %v", err)
	}

	verifyFile := func(targetVolume, filePath string, want []byte) {
		t.Helper()
		readResp, err := testReadFile(ctx, server2, targetVolume, filePath, 0, int64(len(want))+1024)
		if err != nil || readResp.GetError() != 0 {
			t.Fatalf("ReadFile(%s, %s) failed: err=%v code=%d", targetVolume, filePath, err, readResp.GetError())
		}
		if !bytes.Equal(readResp.GetData(), want) {
			t.Fatalf("ReadFile(%s, %s) mismatch: got %d bytes, want %d bytes", targetVolume, filePath, len(readResp.GetData()), len(want))
		}
	}

	verifyFile(cloneVolumeID, "/inline.txt", inlinePayload)
	verifyFile(cloneVolumeID, "/putblobs.bin", putBlobsPayload)
	verifyFile(cloneVolumeID, "/openpack.bin", openPackPayload)

	verifyFile(volumeID, "/inline.txt", inlinePayload)
	verifyFile(volumeID, "/putblobs.bin", putBlobsPayload)
	verifyFile(volumeID, "/openpack.bin", openPackPayload)
}

func TestBlobDurabilityNone_CreateSnapshotUploadCancelAndRetry(t *testing.T) {
	ctx := t.Context()
	const volumeID = "vol-none-snapshot-retry"

	backend := newBlockingPackPutBackend()
	defer backend.unblockPackPuts()
	server1 := NewTestServer(t, backend, WithServerMetadataDir(t.TempDir()))
	csiController := NewCSIController(server1)
	if _, err := csiController.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name: volumeID,
		VolumeCapabilities: []*csi.VolumeCapability{
			{AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER}},
		},
		Parameters: map[string]string{"blob-durability": "none"},
	}); err != nil {
		t.Fatalf("CreateVolume(none) failed: %v", err)
	}
	volume1, err := server1.getOrCreateVolume(ctx, volumeID)
	if err != nil {
		t.Fatalf("getOrCreateVolume failed: %v", err)
	}

	payload := makeIncompressiblePayload(128*1024, 650)
	createResp, err := testCreateFile(ctx, server1, volumeID, "/retry.bin", 0644, nil, 0, 0)
	if err != nil || createResp.GetError() != 0 {
		t.Fatalf("CreateFile failed: err=%v code=%d", err, createResp.GetError())
	}
	inodeID := createResp.GetAttr().GetInode().GetIno()
	if writeResp, err := server1.WriteFile(ctx, &pb.WriteFileRequest{
		VolumeId: volumeID,
		Inode:    inodeID,
		Offset:   0,
		Data:     payload,
	}); err != nil || writeResp.GetError() != 0 {
		t.Fatalf("WriteFile failed: err=%v code=%d", err, writeResp.GetError())
	}

	backend.blockPackPuts()
	cancelCtx, cancel := context.WithCancel(ctx)
	cancelDone := make(chan error, 1)
	go func() {
		_, snapErr := volume1.CreateSnapshot(cancelCtx, "snap-retry")
		cancelDone <- snapErr
	}()

	backend.waitForPackPutEntered(t)
	snapshotPrefix := "streams/" + volume1.StreamID().String() + "/snapshots/"
	for entry, listErr := range backend.ListObjects(ctx, "", snapshotPrefix) {
		if listErr != nil {
			t.Fatalf("ListObjects(%q) failed: %v", snapshotPrefix, listErr)
		}
		t.Fatalf("snapshot object %q published before pack upload completed", entry.Key)
	}

	cancel()
	select {
	case snapErr := <-cancelDone:
		if !errors.Is(snapErr, context.Canceled) {
			t.Fatalf("cancelled CreateSnapshot err = %v, want wrapping context.Canceled", snapErr)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for cancelled CreateSnapshot to return")
	}

	if got := server1.Stats().LocalPackCacheBytes; got != 0 {
		t.Fatalf("LocalPackCacheBytes after failed CreateSnapshot = %d, want 0", got)
	}
	pointers, err := volume1.ListSnapshots(ctx)
	if err != nil {
		t.Fatalf("ListSnapshots failed: %v", err)
	}
	if len(pointers) != 0 {
		t.Fatalf("ListSnapshots count after cancelled CreateSnapshot = %d, want 0", len(pointers))
	}
	// The file must remain readable locally after the cancelled snapshot attempt.
	assertReadFileMatches(t, ctx, server1, volumeID, inodeID, payload)

	// Unblock uploads and retry CreateSnapshot with the same name.
	backend.unblockPackPuts()
	if snapName, err := volume1.CreateSnapshot(ctx, "snap-retry"); err != nil {
		t.Fatalf("retry CreateSnapshot(snap-retry) failed: %v", err)
	} else if snapName != "snap-retry" {
		t.Fatalf("retry CreateSnapshot name = %q, want %q", snapName, "snap-retry")
	}
	if packCount := countVolumePacksInBackend(t, ctx, backend, volumeID); packCount != 1 {
		t.Fatalf("backend pack count after retry CreateSnapshot = %d, want 1", packCount)
	}
	if err := server1.Close(); err != nil {
		t.Fatalf("server1.Close failed: %v", err)
	}

	server2 := NewTestServer(t, backend, WithServerMetadataDir(t.TempDir()))
	assertReadFileMatches(t, ctx, server2, volumeID, inodeID, payload)
}
