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
	"io"
	"iter"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/blob"
	"github.com/gke-labs/in-cluster-storage/pkg/objectstore"
	"github.com/gke-labs/in-cluster-storage/pkg/objectstore/inmemorystorage"
	"github.com/gke-labs/in-cluster-storage/pkg/sds"
	"github.com/gke-labs/in-cluster-storage/pkg/wal/buffer/buffertest"
	walclient "github.com/gke-labs/in-cluster-storage/pkg/wal/client"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type faultyRootApplyIndex struct {
	sds.LocalIndex
	failApply atomic.Bool
}

func (f *faultyRootApplyIndex) ApplyBatch(ctx context.Context, changes []sds.Change) error {
	if f.failApply.Load() {
		return errors.New("injected apply batch failure")
	}
	return f.LocalIndex.ApplyBatch(ctx, changes)
}

type faultyRootApplyFactory struct {
	sds.IndexFactory
	idx *faultyRootApplyIndex
}

func (f *faultyRootApplyFactory) NewEmpty(ctx context.Context, streamID string, dir string) (sds.LocalIndex, error) {
	inner, err := f.IndexFactory.NewEmpty(ctx, streamID, dir)
	if err != nil {
		return nil, err
	}
	f.idx.LocalIndex = inner
	return f.idx, nil
}

func (f *faultyRootApplyFactory) OpenLocal(ctx context.Context, streamID string, dir string) (sds.LocalIndex, bool, error) {
	inner, found, err := f.IndexFactory.OpenLocal(ctx, streamID, dir)
	if err != nil || !found {
		return nil, found, err
	}
	f.idx.LocalIndex = inner
	return f.idx, true, nil
}

func openTestStream(t testing.TB, volID string) walclient.Stream {
	t.Helper()
	bt, _ := buffertest.Start(t.Context(), t)
	s, err := walclient.Open(t.Context(), t.TempDir(), StreamIDForVolume(volID), bt.Target,
		walclient.WithGRPCClient(bt.Client),
		walclient.WithDialOptions(bt.DialOpts...),
		walclient.WithoutFsync(),
	)
	if err != nil {
		t.Fatalf("failed to open test stream: %v", err)
	}
	return s
}

func TestRegression_RootInodeInitFailure(t *testing.T) {
	baseFactory, err := sds.GetIndexFactory("memory")
	if err != nil {
		t.Fatalf("GetIndexFactory failed: %v", err)
	}

	faultyIdx := &faultyRootApplyIndex{}
	faultyIdx.failApply.Store(true)
	factory := &faultyRootApplyFactory{IndexFactory: baseFactory, idx: faultyIdx}

	// 1. Root inode initialization fails during load.
	vol, err := NewVolume("test-vol-root-fail", NewMemoryBackend(), NewEventBroadcaster(),
		WithStream(openTestStream(t, "test-vol-root-fail")),
		WithIndexFactory(factory),
		WithLocalStorageDir(t.TempDir()),
	)
	if err == nil {
		err = vol.LoadFromBackend(t.Context())
		if vol != nil {
			_ = vol.Close()
		}
	}
	if err == nil {
		t.Fatal("expected root inode creation to fail, got nil")
	}

	// 2. loadFromBackendMetadataLocked should also fail when root inode initialization fails.
	faultyIdx.failApply.Store(false)
	volSuccess, err := NewVolume("test-vol-root-reload", NewMemoryBackend(), NewEventBroadcaster(),
		WithStream(openTestStream(t, "test-vol-root-reload")),
		WithIndexFactory(factory),
		WithLocalStorageDir(t.TempDir()),
	)
	if err != nil {
		t.Fatalf("expected NewVolume to succeed when failApply is false, got: %v", err)
	}
	defer volSuccess.Close()

	// Clear metadataView to simulate empty uninitialized reload and activate failure
	volSuccess.mu.Lock()
	volSuccess.metadataView = nil
	faultyIdx.failApply.Store(true)
	err = volSuccess.loadFromBackendMetadataLocked(t.Context())
	volSuccess.mu.Unlock()
	if err == nil {
		t.Fatal("expected loadFromBackendMetadataLocked to fail when root inode creation fails, got nil")
	}
}

type faultyChunkScanIndex struct {
	sds.LocalIndex
	failChunkScan atomic.Bool
}

func (f *faultyChunkScanIndex) Scan(ctx context.Context, typeName string, prefix []byte) iter.Seq2[proto.Message, error] {
	if f.failChunkScan.Load() && typeName == "objectfs.v1alpha1.FileChunk" {
		return func(yield func(proto.Message, error) bool) {
			yield(nil, errors.New("injected FileChunk scan failure"))
		}
	}
	return f.LocalIndex.Scan(ctx, typeName, prefix)
}

type faultyChunkScanFactory struct {
	sds.IndexFactory
	idx *faultyChunkScanIndex
}

func (f *faultyChunkScanFactory) NewEmpty(ctx context.Context, streamID string, dir string) (sds.LocalIndex, error) {
	inner, err := f.IndexFactory.NewEmpty(ctx, streamID, dir)
	if err != nil {
		return nil, err
	}
	f.idx.LocalIndex = inner
	return f.idx, nil
}

func (f *faultyChunkScanFactory) OpenLocal(ctx context.Context, streamID string, dir string) (sds.LocalIndex, bool, error) {
	inner, found, err := f.IndexFactory.OpenLocal(ctx, streamID, dir)
	if err != nil || !found {
		return nil, found, err
	}
	f.idx.LocalIndex = inner
	return f.idx, true, nil
}

func TestRegression_ChunkListScanFailure(t *testing.T) {
	ctx := t.Context()
	backend := inmemorystorage.New()

	baseFactory, err := sds.GetIndexFactory("memory")
	if err != nil {
		t.Fatalf("GetIndexFactory failed: %v", err)
	}

	faultyIdx := &faultyChunkScanIndex{}
	factory := &faultyChunkScanFactory{IndexFactory: baseFactory, idx: faultyIdx}

	vol := MustNewVolume(t, "test-vol-chunk-fail", backend, NewEventBroadcaster(),
		WithIndexFactory(factory),
		WithChunkSize(1024),
		WithMetadataCacheDisabled(true),
	)
	defer vol.Close()

	if err := vol.LoadFromBackend(ctx); err != nil {
		t.Fatalf("LoadFromBackend failed: %v", err)
	}

	// Create file with content and flush overlay so chunks are in the index
	data := []byte("hello chunk failure test data")
	attr, err := vol.CreateFile(ctx, &pb.CreateFileRequest{ParentInode: 1, Name: "test.txt", Mode: 0644, InitialContent: data, Uid: 1000, Gid: 1000})
	if err != nil {
		t.Fatalf("CreateFile failed: %v", err)
	}
	ino := attr.GetInode().GetIno()

	if err := vol.FlushOverlay(ctx); err != nil {
		t.Fatalf("FlushOverlay failed: %v", err)
	}

	// Now inject failure on FileChunk scan
	faultyIdx.failChunkScan.Store(true)

	// Attempt to read file; it must fail rather than returning empty/proceeding
	_, _, _, err = vol.ReadFile(ctx, ino, 0, int64(len(data)))
	if err == nil {
		t.Fatal("expected ReadFile to fail when FileChunk scan fails, got nil")
	}
}

type faultyListBackend struct {
	objectstore.Backend
	failList atomic.Bool
}

func (backend *faultyListBackend) ListObjects(ctx context.Context, bucket, prefix string) iter.Seq2[objectstore.ObjectEntry, error] {
	if backend.failList.Load() {
		return func(yield func(objectstore.ObjectEntry, error) bool) {
			yield(objectstore.ObjectEntry{}, errors.New("injected backend list failure"))
		}
	}
	return backend.Backend.ListObjects(ctx, bucket, prefix)
}

func TestRegression_ListVolumesBackendFailure(t *testing.T) {
	ctx := t.Context()
	backend := &faultyListBackend{Backend: inmemorystorage.New()}
	server := NewTestServer(t, backend)

	// ListVolumes succeeds when backend does not fail
	resp, err := server.ListVolumes(ctx, &pb.ListVolumesRequest{})
	if err != nil {
		t.Fatalf("ListVolumes failed unexpectedly: %v", err)
	}
	if resp == nil {
		t.Fatal("expected non-nil response")
	}

	// ListVolumes must surface the error when backend.ListObjects fails
	backend.failList.Store(true)
	_, err = server.ListVolumes(ctx, &pb.ListVolumesRequest{})
	if err == nil {
		t.Fatal("expected ListVolumes to fail when backend.ListObjects fails, got nil")
	}
}

type faultyInodeGetIndex struct {
	sds.LocalIndex
	failInodeGet atomic.Bool
}

func (f *faultyInodeGetIndex) Get(ctx context.Context, typeName string, key sds.Key) (proto.Message, bool, error) {
	if f.failInodeGet.Load() && typeName == "objectfs.v1alpha1.Inode" {
		rootKey := pb.InodeKey(1)
		if !bytes.Equal(key.Bytes(), rootKey.Bytes()) {
			return nil, false, errors.New("injected Inode get failure")
		}
	}
	return f.LocalIndex.Get(ctx, typeName, key)
}

type faultyInodeGetFactory struct {
	sds.IndexFactory
	idx *faultyInodeGetIndex
}

func (f *faultyInodeGetFactory) NewEmpty(ctx context.Context, streamID string, dir string) (sds.LocalIndex, error) {
	inner, err := f.IndexFactory.NewEmpty(ctx, streamID, dir)
	if err != nil {
		return nil, err
	}
	f.idx.LocalIndex = inner
	return f.idx, nil
}

func (f *faultyInodeGetFactory) OpenLocal(ctx context.Context, streamID string, dir string) (sds.LocalIndex, bool, error) {
	inner, found, err := f.IndexFactory.OpenLocal(ctx, streamID, dir)
	if err != nil || !found {
		return nil, found, err
	}
	f.idx.LocalIndex = inner
	return f.idx, true, nil
}

func TestRegression_ReadDirEntryAttrFailure(t *testing.T) {
	ctx := t.Context()
	backend := inmemorystorage.New()

	baseFactory, err := sds.GetIndexFactory("memory")
	if err != nil {
		t.Fatalf("GetIndexFactory failed: %v", err)
	}

	faultyIdx := &faultyInodeGetIndex{}
	factory := &faultyInodeGetFactory{IndexFactory: baseFactory, idx: faultyIdx}

	vol := MustNewVolume(t, "test-vol-readdir-fail", backend, NewEventBroadcaster(),
		WithIndexFactory(factory),
		WithMetadataCacheDisabled(true),
	)
	defer vol.Close()

	if err := vol.LoadFromBackend(ctx); err != nil {
		t.Fatalf("LoadFromBackend failed: %v", err)
	}

	_, err = vol.CreateFile(ctx, &pb.CreateFileRequest{ParentInode: 1, Name: "child.txt", Mode: 0644, InitialContent: []byte("content"), Uid: 1000, Gid: 1000})
	if err != nil {
		t.Fatalf("CreateFile failed: %v", err)
	}

	if err := vol.FlushOverlay(ctx); err != nil {
		t.Fatalf("FlushOverlay failed: %v", err)
	}
	vol.metadataView.ClearCache()

	// ReadDir succeeds before failure injection
	entries, err := vol.ReadDir(ctx, 1)
	if err != nil {
		t.Fatalf("ReadDir failed unexpectedly: %v", err)
	}
	if len(entries) != 1 {
		t.Fatalf("expected 1 entry, got %d", len(entries))
	}

	// Inject error on Inode Get
	faultyIdx.failInodeGet.Store(true)

	// ReadDir must return the error rather than silently omitting entries
	_, err = vol.ReadDir(ctx, 1)
	if err == nil {
		t.Fatal("expected ReadDir to fail when toEntryAttrLocked fails, got nil")
	}
	expectedPrefix := "readdir 1: entry \"child.txt\""
	if !strings.Contains(err.Error(), expectedPrefix) {
		t.Fatalf("expected error containing %q, got: %v", expectedPrefix, err)
	}
}

type faultyPutBackend struct {
	objectstore.Backend
	failPut atomic.Bool
}

func (b *faultyPutBackend) PutObject(ctx context.Context, volumeID, key string, stream blob.ByteStream) (objectstore.ObjectVersion, error) {
	if b.failPut.Load() && !strings.HasPrefix(key, "streams/") {
		return objectstore.ObjectVersion{}, errors.New("injected backend put failure")
	}
	return b.Backend.PutObject(ctx, volumeID, key, stream)
}

func TestRegression_TruncateFilePutBlobsFailure(t *testing.T) {
	ctx := t.Context()
	backend := &faultyPutBackend{Backend: inmemorystorage.New()}

	vol := MustNewVolume(t, "test-vol-truncate-fail", backend, NewEventBroadcaster(),
		WithChunkSize(1024),
	)
	defer vol.Close()

	if err := vol.LoadFromBackend(ctx); err != nil {
		t.Fatalf("LoadFromBackend failed: %v", err)
	}

	// Create file spanning multiple chunks (> maxInlineLen of 4096)
	data := bytes.Repeat([]byte("a"), 10000)
	attr, err := vol.CreateFile(ctx, &pb.CreateFileRequest{ParentInode: 1, Name: "test.txt", Mode: 0644, InitialContent: data, Uid: 1000, Gid: 1000})
	if err != nil {
		t.Fatalf("CreateFile failed: %v", err)
	}
	ino := attr.GetInode().GetIno()

	if err := vol.Fsync(ctx, ino); err != nil {
		t.Fatalf("Fsync failed: %v", err)
	}

	// Now fail backend PutObject during TruncateFile (which uploads the truncated chunk boundary)
	backend.failPut.Store(true)
	defer backend.failPut.Store(false)

	_, err = vol.TruncateFile(ctx, ino, 5500)
	if err == nil {
		t.Fatal("expected TruncateFile to fail when PutBlobs fails, got nil")
	}
}

func TestRegression_CorruptLocalIndexRecovery(t *testing.T) {
	ctx := t.Context()
	backend := inmemorystorage.New()

	baseDir := t.TempDir()
	localDir := filepath.Join(baseDir, "idx")
	if err := os.MkdirAll(localDir, 0755); err != nil {
		t.Fatalf("failed to create local dir: %v", err)
	}
	dbPath := filepath.Join(localDir, "metadata.sqlite")
	// Write garbage into the local index SQLite file so OpenLocal fails
	if err := os.WriteFile(dbPath, []byte("garbage not a valid sqlite database header"), 0644); err != nil {
		t.Fatalf("failed to write corrupt db: %v", err)
	}

	vol, err := NewVolume("test-vol-corrupt-idx", backend, NewEventBroadcaster(),
		WithLocalStorageDir(localDir),
		WithStream(openTestStream(t, "test-vol-corrupt-idx")),
	)
	if err != nil {
		t.Fatalf("expected volume to start successfully despite corrupt local index, got: %v", err)
	}
	defer vol.Close()
	if err := vol.LoadFromBackend(ctx); err != nil {
		t.Fatalf("LoadFromBackend failed: %v", err)
	}

	// Verify volume came up and is functional
	entries, err := vol.ReadDir(ctx, 1)
	if err != nil {
		t.Fatalf("ReadDir failed: %v", err)
	}
	if len(entries) != 0 {
		t.Fatalf("expected empty directory, got %d entries", len(entries))
	}

	// Verify the corrupt directory was renamed aside to a .corrupt-* path
	matches, err := filepath.Glob(filepath.Join(baseDir, "idx.corrupt-*"))
	if err != nil || len(matches) == 0 {
		t.Fatalf("expected corrupt directory to be renamed to idx.corrupt-*, found matches: %v", matches)
	}
}

func TestRegression_ShutdownFlushFailureSurfacedInClose(t *testing.T) {
	ctx := t.Context()
	backend := &faultyPutBackend{Backend: inmemorystorage.New()}
	server := NewTestServer(t, backend, WithServerSyncTimeout(1*time.Second))

	volumeID := "test-vol-shutdown-flush"
	vol := mustCreateVolume(t, server, volumeID)

	// Create a file to ensure there is state that needs flushing
	_, err := vol.CreateFile(ctx, &pb.CreateFileRequest{ParentInode: 1, Name: "test.txt", Mode: 0644, InitialContent: []byte("data"), Uid: 1000, Gid: 1000})
	if err != nil {
		t.Fatalf("CreateFile failed: %v", err)
	}

	// Start periodic flush
	server.StartPeriodicFlush(ctx, 1*time.Hour)

	// Inject backend failure
	backend.failPut.Store(true)

	// Close must return error so controller exits non-zero on failed final flush
	if err := server.Close(); err == nil {
		t.Fatal("expected server.Close() to fail when final flush fails, got nil")
	}
}

type failingCloseStream struct {
	walclient.Stream
	closeErr error
}

func (s *failingCloseStream) Close() error {
	return s.closeErr
}

func TestServer_Close_ReturnsAllErrorsJoined(t *testing.T) {
	volumeA := &Volume{
		stream: &failingCloseStream{closeErr: errors.New("volume a close failed")},
	}
	volumeA.syncCond = sync.NewCond(&volumeA.stagingMu)

	volumeB := &Volume{
		stream: &failingCloseStream{closeErr: errors.New("volume b close failed")},
	}
	volumeB.syncCond = sync.NewCond(&volumeB.stagingMu)

	server := &Server{
		volumes: map[string]*Volume{
			"vol-a": volumeA,
			"vol-b": volumeB,
		},
	}

	err := server.Close()
	if err == nil {
		t.Fatal("expected server.Close() to fail, got nil")
	}
	if !strings.Contains(err.Error(), "volume a close failed") {
		t.Errorf("expected error to contain %q, got: %v", "volume a close failed", err)
	}
	if !strings.Contains(err.Error(), "volume b close failed") {
		t.Errorf("expected error to contain %q, got: %v", "volume b close failed", err)
	}

	if err := server.Close(); err != nil {
		t.Errorf("expected subsequent server.Close() to return nil, got: %v", err)
	}
}

type snapshotFaultBackend struct {
	objectstore.Backend
	failList atomic.Bool
	failGet  atomic.Bool
}

func (b *snapshotFaultBackend) ListObjects(ctx context.Context, volumeID, prefix string) iter.Seq2[objectstore.ObjectEntry, error] {
	if b.failList.Load() {
		return func(yield func(objectstore.ObjectEntry, error) bool) {
			yield(objectstore.ObjectEntry{}, fmt.Errorf("injected list failure: %w", objectstore.ErrUnavailable))
		}
	}
	return b.Backend.ListObjects(ctx, volumeID, prefix)
}

func (b *snapshotFaultBackend) GetObject(ctx context.Context, volumeID, key string, offset, length int64, writer io.Writer) (objectstore.ObjectVersion, error) {
	if b.failGet.Load() {
		return objectstore.ObjectVersion{}, fmt.Errorf("injected get failure: %w", objectstore.ErrUnavailable)
	}
	return b.Backend.GetObject(ctx, volumeID, key, offset, length, writer)
}

func TestVolumeLoad_SnapshotErrors(t *testing.T) {
	cases := []struct {
		name     string
		failList bool
		failGet  bool
	}{
		{name: "list_unavailable", failList: true},
		{name: "read_unavailable", failGet: true},
	}

	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			ctx := t.Context()
			backend := &snapshotFaultBackend{Backend: inmemorystorage.New()}
			volumeID := "test-vol-snapshot-" + testCase.name
			wantContent := []byte("snapshot content for " + testCase.name)

			writerServer := NewTestServer(t, backend)
			writerVolume := mustCreateVolume(t, writerServer, volumeID)
			if _, err := writerVolume.CreateFile(ctx, &pb.CreateFileRequest{ParentInode: 1, Name: "hello.txt", Mode: 0644, InitialContent: wantContent}); err != nil {
				t.Fatalf("CreateFile failed: %v", err)
			}
			if _, err := writerVolume.CreateSnapshot(ctx, "snap-1"); err != nil {
				t.Fatalf("CreateSnapshot failed: %v", err)
			}
			if err := writerServer.Close(); err != nil {
				t.Fatalf("writerServer.Close failed: %v", err)
			}

			readerServer := NewTestServer(t, backend)

			backend.failList.Store(testCase.failList)
			backend.failGet.Store(testCase.failGet)

			_, err := readerServer.GetVolume(volumeID)
			if !errors.Is(err, objectstore.ErrUnavailable) {
				t.Fatalf("expected GetVolume error wrapping ErrUnavailable, got: %v", err)
			}

			readerServer.mu.Lock()
			_, cached := readerServer.volumes[volumeID]
			readerServer.mu.Unlock()
			if cached {
				t.Fatal("expected volume not to be cached after failed load")
			}

			backend.failList.Store(false)
			backend.failGet.Store(false)

			volume, err := readerServer.GetVolume(volumeID)
			if err != nil {
				t.Fatalf("GetVolume after store recovery failed: %v", err)
			}
			fileAttributes, err := volume.Lookup(ctx, 1, "hello.txt")
			if err != nil {
				t.Fatalf("Lookup after recovery failed: %v", err)
			}
			gotContent, _, _, err := volume.ReadFile(ctx, fileAttributes.GetInode().GetIno(), 0, int64(len(wantContent)))
			if err != nil {
				t.Fatalf("ReadFile after recovery failed: %v", err)
			}
			if !bytes.Equal(gotContent, wantContent) {
				t.Fatalf("content mismatch: got %q, want %q", gotContent, wantContent)
			}

			backend.failList.Store(testCase.failList)
			backend.failGet.Store(testCase.failGet)
			rebuiltIndex, _, err := volume.rebuildIndex(ctx)
			if rebuiltIndex != nil {
				_ = rebuiltIndex.Close()
			}
			backend.failList.Store(false)
			backend.failGet.Store(false)
			if !errors.Is(err, objectstore.ErrUnavailable) {
				t.Fatalf("expected rebuildIndex error wrapping ErrUnavailable, got: %v", err)
			}
		})
	}
}

type snapshotSyncFaultBackend struct {
	objectstore.Backend
	failPackPut  atomic.Bool
	snapshotPuts atomic.Int32
}

func (b *snapshotSyncFaultBackend) PutObject(ctx context.Context, volumeID, key string, stream blob.ByteStream) (objectstore.ObjectVersion, error) {
	if strings.HasPrefix(key, "streams/") && strings.Contains(key, "/snapshots/") {
		b.snapshotPuts.Add(1)
	}
	if b.failPackPut.Load() && !strings.HasPrefix(key, "streams/") {
		return objectstore.ObjectVersion{}, fmt.Errorf("injected pack upload failure: %w", objectstore.ErrUnavailable)
	}
	return b.Backend.PutObject(ctx, volumeID, key, stream)
}

func TestCreateSnapshot_FailsWhenSyncUploadFails(t *testing.T) {
	ctx := t.Context()
	backend := &snapshotSyncFaultBackend{Backend: inmemorystorage.New()}
	server := NewTestServer(t, backend, WithServerSyncCoalesceWindow(10*time.Minute))

	volumeID := "test-vol-create-snapshot-sync-fail"
	volume := mustCreateVolume(t, server, volumeID)

	fileAttributes, err := volume.CreateFile(ctx, &pb.CreateFileRequest{
		ParentInode: 1,
		Name:        "staged.bin",
		Mode:        0644,
	})
	if err != nil {
		t.Fatalf("CreateFile failed: %v", err)
	}
	inodeID := fileAttributes.GetInode().GetIno()

	wantContent := bytes.Repeat([]byte("staged-snapshot-data"), 512)
	if _, _, _, _, err := volume.WriteFileWithEpoch(ctx, inodeID, 0, wantContent, pb.WriteMode_LAZY); err != nil {
		t.Fatalf("WriteFileWithEpoch failed: %v", err)
	}
	if staged := volume.StagedBytes(); staged <= 0 {
		t.Fatalf("expected staged bytes > 0 before snapshot, got %d", staged)
	}

	backend.failPackPut.Store(true)
	t.Cleanup(func() {
		backend.failPackPut.Store(false)
	})

	if _, err := volume.CreateSnapshot(ctx, "snap-outage-vol"); !errors.Is(err, objectstore.ErrUnavailable) {
		t.Fatalf("expected Volume.CreateSnapshot error wrapping ErrUnavailable during upload outage, got: %v", err)
	}

	if _, err := server.CreateSnapshot(ctx, &pb.CreateSnapshotRequest{
		VolumeId: volumeID,
		Name:     "snap-outage-rpc",
	}); status.Code(err) != codes.Internal {
		t.Fatalf("expected Server.CreateSnapshot status %v during upload outage, got %v (err=%v)", codes.Internal, status.Code(err), err)
	}

	if puts := backend.snapshotPuts.Load(); puts != 0 {
		t.Fatalf("expected 0 snapshot object uploads while sync failed, got %d", puts)
	}
	snapshotPrefix := fmt.Sprintf("streams/%s/snapshots/", volume.StreamID().String())
	var objects []objectstore.ObjectEntry
	for object, err := range backend.ListObjects(ctx, "", snapshotPrefix) {
		if err != nil {
			t.Fatalf("ListObjects(%q) failed: %v", snapshotPrefix, err)
		}
		objects = append(objects, object)
	}
	if len(objects) != 0 {
		t.Fatalf("expected no published snapshot objects while sync failed, got %d", len(objects))
	}
	pointers, err := volume.ListSnapshots(ctx)
	if err != nil {
		t.Fatalf("ListSnapshots failed: %v", err)
	}
	if len(pointers) != 0 {
		t.Fatalf("expected no recorded snapshot pointers while sync failed, got %d", len(pointers))
	}
	if staged := volume.StagedBytes(); staged <= 0 {
		t.Fatalf("expected staged bytes to remain > 0 after failed snapshot sync, got %d", staged)
	}

	backend.failPackPut.Store(false)

	snapshotResponse, err := server.CreateSnapshot(ctx, &pb.CreateSnapshotRequest{
		VolumeId: volumeID,
		Name:     "snap-after-recovery",
	})
	if err != nil {
		t.Fatalf("Server.CreateSnapshot after recovery failed: %v", err)
	}
	if snapshotResponse.GetSnapshotName() != "snap-after-recovery" {
		t.Fatalf("snapshot name = %q, want %q", snapshotResponse.GetSnapshotName(), "snap-after-recovery")
	}
	if staged := volume.StagedBytes(); staged != 0 {
		t.Fatalf("expected 0 staged bytes after recovered snapshot, got %d", staged)
	}
	if puts := backend.snapshotPuts.Load(); puts != 1 {
		t.Fatalf("expected 1 snapshot object upload after recovery, got %d", puts)
	}
	pointers, err = volume.ListSnapshots(ctx)
	if err != nil {
		t.Fatalf("ListSnapshots after recovery failed: %v", err)
	}
	if len(pointers) != 1 || pointers[0].GetName() != "snap-after-recovery" {
		t.Fatalf("expected single snapshot pointer %q after recovery, got %v", "snap-after-recovery", pointers)
	}

	clonedVolumeID := "test-vol-create-snapshot-sync-clone"
	if err := server.CreateVolumeFromSnapshot(ctx, clonedVolumeID, volumeID, "snap-after-recovery"); err != nil {
		t.Fatalf("CreateVolumeFromSnapshot failed: %v", err)
	}
	clonedVolume, err := server.GetVolume(clonedVolumeID)
	if err != nil {
		t.Fatalf("server.GetVolume(%q) failed: %v", clonedVolumeID, err)
	}
	clonedAttributes, err := clonedVolume.Lookup(ctx, 1, "staged.bin")
	if err != nil {
		t.Fatalf("clonedVolume.Lookup failed: %v", err)
	}
	gotContent, _, _, err := clonedVolume.ReadFile(ctx, clonedAttributes.GetInode().GetIno(), 0, int64(len(wantContent)))
	if err != nil {
		t.Fatalf("clonedVolume.ReadFile failed: %v", err)
	}
	if !bytes.Equal(gotContent, wantContent) {
		t.Fatalf("cloned snapshot content mismatch: got %d bytes, want %d bytes", len(gotContent), len(wantContent))
	}
}
