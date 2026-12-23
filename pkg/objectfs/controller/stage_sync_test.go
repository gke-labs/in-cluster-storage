// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package controller

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"iter"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/blob"
	"github.com/gke-labs/in-cluster-storage/pkg/wal"
	walclient "github.com/gke-labs/in-cluster-storage/pkg/wal/client"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type recordingBackend struct {
	ObjectStorageBackend
	mu           sync.Mutex
	packKeys     []string
	packGetCalls int
	failPut      bool
	gateEntered  chan struct{}
	gateRelease  chan struct{}
}

func newRecordingBackend(base ObjectStorageBackend) *recordingBackend {
	return &recordingBackend{
		ObjectStorageBackend: base,
	}
}

func (b *recordingBackend) GetObject(ctx context.Context, volumeID, key string, offset, length int64, writer io.Writer) (blob.ObjectVersion, error) {
	b.mu.Lock()
	if strings.HasSuffix(key, ".pack") {
		b.packGetCalls++
	}
	b.mu.Unlock()
	return b.ObjectStorageBackend.GetObject(ctx, volumeID, key, offset, length, writer)
}

// setGate configures channels to pause pack uploads at the storage boundary.
// gateEntered must be a buffered channel of capacity at least one so the
// arrival signal cannot be lost if the test goroutine has not yet reached its
// receive.
func (b *recordingBackend) setGate(gateEntered, gateRelease chan struct{}) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.gateEntered = gateEntered
	b.gateRelease = gateRelease
}

func (b *recordingBackend) PutObject(ctx context.Context, volumeID, key string, stream blob.ByteStream) (blob.ObjectVersion, error) {
	b.mu.Lock()
	if b.failPut {
		b.mu.Unlock()
		return blob.ObjectVersion{}, fmt.Errorf("injected PutObject failure")
	}
	isPack := strings.HasSuffix(key, ".pack") || strings.Contains(key, "blobs/")
	if isPack {
		b.packKeys = append(b.packKeys, key)
	}
	gateEntered := b.gateEntered
	gateRelease := b.gateRelease
	b.mu.Unlock()

	if isPack && gateEntered != nil && gateRelease != nil {
		select {
		case gateEntered <- struct{}{}:
		default:
		}
		select {
		case <-gateRelease:
		case <-ctx.Done():
			return blob.ObjectVersion{}, ctx.Err()
		}
	}
	return b.ObjectStorageBackend.PutObject(ctx, volumeID, key, stream)
}

func (b *recordingBackend) getPackCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.packKeys)
}

func (b *recordingBackend) getChunkCount() int {
	b.mu.Lock()
	packKeys := append([]string(nil), b.packKeys...)
	b.mu.Unlock()
	totalChunks := 0
	for _, key := range packKeys {
		if strings.HasSuffix(key, ".pack") {
			var buffer bytes.Buffer
			if _, err := b.ObjectStorageBackend.GetObject(context.Background(), "", key, 0, 0, &buffer); err == nil {
				if packFile, err := blob.DecodePackTable(&buffer); err == nil {
					totalChunks += len(packFile.Entries)
				}
			}
		} else {
			totalChunks++
		}
	}
	return totalChunks
}

func (b *recordingBackend) getPackGetCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.packGetCalls
}

func (b *recordingBackend) getPackKeys() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]string(nil), b.packKeys...)
}

// TestStageAndSync_CrossNodeVisibility verifies that a second client immediately
// observes writes committed by WriteFile on OBJECT_STORE volumes without requiring Fsync.
func TestStageAndSync_CrossNodeVisibility(t *testing.T) {
	ctx := t.Context()
	server := NewTestServer(t, NewMemoryBackend())
	volumeID := "test-cross-node-vol"
	defer func() { _ = server.Close() }()

	initialContent := []byte("hello-initial-content")
	createResp, err := testCreateFile(ctx, server, volumeID, "/shared.txt", 0644, initialContent, 0, 0)
	if err != nil || createResp.GetError() != 0 {
		t.Fatalf("CreateFile failed: %v", err)
	}
	ino := createResp.GetAttr().GetInode().GetIno()

	// Client A writes new data (commits directly on controller)
	updatedContent := []byte("updated-by-client-a-content-here")
	wResp, err := server.WriteFile(ctx, &pb.WriteFileRequest{
		VolumeId: volumeID,
		Inode:    ino,
		Offset:   0,
		Data:     updatedContent,
	})
	if err != nil || wResp.GetError() != 0 {
		t.Fatalf("WriteFile failed: %v", err)
	}
	if wResp.GetStreamPosition() == 0 {
		t.Fatalf("WriteFile stream_position = %d, want >0", wResp.GetStreamPosition())
	}

	// Client B reads from controller immediately without Fsync: must see updated content and new size
	rResp1, err := server.ReadFile(ctx, &pb.ReadFileRequest{
		VolumeId: volumeID,
		Inode:    ino,
		Offset:   0,
		Size:     1024,
	})
	if err != nil {
		t.Fatalf("ReadFile before Fsync failed: %v", err)
	}
	if !bytes.Equal(rResp1.GetData(), updatedContent) {
		t.Fatalf("Client B before Fsync got %q, want %q", string(rResp1.GetData()), string(updatedContent))
	}

	// Client A calls Fsync; Client B continues to see updated content
	fResp, err := server.Fsync(ctx, &pb.FsyncRequest{
		VolumeId: volumeID,
		Inode:    ino,
		Blocking: true,
	})
	if err != nil || !fResp.GetSuccess() {
		t.Fatalf("Fsync failed: %v", err)
	}

	rResp2, err := server.ReadFile(ctx, &pb.ReadFileRequest{
		VolumeId: volumeID,
		Inode:    ino,
		Offset:   0,
		Size:     1024,
	})
	if err != nil {
		t.Fatalf("ReadFile after Fsync failed: %v", err)
	}
	if !bytes.Equal(rResp2.GetData(), updatedContent) {
		t.Fatalf("Client B after Fsync got %q, want %q", string(rResp2.GetData()), string(updatedContent))
	}
}

// TestStageAndSync_TruncateComposition verifies write-then-truncate-down and
// truncate-then-write composition with staging.
func TestStageAndSync_TruncateComposition(t *testing.T) {
	ctx := t.Context()
	server := NewTestServer(t, NewMemoryBackend())
	volumeID := "test-trunc-comp-vol"
	defer func() { _ = server.Close() }()

	const cs = 64 * 1024

	// 1. Write-then-truncate-down
	cResp1, err := testCreateFile(ctx, server, volumeID, "/w_then_t.bin", 0644, nil, 0, 0)
	if err != nil || cResp1.GetError() != 0 {
		t.Fatalf("CreateFile 1 failed: %v", err)
	}
	ino1 := cResp1.GetAttr().GetInode().GetIno()

	// Write 192 KiB (3 chunks)
	data192k := bytes.Repeat([]byte("A"), 3*cs)
	wResp1, err := server.WriteFile(ctx, &pb.WriteFileRequest{
		VolumeId: volumeID,
		Inode:    ino1,
		Offset:   0,
		Data:     data192k,
	})
	if err != nil || wResp1.GetError() != 0 {
		t.Fatalf("WriteFile 1 failed: %v", err)
	}

	// Truncate down to 50 KiB (inside chunk 0, chunks 1 & 2 dropped)
	tResp1, err := server.TruncateFile(ctx, &pb.TruncateFileRequest{
		VolumeId: volumeID,
		Inode:    ino1,
		Size:     50 * 1024,
	})
	if err != nil || tResp1.GetError() != 0 {
		t.Fatalf("TruncateFile 1 failed: %v", err)
	}

	// Sync
	fResp1, err := server.Fsync(ctx, &pb.FsyncRequest{
		VolumeId: volumeID,
		Inode:    ino1,
		Blocking: true,
	})
	if err != nil || !fResp1.GetSuccess() {
		t.Fatalf("Fsync 1 failed: %v", err)
	}

	// Read back: exactly 50 KiB of "A"
	rResp1, err := server.ReadFile(ctx, &pb.ReadFileRequest{
		VolumeId: volumeID,
		Inode:    ino1,
		Offset:   0,
		Size:     100 * 1024,
	})
	if err != nil {
		t.Fatalf("ReadFile 1 failed: %v", err)
	}
	if len(rResp1.GetData()) != 50*1024 {
		t.Fatalf("Expected 50 KiB, got %d", len(rResp1.GetData()))
	}
	if !bytes.Equal(rResp1.GetData(), data192k[:50*1024]) {
		t.Fatalf("Content mismatch for write-then-truncate-down")
	}

	// 2. Truncate-then-write
	cResp2, err := testCreateFile(ctx, server, volumeID, "/t_then_w.bin", 0644, bytes.Repeat([]byte("Z"), 128*1024), 0, 0)
	if err != nil || cResp2.GetError() != 0 {
		t.Fatalf("CreateFile 2 failed: %v", err)
	}
	ino2 := cResp2.GetAttr().GetInode().GetIno()

	// Truncate to 0
	tResp2, err := server.TruncateFile(ctx, &pb.TruncateFileRequest{
		VolumeId: volumeID,
		Inode:    ino2,
		Size:     0,
	})
	if err != nil || tResp2.GetError() != 0 {
		t.Fatalf("TruncateFile 2 failed: %v", err)
	}

	// Write 64 KiB of "B"
	data64k := bytes.Repeat([]byte("B"), cs)
	wResp2, err := server.WriteFile(ctx, &pb.WriteFileRequest{
		VolumeId: volumeID,
		Inode:    ino2,
		Offset:   0,
		Data:     data64k,
	})
	if err != nil || wResp2.GetError() != 0 {
		t.Fatalf("WriteFile 2 failed: %v", err)
	}

	// Sync
	fResp2, err := server.Fsync(ctx, &pb.FsyncRequest{
		VolumeId: volumeID,
		Inode:    ino2,
		Blocking: true,
	})
	if err != nil || !fResp2.GetSuccess() {
		t.Fatalf("Fsync 2 failed: %v", err)
	}

	// Read back: exactly 64 KiB of "B"
	rResp2, err := server.ReadFile(ctx, &pb.ReadFileRequest{
		VolumeId: volumeID,
		Inode:    ino2,
		Offset:   0,
		Size:     100 * 1024,
	})
	if err != nil {
		t.Fatalf("ReadFile 2 failed: %v", err)
	}
	if len(rResp2.GetData()) != cs {
		t.Fatalf("Expected 64 KiB, got %d", len(rResp2.GetData()))
	}
	if !bytes.Equal(rResp2.GetData(), data64k) {
		t.Fatalf("Content mismatch for truncate-then-write")
	}
}

// TestStageAndSync_CoalesceWindowBurst verifies that a burst of N non-blocking syncs
// within the coalesce window coalesces into exactly 1 packfile upload.
func TestStageAndSync_CoalesceWindowBurst(t *testing.T) {
	ctx := t.Context()
	rawBackend := NewMemoryBackend()
	backend := newRecordingBackend(rawBackend)
	server := NewTestServer(t, backend, WithServerSyncCoalesceWindow(200*time.Millisecond))
	volumeID := "test-coalesce-burst-vol"
	defer func() { _ = server.Close() }()

	const numFiles = 10
	var wg sync.WaitGroup

	for i := 0; i < numFiles; i++ {
		name := fmt.Sprintf("/burst_%d.bin", i)
		cResp, err := testCreateFile(ctx, server, volumeID, name, 0644, nil, 0, 0)
		if err != nil || cResp.GetError() != 0 {
			t.Fatalf("CreateFile %s failed: %v", name, err)
		}
		ino := cResp.GetAttr().GetInode().GetIno()

		data := bytes.Repeat([]byte{byte(i + 1)}, 64*1024)
		wResp, err := server.WriteFile(ctx, &pb.WriteFileRequest{
			VolumeId: volumeID,
			Inode:    ino,
			Offset:   0,
			Data:     data,
		})
		if err != nil || wResp.GetError() != 0 {
			t.Fatalf("WriteFile %s failed: %v", name, err)
		}

		// Schedule non-blocking syncs concurrently
		wg.Add(1)
		go func(fileIno uint64) {
			defer wg.Done()
			syncResp, sErr := server.Fsync(ctx, &pb.FsyncRequest{
				VolumeId: volumeID,
				Inode:    fileIno,
				Blocking: false,
			})
			if sErr != nil || !syncResp.GetSuccess() {
				t.Errorf("Non-blocking Fsync failed: %v, resp=%v", sErr, syncResp)
			}
		}(ino)
	}

	wg.Wait()

	// All chunks for the burst must have been uploaded; since seal-and-upload,
	// window expiration seals the open pack, so writes arriving across the window
	// fire boundary produce at least one pack rather than strictly one pack.
	if chunkCount := backend.getChunkCount(); chunkCount != numFiles {
		t.Fatalf("Expected %d uploaded chunks for burst within coalesce window, got %d", numFiles, chunkCount)
	}
	if packCount := backend.getPackCount(); packCount < 1 {
		t.Fatalf("Expected at least 1 packfile for burst within coalesce window, got %d", packCount)
	}
}

// TestStageAndSync_MaxStagingBytesEnforced verifies that the controller's
// in-memory staging cap rejects writes when exceeded.
func TestStageAndSync_MaxStagingBytesEnforced(t *testing.T) {
	ctx := t.Context()
	server := NewTestServer(t, NewMemoryBackend(),
		WithServerMaxStagingBytes(128*1024),
		WithServerBlobDurability(pb.BlobDurability_BLOB_DURABILITY_LOCAL),
		WithServerMetadataDurability(pb.MetadataDurability_BARRIER),
		WithServerSyncCoalesceWindow(10*time.Minute),
	)
	volumeID := "test-staging-cap-vol"
	defer func() { _ = server.Close() }()

	cResp, _ := testCreateFile(ctx, server, volumeID, "/cap.bin", 0644, nil, 0, 0)
	ino := cResp.GetAttr().GetInode().GetIno()

	// Write 128 KiB: fills staging buffer
	w1, err := server.WriteFile(ctx, &pb.WriteFileRequest{
		VolumeId: volumeID,
		Inode:    ino,
		Offset:   0,
		Data:     make([]byte, 128*1024),
	})
	if err != nil || w1.GetError() != 0 {
		t.Fatalf("First write failed: %v", err)
	}

	// Next write of 1 byte: must be rejected with ENOSPC
	w2, err := server.WriteFile(ctx, &pb.WriteFileRequest{
		VolumeId: volumeID,
		Inode:    ino,
		Offset:   128 * 1024,
		Data:     []byte("X"),
	})
	if err != nil {
		t.Fatalf("Expected gRPC success with response error, got %v", err)
	}
	if w2.GetError() != int32(syscall.ENOSPC) {
		t.Fatalf("Expected ENOSPC (%d), got error %d", syscall.ENOSPC, w2.GetError())
	}

	// Fsync seals and uploads local pack, freeing staging bytes
	fResp, err := server.Fsync(ctx, &pb.FsyncRequest{
		VolumeId: volumeID,
		Inode:    ino,
		Blocking: true,
		Trigger:  pb.FsyncRequest_SYNC_TRIGGER_CLIENT_REQUEST,
	})
	if err != nil || !fResp.GetSuccess() {
		t.Fatalf("Fsync failed: %v", err)
	}

	// Subsequent write succeeds
	w3, err := server.WriteFile(ctx, &pb.WriteFileRequest{
		VolumeId: volumeID,
		Inode:    ino,
		Offset:   128 * 1024,
		Data:     []byte("X"),
	})
	if err != nil || w3.GetError() != 0 {
		t.Fatalf("Write after Fsync failed: %v, resp=%v", err, w3)
	}
}

// TestStageAndSync_EmptyCoalesceTimerFireDoesNotDeadlock reproduces a churn scenario:
// create, write, non-blocking fsync, unlink, and wait past the open-pack seal window,
// ensuring subsequent create/write operations complete promptly without deadlocking on stagingMu.
func TestStageAndSync_EmptyCoalesceTimerFireDoesNotDeadlock(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	s := NewTestServer(t, NewMemoryBackend(), WithServerSyncCoalesceWindow(50*time.Millisecond))
	vol := "test-empty-coalesce-vol"
	defer func() { _ = s.Close() }()

	cResp, err := testCreateFile(ctx, s, vol, "/tmpfile", 0644, nil, 0, 0)
	if err != nil {
		t.Fatalf("CreateFile failed: %v", err)
	}
	ino := cResp.GetAttr().GetInode().GetIno()

	_, err = s.WriteFile(ctx, &pb.WriteFileRequest{VolumeId: vol, Inode: ino, Offset: 0, Data: []byte("x")})
	if err != nil {
		t.Fatalf("WriteFile failed: %v", err)
	}

	go func() {
		_, _ = s.Fsync(ctx, &pb.FsyncRequest{VolumeId: vol, Inode: 1, Blocking: false})
	}()

	time.Sleep(10 * time.Millisecond)
	_, err = testUnlink(ctx, s, vol, "/tmpfile")
	if err != nil {
		t.Fatalf("Unlink failed: %v", err)
	}

	time.Sleep(100 * time.Millisecond)

	// Subsequent operations must succeed promptly without blocking on stagingMu
	cResp2, err := testCreateFile(ctx, s, vol, "/after", 0644, nil, 0, 0)
	if err != nil {
		t.Fatalf("CreateFile /after failed: %v", err)
	}
	_, err = s.WriteFile(ctx, &pb.WriteFileRequest{VolumeId: vol, Inode: cResp2.GetAttr().GetInode().GetIno(), Offset: 0, Data: []byte("hello")})
	if err != nil {
		t.Fatalf("WriteFile /after failed: %v", err)
	}
}

// TestFsyncDurability_WithWAL_DurableAcrossRestart verifies that when a WAL stream is configured,
// a blocking Fsync persists metadata to the WAL, surviving controller restart even without a periodic flush.
func TestFsyncDurability_WithWAL_DurableAcrossRestart(t *testing.T) {
	ctx := t.Context()
	backend := NewMemoryBackend()
	bufDir := t.TempDir()
	_, target, cleanup := startTestWalBufferServer(t, bufDir)
	defer cleanup()

	clientDir1 := t.TempDir()
	volumeID := "test-durability-with-wal"
	server1 := NewTestServer(t, backend, WithServerWAL(clientDir1, target, walclient.Witness))

	// 1. Create /f and snapshot initial state
	createResp, err := testCreateFile(ctx, server1, volumeID, "/f", 0644, nil, 0, 0)
	if err != nil || createResp.GetError() != 0 {
		t.Fatalf("CreateFile /f failed: %v", err)
	}
	fIno := createResp.GetAttr().GetInode().GetIno()

	if err := server1.FlushAll(ctx); err != nil {
		t.Fatalf("FlushAll failed: %v", err)
	}

	// 2. Write "hello" and blocking Fsync
	wResp, err := server1.WriteFile(ctx, &pb.WriteFileRequest{
		VolumeId: volumeID,
		Inode:    fIno,
		Offset:   0,
		Data:     []byte("hello"),
	})
	if err != nil || wResp.GetError() != 0 {
		t.Fatalf("WriteFile failed: %v", err)
	}

	syncResp, err := server1.Fsync(ctx, &pb.FsyncRequest{
		VolumeId: volumeID,
		Inode:    fIno,
		Blocking: true,
	})
	if err != nil || syncResp.GetError() != 0 {
		t.Fatalf("Fsync(blocking) failed: %v, errno=%d", err, syncResp.GetError())
	}

	// 3. Crash restart: close server1 without FlushAll
	_ = server1.Close()

	// 4. Recover on server2 from backend + WAL
	clientDir2 := t.TempDir()
	server2 := NewTestServer(t, backend, WithServerWAL(clientDir2, target, walclient.Witness))
	defer func() { _ = server2.Close() }()

	readResp2, err := testReadFile(ctx, server2, volumeID, "/f", 0, 1024)
	if err != nil || readResp2.GetError() != 0 {
		t.Fatalf("ReadFile on server2 failed: %v", err)
	}
	attrResp2, err := testGetAttr(ctx, server2, volumeID, "/f")
	if err != nil || attrResp2.GetError() != 0 {
		t.Fatalf("GetAttr on server2 failed: %v", err)
	}
	if string(readResp2.GetData()) != "hello" || attrResp2.GetAttr().GetInode().GetSize() != 5 {
		t.Fatalf("Expected size 5 and 'hello' on recovered server with WAL, got size %d and content %q",
			attrResp2.GetAttr().GetInode().GetSize(), string(readResp2.GetData()))
	}
}

type mockWatchStream struct {
	grpc.ServerStream
	ctx      context.Context
	sendFunc func(*pb.WatchVolumeResponse) error
}

func (m *mockWatchStream) Context() context.Context {
	return m.ctx
}

func (m *mockWatchStream) Send(resp *pb.WatchVolumeResponse) error {
	if m.sendFunc != nil {
		return m.sendFunc(resp)
	}
	return nil
}

func TestWatchVolume_ConflictingConsistencyModeRejected(t *testing.T) {
	ctx := t.Context()
	backend := NewMemoryBackend()
	server := NewTestServer(t, backend)
	defer func() { _ = server.Close() }()

	volumeID := "test-watch-conflict-vol"
	vol, err := server.getOrCreateVolume(t.Context(), volumeID)
	if err != nil {
		t.Fatalf("getOrCreateVolume failed: %v", err)
	}
	if err := vol.PersistConsistencyMode(ctx, pb.ConsistencyMode_CLOSE_TO_OPEN); err != nil {
		t.Fatalf("PersistConsistencyMode failed: %v", err)
	}

	stream := &mockWatchStream{ctx: ctx}

	// 1. Client requesting STANDARD on a CLOSE_TO_OPEN volume must be rejected with an error
	err = server.WatchVolume(&pb.WatchVolumeRequest{
		VolumeId:        volumeID,
		NodeId:          "node-1",
		ConsistencyMode: pb.ConsistencyMode_STANDARD,
	}, stream)
	if err == nil {
		t.Fatalf("Expected WatchVolume to reject conflicting STANDARD consistency mode, got nil")
	}
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("Expected InvalidArgument code for consistency mode mismatch, got: %v", err)
	}

	// Volume mode must remain CLOSE_TO_OPEN
	if vol.ConsistencyMode() != pb.ConsistencyMode_CLOSE_TO_OPEN {
		t.Fatalf("Volume consistency mode changed after rejected watcher: got %v, want CLOSE_TO_OPEN", vol.ConsistencyMode())
	}

	// 2. Client requesting UNSPECIFIED (e.g. objectfsctl) must not conflict
	watchCtx, cancelWatch := context.WithCancel(ctx)
	unspecStream := &mockWatchStream{ctx: watchCtx}
	go func() {
		time.Sleep(50 * time.Millisecond)
		cancelWatch()
	}()
	err = server.WatchVolume(&pb.WatchVolumeRequest{
		VolumeId:        volumeID,
		NodeId:          "node-2",
		ConsistencyMode: pb.ConsistencyMode_CONSISTENCY_MODE_UNSPECIFIED,
	}, unspecStream)
	if err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("Expected UNSPECIFIED watcher to succeed without conflict, got: %v", err)
	}

	// Volume mode must still remain CLOSE_TO_OPEN
	if vol.ConsistencyMode() != pb.ConsistencyMode_CLOSE_TO_OPEN {
		t.Fatalf("Volume consistency mode changed after UNSPECIFIED watcher: got %v, want CLOSE_TO_OPEN", vol.ConsistencyMode())
	}
}

// TestPackObjectKeysDistinctAcrossRestart verifies that two one-chunk packs of identical size
// created across a staging directory reset receive distinct object keys derived from the sha256
// hash of their sealed contents rather than colliding on filename and size.
func TestPackObjectKeysDistinctAcrossRestart(t *testing.T) {
	ctx := t.Context()
	rawBackend := NewMemoryBackend()
	backend := newRecordingBackend(rawBackend)
	server := NewTestServer(t, backend, WithServerMaxStagingBytes(64*1024*1024))
	volumeID := "test-distinct-keys-vol"
	defer func() {
		if closeErr := server.Close(); closeErr != nil {
			t.Errorf("server.Close failed: %v", closeErr)
		}
	}()

	volume, err := server.getOrCreateVolume(t.Context(), volumeID)
	if err != nil {
		t.Fatalf("getOrCreateVolume failed: %v", err)
	}

	createResponse1, err := testCreateFile(ctx, server, volumeID, "/file1.bin", 0644, nil, 0, 0)
	if err != nil || createResponse1.GetError() != 0 {
		t.Fatalf("CreateFile 1 failed: %v", err)
	}
	ino1 := createResponse1.GetAttr().GetInode().GetIno()

	// Write 64 KiB of 'A' and sync
	payload1 := bytes.Repeat([]byte("A"), 64*1024)
	if _, _, _, err := volume.WriteFile(ctx, ino1, 0, payload1); err != nil {
		t.Fatalf("WriteFile 1 failed: %v", err)
	}
	fsyncResponse1, err := server.Fsync(ctx, &pb.FsyncRequest{VolumeId: volumeID, Inode: ino1, Blocking: true})
	if err != nil || !fsyncResponse1.GetSuccess() {
		t.Fatalf("Fsync 1 failed: %v", err)
	}

	keysAfterFirst := backend.getPackKeys()
	if len(keysAfterFirst) != 1 {
		t.Fatalf("expected 1 pack key after first sync, got %d", len(keysAfterFirst))
	}
	firstKey := keysAfterFirst[0]

	// Reset staging directory to simulate restart with nextPackID reset to 0
	volume.stagingMu.Lock()
	if err := volume.removeStagingDirLocked(ctx); err != nil {
		volume.stagingMu.Unlock()
		t.Fatalf("removeStagingDirLocked failed: %v", err)
	}
	volume.nextPackID = 0
	volume.stagingMu.Unlock()

	createResponse2, err := testCreateFile(ctx, server, volumeID, "/file2.bin", 0644, nil, 0, 0)
	if err != nil || createResponse2.GetError() != 0 {
		t.Fatalf("CreateFile 2 failed: %v", err)
	}
	ino2 := createResponse2.GetAttr().GetInode().GetIno()

	// Write 64 KiB of 'B' (identical size, different content) and sync
	payload2 := bytes.Repeat([]byte("B"), 64*1024)
	if _, _, _, err := volume.WriteFile(ctx, ino2, 0, payload2); err != nil {
		t.Fatalf("WriteFile 2 failed: %v", err)
	}
	fsyncResponse2, err := server.Fsync(ctx, &pb.FsyncRequest{VolumeId: volumeID, Inode: ino2, Blocking: true})
	if err != nil || !fsyncResponse2.GetSuccess() {
		t.Fatalf("Fsync 2 failed: %v", err)
	}

	keysAfterSecond := backend.getPackKeys()
	if len(keysAfterSecond) != 2 {
		t.Fatalf("expected 2 pack keys after second sync, got %d", len(keysAfterSecond))
	}
	secondKey := keysAfterSecond[1]

	if firstKey == secondKey {
		t.Fatalf("expected distinct pack keys for different pack contents across restart, got identical key: %s", firstKey)
	}
}

// TestLocalPackRead_NoBackendRoundTripOnCommittedRead verifies that reads of chunks
// committed from a pack created by the controller are served from the local pack on disk
// without fetching from object storage, and that eviction upon exceeding staging cap
// cleanly falls back to object storage on miss.
func TestLocalPackRead_NoBackendRoundTripOnCommittedRead(t *testing.T) {
	ctx := t.Context()
	backend := newRecordingBackend(NewMemoryBackend())
	server := NewTestServer(t, backend,
		WithServerMaxStagingBytes(64*1024*1024),
		WithServerBlobDurability(pb.BlobDurability_BLOB_DURABILITY_LOCAL),
		WithServerSyncCoalesceWindow(10*time.Minute),
	)
	volumeID := "test-local-pack-read-vol"

	createResp, err := testCreateFile(ctx, server, volumeID, "/chunk.bin", 0644, nil, 0, 0)
	if err != nil || createResp.GetError() != 0 {
		t.Fatalf("CreateFile failed: %v", err)
	}
	ino := createResp.GetAttr().GetInode().GetIno()

	payload := bytes.Repeat([]byte("X"), 64*1024)
	if resp, err := server.WriteFile(ctx, &pb.WriteFileRequest{VolumeId: volumeID, Inode: ino, Data: payload}); err != nil || resp.GetError() != 0 {
		t.Fatalf("WriteFile failed: %v", err)
	}
	if resp, err := server.Fsync(ctx, &pb.FsyncRequest{VolumeId: volumeID, Inode: ino, Blocking: true}); err != nil || !resp.GetSuccess() {
		t.Fatalf("Fsync failed: %v", err)
	}

	// 1. Controller ReadFile RPC (used by daemon and FUSE fallback)
	readResp, err := server.ReadFile(ctx, &pb.ReadFileRequest{VolumeId: volumeID, Inode: ino, Size: int64(len(payload))})
	if err != nil || readResp.GetError() != 0 || !bytes.Equal(readResp.GetData(), payload) {
		t.Fatalf("ReadFile failed: %v", err)
	}

	// 2. Controller GetBlob RPC (used by FUSE disk cache fill)
	digest := sha256.Sum256(payload)
	stream := &testGetBlobServer{ctx: ctx}
	if err := server.GetBlob(&pb.GetBlobRequest{Sha256: digest[:]}, stream); err != nil || !bytes.Equal(bytes.Join(stream.chunks, nil), payload) {
		t.Fatalf("GetBlob failed: %v", err)
	}
	if count := backend.getPackGetCount(); count != 0 {
		t.Fatalf("expected 0 backend pack GetObject calls for local pack, got %d", count)
	}

	// 3. Evict pack by reducing staging capacity and verify fallback to backend GetObject
	vol, err := server.getOrCreateVolume(t.Context(), volumeID)
	if err != nil {
		t.Fatalf("getOrCreateVolume failed: %v", err)
	}
	vol.evictAllUploadedPacksForTest()

	postResp, err := server.ReadFile(ctx, &pb.ReadFileRequest{VolumeId: volumeID, Inode: ino, Size: int64(len(payload))})
	if err != nil || postResp.GetError() != 0 || !bytes.Equal(postResp.GetData(), payload) || backend.getPackGetCount() == 0 {
		t.Fatalf("post-eviction ReadFile failed or did not fetch from backend: %v", err)
	}
}

type durabilityCountingStream struct {
	appendCount atomic.Int64
	waitCount   atomic.Int64
	localSeq    atomic.Uint64
}

func (s *durabilityCountingStream) Append(_ context.Context, _ []byte) (uint64, error) {
	s.appendCount.Add(1)
	return s.localSeq.Add(1), nil
}

func (s *durabilityCountingStream) Wait(_ context.Context, _ uint64, _ walclient.Level, _ bool) error {
	s.waitCount.Add(1)
	return nil
}

func (s *durabilityCountingStream) Flush(_ context.Context) error {
	return nil
}

func (s *durabilityCountingStream) Watermarks() (local, witness, permanent uint64) {
	currentSeq := s.localSeq.Load()
	return currentSeq, currentSeq, currentSeq
}

func (s *durabilityCountingStream) RecoveredRecords() []*wal.ClientRecord {
	return nil
}

func (s *durabilityCountingStream) ReplicationLevel() walclient.Level {
	return walclient.Permanent
}

func (s *durabilityCountingStream) Tail(_ context.Context, _ uint64) (iter.Seq2[uint64, []byte], error) {
	return func(yield func(uint64, []byte) bool) {}, nil
}

func (s *durabilityCountingStream) TrimHistory(_ context.Context, _, _ uint64) error {
	return nil
}

func (s *durabilityCountingStream) Degraded() *walclient.DegradedError {
	return nil
}

func (s *durabilityCountingStream) LostLeadership() *walclient.NotLeaderError {
	return nil
}

func (s *durabilityCountingStream) Close() error {
	return nil
}

// TestStagingSlotSeals_RotationAndMetrics verifies that appending more than 1024 unique chunks
// triggers a slot-cap seal rotation and increments StagingSlotSeals in VolumeStats.
func TestStagingSlotSeals_RotationAndMetrics(t *testing.T) {
	ctx := t.Context()
	server := NewTestServer(t, NewMemoryBackend(),
		WithServerMaxStagingBytes(256*1024*1024),
		WithServerBlobDurability(pb.BlobDurability_BLOB_DURABILITY_LOCAL),
		WithServerMetadataDurability(pb.MetadataDurability_BARRIER),
		WithServerSyncCoalesceWindow(10*time.Minute),
	)
	volumeID := "test-slot-seals-vol"

	vol, err := server.getOrCreateVolume(t.Context(), volumeID)
	if err != nil {
		t.Fatalf("getOrCreateVolume failed: %v", err)
	}

	cResp, err := testCreateFile(ctx, server, volumeID, "/slot_test.bin", 0644, nil, 0, 0)
	if err != nil || cResp.GetError() != 0 {
		t.Fatalf("CreateFile failed: %v", err)
	}
	ino := cResp.GetAttr().GetInode().GetIno()

	const chunkSize = 64 * 1024
	firstPackPayload := make([]byte, int(blob.DefaultPackSlots)*chunkSize)
	for i := 0; i < int(blob.DefaultPackSlots); i++ {
		base := i * chunkSize
		binary.BigEndian.PutUint64(firstPackPayload[base:base+8], uint64(i))
		binary.BigEndian.PutUint64(firstPackPayload[base+8:base+16], uint64(i+1))
	}
	firstChunkData := append([]byte(nil), firstPackPayload[:16]...)

	if _, _, _, err := vol.WriteFile(ctx, ino, 0, firstPackPayload); err != nil {
		t.Fatalf("WriteFile first 1024 chunks failed: %v", err)
	}

	// At exactly DefaultPackSlots entries, pack 1 must be sealed eagerly and cleared.
	vol.stagingMu.Lock()
	activePackNil := vol.activePack == nil
	slotSealsAfter1024 := vol.slotSeals
	vol.stagingMu.Unlock()
	if !activePackNil {
		t.Fatalf("expected activePack to be nil immediately after filling slot cap (eager seal)")
	}
	if slotSealsAfter1024 != 1 {
		t.Fatalf("expected slotSeals=1 immediately after filling slot cap, got %d", slotSealsAfter1024)
	}

	lastChunkData := make([]byte, 16)
	binary.BigEndian.PutUint64(lastChunkData[0:8], 1024)
	binary.BigEndian.PutUint64(lastChunkData[8:16], 1025)
	if _, _, _, err := vol.WriteFile(ctx, ino, int64(1024*chunkSize), lastChunkData); err != nil {
		t.Fatalf("WriteFile chunk 1024 failed: %v", err)
	}

	stats := vol.Stats()
	if stats.StagingSlotSeals < 1 {
		t.Fatalf("expected at least 1 slot-cap seal, got %d", stats.StagingSlotSeals)
	}

	vol.stagingMu.Lock()
	packCount := len(vol.packs)
	activeID := vol.activePackID
	vol.stagingMu.Unlock()
	if packCount < 2 {
		t.Fatalf("expected at least 2 packs in staging, got %d", packCount)
	}
	if activeID < 2 {
		t.Fatalf("expected active pack ID >= 2 after rotation, got %d", activeID)
	}

	// Sync to ensure all sealed packs upload cleanly
	if err := vol.Fsync(ctx, ino); err != nil {
		t.Fatalf("Fsync failed: %v", err)
	}

	// Verify both first (from initial pack) and last chunk (from rotated pack) are readable after sync
	read0, err := testReadFile(ctx, server, volumeID, "/slot_test.bin", 0, 16)
	if err != nil || read0.GetError() != 0 {
		t.Fatalf("ReadFile chunk 0 failed: %v, resp=%v", err, read0)
	}
	if !bytes.Equal(read0.GetData(), firstChunkData) {
		t.Fatalf("chunk 0 data mismatch")
	}

	read1024, err := testReadFile(ctx, server, volumeID, "/slot_test.bin", 1024*64*1024, 16)
	if err != nil || read1024.GetError() != 0 {
		t.Fatalf("ReadFile chunk 1024 failed: %v, resp=%v", err, read1024)
	}
	if !bytes.Equal(read1024.GetData(), lastChunkData) {
		t.Fatalf("chunk 1024 data mismatch")
	}
}

func TestCloseToOpen_MultiChunkBarrierRepro(t *testing.T) {
	ctx := t.Context()
	rawBackend := NewMemoryBackend()
	backend := newRecordingBackend(rawBackend)
	server := NewTestServer(t, backend, WithServerMaxStagingBytes(64*1024*1024))
	volumeID := "test-c2o-repro-vol"
	t.Cleanup(func() {
		if closeError := server.Close(); closeError != nil {
			t.Errorf("server.Close failed: %v", closeError)
		}
	})

	volume, err := server.getOrCreateVolume(t.Context(), volumeID)
	if err != nil {
		t.Fatalf("getOrCreateVolume failed: %v", err)
	}
	volume.SetConsistencyMode(pb.ConsistencyMode_CLOSE_TO_OPEN)

	createResponse, err := testCreateFile(ctx, server, volumeID, "/multi_16m.bin", 0644, nil, 0, 0)
	if err != nil || createResponse.GetError() != 0 {
		t.Fatalf("CreateFile failed: %v", err)
	}
	inodeID := createResponse.GetAttr().GetInode().GetIno()

	// Initial open stream position before multi-chunk write
	initialOpenResponse, err := server.Open(ctx, &pb.OpenRequest{
		VolumeId: volumeID,
		Inode:    inodeID,
		Flags:    0,
	})
	if err != nil {
		t.Fatalf("Initial Open failed: %v", err)
	}
	initialPosition := initialOpenResponse.GetStreamPosition()

	// Write 16 MiB (multi-chunk) directly on OBJECT_STORE
	data := bytes.Repeat([]byte("X"), 16*1024*1024)
	for chunkIndex := 0; chunkIndex < 16; chunkIndex++ {
		if _, _, _, writeError := volume.WriteFile(ctx, inodeID, int64(chunkIndex*1024*1024), data[chunkIndex*1024*1024:(chunkIndex+1)*1024*1024]); writeError != nil {
			t.Fatalf("WriteFile chunk %d failed: %v", chunkIndex, writeError)
		}
	}

	// Open immediately observes the committed 16 MiB file and advanced stream position without needing Fsync
	openResponse, err := server.Open(ctx, &pb.OpenRequest{
		VolumeId: volumeID,
		Inode:    inodeID,
		Flags:    0,
	})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	if openResponse.GetError() != 0 {
		t.Fatalf("Open returned error: %d", openResponse.GetError())
	}
	if openResponse.GetAttr().GetInode().GetSize() != 16*1024*1024 {
		t.Fatalf("Expected size %d, got %d", 16*1024*1024, openResponse.GetAttr().GetInode().GetSize())
	}
	if openResponse.GetStreamPosition() <= initialPosition {
		t.Fatalf("Expected stream position to advance from %d, got %d", initialPosition, openResponse.GetStreamPosition())
	}

	// Verify chunk rows committed and readable
	readResponse, err := server.ReadFile(ctx, &pb.ReadFileRequest{
		VolumeId: volumeID,
		Inode:    inodeID,
		Offset:   0,
		Size:     1024,
	})
	if err != nil || readResponse.GetError() != 0 {
		t.Fatalf("ReadFile failed: %v, code=%d", err, readResponse.GetError())
	}
	if !bytes.Equal(readResponse.GetData(), data[:1024]) {
		t.Fatalf("ReadFile content mismatch on committed multi-chunk file")
	}
}

var stagedTestPayload = bytes.Repeat([]byte("data"), 2048)

func setupStagedVolume(t *testing.T, backend ObjectStorageBackend, opts ...ServerOption) (*Server, *Volume, uint64) {
	t.Helper()
	allOpts := append([]ServerOption{
		WithServerBlobDurability(pb.BlobDurability_BLOB_DURABILITY_LOCAL),
		WithServerMetadataDurability(pb.MetadataDurability_BARRIER),
		WithServerSyncCoalesceWindow(10 * time.Minute),
	}, opts...)
	server := NewTestServer(t, backend, allOpts...)
	volume, err := server.getOrCreateVolume(t.Context(), "test-vol")
	if err != nil {
		t.Fatalf("getOrCreateVolume failed: %v", err)
	}
	volume.setLocalUploadInitialBackoff(10 * time.Millisecond)
	createResp, err := testCreateFile(t.Context(), server, "test-vol", "/test.bin", 0644, nil, 0, 0)
	if err != nil || createResp.GetError() != 0 {
		t.Fatalf("CreateFile failed: %v", err)
	}
	inodeID := createResp.GetAttr().GetInode().GetIno()
	if _, _, _, writeErr := volume.WriteFile(t.Context(), inodeID, 0, stagedTestPayload); writeErr != nil {
		t.Fatalf("WriteFile failed: %v", writeErr)
	}
	return server, volume, inodeID
}

func setupParkedSync(t *testing.T) (*Volume, uint64, <-chan error, func()) {
	t.Helper()
	backend := newRecordingBackend(NewMemoryBackend())
	gateEntered, gateRelease := make(chan struct{}, 1), make(chan struct{})
	backend.setGate(gateEntered, gateRelease)
	unblock := sync.OnceFunc(func() { close(gateRelease) })
	t.Cleanup(unblock)

	_, volume, inodeID := setupStagedVolume(t, backend, WithServerSyncTimeout(50*time.Millisecond))
	syncDone := make(chan error, 1)
	go func() {
		_, err := volume.FsyncWithTrigger(t.Context(), inodeID, true, pb.FsyncRequest_SYNC_TRIGGER_CLIENT_REQUEST)
		syncDone <- err
	}()

	select {
	case <-gateEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for pack upload gate")
	}
	return volume, inodeID, syncDone, unblock
}

func waitSyncDone(t *testing.T, syncDone <-chan error) error {
	t.Helper()
	select {
	case err := <-syncDone:
		return err
	case <-time.After(5 * time.Second):
		t.Fatal("sync goroutine left parked")
		return nil
	}
}

// isVolumeCloseSyncError reports whether err is an expected error returned by
// an in-flight FsyncWithTrigger interrupted by Volume.Close. Depending on
// whether FsyncWithTrigger is waiting on local pack uploads or on WAL
// durability/flush when Close runs, it may observe context.Canceled,
// ErrVolumeStopping, or walclient.ErrClosed.
func isVolumeCloseSyncError(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, ErrVolumeStopping) || errors.Is(err, walclient.ErrClosed)
}

func TestVolume_Stop_TimesOutAndIsRetryable(t *testing.T) {
	ctx := t.Context()
	volume, inodeID, syncDone, unblock := setupParkedSync(t)

	stopCtx, stopCancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer stopCancel()
	if stopErr := volume.Stop(stopCtx); !errors.Is(stopErr, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded, got: %v", stopErr)
	}
	if _, _, _, writeErr := volume.WriteFile(ctx, inodeID, 0, []byte("data2")); !errors.Is(writeErr, ErrVolumeStopping) {
		t.Fatalf("expected ErrVolumeStopping on post-stop write, got: %v", writeErr)
	}

	unblock()
	if err := waitSyncDone(t, syncDone); err != nil {
		t.Fatalf("in-flight sync failed after release: %v", err)
	}

	if err := errors.Join(volume.Stop(ctx), volume.Close()); err != nil {
		t.Fatalf("expected Stop and Close to return nil, got: %v", err)
	}
}

func TestVolume_Close_WithoutStopCancelsParkedSync(t *testing.T) {
	volume, _, syncDone, unblock := setupParkedSync(t)

	closeDone := make(chan error, 1)
	go func() { closeDone <- volume.Close() }()
	if err := waitSyncDone(t, closeDone); err != nil {
		t.Fatalf("expected Close to return nil, got: %v", err)
	}

	unblock()
	if err := waitSyncDone(t, syncDone); !isVolumeCloseSyncError(err) {
		t.Fatalf("expected cancellation, stopping, or stream closed error, got: %v", err)
	}

	volume.stagingMu.Lock()
	defer volume.stagingMu.Unlock()
	if volume.openPackSealTimer != nil || volume.activePack != nil || len(volume.packs) != 0 {
		t.Fatalf("expected Close to clear staging state (timer=%v activePack=%v packs=%d)", volume.openPackSealTimer, volume.activePack, len(volume.packs))
	}
	unsealedMatches, err := filepath.Glob(filepath.Join(volume.stagingDir, "pack-*.pack"))
	if err != nil || len(unsealedMatches) != 0 {
		t.Fatalf("expected no unsealed scratch packs after Close, got %v (err=%v)", unsealedMatches, err)
	}
}

func TestVolume_Stop_FlushesStagedWrites(t *testing.T) {
	ctx := t.Context()
	backend := newRecordingBackend(NewMemoryBackend())
	server, volume, inodeID := setupStagedVolume(t, backend)
	if backend.getPackCount() != 0 {
		t.Fatal("expected 0 packs before Stop")
	}
	if err := volume.Stop(ctx); err != nil || backend.getPackCount() == 0 {
		t.Fatalf("Stop failed or did not upload packs: %v", err)
	}

	readResp, err := server.ReadFile(ctx, &pb.ReadFileRequest{VolumeId: "test-vol", Inode: inodeID, Offset: 0, Size: int64(len(stagedTestPayload))})
	if err != nil || readResp.GetError() != 0 || !bytes.Equal(readResp.GetData(), stagedTestPayload) {
		t.Fatalf("ReadFile failed after Stop: %v, code=%d", err, readResp.GetError())
	}
}

func retErr(_ any, err error) error                { return err }
func retErr4(_ any, _ any, _ any, err error) error { return err }

func TestVolume_Stop_RejectsMutations(t *testing.T) {
	ctx := t.Context()
	_, volume, inodeID := setupStagedVolume(t, NewMemoryBackend())
	if err := volume.Stop(ctx); err != nil {
		t.Fatalf("Stop failed: %v", err)
	}

	for name, call := range map[string]func() error{
		"Mkdir": func() error {
			return retErr(volume.Mkdir(ctx, &pb.MkdirRequest{ParentInode: 1, Name: "d", Mode: 0755}))
		},
		"CreateFile": func() error {
			return retErr(volume.CreateFile(ctx, &pb.CreateFileRequest{ParentInode: 1, Name: "f", Mode: 0644}))
		},
		"WriteFile":    func() error { return retErr4(volume.WriteFile(ctx, inodeID, 0, nil)) },
		"TruncateFile": func() error { return retErr(volume.TruncateFile(ctx, inodeID, 0)) },
		"PunchHole":    func() error { return retErr(volume.PunchHole(ctx, inodeID, 0, 1, false)) },
		"Unlink":       func() error { return retErr(volume.Unlink(ctx, &pb.UnlinkRequest{ParentInode: 1, Name: "test.bin"})) },
		"Rmdir":        func() error { return retErr(volume.Rmdir(ctx, &pb.RmdirRequest{ParentInode: 1, Name: "d"})) },
		"Rename": func() error {
			return retErr(volume.Rename(ctx, &pb.RenameRequest{OldParentInode: 1, OldName: "a", NewParentInode: 1, NewName: "b"}))
		},
		"Symlink": func() error {
			return retErr(volume.Symlink(ctx, &pb.SymlinkRequest{ParentInode: 1, Name: "s", Target: "t"}))
		},
		"Link": func() error {
			return retErr(volume.Link(ctx, &pb.LinkRequest{OldInode: 1, NewParentInode: 1, NewName: "l"}))
		},
		"SetAttr":          func() error { return retErr(volume.SetAttr(ctx, 1, nil, nil, nil, nil, false, nil, false, nil, false)) },
		"SetXAttr":         func() error { return volume.SetXAttr(ctx, &pb.SetXAttrRequest{Inode: 1, Name: "k"}) },
		"RemoveXAttr":      func() error { return volume.RemoveXAttr(ctx, &pb.RemoveXAttrRequest{Inode: 1, Name: "k"}) },
		"FsyncWithTrigger": func() error { return retErr(volume.FsyncWithTrigger(ctx, 1, true, 0)) },
	} {
		t.Run(name, func(t *testing.T) {
			if err := call(); !errors.Is(err, ErrVolumeStopping) {
				t.Fatalf("expected ErrVolumeStopping, got: %v", err)
			}
		})
	}
}

func TestVolume_Stop_Guards(t *testing.T) {
	canceledCtx, cancel := context.WithCancel(t.Context())
	cancel()

	for _, tc := range []struct {
		name    string
		doneCtx bool
		failPut bool
	}{
		{name: "done context returns error without sync", doneCtx: true},
		{name: "failed drain returns error", failPut: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			backend := newRecordingBackend(NewMemoryBackend())
			_, volume, _ := setupStagedVolume(t, backend)

			stopCtx := t.Context()
			var stopCancel context.CancelFunc
			if tc.doneCtx {
				stopCtx = canceledCtx
			} else if tc.failPut {
				stopCtx, stopCancel = context.WithTimeout(t.Context(), 100*time.Millisecond)
				defer stopCancel()
				backend.mu.Lock()
				backend.failPut = true
				backend.mu.Unlock()
				t.Cleanup(func() {
					backend.mu.Lock()
					backend.failPut = false
					backend.mu.Unlock()
				})
			}

			stopErr := volume.Stop(stopCtx)
			if tc.doneCtx {
				if !errors.Is(stopErr, context.Canceled) {
					t.Fatalf("expected context.Canceled, got: %v", stopErr)
				}
				volume.stagingMu.Lock()
				defer volume.stagingMu.Unlock()
				if volume.stopping || volume.unuploadedPackBytes == 0 || backend.getPackCount() != 0 {
					t.Fatal("expected volume untouched after done context Stop")
				}
			} else if stopErr == nil {
				t.Fatal("expected Stop to fail while pack upload fails, got nil")
			}
		})
	}
}

func TestServer_Shutdown_ParkedUploadsTimeoutPreservesVolumes(t *testing.T) {
	ctx := t.Context()
	backend := newRecordingBackend(NewMemoryBackend())
	gateEntered, gateRelease := make(chan struct{}, 2), make(chan struct{})
	backend.setGate(gateEntered, gateRelease)
	unblock := sync.OnceFunc(func() { close(gateRelease) })
	t.Cleanup(unblock)

	server := NewTestServer(t, backend,
		WithServerSyncTimeout(50*time.Millisecond),
		WithServerBlobDurability(pb.BlobDurability_BLOB_DURABILITY_LOCAL),
		WithServerMetadataDurability(pb.MetadataDurability_BARRIER),
		WithServerSyncCoalesceWindow(10*time.Minute),
	)
	volume1ID := "test-parked-vol-1"
	volume2ID := "test-parked-vol-2"

	setupVolume := func(volumeID string) (*Volume, uint64) {
		volume, err := server.getOrCreateVolume(t.Context(), volumeID)
		if err != nil {
			t.Fatalf("getOrCreateVolume %s failed: %v", volumeID, err)
		}
		createResp, err := testCreateFile(ctx, server, volumeID, "/file.bin", 0644, nil, 0, 0)
		if err != nil || createResp.GetError() != 0 {
			t.Fatalf("CreateFile %s failed: %v", volumeID, err)
		}
		inodeID := createResp.GetAttr().GetInode().GetIno()
		if _, _, _, writeErr := volume.WriteFile(ctx, inodeID, 0, stagedTestPayload); writeErr != nil {
			t.Fatalf("WriteFile %s failed: %v", volumeID, writeErr)
		}
		return volume, inodeID
	}

	volume1, inodeID1 := setupVolume(volume1ID)
	volume2, inodeID2 := setupVolume(volume2ID)

	syncDone1 := make(chan error, 1)
	syncDone2 := make(chan error, 1)
	go func() {
		_, err := volume1.FsyncWithTrigger(ctx, inodeID1, true, pb.FsyncRequest_SYNC_TRIGGER_CLIENT_REQUEST)
		syncDone1 <- err
	}()
	go func() {
		_, err := volume2.FsyncWithTrigger(ctx, inodeID2, true, pb.FsyncRequest_SYNC_TRIGGER_CLIENT_REQUEST)
		syncDone2 <- err
	}()

	for i := 0; i < 2; i++ {
		select {
		case <-gateEntered:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for pack upload gate")
		}
	}

	shutdownCtx, shutdownCancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer shutdownCancel()

	shutdownDone := make(chan error, 1)
	go func() {
		shutdownDone <- server.Shutdown(shutdownCtx, 50*time.Millisecond, 10*time.Millisecond)
	}()

	shutdownErr := waitSyncDone(t, shutdownDone)
	if shutdownErr == nil {
		t.Fatal("expected Shutdown to return an error, got nil")
	}
	if !errors.Is(shutdownErr, context.DeadlineExceeded) {
		t.Fatalf("expected error wrapping context.DeadlineExceeded, got: %v", shutdownErr)
	}
	if !strings.Contains(shutdownErr.Error(), volume1ID) || !strings.Contains(shutdownErr.Error(), volume2ID) {
		t.Fatalf("expected error naming both volumes (%s and %s), got: %v", volume1ID, volume2ID, shutdownErr)
	}

	volume1.mu.Lock()
	volume1Closed := volume1.closed
	volume1.mu.Unlock()

	volume2.mu.Lock()
	volume2Closed := volume2.closed
	volume2.mu.Unlock()

	if volume1Closed || volume2Closed {
		t.Fatalf("expected neither volume closed after cancelled Shutdown, got volume1Closed=%v volume2Closed=%v", volume1Closed, volume2Closed)
	}

	if err := server.Close(); err != nil {
		t.Fatalf("server.Close failed: %v", err)
	}
	unblock()
	if err := waitSyncDone(t, syncDone1); !isVolumeCloseSyncError(err) {
		t.Fatalf("expected cancellation, stopping, or stream closed error for volume 1, got: %v", err)
	}
	if err := waitSyncDone(t, syncDone2); !isVolumeCloseSyncError(err) {
		t.Fatalf("expected cancellation, stopping, or stream closed error for volume 2, got: %v", err)
	}
}

func TestServer_Shutdown_FlushesStagedData(t *testing.T) {
	ctx := t.Context()
	backend := newRecordingBackend(NewMemoryBackend())
	server := NewTestServer(t, backend,
		WithServerBlobDurability(pb.BlobDurability_BLOB_DURABILITY_LOCAL),
		WithServerMetadataDurability(pb.MetadataDurability_BARRIER),
		WithServerSyncCoalesceWindow(10*time.Minute),
	)
	volumeID := "test-shutdown-flush-vol"

	volume, err := server.getOrCreateVolume(t.Context(), volumeID)
	if err != nil {
		t.Fatalf("getOrCreateVolume failed: %v", err)
	}

	createResp, err := testCreateFile(ctx, server, volumeID, "/test.bin", 0644, nil, 0, 0)
	if err != nil || createResp.GetError() != 0 {
		t.Fatalf("CreateFile failed: %v", err)
	}
	inodeID := createResp.GetAttr().GetInode().GetIno()

	data := bytes.Repeat([]byte("staged data flushed by Server.Shutdown "), 256)
	if _, _, _, writeErr := volume.WriteFile(ctx, inodeID, 0, data); writeErr != nil {
		t.Fatalf("WriteFile failed: %v", writeErr)
	}

	if count := backend.getPackCount(); count != 0 {
		t.Fatalf("expected 0 uploaded packs before Shutdown, got %d", count)
	}

	shutdownCtx, shutdownCancel := context.WithTimeout(ctx, 5*time.Second)
	defer shutdownCancel()

	shutdownDone := make(chan error, 1)
	go func() {
		shutdownDone <- server.Shutdown(shutdownCtx, 5*time.Second, time.Second)
	}()

	if shutdownErr := waitSyncDone(t, shutdownDone); shutdownErr != nil {
		t.Fatalf("expected Shutdown to succeed, got: %v", shutdownErr)
	}

	if count := backend.getPackCount(); count == 0 {
		t.Fatal("expected at least 1 uploaded pack in object store after Shutdown, got 0")
	}

	newServer := NewTestServer(t, backend)
	readResp, err := testReadFile(ctx, newServer, volumeID, "/test.bin", 0, int64(len(data)))
	if err != nil || readResp.GetError() != 0 {
		t.Fatalf("ReadFile from recovered server failed: %v, code=%d", err, readResp.GetError())
	}
	if !bytes.Equal(readResp.GetData(), data) {
		t.Fatalf("ReadFile content mismatch: got %d bytes, want %d bytes", len(readResp.GetData()), len(data))
	}
}
