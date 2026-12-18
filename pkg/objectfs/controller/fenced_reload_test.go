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
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	walpb "github.com/gke-labs/in-cluster-storage/pkg/api/wal/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/wal/buffer/buffertest"
	walclient "github.com/gke-labs/in-cluster-storage/pkg/wal/client"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type partitionableWalBufferClient struct {
	walpb.WalBufferClient
	mu      sync.Mutex
	cut     bool
	cancels []context.CancelFunc
}

func (c *partitionableWalBufferClient) Append(ctx context.Context, opts ...grpc.CallOption) (walpb.WalBuffer_AppendClient, error) {
	c.mu.Lock()
	if c.cut {
		c.mu.Unlock()
		return nil, status.Error(codes.Unavailable, "network partitioned")
	}
	streamCtx, cancel := context.WithCancel(ctx)
	c.cancels = append(c.cancels, cancel)
	c.mu.Unlock()
	return c.WalBufferClient.Append(streamCtx, opts...)
}

func (c *partitionableWalBufferClient) Cut() {
	c.mu.Lock()
	c.cut = true
	cancels := c.cancels
	c.cancels = nil
	c.mu.Unlock()
	for _, cancel := range cancels {
		cancel()
	}
}

func (c *partitionableWalBufferClient) Restore() {
	c.mu.Lock()
	c.cut = false
	c.mu.Unlock()
}

func startFencedTestController(
	t *testing.T,
	backend *MemoryBackend,
	bufferTest *buffertest.BufferTest,
	walClient walpb.WalBufferClient,
	walDirectory string,
	clientID string,
) *Server {
	t.Helper()
	server := NewServer(backend,
		WithServerWAL(walDirectory, bufferTest.Target, walclient.Witness),
		WithServerWALClient(walClient),
		WithServerWALDialOptions(bufferTest.DialOpts...),
		WithServerMetadataDir(t.TempDir()),
		WithServerWithoutFsync(),
		WithServerStreamFactory(func(volumeID string) (walclient.Stream, error) {
			return walclient.Open(t.Context(), walDirectory, StreamIDForVolume(volumeID), bufferTest.Target,
				walclient.WithGRPCClient(walClient),
				walclient.WithDialOptions(bufferTest.DialOpts...),
				walclient.WithoutFsync(),
				walclient.WithClientID(clientID),
			)
		}),
	)
	if err := server.Start(t.Context()); err != nil {
		t.Fatalf("server.Start(%s) failed: %v", clientID, err)
	}
	t.Cleanup(func() {
		if err := server.Close(); err != nil {
			t.Errorf("server.Close(%s) failed: %v", clientID, err)
		}
	})
	return server
}

func assertDegradedSegmentsMovedAside(t *testing.T, walDirectory string, volumeID string) {
	t.Helper()
	entries, err := os.ReadDir(walDirectory)
	if err != nil {
		t.Fatalf("ReadDir(%s) failed: %v", walDirectory, err)
	}
	prefix := fmt.Sprintf("stream-%s.", StreamIDForVolume(volumeID).String())
	for _, entry := range entries {
		if !entry.IsDir() || !strings.HasPrefix(entry.Name(), prefix) || !strings.HasSuffix(entry.Name(), ".degraded") {
			continue
		}
		movedEntries, err := os.ReadDir(filepath.Join(walDirectory, entry.Name()))
		if err != nil {
			t.Fatalf("ReadDir(%s) failed: %v", entry.Name(), err)
		}
		for _, moved := range movedEntries {
			if strings.HasSuffix(moved.Name(), ".wal") {
				return
			}
		}
	}
	t.Fatalf("expected moved-aside .wal segments under %s/%s*.degraded", walDirectory, prefix)
}

func TestServer_FencedVolumeDroppedSegmentsMovedAsideAndReloaded(t *testing.T) {
	ctx := t.Context()
	const volumeID = "test-fenced-reload-volume"

	backend := NewMemoryBackend()
	clock := &testClock{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	bufferTest, _ := buffertest.Start(ctx, t,
		buffertest.WithBackend(backend),
		buffertest.WithWriterLockGrace(writerLockGracePeriod),
		buffertest.WithClock(clock),
	)

	walDirectoryA := t.TempDir()
	clientA := &partitionableWalBufferClient{WalBufferClient: bufferTest.Client}
	controllerA := startFencedTestController(t, backend, bufferTest, clientA, walDirectoryA, "controller-a")

	initialData := []byte("initial-from-controller-a")
	createA, err := testCreateFile(ctx, controllerA, volumeID, "/initial.txt", 0644, initialData, 0, 0)
	if err != nil || createA.GetError() != 0 {
		t.Fatalf("controllerA CreateFile(/initial.txt) failed: err=%v code=%d", err, createA.GetError())
	}
	if fsyncA, err := controllerA.Fsync(ctx, &pb.FsyncRequest{
		VolumeId: volumeID,
		Inode:    createA.GetAttr().GetInode().GetIno(),
		Blocking: true,
	}); err != nil || fsyncA.GetError() != 0 {
		t.Fatalf("controllerA Fsync(/initial.txt) failed: err=%v code=%d", err, fsyncA.GetError())
	}

	controllerA.mu.RLock()
	volumeA := controllerA.volumes[volumeID]
	controllerA.mu.RUnlock()
	if volumeA == nil {
		t.Fatalf("expected volume %s loaded on controllerA", volumeID)
	}

	// Partition controllerA and write an uncommitted file into its local WAL segment.
	clientA.Cut()
	uncommittedCtx, uncommittedCancel := context.WithTimeout(ctx, 150*time.Millisecond)
	defer uncommittedCancel()
	if _, err := testCreateFile(uncommittedCtx, controllerA, volumeID, "/uncommitted.txt", 0644, []byte("fenced-epoch-write"), 0, 0); err == nil {
		t.Fatalf("expected partitioned CreateFile(/uncommitted.txt) to fail witness wait")
	}
	localSeq, witnessSeq, _ := volumeA.Stream().Watermarks()
	if localSeq <= witnessSeq {
		t.Fatalf("expected uncommitted local WAL record on controllerA: local=%d witness=%d", localSeq, witnessSeq)
	}

	// Start controllerB, wait for wal-buffer to observe controllerA's disconnect, then expire the grace period.
	controllerB := startFencedTestController(t, backend, bufferTest, bufferTest.Client, t.TempDir(), "controller-b")
	for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); {
		_, err := controllerB.Lookup(ctx, &pb.LookupRequest{VolumeId: volumeID, ParentInode: 1, Name: "initial.txt"})
		if err == nil || !strings.Contains(err.Error(), "held by another client") {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	clock.Advance(writerLockGracePeriod)

	committedByB := []byte("committed-by-controller-b")
	createB, err := testCreateFile(ctx, controllerB, volumeID, "/from-b.txt", 0644, committedByB, 0, 0)
	if err != nil || createB.GetError() != 0 {
		t.Fatalf("controllerB CreateFile(/from-b.txt) failed: err=%v code=%d", err, createB.GetError())
	}
	if fsyncB, err := controllerB.Fsync(ctx, &pb.FsyncRequest{
		VolumeId: volumeID,
		Inode:    createB.GetAttr().GetInode().GetIno(),
		Blocking: true,
	}); err != nil || fsyncB.GetError() != 0 {
		t.Fatalf("controllerB Fsync(/from-b.txt) failed: err=%v code=%d", err, fsyncB.GetError())
	}

	// Heal controllerA's partition so it reconnects with its stale epoch and is fenced.
	clientA.Restore()
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); {
		if volumeA.Fenced() != nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	fencedError := volumeA.Fenced()
	if fencedError == nil {
		t.Fatalf("expected controllerA's volume to become fenced after controllerB claimed a newer epoch")
	}
	if fencedError.WriterEpoch >= fencedError.AcceptedEpoch {
		t.Fatalf("expected WriterEpoch < AcceptedEpoch, got writer=%d accepted=%d", fencedError.WriterEpoch, fencedError.AcceptedEpoch)
	}

	// While controllerB still holds the writer lock, looking up on controllerA must drop
	// the fenced volume, move its local segments aside, and fail reload with Unavailable
	// rather than serving stale data.
	_, err = controllerA.Lookup(ctx, &pb.LookupRequest{VolumeId: volumeID, ParentInode: 1, Name: "uncommitted.txt"})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("Lookup on fenced controllerA while controllerB holds lock: code=%v err=%v, want Unavailable", status.Code(err), err)
	}
	assertDegradedSegmentsMovedAside(t, walDirectoryA, volumeID)

	// Shut down controllerB cleanly so it releases the writer lock.
	shutdownCtx, shutdownCancel := context.WithTimeout(ctx, 5*time.Second)
	defer shutdownCancel()
	if err := controllerB.Shutdown(shutdownCtx, 5*time.Second, time.Second); err != nil {
		t.Fatalf("controllerB.Shutdown failed: %v", err)
	}

	// ControllerA should now reload from wal-buffer, serve controllerB's committed state,
	// drop the fenced epoch's uncommitted file, and accept new writes.
	readFromB, err := testReadFile(ctx, controllerA, volumeID, "/from-b.txt", 0, int64(len(committedByB)))
	if err != nil || readFromB.GetError() != 0 || !bytes.Equal(readFromB.GetData(), committedByB) {
		t.Fatalf("controllerA ReadFile(/from-b.txt) after reload: err=%v code=%d data=%q, want %q",
			err, readFromB.GetError(), string(readFromB.GetData()), string(committedByB))
	}

	readInitial, err := testReadFile(ctx, controllerA, volumeID, "/initial.txt", 0, int64(len(initialData)))
	if err != nil || readInitial.GetError() != 0 || !bytes.Equal(readInitial.GetData(), initialData) {
		t.Fatalf("controllerA ReadFile(/initial.txt) after reload: err=%v code=%d data=%q, want %q",
			err, readInitial.GetError(), string(readInitial.GetData()), string(initialData))
	}

	lookupUncommitted, err := controllerA.Lookup(ctx, &pb.LookupRequest{VolumeId: volumeID, ParentInode: 1, Name: "uncommitted.txt"})
	if err != nil || lookupUncommitted.GetError() != int32(syscall.ENOENT) {
		t.Fatalf("controllerA Lookup(/uncommitted.txt) after reload: err=%v code=%d, want ENOENT", err, lookupUncommitted.GetError())
	}

	afterReloadData := []byte("written-by-controller-a-after-reload")
	createAfter, err := testCreateFile(ctx, controllerA, volumeID, "/after-reload.txt", 0644, afterReloadData, 0, 0)
	if err != nil || createAfter.GetError() != 0 {
		t.Fatalf("controllerA CreateFile(/after-reload.txt) after reload failed: err=%v code=%d", err, createAfter.GetError())
	}
	if fsyncAfter, err := controllerA.Fsync(ctx, &pb.FsyncRequest{
		VolumeId: volumeID,
		Inode:    createAfter.GetAttr().GetInode().GetIno(),
		Blocking: true,
	}); err != nil || fsyncAfter.GetError() != 0 {
		t.Fatalf("controllerA Fsync(/after-reload.txt) after reload failed: err=%v code=%d", err, fsyncAfter.GetError())
	}
	readAfter, err := testReadFile(ctx, controllerA, volumeID, "/after-reload.txt", 0, int64(len(afterReloadData)))
	if err != nil || readAfter.GetError() != 0 || !bytes.Equal(readAfter.GetData(), afterReloadData) {
		t.Fatalf("controllerA ReadFile(/after-reload.txt) after reload: err=%v code=%d data=%q, want %q",
			err, readAfter.GetError(), string(readAfter.GetData()), string(afterReloadData))
	}
}

func TestServer_FencedVolumeRetriesDropWhenMoveSegmentsAsideFails(t *testing.T) {
	ctx := t.Context()
	const volumeID = "test-fenced-move-aside-retry-volume"

	backend := NewMemoryBackend()
	clock := &testClock{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	bufferTest, _ := buffertest.Start(ctx, t,
		buffertest.WithBackend(backend),
		buffertest.WithWriterLockGrace(writerLockGracePeriod),
		buffertest.WithClock(clock),
	)

	walDirectoryA := t.TempDir()
	clientA := &partitionableWalBufferClient{WalBufferClient: bufferTest.Client}
	var openCount atomic.Int32
	controllerA := NewServer(backend,
		WithServerWAL(walDirectoryA, bufferTest.Target, walclient.Witness),
		WithServerWALClient(clientA),
		WithServerWALDialOptions(bufferTest.DialOpts...),
		WithServerMetadataDir(t.TempDir()),
		WithServerWithoutFsync(),
		WithServerStreamFactory(func(openedVolumeID string) (walclient.Stream, error) {
			openCount.Add(1)
			return walclient.Open(t.Context(), walDirectoryA, StreamIDForVolume(openedVolumeID), bufferTest.Target,
				walclient.WithGRPCClient(clientA),
				walclient.WithDialOptions(bufferTest.DialOpts...),
				walclient.WithoutFsync(),
				walclient.WithClientID("controller-a"),
			)
		}),
	)
	if err := controllerA.Start(ctx); err != nil {
		t.Fatalf("controllerA.Start failed: %v", err)
	}
	t.Cleanup(func() {
		if err := controllerA.Close(); err != nil {
			t.Errorf("controllerA.Close failed: %v", err)
		}
	})

	createA, err := testCreateFile(ctx, controllerA, volumeID, "/initial.txt", 0644, []byte("initial"), 0, 0)
	if err != nil || createA.GetError() != 0 {
		t.Fatalf("controllerA CreateFile(/initial.txt) failed: err=%v code=%d", err, createA.GetError())
	}
	if fsyncA, err := controllerA.Fsync(ctx, &pb.FsyncRequest{
		VolumeId: volumeID,
		Inode:    createA.GetAttr().GetInode().GetIno(),
		Blocking: true,
	}); err != nil || fsyncA.GetError() != 0 {
		t.Fatalf("controllerA Fsync(/initial.txt) failed: err=%v code=%d", err, fsyncA.GetError())
	}

	controllerA.mu.RLock()
	volumeA := controllerA.volumes[volumeID]
	controllerA.mu.RUnlock()

	clientA.Cut()
	controllerB := startFencedTestController(t, backend, bufferTest, bufferTest.Client, t.TempDir(), "controller-b")
	for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); {
		_, err := controllerB.Lookup(ctx, &pb.LookupRequest{VolumeId: volumeID, ParentInode: 1, Name: "initial.txt"})
		if err == nil || !strings.Contains(err.Error(), "held by another client") {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	clock.Advance(writerLockGracePeriod)

	committedByB := []byte("committed-by-b")
	createB, err := testCreateFile(ctx, controllerB, volumeID, "/from-b.txt", 0644, committedByB, 0, 0)
	if err != nil || createB.GetError() != 0 {
		t.Fatalf("controllerB CreateFile(/from-b.txt) failed: err=%v code=%d", err, createB.GetError())
	}
	if fsyncB, err := controllerB.Fsync(ctx, &pb.FsyncRequest{
		VolumeId: volumeID,
		Inode:    createB.GetAttr().GetInode().GetIno(),
		Blocking: true,
	}); err != nil || fsyncB.GetError() != 0 {
		t.Fatalf("controllerB Fsync(/from-b.txt) failed: err=%v code=%d", err, fsyncB.GetError())
	}
	shutdownCtx, shutdownCancel := context.WithTimeout(ctx, 5*time.Second)
	defer shutdownCancel()
	if err := controllerB.Shutdown(shutdownCtx, 5*time.Second, time.Second); err != nil {
		t.Fatalf("controllerB.Shutdown failed: %v", err)
	}

	clientA.Restore()
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); {
		if volumeA.Fenced() != nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if volumeA.Fenced() == nil {
		t.Fatalf("expected controllerA's volume to become fenced")
	}

	// Point controllerA's WAL directory through a regular file so MoveSegmentsAside fails reliably.
	blockingFile := filepath.Join(t.TempDir(), "not-a-dir")
	if err := os.WriteFile(blockingFile, []byte("block"), 0644); err != nil {
		t.Fatalf("WriteFile(%s) failed: %v", blockingFile, err)
	}
	controllerA.mu.Lock()
	controllerA.wal.dir = filepath.Join(blockingFile, "wal")
	controllerA.mu.Unlock()

	// Two consecutive lookups must both fail MoveSegmentsAside without removing the fenced
	// entry from s.volumes or reopening the stream over unmoved local segments.
	for attempt := 1; attempt <= 2; attempt++ {
		_, err := controllerA.Lookup(ctx, &pb.LookupRequest{VolumeId: volumeID, ParentInode: 1, Name: "from-b.txt"})
		if status.Code(err) != codes.Internal || !strings.Contains(err.Error(), "failed to move fenced WAL segments aside") {
			t.Fatalf("attempt %d: Lookup error = %v (code %v), want Internal move-aside error", attempt, err, status.Code(err))
		}
		if got := openCount.Load(); got != 1 {
			t.Fatalf("attempt %d: openCount = %d, want 1 (must not reopen while MoveSegmentsAside fails)", attempt, got)
		}
		controllerA.mu.RLock()
		loaded := controllerA.volumes[volumeID]
		controllerA.mu.RUnlock()
		if loaded != volumeA {
			t.Fatalf("attempt %d: expected fenced volume to remain in s.volumes after MoveSegmentsAside failure", attempt)
		}
	}

	// Once the WAL directory is usable again, the next lookup must complete MoveSegmentsAside,
	// drop the fenced entry, reload from wal-buffer, and serve controllerB's committed state.
	controllerA.mu.Lock()
	controllerA.wal.dir = walDirectoryA
	controllerA.mu.Unlock()

	readFromB, err := testReadFile(ctx, controllerA, volumeID, "/from-b.txt", 0, int64(len(committedByB)))
	if err != nil || readFromB.GetError() != 0 || !bytes.Equal(readFromB.GetData(), committedByB) {
		t.Fatalf("controllerA ReadFile(/from-b.txt) after retry: err=%v code=%d data=%q, want %q",
			err, readFromB.GetError(), string(readFromB.GetData()), string(committedByB))
	}
	if got := openCount.Load(); got != 2 {
		t.Fatalf("openCount after successful reload = %d, want 2", got)
	}
	assertDegradedSegmentsMovedAside(t, walDirectoryA, volumeID)
}
