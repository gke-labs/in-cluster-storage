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
	walclient "github.com/gke-labs/in-cluster-storage/pkg/wal/client"
	"github.com/gke-labs/in-cluster-storage/pkg/wal/streamserver/streamservertest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type partitionableWalBufferClient struct {
	walpb.StreamServerClient
	mu      sync.Mutex
	cut     bool
	cancels []context.CancelFunc
}

func (c *partitionableWalBufferClient) Append(ctx context.Context, opts ...grpc.CallOption) (walpb.StreamServer_AppendClient, error) {
	c.mu.Lock()
	if c.cut {
		c.mu.Unlock()
		return nil, status.Error(codes.Unavailable, "network partitioned")
	}
	streamCtx, cancel := context.WithCancel(ctx)
	c.cancels = append(c.cancels, cancel)
	c.mu.Unlock()
	return c.StreamServerClient.Append(streamCtx, opts...)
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

func startLeadershipTestController(
	t *testing.T,
	backend *MemoryBackend,
	bufferTest *streamservertest.BufferTest,
	walClient walpb.StreamServerClient,
	walDirectory string,
	clientID string,
	extraOpts ...ServerOption,
) *Server {
	t.Helper()
	opts := []ServerOption{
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
	}
	opts = append(opts, extraOpts...)
	server, err := NewServer(backend, opts...)
	if err != nil {
		t.Fatalf("NewServer(%s) failed: %v", clientID, err)
	}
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

func TestServer_LostLeadershipVolumeDroppedSegmentsMovedAsideAndReloaded(t *testing.T) {
	ctx := t.Context()
	const volumeID = "test-lost-leadership-reload-volume"

	backend := NewMemoryBackend()
	clock := &testClock{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	bufferTest, _ := streamservertest.Start(ctx, t,
		streamservertest.WithBackend(backend),
		streamservertest.WithWriterLockGrace(writerLockGracePeriod),
		streamservertest.WithClock(clock),
	)

	walDirectoryA := t.TempDir()
	clientA := &partitionableWalBufferClient{StreamServerClient: bufferTest.Client}
	controllerA := startLeadershipTestController(t, backend, bufferTest, clientA, walDirectoryA, "controller-a")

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

	volumeA, _ := controllerA.loadedVolume(volumeID)
	if volumeA == nil {
		t.Fatalf("expected volume %s loaded on controllerA", volumeID)
	}

	// Partition controllerA and write an uncommitted file into its local WAL segment.
	clientA.Cut()
	uncommittedCtx, uncommittedCancel := context.WithTimeout(ctx, 150*time.Millisecond)
	defer uncommittedCancel()
	if _, err := testCreateFile(uncommittedCtx, controllerA, volumeID, "/uncommitted.txt", 0644, []byte("superseded-epoch-write"), 0, 0); err == nil {
		t.Fatalf("expected partitioned CreateFile(/uncommitted.txt) to fail witness wait")
	}
	localSeq, witnessSeq, _ := volumeA.Stream().Watermarks()
	if localSeq <= witnessSeq {
		t.Fatalf("expected uncommitted local WAL record on controllerA: local=%d witness=%d", localSeq, witnessSeq)
	}

	// Start controllerB, wait for wal-buffer to observe controllerA's disconnect, then expire the grace period.
	controllerB := startLeadershipTestController(t, backend, bufferTest, bufferTest.Client, t.TempDir(), "controller-b")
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

	// Heal controllerA's partition so it reconnects with its stale epoch and learns it lost leadership.
	clientA.Restore()
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); {
		if volumeA.LostLeadership() != nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	lostLeadershipError := volumeA.LostLeadership()
	if lostLeadershipError == nil {
		t.Fatalf("expected controllerA to learn it lost leadership after controllerB claimed a newer epoch")
	}
	if lostLeadershipError.WriterEpoch >= lostLeadershipError.AcceptedEpoch {
		t.Fatalf("expected WriterEpoch < AcceptedEpoch, got writer=%d accepted=%d", lostLeadershipError.WriterEpoch, lostLeadershipError.AcceptedEpoch)
	}

	// While controllerB still holds leadership, looking up on controllerA must drop
	// the volume, move its local segments aside, and fail reload with Unavailable
	// rather than serving stale data.
	_, err = controllerA.Lookup(ctx, &pb.LookupRequest{VolumeId: volumeID, ParentInode: 1, Name: "uncommitted.txt"})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("Lookup on controllerA after losing leadership while controllerB is leader: code=%v err=%v, want Unavailable", status.Code(err), err)
	}
	assertDegradedSegmentsMovedAside(t, walDirectoryA, volumeID)

	// Shut down controllerB cleanly so it releases leadership.
	shutdownCtx, shutdownCancel := context.WithTimeout(ctx, 5*time.Second)
	defer shutdownCancel()
	if err := controllerB.Shutdown(shutdownCtx, 5*time.Second, time.Second); err != nil {
		t.Fatalf("controllerB.Shutdown failed: %v", err)
	}

	// ControllerA should now reload from wal-buffer, serve controllerB's committed state,
	// drop the superseded leader epoch's uncommitted file, and accept new writes.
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

func TestServer_LostLeadershipVolumeRetriesDropWhenMoveSegmentsAsideFails(t *testing.T) {
	ctx := t.Context()
	const volumeID = "test-lost-leadership-move-aside-retry-volume"

	backend := NewMemoryBackend()
	clock := &testClock{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	bufferTest, _ := streamservertest.Start(ctx, t,
		streamservertest.WithBackend(backend),
		streamservertest.WithWriterLockGrace(writerLockGracePeriod),
		streamservertest.WithClock(clock),
	)

	walDirectoryA := t.TempDir()
	clientA := &partitionableWalBufferClient{StreamServerClient: bufferTest.Client}
	var openCount atomic.Int32
	controllerA, err := NewServer(backend,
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
	if err != nil {
		t.Fatalf("NewServer(controllerA) failed: %v", err)
	}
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

	volumeA, _ := controllerA.loadedVolume(volumeID)

	clientA.Cut()
	controllerB := startLeadershipTestController(t, backend, bufferTest, bufferTest.Client, t.TempDir(), "controller-b")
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
		if volumeA.LostLeadership() != nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if volumeA.LostLeadership() == nil {
		t.Fatalf("expected controllerA to report lost leadership for the volume")
	}

	// Point controllerA's WAL directory through a regular file so MoveSegmentsAside fails reliably.
	blockingFile := filepath.Join(t.TempDir(), "not-a-dir")
	if err := os.WriteFile(blockingFile, []byte("block"), 0644); err != nil {
		t.Fatalf("WriteFile(%s) failed: %v", blockingFile, err)
	}
	controllerA.mu.Lock()
	controllerA.wal.dir = filepath.Join(blockingFile, "wal")
	controllerA.mu.Unlock()

	// Two consecutive lookups must both fail MoveSegmentsAside without removing the entry
	// from s.volumes or reopening the stream over unmoved local segments.
	for attempt := 1; attempt <= 2; attempt++ {
		_, err := controllerA.Lookup(ctx, &pb.LookupRequest{VolumeId: volumeID, ParentInode: 1, Name: "from-b.txt"})
		if status.Code(err) != codes.Internal || !strings.Contains(err.Error(), "failed to move superseded WAL segments aside") {
			t.Fatalf("attempt %d: Lookup error = %v (code %v), want Internal move-aside error", attempt, err, status.Code(err))
		}
		if got := openCount.Load(); got != 1 {
			t.Fatalf("attempt %d: openCount = %d, want 1 (must not reopen while MoveSegmentsAside fails)", attempt, got)
		}
		loaded, _ := controllerA.loadedVolume(volumeID)
		if loaded != volumeA {
			t.Fatalf("attempt %d: expected volume to remain in s.volumes after MoveSegmentsAside failure", attempt)
		}
	}

	// Once the WAL directory is usable again, the next lookup must complete MoveSegmentsAside,
	// drop the superseded entry, reload from wal-buffer, and serve controllerB's committed state.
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

func TestServer_Shutdown_DropsLostLeadershipVolumeAndDrainsHealthyVolume(t *testing.T) {
	createCommittedFile := func(t *testing.T, server *Server, volumeID, path string, content []byte) {
		t.Helper()
		ctx := t.Context()
		created, err := testCreateFile(ctx, server, volumeID, path, 0644, content, 0, 0)
		if err != nil || created.GetError() != 0 {
			t.Fatalf("CreateFile(%s:%s) failed: err=%v code=%d", volumeID, path, err, created.GetError())
		}
		synced, err := server.Fsync(ctx, &pb.FsyncRequest{
			VolumeId: volumeID,
			Inode:    created.GetAttr().GetInode().GetIno(),
			Blocking: true,
		})
		if err != nil || synced.GetError() != 0 {
			t.Fatalf("Fsync(%s:%s) failed: err=%v code=%d", volumeID, path, err, synced.GetError())
		}
	}

	for _, testCase := range []struct {
		name                         string
		loseLeadershipBeforeShutdown bool
		failMoveAside                bool
	}{
		{name: "already_lost_leadership", loseLeadershipBeforeShutdown: true},
		{name: "lost_leadership_while_draining", loseLeadershipBeforeShutdown: false},
		{name: "move_aside_error", loseLeadershipBeforeShutdown: true, failMoveAside: true},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			ctx := t.Context()
			supersededVolumeID := "test-shutdown-superseded-" + testCase.name
			healthyVolumeID := "test-shutdown-healthy-" + testCase.name

			backend := NewMemoryBackend()
			clock := &testClock{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
			bufferTest, _ := streamservertest.Start(ctx, t,
				streamservertest.WithBackend(backend),
				streamservertest.WithWriterLockGrace(writerLockGracePeriod),
				streamservertest.WithClock(clock),
			)

			walDirectoryA := t.TempDir()
			clientA := &partitionableWalBufferClient{StreamServerClient: bufferTest.Client}
			controllerA := startLeadershipTestController(t, backend, bufferTest, clientA, walDirectoryA, "controller-a",
				WithServerBlobDurability(pb.BlobDurability_BLOB_DURABILITY_LOCAL),
			)
			createCommittedFile(t, controllerA, supersededVolumeID, "/initial.txt", []byte("initial"))
			createCommittedFile(t, controllerA, healthyVolumeID, "/initial.txt", []byte("initial"))
			healthyVolume, _ := controllerA.loadedVolume(healthyVolumeID)
			if err := healthyVolume.PersistMetadataDurability(ctx, pb.MetadataDurability_BARRIER); err != nil {
				t.Fatalf("healthyVolume.PersistMetadataDurability(BARRIER): %v", err)
			}

			// Write a chunked file on the healthy LOCAL volume so Shutdown must seal and upload its local pack via Volume.Stop.
			stagedPayload := bytes.Repeat([]byte("staged-on-healthy-volume-drained-by-shutdown"), 256)
			createdStaged, err := testCreateFile(ctx, controllerA, healthyVolumeID, "/staged.txt", 0644, nil, 0, 0)
			if err != nil || createdStaged.GetError() != 0 {
				t.Fatalf("controllerA CreateFile(/staged.txt) failed: err=%v code=%d", err, createdStaged.GetError())
			}
			writtenStaged, err := controllerA.WriteFile(ctx, &pb.WriteFileRequest{
				VolumeId: healthyVolumeID,
				Inode:    createdStaged.GetAttr().GetInode().GetIno(),
				Offset:   0,
				Data:     stagedPayload,
			})
			if err != nil || writtenStaged.GetError() != 0 {
				t.Fatalf("controllerA WriteFile(/staged.txt) failed: err=%v code=%d", err, writtenStaged.GetError())
			}

			supersededVolume, _ := controllerA.loadedVolume(supersededVolumeID)
			if controllerA.Stats().LocalStagingBytes == 0 {
				t.Fatalf("expected pending local pack bytes on healthy volume before Shutdown")
			}

			// Partition controllerA and append an uncommitted local record on the volume that will lose leadership.
			clientA.Cut()
			uncommittedCtx, uncommittedCancel := context.WithTimeout(ctx, 150*time.Millisecond)
			defer uncommittedCancel()
			if _, err := testCreateFile(uncommittedCtx, controllerA, supersededVolumeID, "/uncommitted.txt", 0644, []byte("superseded-epoch-write"), 0, 0); err == nil {
				t.Fatalf("expected partitioned CreateFile(/uncommitted.txt) to fail witness wait")
			}

			// Replacement leader controllerB takes over only supersededVolumeID and commits a new file.
			controllerB := startLeadershipTestController(t, backend, bufferTest, bufferTest.Client, t.TempDir(), "controller-b")
			for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); {
				_, err := controllerB.Lookup(ctx, &pb.LookupRequest{VolumeId: supersededVolumeID, ParentInode: 1, Name: "initial.txt"})
				if err == nil || !strings.Contains(err.Error(), "held by another client") {
					break
				}
				time.Sleep(5 * time.Millisecond)
			}
			clock.Advance(writerLockGracePeriod)

			committedByB := []byte("committed-by-controller-b")
			createCommittedFile(t, controllerB, supersededVolumeID, "/from-b.txt", committedByB)

			// Keep attemptTimeout and retryInterval larger than shutdownCtx's deadline so any retry
			// on the volume that lost leadership would fail with DeadlineExceeded.
			shutdownCtx, shutdownCancel := context.WithTimeout(ctx, 5*time.Second)
			defer shutdownCancel()

			var shutdownErr error
			if testCase.loseLeadershipBeforeShutdown {
				clientA.Restore()
				for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline) && supersededVolume.LostLeadership() == nil; {
					time.Sleep(10 * time.Millisecond)
				}
				if supersededVolume.LostLeadership() == nil {
					t.Fatalf("expected controllerA to lose leadership for volume %s before Shutdown", supersededVolumeID)
				}
				if testCase.failMoveAside {
					blockingFile := filepath.Join(t.TempDir(), "not-a-dir")
					if err := os.WriteFile(blockingFile, []byte("block"), 0644); err != nil {
						t.Fatalf("WriteFile(%s) failed: %v", blockingFile, err)
					}
					controllerA.mu.Lock()
					controllerA.wal.dir = filepath.Join(blockingFile, "wal")
					controllerA.mu.Unlock()
				}
				shutdownErr = controllerA.Shutdown(shutdownCtx, 10*time.Second, 10*time.Second)
			} else {
				if supersededVolume.LostLeadership() != nil {
					t.Fatalf("expected volume %s not yet to report lost leadership while partitioned", supersededVolumeID)
				}
				shutdownDone := make(chan error, 1)
				go func() {
					shutdownDone <- controllerA.Shutdown(shutdownCtx, 10*time.Second, 10*time.Second)
				}()
				stopping := false
				for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); {
					supersededVolume.stagingMu.Lock()
					stopping = supersededVolume.stopping
					supersededVolume.stagingMu.Unlock()
					if stopping {
						break
					}
					time.Sleep(5 * time.Millisecond)
				}
				if !stopping {
					t.Fatalf("timed out waiting for Shutdown to start stopping volume %s", supersededVolumeID)
				}
				clientA.Restore()
				shutdownErr = <-shutdownDone
			}

			if testCase.failMoveAside {
				if shutdownErr == nil || !strings.Contains(shutdownErr.Error(), "failed to move superseded WAL segments aside") {
					t.Fatalf("controllerA.Shutdown error = %v, want move-aside failure", shutdownErr)
				}
			} else {
				if shutdownErr != nil {
					t.Fatalf("controllerA.Shutdown failed: %v", shutdownErr)
				}
				assertDegradedSegmentsMovedAside(t, walDirectoryA, supersededVolumeID)
			}

			// Verify healthy volume's staged write was drained cleanly by opening it on a fresh controller.
			controllerC := startLeadershipTestController(t, backend, bufferTest, bufferTest.Client, t.TempDir(), "controller-c")
			readStaged, err := testReadFile(ctx, controllerC, healthyVolumeID, "/staged.txt", 0, int64(len(stagedPayload)))
			if err != nil || readStaged.GetError() != 0 || !bytes.Equal(readStaged.GetData(), stagedPayload) {
				t.Fatalf("controllerC ReadFile(%s:/staged.txt) after Shutdown: err=%v code=%d data=%q, want %q",
					healthyVolumeID, err, readStaged.GetError(), string(readStaged.GetData()), string(stagedPayload))
			}

			// Verify controllerB's authoritative volume state is intact and excludes controllerA's uncommitted write.
			readFromB, err := testReadFile(ctx, controllerB, supersededVolumeID, "/from-b.txt", 0, int64(len(committedByB)))
			if err != nil || readFromB.GetError() != 0 || !bytes.Equal(readFromB.GetData(), committedByB) {
				t.Fatalf("controllerB ReadFile(%s:/from-b.txt): err=%v code=%d data=%q, want %q",
					supersededVolumeID, err, readFromB.GetError(), string(readFromB.GetData()), string(committedByB))
			}
			lookupUncommitted, err := controllerB.Lookup(ctx, &pb.LookupRequest{VolumeId: supersededVolumeID, ParentInode: 1, Name: "uncommitted.txt"})
			if err != nil || lookupUncommitted.GetError() != int32(syscall.ENOENT) {
				t.Fatalf("controllerB Lookup(%s:/uncommitted.txt): err=%v code=%d, want ENOENT",
					supersededVolumeID, err, lookupUncommitted.GetError())
			}
		})
	}
}
