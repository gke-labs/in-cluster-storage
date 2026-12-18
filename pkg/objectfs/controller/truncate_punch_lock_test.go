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
	"fmt"
	"io"
	"maps"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/grpcutil"
	"github.com/gke-labs/in-cluster-storage/pkg/objectstore"
)

const lockTestChunkSize = 64 * 1024

type hookGetBackend struct {
	ObjectStorageBackend
	onGet atomic.Pointer[func(context.Context) error]
}

func (b *hookGetBackend) setOnGet(hook func(context.Context) error) { b.onGet.Store(&hook) }

func (b *hookGetBackend) GetObject(ctx context.Context, volumeID, key string, offset, length int64, writer io.Writer) (objectstore.ObjectVersion, error) {
	if hook := b.onGet.Load(); hook != nil && *hook != nil {
		if err := (*hook)(ctx); err != nil {
			return objectstore.ObjectVersion{}, err
		}
	}
	return b.ObjectStorageBackend.GetObject(ctx, volumeID, key, offset, length, writer)
}

func setupEvictedLockTestFile(t *testing.T, volumeID string, size int) (*Server, *Volume, *hookGetBackend, uint64, uint64) {
	t.Helper()
	ctx := t.Context()
	backend := &hookGetBackend{ObjectStorageBackend: NewMemoryBackend()}
	server := NewTestServer(t, backend)
	t.Cleanup(func() {
		if err := server.Close(); err != nil {
			t.Errorf("server.Close failed: %v", err)
		}
	})
	volume := mustCreateVolume(t, server, volumeID)
	createFile := func(path string) uint64 {
		response, err := testCreateFile(ctx, server, volumeID, path, 0644, nil, 0, 0)
		if err != nil || response.GetError() != 0 {
			t.Fatalf("CreateFile(%s) failed: err=%v code=%d", path, err, response.GetError())
		}
		return response.GetAttr().GetInode().GetIno()
	}
	targetInode, otherInode := createFile("/target.bin"), createFile("/other.bin")
	if err := writeTestFile(ctx, server, volumeID, targetInode, 0, bytes.Repeat([]byte("A"), size), true); err != nil {
		t.Fatal(err)
	}
	volume.evictAllUploadedPacksForTest()
	return server, volume, backend, targetInode, otherInode
}

func checkRPCError(name string, code int32, err error) error {
	if err != nil {
		return err
	}
	if code != 0 {
		return fmt.Errorf("%s failed: code=%d", name, code)
	}
	return nil
}

func writeTestFile(ctx context.Context, server *Server, volumeID string, inode uint64, offset int64, data []byte, fsync bool) error {
	response, err := server.WriteFile(ctx, &pb.WriteFileRequest{VolumeId: volumeID, Inode: inode, Offset: offset, Data: data, WriteMode: pb.WriteMode_LAZY})
	if err := checkRPCError("WriteFile", response.GetError(), err); err != nil || !fsync {
		return err
	}
	return fsyncTestFile(ctx, server, volumeID, inode)
}

func fsyncTestFile(ctx context.Context, server *Server, volumeID string, inode uint64) error {
	response, err := server.Fsync(ctx, &pb.FsyncRequest{VolumeId: volumeID, Inode: inode, Blocking: true})
	return checkRPCError("Fsync", response.GetError(), err)
}

// startBlockedOperation runs operation until its first backend GetObject blocks,
// returning callbacks to release that GetObject and wait for completion.
func startBlockedOperation(t *testing.T, backend *hookGetBackend, operation func() error) (release func(), wait func()) {
	t.Helper()
	entered, releaseChannel := make(chan struct{}), make(chan struct{})
	var enterOnce, releaseOnce sync.Once
	backend.setOnGet(func(ctx context.Context) error {
		blocked := false
		enterOnce.Do(func() { blocked = true; close(entered) })
		if blocked {
			select {
			case <-releaseChannel:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	})
	release = func() { releaseOnce.Do(func() { close(releaseChannel) }) }
	t.Cleanup(release)

	done := make(chan error, 1)
	go func() { done <- operation() }()
	select {
	case <-entered:
	case err := <-done:
		t.Fatalf("operation finished before backend GetObject: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for backend GetObject")
	}
	wait = func() {
		t.Helper()
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("operation failed: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for operation to finish")
		}
	}
	return release, wait
}

func TestTruncateFileAndPunchHole_DropVolumeLockDuringBlobRead(t *testing.T) {
	testCases := []struct {
		name        string
		initialSize int
		operation   func(context.Context, *Volume, uint64) error
	}{
		{"TruncateInsideChunk", 2 * lockTestChunkSize, func(ctx context.Context, volume *Volume, inode uint64) error {
			_, err := volume.TruncateFile(ctx, inode, lockTestChunkSize+1000)
			return err
		}},
		{"TruncateToInline", 10 * 1024, func(ctx context.Context, volume *Volume, inode uint64) error {
			_, err := volume.TruncateFile(ctx, inode, 2048)
			return err
		}},
		{"PunchHolePartialChunk", 2 * lockTestChunkSize, func(ctx context.Context, volume *Volume, inode uint64) error {
			_, err := volume.PunchHole(ctx, inode, lockTestChunkSize+100, 200, true)
			return err
		}},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			ctx := t.Context()
			_, volume, backend, targetInode, otherInode := setupEvictedLockTestFile(t, "drop-lock-"+testCase.name, testCase.initialSize)
			release, wait := startBlockedOperation(t, backend, func() error {
				return testCase.operation(ctx, volume, targetInode)
			})
			metadataDone := make(chan error, 1)
			go func() { _, err := volume.GetAttr(ctx, otherInode); metadataDone <- err }()
			select {
			case err := <-metadataDone:
				if err != nil {
					t.Fatalf("GetAttr failed during blocked blob read: %v", err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("GetAttr blocked on volume lock while blob read was in flight")
			}
			release()
			wait()
		})
	}
}

func TestTruncateFileAndPunchHole_ConcurrentWriteBetweenReadAndLock(t *testing.T) {
	patch := []byte("UPDATED")
	fullChunkB := bytes.Repeat([]byte("B"), lockTestChunkSize)

	truncateOp := func(targetSize int64) func(context.Context, *Server, string, uint64) error {
		return func(ctx context.Context, server *Server, volumeID string, inode uint64) error {
			response, err := server.TruncateFile(ctx, &pb.TruncateFileRequest{VolumeId: volumeID, Inode: inode, Size: targetSize})
			return checkRPCError("TruncateFile", response.GetError(), err)
		}
	}
	punchOp := func(ctx context.Context, server *Server, volumeID string, inode uint64) error {
		response, err := server.PunchHole(ctx, &pb.PunchHoleRequest{VolumeId: volumeID, Inode: inode, Offset: lockTestChunkSize + 100, Length: 100, KeepSize: true})
		return checkRPCError("PunchHole", response.GetError(), err)
	}

	testCases := []struct {
		name                      string
		initialSize               int
		patchOffset, expectedSize int64
		patchData                 []byte
		zeroStart, zeroEnd        int64
		commitWrite, retryRPC     bool
		operation                 func(context.Context, *Server, string, uint64) error
	}{
		{"TruncateInsideChunk_Committed", 2 * lockTestChunkSize, lockTestChunkSize + 500, lockTestChunkSize + 1000, patch, 0, 0, true, true, truncateOp(lockTestChunkSize + 1000)},
		{"TruncateInsideChunk_Staged", 2 * lockTestChunkSize, lockTestChunkSize + 500, lockTestChunkSize + 1000, patch, 0, 0, false, true, truncateOp(lockTestChunkSize + 1000)},
		{"TruncateToInline_Committed", 10 * 1024, 500, 2048, patch, 0, 0, true, true, truncateOp(2048)},
		{"PunchHolePartialChunk_Committed", 2 * lockTestChunkSize, lockTestChunkSize + 500, 2 * lockTestChunkSize, patch, lockTestChunkSize + 100, lockTestChunkSize + 200, true, true, punchOp},
		{"PunchHolePartialChunk_Staged", 2 * lockTestChunkSize, lockTestChunkSize + 500, 2 * lockTestChunkSize, patch, lockTestChunkSize + 100, lockTestChunkSize + 200, false, true, punchOp},
		{"PunchHole_StagedOutsideRangeNoResend", 2 * lockTestChunkSize, 0, 2 * lockTestChunkSize, fullChunkB, lockTestChunkSize + 100, lockTestChunkSize + 200, false, false, punchOp},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			ctx := t.Context()
			volumeID := "concurrent-write-" + testCase.name
			server, volume, backend, targetInode, _ := setupEvictedLockTestFile(t, volumeID, testCase.initialSize)
			release, wait := startBlockedOperation(t, backend, func() error {
				if !testCase.retryRPC {
					return testCase.operation(ctx, server, volumeID, targetInode)
				}
				_, err := grpcutil.Retry(ctx, func(ctx context.Context) (struct{}, error) {
					return struct{}{}, testCase.operation(ctx, server, volumeID, targetInode)
				})
				return err
			})
			if err := writeTestFile(ctx, server, volumeID, targetInode, testCase.patchOffset, testCase.patchData, testCase.commitWrite); err != nil {
				t.Fatal(err)
			}
			release()
			wait()
			if !testCase.commitWrite {
				if err := fsyncTestFile(ctx, server, volumeID, targetInode); err != nil {
					t.Fatal(err)
				}
			}
			data, totalSize, _, err := volume.ReadFile(ctx, targetInode, 0, testCase.expectedSize+lockTestChunkSize)
			if err != nil {
				t.Fatalf("ReadFile failed: %v", err)
			}
			if totalSize != testCase.expectedSize || int64(len(data)) != testCase.expectedSize {
				t.Fatalf("final size=%d read=%d, want %d", totalSize, len(data), testCase.expectedSize)
			}
			if !bytes.Equal(data[testCase.patchOffset:testCase.patchOffset+int64(len(testCase.patchData))], testCase.patchData) {
				t.Fatalf("bytes at offset %d did not match expected write", testCase.patchOffset)
			}
			if testCase.zeroEnd > testCase.zeroStart && !bytes.Equal(data[testCase.zeroStart:testCase.zeroEnd], make([]byte, testCase.zeroEnd-testCase.zeroStart)) {
				t.Fatalf("punched range [%d,%d) was not zeroed", testCase.zeroStart, testCase.zeroEnd)
			}
		})
	}
}

func TestPunchHole_IdenticalBoundaryChunksCloned(t *testing.T) {
	ctx := t.Context()
	_, volume, _, targetInode, _ := setupEvictedLockTestFile(t, "clone-shared-digest", 2*lockTestChunkSize)
	if _, err := volume.PunchHole(ctx, targetInode, lockTestChunkSize/2, lockTestChunkSize, true); err != nil {
		t.Fatalf("PunchHole failed: %v", err)
	}
	data, _, _, err := volume.ReadFile(ctx, targetInode, 0, 2*lockTestChunkSize)
	if err != nil {
		t.Fatalf("ReadFile failed: %v", err)
	}
	half := bytes.Repeat([]byte("A"), lockTestChunkSize/2)
	if !bytes.Equal(data, bytes.Join([][]byte{half, make([]byte, lockTestChunkSize), half}, nil)) {
		t.Fatalf("punched identical chunks mismatch (trailing byte=%q, want 'A')", data[len(data)-1])
	}
}

func TestPunchHole_StagedWriteInFullyCoveredChunkResends(t *testing.T) {
	ctx := t.Context()
	volumeID := "punch-staged-fully-covered"
	server, volume, backend, targetInode, _ := setupEvictedLockTestFile(t, volumeID, 3*lockTestChunkSize)

	request := &pb.PunchHoleRequest{
		VolumeId: volumeID,
		Inode:    targetInode,
		Offset:   lockTestChunkSize / 2,
		Length:   2 * lockTestChunkSize,
		KeepSize: true,
	}

	var firstErr error
	release, wait := startBlockedOperation(t, backend, func() error {
		_, firstErr = server.PunchHole(ctx, request)
		return nil
	})
	if err := writeTestFile(ctx, server, volumeID, targetInode, lockTestChunkSize+500, []byte("UPDATED"), false); err != nil {
		t.Fatal(err)
	}
	release()
	wait()

	if _, resend := grpcutil.ResendDelay(firstErr); !resend {
		t.Fatalf("first PunchHole err = %v, want resend status", firstErr)
	}
	response, err := server.PunchHole(ctx, request)
	if err := checkRPCError("PunchHole retry", response.GetError(), err); err != nil {
		t.Fatal(err)
	}
	if err := fsyncTestFile(ctx, server, volumeID, targetInode); err != nil {
		t.Fatal(err)
	}

	data, _, _, err := volume.ReadFile(ctx, targetInode, 0, 3*lockTestChunkSize)
	if err != nil {
		t.Fatalf("ReadFile failed: %v", err)
	}
	half := bytes.Repeat([]byte("A"), lockTestChunkSize/2)
	if !bytes.Equal(data, bytes.Join([][]byte{half, make([]byte, 2*lockTestChunkSize), half}, nil)) {
		t.Fatal("hole across fully covered interior chunk was not intact after retry and sync")
	}
}

func TestTruncateAndPunchHoleAttempts_NoMutationWhenBlobsMissing(t *testing.T) {
	testCases := []struct {
		name        string
		initialSize int
		stageOffset int64
		attempt     func(context.Context, *Volume, uint64) (*pb.EntryAttr, []chunkBlobRequest, error)
	}{
		{"TruncateInsideChunk", 2 * lockTestChunkSize, lockTestChunkSize + 500, func(ctx context.Context, volume *Volume, inode uint64) (*pb.EntryAttr, []chunkBlobRequest, error) {
			return volume.truncateFileAttempt(ctx, inode, lockTestChunkSize+1000, map[string][]byte{})
		}},
		{"TruncateToInline", 10 * 1024, 500, func(ctx context.Context, volume *Volume, inode uint64) (*pb.EntryAttr, []chunkBlobRequest, error) {
			return volume.truncateFileAttempt(ctx, inode, 2048, map[string][]byte{})
		}},
		{"PunchHolePartialChunk", 2 * lockTestChunkSize, 0, func(ctx context.Context, volume *Volume, inode uint64) (*pb.EntryAttr, []chunkBlobRequest, error) {
			return volume.punchHoleAttempt(ctx, inode, lockTestChunkSize+100, 100, true, map[string][]byte{})
		}},
	}

	snapshot := func(t *testing.T, volume *Volume, inode uint64) (int64, map[uint32]CachedChunk, map[int]stagedChunkReference, int64, time.Time) {
		t.Helper()
		volume.mu.Lock()
		node, err := volume.getOrLoadInodeLocked(t.Context(), nil, inode)
		if err != nil {
			volume.mu.Unlock()
			t.Fatalf("getOrLoadInodeLocked failed: %v", err)
		}
		if err := volume.ensureInodeChunksLoadedLocked(t.Context(), nil, node); err != nil {
			volume.mu.Unlock()
			t.Fatalf("ensureInodeChunksLoadedLocked failed: %v", err)
		}
		size, chunks := node.Row.GetSize(), maps.Clone(node.Chunks)
		volume.stagingMu.Lock()
		var staged map[int]stagedChunkReference
		var stagedSize int64
		var stagedMtime time.Time
		if file := volume.stagedFiles[inode]; file != nil {
			staged = maps.Clone(file.chunks)
			stagedSize, stagedMtime = file.size, file.mtime
		}
		volume.stagingMu.Unlock()
		volume.mu.Unlock()
		return size, chunks, staged, stagedSize, stagedMtime
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			ctx := t.Context()
			volumeID := "no-mutation-" + testCase.name
			server, volume, _, targetInode, _ := setupEvictedLockTestFile(t, volumeID, testCase.initialSize)
			if err := writeTestFile(ctx, server, volumeID, targetInode, testCase.stageOffset, []byte("STAGED"), false); err != nil {
				t.Fatal(err)
			}

			sizeBefore, chunksBefore, stagedBefore, stagedSizeBefore, stagedMtimeBefore := snapshot(t, volume, targetInode)
			attr, missing, err := testCase.attempt(ctx, volume, targetInode)
			if err != nil || attr != nil || len(missing) == 0 {
				t.Fatalf("attempt returned attr=%v missing=%v err=%v, want nil attr, non-empty missing, nil err", attr, missing, err)
			}

			sizeAfter, chunksAfter, stagedAfter, stagedSizeAfter, stagedMtimeAfter := snapshot(t, volume, targetInode)
			if sizeAfter != sizeBefore || !maps.Equal(chunksAfter, chunksBefore) {
				t.Fatalf("inode state mutated: size %d->%d chunks %v->%v", sizeBefore, sizeAfter, chunksBefore, chunksAfter)
			}
			if !maps.Equal(stagedAfter, stagedBefore) || stagedSizeAfter != stagedSizeBefore || !stagedMtimeAfter.Equal(stagedMtimeBefore) {
				t.Fatalf("staged state mutated: chunks %v->%v size %d->%d mtime %v->%v", stagedBefore, stagedAfter, stagedSizeBefore, stagedSizeAfter, stagedMtimeBefore, stagedMtimeAfter)
			}
		})
	}
}

func TestTruncateFileAndPunchHole_ResendsWhenFileKeepsChanging(t *testing.T) {
	testCases := []struct {
		name      string
		operation func(context.Context, *Server, string, uint64) error
	}{
		{"TruncateFile", func(ctx context.Context, server *Server, volumeID string, inode uint64) error {
			_, err := server.TruncateFile(ctx, &pb.TruncateFileRequest{VolumeId: volumeID, Inode: inode, Size: lockTestChunkSize + 1000})
			return err
		}},
		{"PunchHole", func(ctx context.Context, server *Server, volumeID string, inode uint64) error {
			_, err := server.PunchHole(ctx, &pb.PunchHoleRequest{VolumeId: volumeID, Inode: inode, Offset: lockTestChunkSize + 100, Length: 100, KeepSize: true})
			return err
		}},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			volumeID := "keep-changing-" + testCase.name
			server, volume, backend, targetInode, _ := setupEvictedLockTestFile(t, volumeID, 2*lockTestChunkSize)
			var mutating atomic.Bool
			var attempts atomic.Int32
			backend.setOnGet(func(ctx context.Context) error {
				if !mutating.CompareAndSwap(false, true) {
					return nil
				}
				defer mutating.Store(false)
				step := attempts.Add(1)
				if err := writeTestFile(ctx, server, volumeID, targetInode, lockTestChunkSize+500, []byte{byte('B' + step)}, true); err != nil {
					return err
				}
				volume.evictAllUploadedPacksForTest()
				return nil
			})
			err := testCase.operation(t.Context(), server, volumeID, targetInode)
			if _, resend := grpcutil.ResendDelay(err); !resend {
				t.Fatalf("expected resend status, got %v", err)
			}
			if got := int(attempts.Load()); got != maxChunkBlobFetches {
				t.Fatalf("attempts = %d, want %d", got, maxChunkBlobFetches)
			}
		})
	}
}
