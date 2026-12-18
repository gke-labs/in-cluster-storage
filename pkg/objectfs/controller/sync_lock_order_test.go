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
	"fmt"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
)

// TestSyncAndCloseFsyncLockOrder exercises the interleaving that triggered the
// controller lock-order deadlock (issue #890):
//
//  1. A blocking fsync after a 4096-byte (inline-sized) write enters
//     executeSyncLocked, takes v.mu.Lock(), and in appendSyncRecordsLocked's
//     inline-data branch calls readStagedChunkBytes, which acquires v.stagingMu.
//  2. A close-triggered non-blocking fsync on an inode with no staged chunks
//     enters FsyncWithEpoch, takes v.stagingMu.Lock(), and calls v.Position()
//     while holding v.stagingMu. Previously Position() took v.mu.RLock(),
//     inverting the lock order against (1).
//  3. An Open on a file with staged data on a CLOSE_TO_OPEN volume enters
//     openBarrier. Because the volume is CLOSE_TO_OPEN and the inode has staged
//     chunks, openBarrier takes v.stagingMu and cannot take its clean-inode fast
//     return: it either waits on v.syncCond while a sync is in flight and loops
//     back to the top-of-loop v.Degraded() check, or runs syncInodesLocked and
//     checks v.Degraded() right after. Moving either v.Degraded() call (which
//     takes v.mu.RLock()) under v.stagingMu inverts the lock order against (1).
//  4. A fourth goroutine calls Lookup on an unrelated volume to verify the
//     controller stays responsive across volumes.
func TestSyncAndCloseFsyncLockOrder(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	deadlocked := false
	server := newTestServerWithoutCleanup(t, NewMemoryBackend())
	// Skip server.Close after detecting a deadlock: Close acquires server.mu,
	// v.mu, and v.stagingMu and would block on the same stuck locks until the
	// package timeout, preventing t.Fatal from finishing and printing its report.
	t.Cleanup(func() {
		if deadlocked {
			return
		}
		if err := server.Close(); err != nil {
			t.Errorf("server.Close failed on test cleanup: %v", err)
		}
	})

	const (
		primaryVolumeID   = "lock-order-primary"
		unrelatedVolumeID = "lock-order-unrelated"
		inlineFileSize    = 4096
		rounds            = 200
		callTimeout       = 5 * time.Second
	)

	primaryVolume := mustCreateVolume(t, server, primaryVolumeID)
	primaryVolume.SetConsistencyMode(pb.ConsistencyMode_CLOSE_TO_OPEN)
	mustCreateVolume(t, server, unrelatedVolumeID)

	createFile := func(volumeID, name string) uint64 {
		t.Helper()
		response, err := server.CreateFile(ctx, &pb.CreateFileRequest{
			VolumeId:    volumeID,
			ParentInode: 1,
			Name:        name,
			Mode:        0644,
		})
		if err != nil || response.GetError() != 0 {
			t.Fatalf("CreateFile(%s/%s) failed: err=%v code=%d", volumeID, name, err, response.GetError())
		}
		return response.GetAttr().GetInode().GetIno()
	}

	inlineInode := createFile(primaryVolumeID, "inline.bin")
	cleanInode := createFile(primaryVolumeID, "clean.bin")
	openInode := createFile(primaryVolumeID, "open-barrier.bin")
	createFile(unrelatedVolumeID, "other.bin")

	payload := make([]byte, inlineFileSize)
	for i := range payload {
		payload[i] = byte(i % 251)
	}
	openPayload := append([]byte(nil), payload...)

	workerNames := [4]string{"blocking-inline-fsync", "close-nonblocking-fsync", "open-barrier", "unrelated-volume-lookup"}
	var lastProgress [4]atomic.Int64
	startNanoseconds := time.Now().UnixNano()
	for i := range lastProgress {
		lastProgress[i].Store(startNanoseconds)
	}

	stopWorkers := make(chan struct{})
	workerErrors := make(chan error, 4)
	var wg sync.WaitGroup
	wg.Add(4)

	// Worker 0: repeatedly writes 4096 bytes and runs a blocking fsync (v.mu -> v.stagingMu).
	go func() {
		defer wg.Done()
		defer close(stopWorkers)
		for i := 0; i < rounds && ctx.Err() == nil; i++ {
			payload[0] = byte(i)
			writeResponse, err := server.WriteFile(ctx, &pb.WriteFileRequest{
				VolumeId:  primaryVolumeID,
				Inode:     inlineInode,
				Offset:    0,
				Data:      payload,
				WriteMode: pb.WriteMode_LAZY,
			})
			if err != nil || writeResponse.GetError() != 0 {
				workerErrors <- fmt.Errorf("WriteFile round %d failed: err=%v code=%d", i, err, writeResponse.GetError())
				return
			}
			fsyncResponse, err := server.Fsync(ctx, &pb.FsyncRequest{
				VolumeId: primaryVolumeID,
				Inode:    inlineInode,
				Blocking: true,
			})
			if err != nil || fsyncResponse.GetError() != 0 {
				workerErrors <- fmt.Errorf("blocking Fsync round %d failed: err=%v code=%d", i, err, fsyncResponse.GetError())
				return
			}
			lastProgress[0].Store(time.Now().UnixNano())
		}
	}()

	// Worker 1: repeatedly runs close-triggered non-blocking fsync on an inode with no staged chunks.
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stopWorkers:
				return
			case <-ctx.Done():
				return
			default:
			}
			fsyncResponse, err := server.Fsync(ctx, &pb.FsyncRequest{
				VolumeId: primaryVolumeID,
				Inode:    cleanInode,
				Blocking: false,
				Trigger:  pb.FsyncRequest_SYNC_TRIGGER_CLOSE,
			})
			if err != nil || fsyncResponse.GetError() != 0 {
				if ctx.Err() == nil {
					workerErrors <- fmt.Errorf("close Fsync failed: err=%v code=%d", err, fsyncResponse.GetError())
				}
				return
			}
			lastProgress[1].Store(time.Now().UnixNano())
		}
	}()

	// Worker 2: repeatedly stages data on openInode and opens it on the close-to-open volume.
	go func() {
		defer wg.Done()
		for iteration := 0; ; iteration++ {
			select {
			case <-stopWorkers:
				return
			case <-ctx.Done():
				return
			default:
			}
			openPayload[0] = byte(iteration)
			writeResponse, err := server.WriteFile(ctx, &pb.WriteFileRequest{
				VolumeId:  primaryVolumeID,
				Inode:     openInode,
				Offset:    0,
				Data:      openPayload,
				WriteMode: pb.WriteMode_LAZY,
			})
			if err != nil || writeResponse.GetError() != 0 {
				if ctx.Err() == nil {
					workerErrors <- fmt.Errorf("open-barrier WriteFile failed: err=%v code=%d", err, writeResponse.GetError())
				}
				return
			}
			openResponse, err := server.Open(ctx, &pb.OpenRequest{
				VolumeId: primaryVolumeID,
				Inode:    openInode,
			})
			if err != nil || openResponse.GetError() != 0 {
				if ctx.Err() == nil {
					workerErrors <- fmt.Errorf("open-barrier Open failed: err=%v code=%d", err, openResponse.GetError())
				}
				return
			}
			releaseResponse, err := server.Release(ctx, &pb.ReleaseRequest{
				VolumeId: primaryVolumeID,
				Inode:    openInode,
				Fh:       openResponse.GetFh(),
			})
			if err != nil || releaseResponse.GetError() != 0 {
				if ctx.Err() == nil {
					workerErrors <- fmt.Errorf("open-barrier Release failed: err=%v code=%d", err, releaseResponse.GetError())
				}
				return
			}
			lastProgress[2].Store(time.Now().UnixNano())
		}
	}()

	// Worker 3: repeatedly calls Lookup on an unrelated volume.
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stopWorkers:
				return
			case <-ctx.Done():
				return
			default:
			}
			lookupResponse, err := server.Lookup(ctx, &pb.LookupRequest{
				VolumeId:    unrelatedVolumeID,
				ParentInode: 1,
				Name:        "other.bin",
			})
			if err != nil || lookupResponse.GetError() != 0 {
				if ctx.Err() == nil {
					workerErrors <- fmt.Errorf("unrelated Lookup failed: err=%v code=%d", err, lookupResponse.GetError())
				}
				return
			}
			lastProgress[3].Store(time.Now().UnixNano())
		}
	}()

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-done:
			select {
			case err := <-workerErrors:
				t.Fatal(err)
			default:
			}
			return
		case err := <-workerErrors:
			cancel()
			t.Fatal(err)
		case <-ticker.C:
			now := time.Now()
			for i := range lastProgress {
				elapsed := now.Sub(time.Unix(0, lastProgress[i].Load()))
				if elapsed > callTimeout {
					deadlocked = true
					stackBuffer := make([]byte, 1<<20)
					stackLength := runtime.Stack(stackBuffer, true)
					summary := fmt.Sprintf("deadlock detected: worker %q made no progress for %v (limit %v)",
						workerNames[i], elapsed, callTimeout)
					if _, err := fmt.Fprintf(os.Stderr, "%s:\n%s\n", summary, string(stackBuffer[:stackLength])); err != nil {
						t.Logf("failed to write deadlock dump to stderr: %v", err)
					}
					cancel()
					t.Fatalf("%s (goroutine dump written to stderr)", summary)
				}
			}
		}
	}
}
