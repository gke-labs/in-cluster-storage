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

package fuse

import (
	"bytes"
	"context"
	"sync"
	"syscall"
	"testing"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/hanwen/go-fuse/v2/fuse"
	"google.golang.org/grpc"
)

type fakeUnstableController struct {
	pb.ObjectFSControllerClient

	mu                 sync.Mutex
	verifier           uint64
	nextToken          uint64
	durableToken       uint64
	restartAfterWriteN int
	writeCalls         int
	fsyncCalls         int
	deletedInodes      map[uint64]bool
	unstable           map[uint64][]byte
	durable            map[uint64][]byte
	watchStreams       []*fakeStartWatcherStream
}

func newFakeUnstableController(verifier uint64) *fakeUnstableController {
	return &fakeUnstableController{
		verifier:      verifier,
		deletedInodes: make(map[uint64]bool),
		unstable:      make(map[uint64][]byte),
		durable:       make(map[uint64][]byte),
	}
}

func (c *fakeUnstableController) restartLocked() uint64 {
	c.verifier++
	c.nextToken = 0
	c.durableToken = 0
	c.unstable = make(map[uint64][]byte)
	return c.verifier
}

func (c *fakeUnstableController) restart() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.restartLocked()
}

func (c *fakeUnstableController) GetAttr(_ context.Context, request *pb.GetAttrRequest, _ ...grpc.CallOption) (*pb.GetAttrResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	inode := request.GetInode()
	if c.deletedInodes[inode] {
		return &pb.GetAttrResponse{Error: int32(syscall.ENOENT)}, nil
	}
	size := int64(max(len(c.durable[inode]), len(c.unstable[inode])))
	return &pb.GetAttrResponse{Attr: &pb.EntryAttr{Inode: &pb.Inode{Ino: &inode, Size: size, Mode: 0100644, Nlink: 1}}}, nil
}

func (c *fakeUnstableController) Open(_ context.Context, _ *pb.OpenRequest, _ ...grpc.CallOption) (*pb.OpenResponse, error) {
	return &pb.OpenResponse{Fh: 1, StreamPosition: 99}, nil
}

func (c *fakeUnstableController) WriteFile(_ context.Context, request *pb.WriteFileRequest, _ ...grpc.CallOption) (*pb.WriteFileResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.writeCalls++
	verifier, durableToken := c.verifier, c.durableToken
	c.nextToken++
	token := c.nextToken
	c.unstable[request.GetInode()] = append([]byte(nil), request.GetData()...)
	if c.restartAfterWriteN > 0 && c.writeCalls == c.restartAfterWriteN {
		c.restartAfterWriteN = 0
		c.restartLocked()
	}
	return &pb.WriteFileResponse{
		NewSize:           request.GetOffset() + int64(len(request.GetData())),
		WriteVerifier:     verifier,
		WriteToken:        token,
		DurableWriteToken: durableToken,
	}, nil
}

func (c *fakeUnstableController) Fsync(_ context.Context, _ *pb.FsyncRequest, _ ...grpc.CallOption) (*pb.FsyncResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.fsyncCalls++
	for inode, data := range c.unstable {
		c.durable[inode] = data
	}
	c.unstable = make(map[uint64][]byte)
	c.durableToken = c.nextToken
	return &pb.FsyncResponse{Success: true, WriteVerifier: c.verifier, DurableWriteToken: c.durableToken}, nil
}

func (c *fakeUnstableController) WatchVolume(ctx context.Context, _ *pb.WatchVolumeRequest, _ ...grpc.CallOption) (grpc.ServerStreamingClient[pb.WatchVolumeResponse], error) {
	c.mu.Lock()
	var stream *fakeStartWatcherStream
	if len(c.watchStreams) > 0 {
		stream = c.watchStreams[0]
		c.watchStreams = c.watchStreams[1:]
	}
	c.mu.Unlock()
	if stream == nil {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return stream, nil
}

func TestNodeCacheUnstableLifecycle(t *testing.T) {
	const (
		inode    uint64 = 10
		verifier uint64 = 42
	)
	chunkLength := int64(DefaultChunkSize)
	payload := bytes.Repeat([]byte("U"), int(2*chunkLength))
	cache := NewNodeCache(3 * chunkLength)

	// Dirty -> Unstable via CompleteFlushRun; pinned across eviction and InvalidateIfNotDirty.
	cache.WriteAt(inode, 0, payload, 0, ChunkBase{}, time.Now())
	_, generations, _, _, _ := cache.GetDirtyChunks(inode)
	cache.CompleteFlushRun(inode, 0, []int{0, 1}, generations, cache.WriteVerifierEpoch(), verifier, 1, 0)
	if cache.IsInodeDirty(inode) || !cache.HasUnstableChunks(inode) || cache.GetUnstableBytes() != 2*chunkLength || !cache.WouldDirtyOverflow(2*chunkLength) {
		t.Fatalf("unexpected unstable state: dirty=%v unstable=%v bytes=%d", cache.IsInodeDirty(inode), cache.HasUnstableChunks(inode), cache.GetUnstableBytes())
	}

	cache.PutChunk(inode, 2, DefaultChunkSize, 3*chunkLength, bytes.Repeat([]byte("C"), int(chunkLength)), time.Now(), cache.GetGeneration(inode))
	cache.EvictIfClean(inode)
	cache.InvalidateAllClean()
	cache.Put(99, bytes.Repeat([]byte("L"), int(2*chunkLength)), time.Now(), "")
	cache.InvalidateIfNotDirty(inode)
	if !cache.HasUnstableChunks(inode) || cache.GetUnstableBytes() != 2*chunkLength {
		t.Fatalf("unstable chunks evicted prematurely: unstable=%v bytes=%d", cache.HasUnstableChunks(inode), cache.GetUnstableBytes())
	}
	if _, ok := cache.GetChunk(inode, 2); ok {
		t.Fatal("expected InvalidateIfNotDirty to drop clean chunk 2")
	}

	// durable_write_token confirms Clean and restores evictability.
	if promoted, confirmed := cache.ObserveWriteVerifier(verifier, 1); promoted || len(confirmed) != 1 || cache.HasUnstableChunks(inode) || cache.GetUnstableBytes() != 0 {
		t.Fatalf("unexpected ObserveWriteVerifier: promoted=%v confirmed=%v bytes=%d", promoted, confirmed, cache.GetUnstableBytes())
	}
	cache.InvalidateAllClean()
	if _, ok := cache.Get(inode); ok {
		t.Fatal("expected confirmed clean entry to be evicted")
	}

	// Truncate, WriteAt overwrite, stale verifier rejection, writeToken==0, and Invalidate.
	cache.WriteAt(inode, 0, payload, 0, ChunkBase{Generation: cache.GetGeneration(inode)}, time.Now())
	_, generations, _, _, _ = cache.GetDirtyChunks(inode)
	cache.CompleteFlushRun(inode, 0, []int{0, 1}, generations, cache.WriteVerifierEpoch(), verifier, 2, 1)
	cache.Truncate(inode, chunkLength, time.Now())
	if cache.GetUnstableBytes() != chunkLength {
		t.Fatalf("GetUnstableBytes after Truncate = %d, want %d", cache.GetUnstableBytes(), chunkLength)
	}
	cache.WriteAt(inode, 0, []byte("new"), chunkLength, ChunkBase{}, time.Now())
	if cache.GetUnstableBytes() != 0 || !cache.IsInodeDirty(inode) {
		t.Fatalf("after WriteAt overwrite: unstableBytes=%d dirty=%v", cache.GetUnstableBytes(), cache.IsInodeDirty(inode))
	}

	_, generations, _, _, _ = cache.GetDirtyChunks(inode)
	staleEpoch := cache.WriteVerifierEpoch()
	cache.ObserveWriteVerifier(verifier+1, 0)
	if promoted, _ := cache.CompleteFlushRun(inode, 0, []int{0}, generations, staleEpoch, verifier, 3, 0); !promoted || !cache.IsInodeDirty(inode) || cache.HasUnstableChunks(inode) {
		t.Fatalf("stale response must keep chunk dirty: promoted=%v dirty=%v unstable=%v", promoted, cache.IsInodeDirty(inode), cache.HasUnstableChunks(inode))
	}
	cache.CompleteFlushRun(inode, 0, []int{0}, generations, cache.WriteVerifierEpoch(), verifier+1, 0, 0)
	if cache.IsInodeDirty(inode) || cache.HasUnstableChunks(inode) {
		t.Fatal("expected writeToken==0 to mark chunk clean immediately")
	}
	cache.WriteAt(inode, 0, payload[:chunkLength], 0, ChunkBase{Generation: cache.GetGeneration(inode)}, time.Now())
	_, generations, _, _, _ = cache.GetDirtyChunks(inode)
	cache.CompleteFlushRun(inode, 0, []int{0}, generations, cache.WriteVerifierEpoch(), verifier+1, 4, 0)
	cache.Invalidate(inode)
	if cache.HasUnstableChunks(inode) || cache.GetUnstableBytes() != 0 {
		t.Fatalf("expected Invalidate to drop unstable bytes, got %d", cache.GetUnstableBytes())
	}
}

func TestObjectFSUnstableReplay(t *testing.T) {
	t.Run("FsyncReplaysAfterRestartAndNonFatalWatchEvents", func(t *testing.T) {
		const inode uint64 = 20
		payload := bytes.Repeat([]byte("R"), int(DefaultChunkSize))
		controller := newFakeUnstableController(1)
		cache := NewNodeCache(4 * 1024 * 1024)
		filesystem := NewObjectFS(controller, "vol-restart-fsync", cache)
		filesystem.consistencyMode = pb.ConsistencyMode_CLOSE_TO_OPEN

		if _, status := filesystem.Write(t.Context(), &fuse.WriteIn{InHeader: fuse.InHeader{NodeId: inode}}, payload); status != fuse.OK {
			t.Fatalf("Write failed: %v", status)
		}
		if status := filesystem.Flush(t.Context(), &fuse.FlushIn{InHeader: fuse.InHeader{NodeId: inode}}); status != fuse.OK {
			t.Fatalf("Flush failed: %v", status)
		}
		// Open(CLOSE_TO_OPEN), metadata EVENT_MODIFIED, and EVENT_DELETED on a live hardlink (nlink=1) preserve unstable chunks.
		var openOut fuse.OpenOut
		if status := filesystem.Open(t.Context(), &fuse.OpenIn{InHeader: fuse.InHeader{NodeId: inode}}, &openOut); status != fuse.OK {
			t.Fatalf("Open failed: %v", status)
		}
		handleWatchEvent(t.Context(), &pb.WatchVolumeResponse{EventType: pb.WatchEventType_EVENT_MODIFIED, Inode: inode, StreamPosition: 100}, cache, []*ObjectFS{filesystem})
		handleWatchEvent(t.Context(), &pb.WatchVolumeResponse{EventType: pb.WatchEventType_EVENT_DELETED, Inode: inode, StreamPosition: 101}, cache, []*ObjectFS{filesystem})

		controller.restart()
		if status := filesystem.Fsync(t.Context(), &fuse.FsyncIn{InHeader: fuse.InHeader{NodeId: inode}}); status != fuse.OK {
			t.Fatalf("Fsync failed: %v", status)
		}
		controller.mu.Lock()
		got := append([]byte(nil), controller.durable[inode]...)
		controller.mu.Unlock()
		if cache.IsInodeDirty(inode) || cache.HasUnstableChunks(inode) || !bytes.Equal(got, payload) {
			t.Fatalf("replay mismatch: dirty=%v unstable=%v got=%d want=%d", cache.IsInodeDirty(inode), cache.HasUnstableChunks(inode), len(got), len(payload))
		}

		// EVENT_DELETED for a truly deleted inode (ENOENT) prunes unstable chunks asynchronously.
		if _, status := filesystem.Write(t.Context(), &fuse.WriteIn{InHeader: fuse.InHeader{NodeId: inode}}, payload); status != fuse.OK {
			t.Fatalf("second Write failed: %v", status)
		}
		if status := filesystem.Flush(t.Context(), &fuse.FlushIn{InHeader: fuse.InHeader{NodeId: inode}}); status != fuse.OK {
			t.Fatalf("second Flush failed: %v", status)
		}
		controller.mu.Lock()
		controller.deletedInodes[inode] = true
		controller.mu.Unlock()
		handleWatchEvent(t.Context(), &pb.WatchVolumeResponse{EventType: pb.WatchEventType_EVENT_DELETED, Inode: inode, StreamPosition: 102}, cache, []*ObjectFS{filesystem})
		deadline := time.Now().Add(5 * time.Second)
		for cache.HasUnstableChunks(inode) {
			if time.Now().After(deadline) {
				t.Fatal("timed out waiting for ENOENT pruneIfDeleted to drop deleted unstable inode")
			}
			time.Sleep(5 * time.Millisecond)
		}
	})

	t.Run("WatchBookmarkReconnectReplays", func(t *testing.T) {
		const inode uint64 = 21
		payload := bytes.Repeat([]byte("W"), int(DefaultChunkSize))
		controller := newFakeUnstableController(1)
		stream1 := &fakeStartWatcherStream{recvCh: make(chan *pb.WatchVolumeResponse, 1), firstRecvCalled: make(chan struct{})}
		stream2 := &fakeStartWatcherStream{recvCh: make(chan *pb.WatchVolumeResponse, 1), firstRecvCalled: make(chan struct{})}
		defer close(stream2.recvCh)
		controller.watchStreams = []*fakeStartWatcherStream{stream1, stream2}

		cache := NewNodeCache(4 * 1024 * 1024)
		filesystem := NewObjectFS(controller, "vol-restart-watch", cache)
		watchContext, cancelWatch := context.WithCancel(t.Context())
		defer cancelWatch()
		StartWatcher(watchContext, controller, "vol-restart-watch", "node-1", pb.ConsistencyMode_STANDARD, cache, filesystem)

		stream1.recvCh <- &pb.WatchVolumeResponse{EventType: pb.WatchEventType_EVENT_BOOKMARK, WriteVerifier: 1}
		<-stream1.firstRecvCalled
		filesystem.Write(t.Context(), &fuse.WriteIn{InHeader: fuse.InHeader{NodeId: inode}}, payload)
		filesystem.Flush(t.Context(), &fuse.FlushIn{InHeader: fuse.InHeader{NodeId: inode}})

		newVerifier := controller.restart()
		close(stream1.recvCh)
		<-stream2.firstRecvCalled
		stream2.recvCh <- &pb.WatchVolumeResponse{EventType: pb.WatchEventType_EVENT_BOOKMARK, WriteVerifier: newVerifier}

		deadline := time.Now().Add(5 * time.Second)
		for {
			controller.mu.Lock()
			replayed := bytes.Equal(controller.unstable[inode], payload)
			controller.mu.Unlock()
			if replayed {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("timed out waiting for WatchVolume bookmark reconnect replay")
			}
			time.Sleep(5 * time.Millisecond)
		}
		if status := filesystem.Fsync(t.Context(), &fuse.FsyncIn{InHeader: fuse.InHeader{NodeId: inode}}); status != fuse.OK {
			t.Fatalf("Fsync failed: %v", status)
		}
	})

	t.Run("CacheOverflowFsyncAndRestartReplay", func(t *testing.T) {
		dataA := bytes.Repeat([]byte("A"), 96*1024)
		dataB := bytes.Repeat([]byte("B"), 96*1024)
		controller := newFakeUnstableController(1)
		controller.restartAfterWriteN = 1
		cache := NewNodeCache(128 * 1024)
		filesystem := NewObjectFS(controller, "vol-overflow-restart", cache)

		if _, status := filesystem.Write(t.Context(), &fuse.WriteIn{InHeader: fuse.InHeader{NodeId: 30}}, dataA); status != fuse.OK {
			t.Fatalf("Write(A) failed: %v", status)
		}
		if _, status := filesystem.Write(t.Context(), &fuse.WriteIn{InHeader: fuse.InHeader{NodeId: 31}}, dataB); status != fuse.OK {
			t.Fatalf("Write(B) failed: %v", status)
		}
		if status := filesystem.Fsync(t.Context(), &fuse.FsyncIn{InHeader: fuse.InHeader{NodeId: 31}}); status != fuse.OK {
			t.Fatalf("Fsync(B) failed: %v", status)
		}

		controller.mu.Lock()
		gotA, gotB, fsyncs := controller.durable[30], controller.durable[31], controller.fsyncCalls
		controller.mu.Unlock()
		if fsyncs < 2 || !bytes.Equal(gotA, dataA) || !bytes.Equal(gotB, dataB) {
			t.Fatalf("overflow replay mismatch: fsyncs=%d lenA=%d lenB=%d", fsyncs, len(gotA), len(gotB))
		}
	})

	t.Run("RestoredEventDiscardsUnstable", func(t *testing.T) {
		const inode uint64 = 40
		payload := bytes.Repeat([]byte("R"), int(DefaultChunkSize))
		controller := newFakeUnstableController(1)
		cache := NewNodeCache(4 * 1024 * 1024)
		filesystem := NewObjectFS(controller, "vol-restore-discard", cache)

		filesystem.Write(t.Context(), &fuse.WriteIn{InHeader: fuse.InHeader{NodeId: inode}}, payload)
		filesystem.Flush(t.Context(), &fuse.FlushIn{InHeader: fuse.InHeader{NodeId: inode}})
		if !cache.HasUnstableChunks(inode) {
			t.Fatal("expected unstable chunks retained after Flush")
		}

		handleWatchEvent(t.Context(), &pb.WatchVolumeResponse{
			EventType:      pb.WatchEventType_EVENT_RESTORED,
			StreamPosition: 50,
		}, cache, []*ObjectFS{filesystem})

		if cache.HasUnstableChunks(inode) {
			t.Fatal("expected unstable chunks discarded after EVENT_RESTORED")
		}
		if _, ok := cache.Get(inode); ok {
			t.Fatal("expected restored inode to be evicted from NodeCache after EVENT_RESTORED")
		}
	})
}
