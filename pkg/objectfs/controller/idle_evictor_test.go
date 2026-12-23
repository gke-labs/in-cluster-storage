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
	"sync"
	"testing"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/scoped"
	walclient "github.com/gke-labs/in-cluster-storage/pkg/wal/client"
)

func writeTestFileForEviction(t *testing.T, ctx context.Context, server *Server, volumeID, path string, payload []byte, sync bool) uint64 {
	t.Helper()
	created, err := testCreateFile(ctx, server, volumeID, path, 0644, nil, 0, 0)
	if err != nil || created.GetError() != 0 {
		t.Fatalf("CreateFile(%s): err=%v code=%d", path, err, created.GetError())
	}
	inode := created.GetAttr().GetInode().GetIno()
	if written, err := server.WriteFile(ctx, &pb.WriteFileRequest{VolumeId: volumeID, Inode: inode, Data: payload}); err != nil || written.GetError() != 0 {
		t.Fatalf("WriteFile(%s): err=%v code=%d", path, err, written.GetError())
	}
	if sync {
		if synced, err := server.Fsync(ctx, &pb.FsyncRequest{VolumeId: volumeID, Inode: inode, Blocking: true, Trigger: pb.FsyncRequest_SYNC_TRIGGER_CLIENT_REQUEST}); err != nil || synced.GetError() != 0 {
			t.Fatalf("Fsync(%s): err=%v code=%d", path, err, synced.GetError())
		}
	}
	return inode
}

type blockingFlushStream struct {
	walclient.Stream
	flushStarted chan struct{}
	releaseFlush chan struct{}
	once         sync.Once
}

func (s *blockingFlushStream) Flush(ctx context.Context) error {
	s.once.Do(func() { close(s.flushStarted) })
	select {
	case <-s.releaseFlush:
		return s.Stream.Flush(ctx)
	case <-ctx.Done():
		return ctx.Err()
	}
}

func TestIdleVolumeEviction_EvictReopenAndGuards(t *testing.T) {
	t.Run("TimeoutSpanAndReopen", func(t *testing.T) {
		spans := watchSpans(t)
		ctx := t.Context()
		clock := &testClock{now: time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)}
		server := NewTestServer(t, NewMemoryBackend(), WithServerClock(clock), WithServerVolumeIdleTimeout(5*time.Minute))

		const volumeID = "vol-idle-evict"
		payload := bytes.Repeat([]byte("idle-evict-"), 512)
		inode := writeTestFileForEviction(t, ctx, server, volumeID, "/data.bin", payload, true)
		original, _ := server.loadedVolume(volumeID)

		clock.Advance(4 * time.Minute)
		server.evictIdleVolumesPass(ctx)
		if _, loaded := server.loadedVolume(volumeID); !loaded {
			t.Fatal("evicted before idle timeout")
		}
		// GetAttr refreshes lastAccess; FlushAll and background compaction pin without refreshing lastAccess.
		if resp, err := server.GetAttr(ctx, &pb.GetAttrRequest{VolumeId: volumeID, Inode: inode}); err != nil || resp.GetError() != 0 {
			t.Fatalf("GetAttr: err=%v code=%d", err, resp.GetError())
		}
		clock.Advance(4 * time.Minute)
		if err := server.FlushAll(ctx); err != nil {
			t.Fatalf("FlushAll: %v", err)
		}
		server.runCompactPacksPass(ctx)
		server.evictIdleVolumesPass(ctx)
		if _, loaded := server.loadedVolume(volumeID); !loaded {
			t.Fatal("evicted before refreshed idle timeout")
		}

		clock.Advance(2 * time.Minute)
		server.evictIdleVolumesPass(ctx)
		if _, loaded := server.loadedVolume(volumeID); loaded {
			t.Fatal("expected volume to be evicted after timeout")
		}
		evictSpans := spans.waitForSpans(t, spanVolumeEvictIdle, 1)
		if value, ok := findSpanAttribute(evictSpans[0].Attributes(), scoped.VolumeIDKey); !ok || value.AsString() != volumeID {
			t.Fatalf("eviction span volume attribute = (%v, %v), want %q", value, ok, volumeID)
		}

		readResponse, err := server.ReadFile(ctx, &pb.ReadFileRequest{VolumeId: volumeID, Inode: inode, Size: int64(len(payload))})
		if err != nil || readResponse.GetError() != 0 || !bytes.Equal(readResponse.GetData(), payload) {
			t.Fatalf("ReadFile after reopen: err=%v code=%d match=%v", err, readResponse.GetError(), bytes.Equal(readResponse.GetData(), payload))
		}
		if reopened, loaded := server.loadedVolume(volumeID); !loaded || reopened == original {
			t.Fatalf("expected fresh reopened volume (loaded=%v same=%v)", loaded, reopened == original)
		}
	})

	t.Run("GuardsAndDisabled", func(t *testing.T) {
		ctx := t.Context()
		clock := &testClock{now: time.Date(2026, 12, 21, 13, 0, 0, 0, time.UTC)}
		server := NewTestServer(t, NewMemoryBackend(),
			WithServerClock(clock), WithExclusiveLeaseTTL(10*time.Minute),
			WithServerBlobDurability(pb.BlobDurability_BLOB_DURABILITY_LOCAL),
			WithServerMetadataDurability(pb.MetadataDurability_BARRIER),
			WithServerSyncCoalesceWindow(time.Hour), WithServerVolumeIdleTimeout(2*time.Minute),
		)
		const volumeID = "vol-idle-guards"
		inode := writeTestFileForEviction(t, ctx, server, volumeID, "/file.bin", bytes.Repeat([]byte("staged-guard-"), 512), false)

		// Unsynced local staged write blocks eviction until Fsync uploads it.
		clock.Advance(5 * time.Minute)
		server.evictIdleVolumesPass(ctx)
		if _, loaded := server.loadedVolume(volumeID); !loaded {
			t.Fatal("evicted with unsynced staged writes")
		}
		if resp, err := server.Fsync(ctx, &pb.FsyncRequest{VolumeId: volumeID, Inode: inode, Blocking: true, Trigger: pb.FsyncRequest_SYNC_TRIGGER_CLIENT_REQUEST}); err != nil || resp.GetError() != 0 {
			t.Fatalf("Fsync: err=%v code=%d", err, resp.GetError())
		}

		// Active WatchVolume subscriber, snapshot restore, and exclusive lease each block eviction.
		watchCh := server.broadcaster.Subscribe(volumeID)
		clock.Advance(5 * time.Minute)
		server.evictIdleVolumesPass(ctx)
		if _, loaded := server.loadedVolume(volumeID); !loaded {
			t.Fatal("evicted with active watcher")
		}
		server.broadcaster.Unsubscribe(volumeID, watchCh)

		server.restoringMu.Lock()
		server.restoring[volumeID] = true
		server.restoringMu.Unlock()
		server.evictIdleVolumesPass(ctx)
		if _, loaded := server.loadedVolume(volumeID); !loaded {
			t.Fatal("evicted during restore")
		}
		server.restoringMu.Lock()
		delete(server.restoring, volumeID)
		server.restoringMu.Unlock()

		if resp, err := server.AcquireExclusive(ctx, &pb.AcquireExclusiveRequest{VolumeId: volumeID, NodeId: "node-a", MountId: "m1"}); err != nil || resp.GetHold() == nil {
			t.Fatalf("AcquireExclusive: hold=%v err=%v", resp.GetHold(), err)
		}
		clock.Advance(3 * time.Minute)
		server.evictIdleVolumesPass(ctx)
		if _, loaded := server.loadedVolume(volumeID); !loaded {
			t.Fatal("evicted with active exclusive lease")
		}
		clock.Advance(8 * time.Minute)
		server.evictIdleVolumesPass(ctx)
		if _, loaded := server.loadedVolume(volumeID); loaded {
			t.Fatal("expected eviction after all guards cleared")
		}

		// BLOB_DURABILITY_NONE local-only packs and timeout=0 are never evicted.
		noneServer := NewTestServer(t, NewMemoryBackend(), WithServerClock(clock), WithServerBlobDurability(pb.BlobDurability_BLOB_DURABILITY_NONE), WithServerVolumeIdleTimeout(time.Minute))
		writeTestFileForEviction(t, ctx, noneServer, "vol-none", "/ephemeral.bin", bytes.Repeat([]byte("none-pack-"), 512), true)
		disabledServer := NewTestServer(t, NewMemoryBackend(), WithServerClock(clock), WithServerVolumeIdleTimeout(0))
		if _, err := disabledServer.getOrCreateVolume(ctx, "vol-disabled"); err != nil {
			t.Fatalf("getOrCreateVolume: %v", err)
		}
		clock.Advance(24 * time.Hour)
		noneServer.evictIdleVolumesPass(ctx)
		disabledServer.evictIdleVolumesPass(ctx)
		if _, loaded := noneServer.loadedVolume("vol-none"); !loaded {
			t.Fatal("BLOB_DURABILITY_NONE volume with local-only packs was evicted")
		}
		if _, loaded := disabledServer.loadedVolume("vol-disabled"); !loaded {
			t.Fatal("volume was evicted when idle timeout is 0")
		}
	})
}

func TestIdleVolumeEviction_InFlightBorrowAndConcurrentReopen(t *testing.T) {
	ctx := t.Context()
	clock := &testClock{now: time.Date(2026, 12, 21, 15, 0, 0, 0, time.UTC)}
	server := NewTestServer(t, NewMemoryBackend(), WithServerClock(clock), WithServerVolumeIdleTimeout(2*time.Minute))

	const volumeID = "vol-idle-concurrency"
	payload := []byte("concurrent-eviction-data")
	inode := writeTestFileForEviction(t, ctx, server, volumeID, "/hello.txt", payload, true)

	// (a) An in-flight borrow pins the volume across idleTimeout and refreshes lastAccess on release.
	volume, release, err := server.borrowVolume(ctx, volumeID)
	if err != nil {
		t.Fatalf("borrowVolume: %v", err)
	}
	clock.Advance(10 * time.Minute)
	server.evictIdleVolumesPass(ctx)
	if _, loaded := server.loadedVolume(volumeID); !loaded {
		t.Fatal("evicted volume while borrow was in flight")
	}
	if _, err := volume.GetAttr(ctx, inode); err != nil {
		t.Fatalf("GetAttr on borrowed volume failed: %v", err)
	}
	release()
	server.evictIdleVolumesPass(ctx)
	if _, loaded := server.loadedVolume(volumeID); !loaded {
		t.Fatal("evicted immediately after borrow release refreshed lastAccess")
	}

	// (b) An RPC arriving while eviction is inside Stop waits on the transition gate and reopens cleanly.
	gateStream := &blockingFlushStream{Stream: volume.stream, flushStarted: make(chan struct{}), releaseFlush: make(chan struct{})}
	volume.stream = gateStream
	clock.Advance(5 * time.Minute)
	evictDone := make(chan struct{})
	go func() { defer close(evictDone); server.evictIdleVolumesPass(ctx) }()
	<-gateStream.flushStarted
	if _, _, ok := server.borrowLoadedVolume(volumeID, false); ok {
		t.Fatal("borrowLoadedVolume succeeded while eviction transition was in flight")
	}
	type readResult struct {
		response *pb.ReadFileResponse
		err      error
	}
	readDone := make(chan readResult, 1)
	go func() {
		response, err := server.ReadFile(ctx, &pb.ReadFileRequest{VolumeId: volumeID, Inode: inode, Size: int64(len(payload))})
		readDone <- readResult{response: response, err: err}
	}()
	select {
	case <-readDone:
		t.Fatal("ReadFile completed before in-flight eviction finished")
	default:
	}

	close(gateStream.releaseFlush)
	<-evictDone
	result := <-readDone
	if result.err != nil || result.response.GetError() != 0 || !bytes.Equal(result.response.GetData(), payload) {
		t.Fatalf("ReadFile racing with eviction: err=%v code=%d data=%q", result.err, result.response.GetError(), result.response.GetData())
	}
	if reopened, loaded := server.loadedVolume(volumeID); !loaded || reopened == volume {
		t.Fatalf("expected reopened volume after gated eviction (loaded=%v same=%v)", loaded, reopened == volume)
	}
}
