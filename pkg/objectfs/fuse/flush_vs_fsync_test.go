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
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/controller"
	"github.com/hanwen/go-fuse/v2/fuse"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

type rpcTraceClient struct {
	pb.ObjectFSControllerClient
	mu           sync.Mutex
	calls        []string
	writes       []*pb.WriteFileRequest
	fsyncs       []*pb.FsyncRequest
	renames      []*pb.RenameRequest
	links        []*pb.LinkRequest
	setXAttrs    []*pb.SetXAttrRequest
	removeXAttrs []*pb.RemoveXAttrRequest
}

func (c *rpcTraceClient) reset() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls = nil
	c.writes = nil
	c.fsyncs = nil
	c.renames = nil
	c.links = nil
	c.setXAttrs = nil
	c.removeXAttrs = nil
}

func (c *rpcTraceClient) snapshot() (calls []string, writes []*pb.WriteFileRequest, fsyncs []*pb.FsyncRequest) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.calls...), append([]*pb.WriteFileRequest(nil), c.writes...), append([]*pb.FsyncRequest(nil), c.fsyncs...)
}

func (c *rpcTraceClient) WriteFile(ctx context.Context, in *pb.WriteFileRequest, opts ...grpc.CallOption) (*pb.WriteFileResponse, error) {
	c.mu.Lock()
	c.calls = append(c.calls, "WriteFile")
	c.writes = append(c.writes, proto.CloneOf(in))
	c.mu.Unlock()
	return c.ObjectFSControllerClient.WriteFile(ctx, in, opts...)
}

func (c *rpcTraceClient) Fsync(ctx context.Context, in *pb.FsyncRequest, opts ...grpc.CallOption) (*pb.FsyncResponse, error) {
	c.mu.Lock()
	c.calls = append(c.calls, "Fsync")
	c.fsyncs = append(c.fsyncs, proto.CloneOf(in))
	c.mu.Unlock()
	return c.ObjectFSControllerClient.Fsync(ctx, in, opts...)
}

func (c *rpcTraceClient) TruncateFile(ctx context.Context, in *pb.TruncateFileRequest, opts ...grpc.CallOption) (*pb.TruncateFileResponse, error) {
	c.mu.Lock()
	c.calls = append(c.calls, "TruncateFile")
	c.mu.Unlock()
	return c.ObjectFSControllerClient.TruncateFile(ctx, in, opts...)
}

func (c *rpcTraceClient) SetAttr(ctx context.Context, in *pb.SetAttrRequest, opts ...grpc.CallOption) (*pb.SetAttrResponse, error) {
	c.mu.Lock()
	c.calls = append(c.calls, "SetAttr")
	c.mu.Unlock()
	return c.ObjectFSControllerClient.SetAttr(ctx, in, opts...)
}

func (c *rpcTraceClient) PunchHole(ctx context.Context, in *pb.PunchHoleRequest, opts ...grpc.CallOption) (*pb.PunchHoleResponse, error) {
	c.mu.Lock()
	c.calls = append(c.calls, "PunchHole")
	c.mu.Unlock()
	return c.ObjectFSControllerClient.PunchHole(ctx, in, opts...)
}

func (c *rpcTraceClient) Rename(ctx context.Context, in *pb.RenameRequest, opts ...grpc.CallOption) (*pb.RenameResponse, error) {
	c.mu.Lock()
	c.calls = append(c.calls, "Rename")
	c.renames = append(c.renames, proto.CloneOf(in))
	c.mu.Unlock()
	return c.ObjectFSControllerClient.Rename(ctx, in, opts...)
}

func (c *rpcTraceClient) Link(ctx context.Context, in *pb.LinkRequest, opts ...grpc.CallOption) (*pb.LinkResponse, error) {
	c.mu.Lock()
	c.calls = append(c.calls, "Link")
	c.links = append(c.links, proto.CloneOf(in))
	c.mu.Unlock()
	return c.ObjectFSControllerClient.Link(ctx, in, opts...)
}

func (c *rpcTraceClient) SetXAttr(ctx context.Context, in *pb.SetXAttrRequest, opts ...grpc.CallOption) (*pb.SetXAttrResponse, error) {
	c.mu.Lock()
	c.calls = append(c.calls, "SetXAttr")
	c.setXAttrs = append(c.setXAttrs, proto.CloneOf(in))
	c.mu.Unlock()
	return c.ObjectFSControllerClient.SetXAttr(ctx, in, opts...)
}

func (c *rpcTraceClient) RemoveXAttr(ctx context.Context, in *pb.RemoveXAttrRequest, opts ...grpc.CallOption) (*pb.RemoveXAttrResponse, error) {
	c.mu.Lock()
	c.calls = append(c.calls, "RemoveXAttr")
	c.removeXAttrs = append(c.removeXAttrs, proto.CloneOf(in))
	c.mu.Unlock()
	return c.ObjectFSControllerClient.RemoveXAttr(ctx, in, opts...)
}

func TestFlushMarksCleanAndAvoidsDoubleUploadAndFsync(t *testing.T) {
	baseClient, cleanup := createTestClient(t)
	defer cleanup()

	traceClient := &rpcTraceClient{ObjectFSControllerClient: baseClient}
	const volumeID = "vol-flush-no-double-upload"
	cache := NewNodeCache(8 * 1024 * 1024)
	rawFS := NewObjectFS(traceClient, volumeID, cache)

	payload := []byte("flushed-once-and-marked-clean")
	inode, fh := createDirtyTestFile(t, rawFS, "once.txt", payload)

	traceClient.reset()
	if status := rawFS.Flush(nil, &fuse.FlushIn{
		InHeader: fuse.InHeader{NodeId: inode},
		Fh:       fh,
	}); status != fuse.OK {
		t.Fatalf("Flush failed: %v", status)
	}
	if cache.IsInodeDirty(inode) {
		t.Fatalf("expected inode %d to be clean immediately after Flush", inode)
	}

	// Subsequent Release must not re-upload or send Fsync.
	rawFS.Release(nil, &fuse.ReleaseIn{
		InHeader: fuse.InHeader{NodeId: inode},
		Fh:       fh,
	})
	// A second Flush on the now-clean inode must be a no-op.
	if status := rawFS.Flush(nil, &fuse.FlushIn{
		InHeader: fuse.InHeader{NodeId: inode},
		Fh:       fh,
	}); status != fuse.OK {
		t.Fatalf("second Flush failed: %v", status)
	}

	_, writes, fsyncs := traceClient.snapshot()
	if len(writes) != 1 {
		t.Fatalf("expected exactly 1 WriteFile RPC across Flush+Release, got %d", len(writes))
	}
	if len(fsyncs) != 0 {
		t.Fatalf("expected 0 Fsync RPCs across Flush+Release, got %d", len(fsyncs))
	}
	if got := readControllerFile(t, baseClient, volumeID, inode, int64(len(payload))); !bytes.Equal(got, payload) {
		t.Fatalf("controller ReadFile = %q, want %q", got, payload)
	}
}

func TestFlushInvalidatesManifestBeforeEvictionAndServesFreshRead(t *testing.T) {
	baseClient, cleanup := createTestClient(t)
	defer cleanup()

	traceClient := &rpcTraceClient{ObjectFSControllerClient: baseClient}
	const volumeID = "vol-flush-manifest-inval"
	cache := NewNodeCache(8 * 1024 * 1024)
	rawFS := NewObjectFS(traceClient, volumeID, cache)
	diskCache, err := NewDiskBlobCache(t.Context(), t.TempDir(), 16*1024*1024)
	if err != nil {
		t.Fatalf("NewDiskBlobCache failed: %v", err)
	}
	rawFS.SetDiskBlobCache(diskCache)

	// Write a multi-chunk file v1, flush+fsync (evicting RAM once durable), then Read to populate fs.manifests + diskCache.
	v1 := bytes.Repeat([]byte("A"), 2*int(DefaultChunkSize))
	inode, fh := createDirtyTestFile(t, rawFS, "manifest.bin", v1)
	if status := rawFS.Flush(nil, &fuse.FlushIn{InHeader: fuse.InHeader{NodeId: inode}, Fh: fh}); status != fuse.OK {
		t.Fatalf("Flush v1 failed: %v", status)
	}
	if status := rawFS.Fsync(nil, &fuse.FsyncIn{InHeader: fuse.InHeader{NodeId: inode}, Fh: fh}); status != fuse.OK {
		t.Fatalf("Fsync v1 failed: %v", status)
	}

	readBuf := make([]byte, len(v1))
	res, status := rawFS.Read(nil, &fuse.ReadIn{
		InHeader: fuse.InHeader{NodeId: inode},
		Fh:       fh,
		Offset:   0,
		Size:     uint32(len(readBuf)),
	}, readBuf)
	if status != fuse.OK {
		t.Fatalf("Read v1 failed: %v", status)
	}
	gotV1, _ := res.Bytes(readBuf)
	if !bytes.Equal(gotV1, v1) {
		t.Fatalf("Read v1 mismatch")
	}

	// Confirm manifest is cached before v2 overwrite.
	rawFS.manifestMu.RLock()
	_, hadManifest := rawFS.manifests[inode]
	rawFS.manifestMu.RUnlock()
	if !hadManifest {
		t.Fatalf("expected manifest to be cached after Read v1")
	}

	// Overwrite with v2 and flush. Manifest must be invalidated immediately on Flush without issuing Fsync.
	v2 := bytes.Repeat([]byte("B"), 2*int(DefaultChunkSize))
	traceClient.reset()
	if written, st := rawFS.Write(nil, &fuse.WriteIn{
		InHeader: fuse.InHeader{NodeId: inode},
		Fh:       fh,
		Offset:   0,
		Size:     uint32(len(v2)),
	}, v2); st != fuse.OK || int(written) != len(v2) {
		t.Fatalf("Write v2 failed: written=%d status=%v", written, st)
	}
	if status := rawFS.Flush(nil, &fuse.FlushIn{InHeader: fuse.InHeader{NodeId: inode}, Fh: fh}); status != fuse.OK {
		t.Fatalf("Flush v2 failed: %v", status)
	}

	rawFS.manifestMu.RLock()
	_, hasManifestAfterFlush := rawFS.manifests[inode]
	rawFS.manifestMu.RUnlock()
	if hasManifestAfterFlush {
		t.Fatalf("expected cached manifest to be invalidated on Flush")
	}

	_, _, fsyncs := traceClient.snapshot()
	if len(fsyncs) != 0 {
		t.Fatalf("expected 0 Fsync RPCs during Flush v2, got %d", len(fsyncs))
	}

	// Once Fsync confirms durability, the clean RAM entry is evicted when DiskBlobCache is enabled.
	if status := rawFS.Fsync(nil, &fuse.FsyncIn{InHeader: fuse.InHeader{NodeId: inode}, Fh: fh}); status != fuse.OK {
		t.Fatalf("Fsync v2 failed: %v", status)
	}
	if _, inRAM := cache.Get(inode); inRAM {
		t.Fatalf("expected clean RAM entry to be evicted after Fsync when DiskBlobCache is enabled")
	}

	// Read must now serve v2, never stale v1 from manifest/diskCache.
	readBuf2 := make([]byte, len(v2))
	res2, status := rawFS.Read(nil, &fuse.ReadIn{
		InHeader: fuse.InHeader{NodeId: inode},
		Fh:       fh,
		Offset:   0,
		Size:     uint32(len(readBuf2)),
	}, readBuf2)
	if status != fuse.OK {
		t.Fatalf("Read v2 failed: %v", status)
	}
	gotV2, _ := res2.Bytes(readBuf2)
	if !bytes.Equal(gotV2, v2) {
		t.Fatalf("Read after Flush returned stale data (first byte %q, want %q)", gotV2[0], v2[0])
	}
}

func TestSetAttrAndFallocateCleanVsDirtyFlushNoFsync(t *testing.T) {
	baseClient, cleanup := createTestClient(t)
	defer cleanup()

	traceClient := &rpcTraceClient{ObjectFSControllerClient: baseClient}
	const volumeID = "vol-setattr-fallocate-flush"
	cache := NewNodeCache(8 * 1024 * 1024)
	rawFS := NewObjectFS(traceClient, volumeID, cache)

	// Create a clean file with initial content.
	inode, fh := createDirtyTestFile(t, rawFS, "ops.bin", bytes.Repeat([]byte("X"), 4096))
	if status := rawFS.Flush(nil, &fuse.FlushIn{InHeader: fuse.InHeader{NodeId: inode}, Fh: fh}); status != fuse.OK {
		t.Fatalf("initial Flush failed: %v", status)
	}

	// 1. Clean inode: SetAttr(SIZE), SetAttr(MTIME), Fallocate(PUNCH_HOLE, ZERO_RANGE, mode 0)
	// must NOT send WriteFile or Fsync RPCs.
	traceClient.reset()
	var attrOut fuse.AttrOut
	if status := rawFS.SetAttr(nil, &fuse.SetAttrIn{
		SetAttrInCommon: fuse.SetAttrInCommon{
			InHeader: fuse.InHeader{NodeId: inode},
			Valid:    fuse.FATTR_SIZE,
			Size:     2048,
		},
	}, &attrOut); status != fuse.OK {
		t.Fatalf("clean SetAttr(SIZE) failed: %v", status)
	}
	if status := rawFS.SetAttr(nil, &fuse.SetAttrIn{
		SetAttrInCommon: fuse.SetAttrInCommon{
			InHeader: fuse.InHeader{NodeId: inode},
			Valid:    fuse.FATTR_MTIME,
			Mtime:    uint64(time.Date(2025, 1, 2, 3, 4, 5, 0, time.UTC).Unix()),
		},
	}, &attrOut); status != fuse.OK {
		t.Fatalf("clean SetAttr(MTIME) failed: %v", status)
	}
	if status := rawFS.Fallocate(nil, &fuse.FallocateIn{
		InHeader: fuse.InHeader{NodeId: inode},
		Offset:   0,
		Length:   512,
		Mode:     fallocPunchHole | fallocKeepSize,
	}); status != fuse.OK {
		t.Fatalf("clean Fallocate(PUNCH_HOLE) failed: %v", status)
	}
	if status := rawFS.Fallocate(nil, &fuse.FallocateIn{
		InHeader: fuse.InHeader{NodeId: inode},
		Offset:   512,
		Length:   512,
		Mode:     fallocZeroRange,
	}); status != fuse.OK {
		t.Fatalf("clean Fallocate(ZERO_RANGE) failed: %v", status)
	}
	if status := rawFS.Fallocate(nil, &fuse.FallocateIn{
		InHeader: fuse.InHeader{NodeId: inode},
		Offset:   0,
		Length:   4096,
		Mode:     fallocAllocRange,
	}); status != fuse.OK {
		t.Fatalf("clean Fallocate(mode 0) failed: %v", status)
	}

	_, writes, fsyncs := traceClient.snapshot()
	if len(writes) != 0 || len(fsyncs) != 0 {
		t.Fatalf("clean inode operations sent WriteFile=%d Fsync=%d, want 0 and 0", len(writes), len(fsyncs))
	}

	// 2. Dirty inode: each operation must flush via WriteFile before mutating, with 0 Fsync RPCs.
	dirtyCases := []struct {
		name         string
		wantMutation string
		op           func() fuse.Status
	}{
		{
			name:         "SetAttrSize",
			wantMutation: "TruncateFile",
			op: func() fuse.Status {
				var out fuse.AttrOut
				return rawFS.SetAttr(nil, &fuse.SetAttrIn{
					SetAttrInCommon: fuse.SetAttrInCommon{
						InHeader: fuse.InHeader{NodeId: inode},
						Valid:    fuse.FATTR_SIZE,
						Size:     3072,
					},
				}, &out)
			},
		},
		{
			name:         "SetAttrMtime",
			wantMutation: "SetAttr",
			op: func() fuse.Status {
				var out fuse.AttrOut
				return rawFS.SetAttr(nil, &fuse.SetAttrIn{
					SetAttrInCommon: fuse.SetAttrInCommon{
						InHeader: fuse.InHeader{NodeId: inode},
						Valid:    fuse.FATTR_MTIME,
						Mtime:    uint64(time.Date(2025, 2, 3, 4, 5, 6, 0, time.UTC).Unix()),
					},
				}, &out)
			},
		},
		{
			name:         "FallocatePunchHole",
			wantMutation: "PunchHole",
			op: func() fuse.Status {
				return rawFS.Fallocate(nil, &fuse.FallocateIn{
					InHeader: fuse.InHeader{NodeId: inode},
					Offset:   100,
					Length:   100,
					Mode:     fallocPunchHole | fallocKeepSize,
				})
			},
		},
		{
			name:         "FallocateZeroRange",
			wantMutation: "PunchHole",
			op: func() fuse.Status {
				return rawFS.Fallocate(nil, &fuse.FallocateIn{
					InHeader: fuse.InHeader{NodeId: inode},
					Offset:   200,
					Length:   100,
					Mode:     fallocZeroRange,
				})
			},
		},
		{
			name:         "FallocateGrow",
			wantMutation: "TruncateFile",
			op: func() fuse.Status {
				return rawFS.Fallocate(nil, &fuse.FallocateIn{
					InHeader: fuse.InHeader{NodeId: inode},
					Offset:   0,
					Length:   8192,
					Mode:     fallocAllocRange,
				})
			},
		},
	}

	for _, tc := range dirtyCases {
		t.Run(tc.name, func(t *testing.T) {
			if _, st := rawFS.Write(nil, &fuse.WriteIn{
				InHeader: fuse.InHeader{NodeId: inode},
				Fh:       fh,
				Offset:   0,
			}, []byte("dirty-before-"+tc.name)); st != fuse.OK {
				t.Fatalf("Write failed: %v", st)
			}
			traceClient.reset()
			if st := tc.op(); st != fuse.OK {
				t.Fatalf("%s failed: %v", tc.name, st)
			}
			calls, writes, fsyncs := traceClient.snapshot()
			if len(fsyncs) != 0 {
				t.Fatalf("%s sent %d Fsync RPCs, want 0", tc.name, len(fsyncs))
			}
			if len(writes) != 1 {
				t.Fatalf("%s sent %d WriteFile RPCs, want 1", tc.name, len(writes))
			}
			if len(calls) < 2 || calls[0] != "WriteFile" || calls[1] != tc.wantMutation {
				t.Fatalf("%s call order = %v, want [WriteFile %s ...]", tc.name, calls, tc.wantMutation)
			}
			if cache.IsInodeDirty(inode) {
				t.Fatalf("%s left inode dirty", tc.name)
			}
		})
	}
}

func TestMetadataOpsFlushDirtyInodeBeforeMutating(t *testing.T) {
	baseClient, cleanup := createTestClient(t)
	defer cleanup()

	traceClient := &rpcTraceClient{ObjectFSControllerClient: baseClient}
	const volumeID = "vol-metadata-ops-flush"
	cache := NewNodeCache(8 * 1024 * 1024)
	rawFS := NewObjectFS(traceClient, volumeID, cache)

	// 1. Rename flushes dirty source inode before controller Rename RPC.
	renamePayload := []byte("dirty-before-rename")
	renameInode, _ := createDirtyTestFile(t, rawFS, "src.txt", renamePayload)
	traceClient.reset()
	if status := rawFS.Rename(nil, &fuse.RenameIn{
		InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID},
		Newdir:   fuse.FUSE_ROOT_ID,
	}, "src.txt", "dst.txt"); status != fuse.OK {
		t.Fatalf("Rename failed: %v", status)
	}
	calls, writes, fsyncs := traceClient.snapshot()
	if len(fsyncs) != 0 || len(writes) != 1 || len(calls) != 2 || calls[0] != "WriteFile" || calls[1] != "Rename" {
		t.Fatalf("Rename dirty call order = %v (writes=%d fsyncs=%d), want [WriteFile Rename]", calls, len(writes), len(fsyncs))
	}
	if cache.IsInodeDirty(renameInode) {
		t.Fatalf("expected renamed inode to be clean")
	}
	if got := readControllerFile(t, baseClient, volumeID, renameInode, int64(len(renamePayload))); !bytes.Equal(got, renamePayload) {
		t.Fatalf("controller ReadFile after Rename = %q, want %q", got, renamePayload)
	}

	// Clean Rename must not send WriteFile or Fsync.
	traceClient.reset()
	if status := rawFS.Rename(nil, &fuse.RenameIn{
		InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID},
		Newdir:   fuse.FUSE_ROOT_ID,
	}, "dst.txt", "dst2.txt"); status != fuse.OK {
		t.Fatalf("clean Rename failed: %v", status)
	}
	calls, writes, fsyncs = traceClient.snapshot()
	if len(writes) != 0 || len(fsyncs) != 0 || len(calls) != 1 || calls[0] != "Rename" {
		t.Fatalf("clean Rename calls = %v, want [Rename]", calls)
	}

	// 2. Link flushes dirty target inode before controller Link RPC so EntryAttr has accurate size.
	linkPayload := []byte("dirty-before-link-payload")
	linkInode, _ := createDirtyTestFile(t, rawFS, "link-src.txt", linkPayload)
	traceClient.reset()
	var linkOut fuse.EntryOut
	if status := rawFS.Link(nil, &fuse.LinkIn{
		InHeader:  fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID},
		Oldnodeid: linkInode,
	}, "link-dst.txt", &linkOut); status != fuse.OK {
		t.Fatalf("Link failed: %v", status)
	}
	calls, writes, fsyncs = traceClient.snapshot()
	if len(fsyncs) != 0 || len(writes) != 1 || len(calls) != 2 || calls[0] != "WriteFile" || calls[1] != "Link" {
		t.Fatalf("Link dirty call order = %v (writes=%d fsyncs=%d), want [WriteFile Link]", calls, len(writes), len(fsyncs))
	}
	if linkOut.Attr.Size != uint64(len(linkPayload)) {
		t.Fatalf("Link EntryOut.Attr.Size = %d, want %d", linkOut.Attr.Size, len(linkPayload))
	}
	if cache.IsInodeDirty(linkInode) {
		t.Fatalf("expected linked inode to be clean")
	}

	// 3. SetXAttr flushes dirty inode before controller SetXAttr RPC.
	xattrPayload1 := []byte("dirty-before-setxattr")
	xattrInode, xattrFH := createDirtyTestFile(t, rawFS, "xattr.txt", xattrPayload1)
	traceClient.reset()
	if status := rawFS.SetXAttr(nil, &fuse.SetXAttrIn{
		InHeader: fuse.InHeader{NodeId: xattrInode},
	}, "user.test", []byte("val1")); status != fuse.OK {
		t.Fatalf("SetXAttr failed: %v", status)
	}
	calls, writes, fsyncs = traceClient.snapshot()
	if len(fsyncs) != 0 || len(writes) != 1 || len(calls) != 2 || calls[0] != "WriteFile" || calls[1] != "SetXAttr" {
		t.Fatalf("SetXAttr dirty call order = %v (writes=%d fsyncs=%d), want [WriteFile SetXAttr]", calls, len(writes), len(fsyncs))
	}
	if cache.IsInodeDirty(xattrInode) {
		t.Fatalf("expected inode to be clean after SetXAttr")
	}

	// 4. RemoveXAttr flushes dirty inode before controller RemoveXAttr RPC.
	xattrPayload2 := []byte("dirty-before-removexattr-longer")
	if _, status := rawFS.Write(nil, &fuse.WriteIn{
		InHeader: fuse.InHeader{NodeId: xattrInode},
		Fh:       xattrFH,
		Offset:   0,
	}, xattrPayload2); status != fuse.OK {
		t.Fatalf("Write before RemoveXAttr failed: %v", status)
	}
	traceClient.reset()
	if status := rawFS.RemoveXAttr(nil, &fuse.InHeader{NodeId: xattrInode}, "user.test"); status != fuse.OK {
		t.Fatalf("RemoveXAttr failed: %v", status)
	}
	calls, writes, fsyncs = traceClient.snapshot()
	if len(fsyncs) != 0 || len(writes) != 1 || len(calls) != 2 || calls[0] != "WriteFile" || calls[1] != "RemoveXAttr" {
		t.Fatalf("RemoveXAttr dirty call order = %v (writes=%d fsyncs=%d), want [WriteFile RemoveXAttr]", calls, len(writes), len(fsyncs))
	}
	if cache.IsInodeDirty(xattrInode) {
		t.Fatalf("expected inode to be clean after RemoveXAttr")
	}
	if got := readControllerFile(t, baseClient, volumeID, xattrInode, int64(len(xattrPayload2))); !bytes.Equal(got, xattrPayload2) {
		t.Fatalf("controller ReadFile after RemoveXAttr = %q, want %q", got, xattrPayload2)
	}
}

func TestWriteDirtyOverflowFlushesWithoutFsync(t *testing.T) {
	baseClient, cleanup := createTestClient(t, controller.WithServerBlobDurability(pb.BlobDurability_BLOB_DURABILITY_OBJECT_STORE))
	defer cleanup()

	traceClient := &rpcTraceClient{ObjectFSControllerClient: baseClient}
	const volumeID = "vol-write-overflow-no-fsync"
	// Small 128 KiB cache so writing two 96 KiB files overflows dirty budget.
	cache := NewNodeCache(128 * 1024)
	rawFS := NewObjectFS(traceClient, volumeID, cache)

	dataA := bytes.Repeat([]byte("A"), 96*1024)
	dataB := bytes.Repeat([]byte("B"), 96*1024)
	inodeA, _ := createDirtyTestFile(t, rawFS, "a.bin", dataA)

	traceClient.reset()
	inodeB, _ := createDirtyTestFile(t, rawFS, "b.bin", dataB)

	_, writes, fsyncs := traceClient.snapshot()
	if len(writes) == 0 {
		t.Fatalf("expected dirty overflow to flush via WriteFile")
	}
	if len(fsyncs) != 0 {
		t.Fatalf("expected 0 Fsync RPCs on Write dirty overflow, got %d", len(fsyncs))
	}
	if cache.IsInodeDirty(inodeA) {
		t.Fatalf("expected inodeA to be clean after overflow flush")
	}
	if !cache.IsInodeDirty(inodeB) {
		t.Fatalf("expected newly written inodeB to remain dirty in cache")
	}
	if got := readControllerFile(t, baseClient, volumeID, inodeA, int64(len(dataA))); !bytes.Equal(got, dataA) {
		t.Fatalf("controller ReadFile(a.bin) mismatch after overflow flush")
	}
}

func TestFsyncAndFsyncDirSendBlockingClientRequestFsync(t *testing.T) {
	baseClient, cleanup := createTestClient(t)
	defer cleanup()

	traceClient := &rpcTraceClient{ObjectFSControllerClient: baseClient}
	const volumeID = "vol-fsync-durability"
	cache := NewNodeCache(8 * 1024 * 1024)
	rawFS := NewObjectFS(traceClient, volumeID, cache)

	payload := []byte("fsync-durable-data")
	inode, _ := createDirtyTestFile(t, rawFS, "durable.txt", payload)

	traceClient.reset()
	if status := rawFS.Fsync(nil, &fuse.FsyncIn{InHeader: fuse.InHeader{NodeId: inode}}); status != fuse.OK {
		t.Fatalf("Fsync failed: %v", status)
	}
	calls, writes, fsyncs := traceClient.snapshot()
	if len(calls) != 2 || calls[0] != "WriteFile" || calls[1] != "Fsync" {
		t.Fatalf("Fsync calls = %v, want [WriteFile Fsync]", calls)
	}
	if len(writes) != 1 || len(fsyncs) != 1 {
		t.Fatalf("Fsync RPC counts: writes=%d fsyncs=%d, want 1 and 1", len(writes), len(fsyncs))
	}
	if !fsyncs[0].GetBlocking() || fsyncs[0].GetTrigger() != pb.FsyncRequest_SYNC_TRIGGER_CLIENT_REQUEST || fsyncs[0].GetInode() != inode {
		t.Fatalf("unexpected FsyncRequest: blocking=%v trigger=%v inode=%d", fsyncs[0].GetBlocking(), fsyncs[0].GetTrigger(), fsyncs[0].GetInode())
	}
	if cache.IsInodeDirty(inode) {
		t.Fatalf("expected inode to be clean after Fsync")
	}

	traceClient.reset()
	if status := rawFS.FsyncDir(nil, &fuse.FsyncIn{InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID}}); status != fuse.OK {
		t.Fatalf("FsyncDir failed: %v", status)
	}
	calls, writes, fsyncs = traceClient.snapshot()
	if len(writes) != 0 || len(fsyncs) != 1 || len(calls) != 1 || calls[0] != "Fsync" {
		t.Fatalf("FsyncDir calls = %v (writes=%d fsyncs=%d), want [Fsync]", calls, len(writes), len(fsyncs))
	}
	if !fsyncs[0].GetBlocking() || fsyncs[0].GetTrigger() != pb.FsyncRequest_SYNC_TRIGGER_CLIENT_REQUEST || fsyncs[0].GetInode() != fuse.FUSE_ROOT_ID {
		t.Fatalf("unexpected FsyncDir request: blocking=%v trigger=%v inode=%d", fsyncs[0].GetBlocking(), fsyncs[0].GetTrigger(), fsyncs[0].GetInode())
	}
}

func TestFsyncOnCleanInodeStillSendsBlockingFsync(t *testing.T) {
	baseClient, cleanup := createTestClient(t)
	defer cleanup()

	traceClient := &rpcTraceClient{ObjectFSControllerClient: baseClient}
	const volumeID = "vol-fsync-clean"
	cache := NewNodeCache(8 * 1024 * 1024)
	rawFS := NewObjectFS(traceClient, volumeID, cache)

	var createOut fuse.CreateOut
	if status := rawFS.Create(nil, &fuse.CreateIn{
		InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID},
		Mode:     0644,
		Flags:    syscall.O_CREAT | syscall.O_RDWR,
	}, "clean.txt", &createOut); status != fuse.OK {
		t.Fatalf("Create failed: %v", status)
	}
	inode := createOut.EntryOut.NodeId

	traceClient.reset()
	if status := rawFS.Fsync(nil, &fuse.FsyncIn{InHeader: fuse.InHeader{NodeId: inode}}); status != fuse.OK {
		t.Fatalf("Fsync failed: %v", status)
	}
	calls, writes, fsyncs := traceClient.snapshot()
	if len(writes) != 0 || len(fsyncs) != 1 || len(calls) != 1 || calls[0] != "Fsync" {
		t.Fatalf("clean Fsync calls = %v (writes=%d fsyncs=%d), want [Fsync]", calls, len(writes), len(fsyncs))
	}
	if !fsyncs[0].GetBlocking() || fsyncs[0].GetTrigger() != pb.FsyncRequest_SYNC_TRIGGER_CLIENT_REQUEST {
		t.Fatalf("unexpected clean FsyncRequest: blocking=%v trigger=%v", fsyncs[0].GetBlocking(), fsyncs[0].GetTrigger())
	}
}
