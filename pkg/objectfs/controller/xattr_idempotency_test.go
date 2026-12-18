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
	"errors"
	"syscall"
	"testing"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/wal/buffer/buffertest"
	walclient "github.com/gke-labs/in-cluster-storage/pkg/wal/client"
)

func TestInodeXAttrChangedByRequest(t *testing.T) {
	keyA, keyB := []byte("key-a"), []byte("key-b")
	inode := &pb.Inode{LastXattrRequestId: keyA}
	noKey := &pb.Inode{}
	if !inodeXAttrChangedByRequest(inode, keyA) {
		t.Error("matching inode and key should match")
	}
	if inodeXAttrChangedByRequest(inode, keyB) || inodeXAttrChangedByRequest(inode, nil) ||
		inodeXAttrChangedByRequest(noKey, nil) || inodeXAttrChangedByRequest(noKey, keyA) ||
		inodeXAttrChangedByRequest(nil, keyA) {
		t.Error("mismatched key, empty key, or nil inode must not match")
	}
}

func TestXAttrIdempotency_SetAndRemove(t *testing.T) {
	ctx := t.Context()
	backend := NewMemoryBackend()
	bufferServer, cleanup := buffertest.Start(ctx, t, buffertest.WithBackend(backend))
	t.Cleanup(cleanup)

	const volumeID = "test-xattr-idempotency"
	keyA, keyB := []byte("xattr-key-a"), []byte("xattr-key-b")
	newController := func() *Server {
		return NewTestServer(t, backend, WithServerWAL(t.TempDir(), bufferServer.Target, walclient.Witness),
			WithServerWALClient(bufferServer.Client), WithServerWALDialOptions(bufferServer.DialOpts...), WithServerMetadataDir(t.TempDir()))
	}

	server1 := newController()
	mustCreateVolume(t, server1, volumeID)
	createFile := func(name string) uint64 {
		t.Helper()
		created, err := server1.CreateFile(ctx, &pb.CreateFileRequest{VolumeId: volumeID, ParentInode: 1, Name: name, Mode: 0644})
		if err != nil || created.GetError() != 0 {
			t.Fatalf("CreateFile %s: err=%v errno=%d", name, err, created.GetError())
		}
		return created.GetAttr().GetInode().GetIno()
	}
	fileA, fileB := createFile("a"), createFile("b")

	setCreateA := &pb.SetXAttrRequest{
		VolumeId: volumeID, Inode: fileA, Name: "user.a", Value: []byte("val-a"),
		Flags: pb.SetXAttrRequest_FLAGS_CREATE, RequestId: keyA,
	}
	if response, err := server1.SetXAttr(ctx, setCreateA); err != nil || response.GetError() != 0 {
		t.Fatalf("initial create-only SetXAttr: err=%v errno=%d", err, response.GetError())
	}
	if response, err := server1.SetXAttr(ctx, &pb.SetXAttrRequest{VolumeId: volumeID, Inode: fileB, Name: "user.b", Value: []byte("val-b")}); err != nil || response.GetError() != 0 {
		t.Fatalf("seed SetXAttr on fileB: err=%v errno=%d", err, response.GetError())
	}
	removeB := &pb.RemoveXAttrRequest{VolumeId: volumeID, Inode: fileB, Name: "user.b", RequestId: keyA}
	if response, err := server1.RemoveXAttr(ctx, removeB); err != nil || response.GetError() != 0 {
		t.Fatalf("initial RemoveXAttr: err=%v errno=%d", err, response.GetError())
	}

	assertRepeatsUnchanged := func(label string, server *Server) *Volume {
		t.Helper()
		volume := mustGetVolume(t, server, volumeID)
		positionBefore := volume.Position()
		if response, err := server.SetXAttr(ctx, setCreateA); err != nil || response.GetError() != 0 {
			t.Fatalf("%s repeat create-only SetXAttr: err=%v errno=%d", label, err, response.GetError())
		}
		got, err := server.GetXAttr(ctx, &pb.GetXAttrRequest{VolumeId: volumeID, Inode: fileA, Name: "user.a"})
		if err != nil || got.GetError() != 0 || !bytes.Equal(got.GetValue(), []byte("val-a")) {
			t.Fatalf("%s GetXAttr after repeat: err=%v errno=%d value=%q", label, err, got.GetError(), got.GetValue())
		}
		if response, err := server.RemoveXAttr(ctx, removeB); err != nil || response.GetError() != 0 {
			t.Fatalf("%s repeat RemoveXAttr: err=%v errno=%d", label, err, response.GetError())
		}
		if volume.Position() != positionBefore {
			t.Fatalf("%s repeats wrote stream record: position=%d want=%d", label, volume.Position(), positionBefore)
		}
		return volume
	}

	assertRepeatsUnchanged("same controller", server1)
	if _, err := server1.CreateSnapshot(ctx, &pb.CreateSnapshotRequest{VolumeId: volumeID}); err != nil {
		t.Fatalf("CreateSnapshot: %v", err)
	}
	if err := server1.Close(); err != nil {
		t.Fatalf("server1.Close: %v", err)
	}

	server2 := newController()
	if response, err := server2.GetAttr(ctx, &pb.GetAttrRequest{VolumeId: volumeID, Inode: 1}); err != nil || response.GetError() != 0 {
		t.Fatalf("server2 GetAttr: err=%v errno=%d", err, response.GetError())
	}
	volume2 := assertRepeatsUnchanged("after snapshot reload", server2)
	if volume2.replaySnapshotLocation == "" {
		t.Fatal("expected second controller to load from snapshot")
	}

	for _, requestID := range [][]byte{keyB, nil} {
		if response, err := server2.SetXAttr(ctx, &pb.SetXAttrRequest{
			VolumeId: volumeID, Inode: fileA, Name: "user.a", Value: []byte("other"),
			Flags: pb.SetXAttrRequest_FLAGS_CREATE, RequestId: requestID,
		}); err != nil || response.GetError() != int32(syscall.EEXIST) {
			t.Fatalf("create-only SetXAttr non-matching key: err=%v errno=%d, want EEXIST", err, response.GetError())
		}
		if response, err := server2.RemoveXAttr(ctx, &pb.RemoveXAttrRequest{
			VolumeId: volumeID, Inode: fileB, Name: "user.b", RequestId: requestID,
		}); err != nil || response.GetError() != int32(syscall.ENODATA) {
			t.Fatalf("RemoveXAttr non-matching key: err=%v errno=%d, want ENODATA", err, response.GetError())
		}
	}

	// A keyless xattr change leaves last_xattr_request_id intact.
	if response, err := server2.SetXAttr(ctx, &pb.SetXAttrRequest{VolumeId: volumeID, Inode: fileA, Name: "user.keyless", Value: []byte("v")}); err != nil || response.GetError() != 0 {
		t.Fatalf("keyless SetXAttr: err=%v errno=%d", err, response.GetError())
	}
	if response, err := server2.SetXAttr(ctx, setCreateA); err != nil || response.GetError() != 0 {
		t.Fatalf("repeat create-only SetXAttr after keyless SetXAttr: err=%v errno=%d", err, response.GetError())
	}

	// One-slot limit: another keyed xattr change on the same inode overwrites the remembered key.
	if response, err := server2.SetXAttr(ctx, &pb.SetXAttrRequest{VolumeId: volumeID, Inode: fileA, Name: "user.other", Value: []byte("v"), RequestId: keyB}); err != nil || response.GetError() != 0 {
		t.Fatalf("keyed SetXAttr on fileA: err=%v errno=%d", err, response.GetError())
	}
	if response, err := server2.SetXAttr(ctx, setCreateA); err != nil || response.GetError() != int32(syscall.EEXIST) {
		t.Fatalf("repeat create-only SetXAttr after overwriting slot: err=%v errno=%d, want EEXIST", err, response.GetError())
	}
	if response, err := server2.SetXAttr(ctx, &pb.SetXAttrRequest{VolumeId: volumeID, Inode: fileB, Name: "user.other", Value: []byte("v"), RequestId: keyB}); err != nil || response.GetError() != 0 {
		t.Fatalf("keyed SetXAttr on fileB: err=%v errno=%d", err, response.GetError())
	}
	if response, err := server2.RemoveXAttr(ctx, removeB); err != nil || response.GetError() != int32(syscall.ENODATA) {
		t.Fatalf("repeat RemoveXAttr after overwriting slot: err=%v errno=%d, want ENODATA", err, response.GetError())
	}
}

func TestXAttrIdempotency_RepeatWaitsForDurability(t *testing.T) {
	ctx := t.Context()
	stream := &recordingStream{}
	server, volume := newMetadataDurabilityTestServer(t, stream, pb.MetadataDurability_OPERATION)

	created, err := server.CreateFile(ctx, &pb.CreateFileRequest{VolumeId: volume.volumeID, ParentInode: 1, Name: "target.txt", Mode: 0644})
	if err != nil || created.GetError() != 0 {
		t.Fatalf("CreateFile: err=%v errno=%d", err, created.GetError())
	}
	fileInode := created.GetAttr().GetInode().GetIno()
	if response, err := server.SetXAttr(ctx, &pb.SetXAttrRequest{VolumeId: volume.volumeID, Inode: fileInode, Name: "user.rm", Value: []byte("v")}); err != nil || response.GetError() != 0 {
		t.Fatalf("seed SetXAttr: err=%v errno=%d", err, response.GetError())
	}

	verifyWait := func(label string, call func() (int32, error)) {
		t.Helper()
		stream.setWaitError(errors.New("wait interrupted"))
		if errno, err := call(); err == nil && errno == 0 {
			t.Fatalf("expected initial %s to fail when wait fails", label)
		}
		if errno, err := call(); err == nil && errno == 0 {
			t.Fatalf("expected repeat %s to fail while durability wait still fails", label)
		}
		appends, commitSequence := stream.appendCount.Load(), volume.Position()
		stream.setWaitError(nil)
		stream.waitCount.Store(0)
		stream.lastWaitSequence.Store(0)
		if errno, err := call(); err != nil || errno != 0 {
			t.Fatalf("repeat %s: err=%v errno=%d", label, err, errno)
		}
		if got := stream.waitCount.Load(); stream.appendCount.Load() != appends || got != 1 || stream.lastWaitSequence.Load() < commitSequence {
			t.Fatalf("repeat %s durability wait: appends=%d(want %d) count=%d(want 1) sequence=%d(want >=%d)",
				label, stream.appendCount.Load(), appends, got, stream.lastWaitSequence.Load(), commitSequence)
		}
	}

	setRequest := &pb.SetXAttrRequest{
		VolumeId: volume.volumeID, Inode: fileInode, Name: "user.create", Value: []byte("v"),
		Flags: pb.SetXAttrRequest_FLAGS_CREATE, RequestId: []byte("setxattr-durability-key"),
	}
	verifyWait("SetXAttr", func() (int32, error) {
		response, err := server.SetXAttr(ctx, setRequest)
		return response.GetError(), err
	})
	removeRequest := &pb.RemoveXAttrRequest{
		VolumeId: volume.volumeID, Inode: fileInode, Name: "user.rm", RequestId: []byte("removexattr-durability-key"),
	}
	verifyWait("RemoveXAttr", func() (int32, error) {
		response, err := server.RemoveXAttr(ctx, removeRequest)
		return response.GetError(), err
	})
}
