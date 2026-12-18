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

func verifyCreateRepeat(t *testing.T, label string, keyA, keyB []byte, call func(requestID []byte) (*pb.EntryAttr, int32, error)) *pb.EntryAttr {
	t.Helper()
	first, errno, err := call(keyA)
	if err != nil || errno != 0 {
		t.Fatalf("%s initial: err=%v errno=%d", label, err, errno)
	}
	repeat, errno, err := call(keyA)
	if err != nil || errno != 0 || repeat.GetInode().GetIno() != first.GetInode().GetIno() || repeat.GetInode().GetMode() != first.GetInode().GetMode() {
		t.Fatalf("%s repeat: err=%v errno=%d got=(%d,%o) want=(%d,%o)", label, err, errno, repeat.GetInode().GetIno(), repeat.GetInode().GetMode(), first.GetInode().GetIno(), first.GetInode().GetMode())
	}
	for _, requestID := range [][]byte{keyB, nil} {
		if _, errno, err := call(requestID); err != nil || errno != int32(syscall.EEXIST) {
			t.Fatalf("%s non-matching key: err=%v errno=%d, want EEXIST", label, err, errno)
		}
	}
	return repeat
}

func TestDirEntryCreatedByRequest(t *testing.T) {
	keyA, keyB := []byte("key-a"), []byte("key-b")
	entry := &pb.DirEntry{Mode: syscall.S_IFDIR | 0755, RequestId: keyA}
	noKey := &pb.DirEntry{Mode: syscall.S_IFDIR | 0755}
	if !dirEntryCreatedByRequest(entry, keyA, syscall.S_IFDIR) {
		t.Error("matching entry and key should match")
	}
	if dirEntryCreatedByRequest(entry, keyB, syscall.S_IFDIR) || dirEntryCreatedByRequest(entry, nil, syscall.S_IFDIR) ||
		dirEntryCreatedByRequest(noKey, nil, syscall.S_IFDIR) || dirEntryCreatedByRequest(noKey, keyA, syscall.S_IFDIR) ||
		dirEntryCreatedByRequest(entry, keyA, syscall.S_IFLNK) || dirEntryCreatedByRequest(nil, keyA, syscall.S_IFDIR) {
		t.Error("mismatched key, empty key, wrong kind, or nil entry must not match")
	}
}

func TestCreateIdempotency_MkdirAcrossSnapshotReload(t *testing.T) {
	ctx := t.Context()
	backend := NewMemoryBackend()
	bufferServer, cleanup := buffertest.Start(ctx, t, buffertest.WithBackend(backend))
	t.Cleanup(cleanup)

	const volumeID = "test-mkdir-idempotency"
	keyA, keyB := []byte("mkdir-key-a"), []byte("mkdir-key-b")
	newController := func() *Server {
		return NewTestServer(t, backend, WithServerWAL(t.TempDir(), bufferServer.Target, walclient.Witness),
			WithServerWALClient(bufferServer.Client), WithServerWALDialOptions(bufferServer.DialOpts...), WithServerMetadataDir(t.TempDir()))
	}

	server1 := newController()
	mustCreateVolume(t, server1, volumeID)
	first, err := server1.Mkdir(ctx, &pb.MkdirRequest{VolumeId: volumeID, ParentInode: 1, Name: "alpha", Mode: 0750, RequestId: keyA})
	if err != nil || first.GetError() != 0 {
		t.Fatalf("initial Mkdir: err=%v errno=%d", err, first.GetError())
	}
	parentBefore, err := mustGetVolume(t, server1, volumeID).GetAttr(ctx, 1)
	if err != nil {
		t.Fatalf("GetAttr parent before snapshot: %v", err)
	}
	if _, err := server1.CreateSnapshot(ctx, &pb.CreateSnapshotRequest{VolumeId: volumeID}); err != nil {
		t.Fatalf("CreateSnapshot: %v", err)
	}
	if err := server1.Close(); err != nil {
		t.Fatalf("server1.Close: %v", err)
	}

	server2 := newController()
	repeat, err := server2.Mkdir(ctx, &pb.MkdirRequest{VolumeId: volumeID, ParentInode: 1, Name: "alpha", Mode: 0750, RequestId: keyA})
	if err != nil || repeat.GetError() != 0 || repeat.GetAttr().GetInode().GetIno() != first.GetAttr().GetInode().GetIno() || repeat.GetAttr().GetInode().GetMode() != first.GetAttr().GetInode().GetMode() {
		t.Fatalf("repeat Mkdir: err=%v errno=%d got=(%d,%o) want=(%d,%o)", err, repeat.GetError(), repeat.GetAttr().GetInode().GetIno(), repeat.GetAttr().GetInode().GetMode(), first.GetAttr().GetInode().GetIno(), first.GetAttr().GetInode().GetMode())
	}
	volume2 := mustGetVolume(t, server2, volumeID)
	if volume2.replaySnapshotLocation == "" {
		t.Fatal("expected second controller to load from snapshot")
	}
	parentAfter, err := volume2.GetAttr(ctx, 1)
	if err != nil {
		t.Fatalf("GetAttr parent after repeat: %v", err)
	}
	if !parentAfter.GetInode().GetMtime().AsTime().Equal(parentBefore.GetInode().GetMtime().AsTime()) || parentAfter.GetInode().GetNlink() != parentBefore.GetInode().GetNlink() {
		t.Fatalf("repeat Mkdir mutated parent: before=(%v,%d) after=(%v,%d)", parentBefore.GetInode().GetMtime().AsTime(), parentBefore.GetInode().GetNlink(), parentAfter.GetInode().GetMtime().AsTime(), parentAfter.GetInode().GetNlink())
	}
	for _, requestID := range [][]byte{keyB, nil} {
		if response, err := server2.Mkdir(ctx, &pb.MkdirRequest{VolumeId: volumeID, ParentInode: 1, Name: "alpha", Mode: 0750, RequestId: requestID}); err != nil || response.GetError() != int32(syscall.EEXIST) {
			t.Fatalf("Mkdir non-matching key: err=%v errno=%d, want EEXIST", err, response.GetError())
		}
	}
	if response, err := server2.Symlink(ctx, &pb.SymlinkRequest{VolumeId: volumeID, ParentInode: 1, Name: "alpha", Target: "/elsewhere", RequestId: keyA}); err != nil || response.GetError() != int32(syscall.EEXIST) {
		t.Fatalf("Symlink on dir: err=%v errno=%d, want EEXIST", err, response.GetError())
	}
}

func TestCreateIdempotency_SymlinkAndLink(t *testing.T) {
	ctx := t.Context()
	server := NewTestServer(t, NewMemoryBackend())
	const volumeID = "test-create-idempotency"
	mustCreateVolume(t, server, volumeID)
	keyA, keyB := []byte("create-key-a"), []byte("create-key-b")

	verifyCreateRepeat(t, "Symlink", keyA, keyB, func(requestID []byte) (*pb.EntryAttr, int32, error) {
		response, err := server.Symlink(ctx, &pb.SymlinkRequest{VolumeId: volumeID, ParentInode: 1, Name: "sym", Target: "/target", RequestId: requestID})
		return response.GetAttr(), response.GetError(), err
	})

	var fileInodes [2]uint64
	for i, name := range []string{"base.txt", "other.txt"} {
		created, err := server.CreateFile(ctx, &pb.CreateFileRequest{VolumeId: volumeID, ParentInode: 1, Name: name, Mode: 0644})
		if err != nil || created.GetError() != 0 {
			t.Fatalf("CreateFile %s: err=%v errno=%d", name, err, created.GetError())
		}
		fileInodes[i] = created.GetAttr().GetInode().GetIno()
	}
	repeatLink := verifyCreateRepeat(t, "Link", keyA, keyB, func(requestID []byte) (*pb.EntryAttr, int32, error) {
		response, err := server.Link(ctx, &pb.LinkRequest{VolumeId: volumeID, OldInode: fileInodes[0], NewParentInode: 1, NewName: "hard", RequestId: requestID})
		return response.GetAttr(), response.GetError(), err
	})
	if repeatLink.GetInode().GetNlink() != 2 {
		t.Fatalf("repeat Link nlink: got %d, want 2", repeatLink.GetInode().GetNlink())
	}
	if response, err := server.Link(ctx, &pb.LinkRequest{VolumeId: volumeID, OldInode: fileInodes[1], NewParentInode: 1, NewName: "hard", RequestId: keyA}); err != nil || response.GetError() != int32(syscall.EEXIST) {
		t.Fatalf("Link different inode: err=%v errno=%d, want EEXIST", err, response.GetError())
	}
}

func TestCreateIdempotency_SpecialFile(t *testing.T) {
	ctx := t.Context()
	server := NewTestServer(t, NewMemoryBackend())
	const volumeID = "test-special-file-idempotency"
	volume := mustCreateVolume(t, server, volumeID)
	keyA, keyB := []byte("special-key-a"), []byte("special-key-b")

	repeat := verifyCreateRepeat(t, "CreateFile special", keyA, keyB, func(requestID []byte) (*pb.EntryAttr, int32, error) {
		response, err := server.CreateFile(ctx, &pb.CreateFileRequest{
			VolumeId: volumeID, ParentInode: 1, Name: "dev0", Mode: syscall.S_IFCHR | 0666, Rdev: 0x0103, RequestId: requestID,
		})
		return response.GetAttr(), response.GetError(), err
	})
	if repeat.GetInode().GetRdev() != 0x0103 {
		t.Fatalf("repeat special file rdev: got %#x, want 0x103", repeat.GetInode().GetRdev())
	}
	positionBefore := volume.Position()
	if response, err := server.CreateFile(ctx, &pb.CreateFileRequest{
		VolumeId: volumeID, ParentInode: 1, Name: "dev0", Mode: syscall.S_IFCHR | 0666, Rdev: 0x0103, RequestId: keyA,
	}); err != nil || response.GetError() != 0 || volume.Position() != positionBefore {
		t.Fatalf("repeat special file wrote or failed: err=%v errno=%d position=%d want=%d", err, response.GetError(), volume.Position(), positionBefore)
	}
	if response, err := server.CreateFile(ctx, &pb.CreateFileRequest{
		VolumeId: volumeID, ParentInode: 1, Name: "dev0", Mode: syscall.S_IFIFO | 0644, RequestId: keyA,
	}); err != nil || response.GetError() != int32(syscall.EEXIST) {
		t.Fatalf("CreateFile different special kind: err=%v errno=%d, want EEXIST", err, response.GetError())
	}
	if regular, err := server.CreateFile(ctx, &pb.CreateFileRequest{
		VolumeId: volumeID, ParentInode: 1, Name: "regular.txt", Mode: 0644, RequestId: keyA,
	}); err != nil || regular.GetError() != 0 {
		t.Fatalf("CreateFile regular: err=%v errno=%d", err, regular.GetError())
	}
	if response, err := server.CreateFile(ctx, &pb.CreateFileRequest{
		VolumeId: volumeID, ParentInode: 1, Name: "regular.txt", Mode: syscall.S_IFIFO | 0644, RequestId: keyA,
	}); err != nil || response.GetError() != int32(syscall.EEXIST) {
		t.Fatalf("special-file CreateFile on regular file: err=%v errno=%d, want EEXIST", err, response.GetError())
	}
}

func TestCreateIdempotency_ExclusiveRegularFileAcrossSnapshotReload(t *testing.T) {
	ctx := t.Context()
	backend := NewMemoryBackend()
	bufferServer, cleanup := buffertest.Start(ctx, t, buffertest.WithBackend(backend))
	t.Cleanup(cleanup)

	const volumeID = "test-exclusive-regular-idempotency"
	keyA, keyB := []byte("exclusive-key-a"), []byte("exclusive-key-b")
	newController := func() *Server {
		return NewTestServer(t, backend, WithServerWAL(t.TempDir(), bufferServer.Target, walclient.Witness),
			WithServerWALClient(bufferServer.Client), WithServerWALDialOptions(bufferServer.DialOpts...), WithServerMetadataDir(t.TempDir()))
	}
	assertHandles := func(label string, volume *Volume, inodeID uint64, want int) {
		t.Helper()
		volume.handlesMu.Lock()
		handleCount, openCount := len(volume.handles), volume.openInodes[inodeID]
		volume.handlesMu.Unlock()
		if handleCount != want || openCount != want {
			t.Fatalf("%s handles: total=%d open=%d, want %d", label, handleCount, openCount, want)
		}
	}

	server1 := newController()
	volume1 := mustCreateVolume(t, server1, volumeID)
	request := &pb.CreateFileRequest{VolumeId: volumeID, ParentInode: 1, Name: "exclusive.txt", Mode: 0600, Exclusive: true, RequestId: keyA}
	first, err := server1.CreateFile(ctx, request)
	if err != nil || first.GetError() != 0 || first.GetFh() == 0 {
		t.Fatalf("initial exclusive CreateFile: err=%v errno=%d fh=%d", err, first.GetError(), first.GetFh())
	}
	inodeID := first.GetAttr().GetInode().GetIno()
	assertHandles("initial", volume1, inodeID, 1)

	payload := []byte("written-between-retries")
	if written, err := server1.WriteFile(ctx, &pb.WriteFileRequest{VolumeId: volumeID, Inode: inodeID, Offset: 0, Data: payload, WriteMode: pb.WriteMode_FSYNC}); err != nil || written.GetError() != 0 {
		t.Fatalf("WriteFile: err=%v errno=%d", err, written.GetError())
	}
	if synced, err := server1.Fsync(ctx, &pb.FsyncRequest{VolumeId: volumeID, Inode: inodeID}); err != nil || synced.GetError() != 0 {
		t.Fatalf("Fsync: err=%v errno=%d", err, synced.GetError())
	}

	assertRepeat := func(label string, server *Server, wantHandles int, disallowFh uint64) (*Volume, uint64) {
		t.Helper()
		repeat, err := server.CreateFile(ctx, request)
		if err != nil || repeat.GetError() != 0 {
			t.Fatalf("%s repeat exclusive CreateFile: err=%v errno=%d", label, err, repeat.GetError())
		}
		inode := repeat.GetAttr().GetInode()
		if inode.GetIno() != inodeID || inode.GetMode() != syscall.S_IFREG|0600 || inode.GetSize() != int64(len(payload)) {
			t.Fatalf("%s repeat attrs: got=(%d,%o,%d) want=(%d,%o,%d)", label, inode.GetIno(), inode.GetMode(), inode.GetSize(), inodeID, syscall.S_IFREG|0600, len(payload))
		}
		if repeat.GetFh() == 0 || repeat.GetFh() == disallowFh {
			t.Fatalf("%s repeat fh: got %d (disallowed %d)", label, repeat.GetFh(), disallowFh)
		}
		volume := mustGetVolume(t, server, volumeID)
		assertHandles(label, volume, inodeID, wantHandles)
		readResponse, err := server.ReadFile(ctx, &pb.ReadFileRequest{VolumeId: volumeID, Inode: inodeID, Offset: 0, Size: int64(len(payload))})
		if err != nil || readResponse.GetError() != 0 || !bytes.Equal(readResponse.GetData(), payload) {
			t.Fatalf("%s ReadFile: err=%v errno=%d data=%q want=%q", label, err, readResponse.GetError(), readResponse.GetData(), payload)
		}
		return volume, repeat.GetFh()
	}

	positionBefore := volume1.Position()
	assertRepeat("same controller", server1, 2, first.GetFh())
	if volume1.Position() != positionBefore {
		t.Fatalf("repeat exclusive CreateFile wrote stream record: position=%d want=%d", volume1.Position(), positionBefore)
	}
	noHandleRequest := &pb.CreateFileRequest{VolumeId: volumeID, ParentInode: 1, Name: "exclusive.txt", Mode: 0600, Exclusive: true, NoHandle: true, RequestId: keyA}
	if noHandleRepeat, err := server1.CreateFile(ctx, noHandleRequest); err != nil || noHandleRepeat.GetError() != 0 || noHandleRepeat.GetFh() != 0 {
		t.Fatalf("repeat exclusive CreateFile with NoHandle: err=%v errno=%d fh=%d", err, noHandleRepeat.GetError(), noHandleRepeat.GetFh())
	}
	assertHandles("same controller no_handle repeat", volume1, inodeID, 2)

	if _, err := server1.CreateSnapshot(ctx, &pb.CreateSnapshotRequest{VolumeId: volumeID}); err != nil {
		t.Fatalf("CreateSnapshot: %v", err)
	}
	if err := server1.Close(); err != nil {
		t.Fatalf("server1.Close: %v", err)
	}

	server2 := newController()
	volume2, _ := assertRepeat("after snapshot reload", server2, 1, 0)
	if volume2.replaySnapshotLocation == "" {
		t.Fatal("expected second controller to load from snapshot")
	}
	for _, requestID := range [][]byte{keyB, nil} {
		response, err := server2.CreateFile(ctx, &pb.CreateFileRequest{VolumeId: volumeID, ParentInode: 1, Name: "exclusive.txt", Mode: 0600, Exclusive: true, RequestId: requestID})
		if err != nil || response.GetError() != int32(syscall.EEXIST) {
			t.Fatalf("exclusive CreateFile non-matching key: err=%v errno=%d, want EEXIST", err, response.GetError())
		}
	}
	assertHandles("after EEXIST", volume2, inodeID, 1)
}

func TestCreateIdempotency_RepeatWaitsForDurability(t *testing.T) {
	ctx := t.Context()
	stream := &recordingStream{}
	server, volume := newMetadataDurabilityTestServer(t, stream, pb.MetadataDurability_OPERATION)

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

	mkdirRequest := &pb.MkdirRequest{VolumeId: volume.volumeID, ParentInode: 1, Name: "dir", Mode: 0755, RequestId: []byte("durability-key-1")}
	verifyWait("Mkdir", func() (int32, error) {
		response, err := server.Mkdir(ctx, mkdirRequest)
		return response.GetError(), err
	})
	createRequest := &pb.CreateFileRequest{VolumeId: volume.volumeID, ParentInode: 1, Name: "excl.txt", Mode: 0644, Exclusive: true, RequestId: []byte("durability-key-2")}
	verifyWait("exclusive CreateFile", func() (int32, error) {
		response, err := server.CreateFile(ctx, createRequest)
		return response.GetError(), err
	})
}
