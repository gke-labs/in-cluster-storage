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
	"errors"
	"fmt"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/objectstore/inmemorystorage"
	"github.com/gke-labs/in-cluster-storage/pkg/sds"
	"github.com/gke-labs/in-cluster-storage/pkg/sds/record"
	walclient "github.com/gke-labs/in-cluster-storage/pkg/wal/client"
)

func insertLegacyVolumeInfoRow(t *testing.T, vol *Volume, volumeID string) {
	t.Helper()
	if _, err := vol.metadataStream.RegisterType(&pb.VolumeInfo{}, pb.VolumeInfoPrimaryKey.FieldNumbers()...); err != nil {
		t.Fatalf("register legacy VolumeInfo failed: %v", err)
	}
	tx := vol.metadataStream.Begin()
	if _, err := tx.Insert(t.Context(), &pb.VolumeInfo{VolumeId: volumeID, ConsistencyMode: pb.ConsistencyMode_CLOSE_TO_OPEN}); err != nil {
		t.Fatalf("insert legacy VolumeInfo failed: %v", err)
	}
	if _, err := tx.Commit(t.Context()); err != nil {
		t.Fatalf("commit legacy VolumeInfo failed: %v", err)
	}
}

func TestMetadataStreamTypeResolution_ReversedTableOrder(t *testing.T) {
	broadcaster := NewEventBroadcaster()
	backend := NewMemoryBackend()
	volumeID := "vol-reversed-table-test"
	vol1 := MustNewVolume(t, volumeID, backend, broadcaster)

	ctx := t.Context()
	if _, err := vol1.CreateFile(ctx, &pb.CreateFileRequest{ParentInode: 1, Name: "test.txt", Mode: 0644, InitialContent: []byte("data")}); err != nil {
		t.Fatalf("CreateFile failed: %v", err)
	}
	insertLegacyVolumeInfoRow(t, vol1, volumeID)
	if err := vol1.SetXAttr(ctx, &pb.SetXAttrRequest{Inode: 1, Name: "user.tag", Value: []byte("val")}); err != nil {
		t.Fatalf("SetXAttr failed: %v", err)
	}
	if err := vol1.stream.Flush(ctx); err != nil {
		t.Fatalf("stream.Flush failed: %v", err)
	}

	initialRegistry := vol1.metadataStream.Registry()
	stream := vol1.stream
	if err := vol1.Close(); err != nil {
		t.Fatalf("vol1.Close failed: %v", err)
	}

	originalTypes := append([]metadataStreamType(nil), metadataStreamTypes...)
	defer func() { metadataStreamTypes = originalTypes }()
	reversed := make([]metadataStreamType, len(metadataStreamTypes))
	for i, entry := range metadataStreamTypes {
		reversed[len(metadataStreamTypes)-1-i] = entry
	}
	metadataStreamTypes = reversed

	vol2 := MustNewVolume(t, volumeID, backend, broadcaster, WithStream(stream))
	t.Cleanup(func() {
		if closeErr := vol2.Close(); closeErr != nil {
			t.Errorf("vol2.Close failed: %v", closeErr)
		}
	})

	reversedRegistry := vol2.metadataStream.Registry()
	streamRecordTypes := []string{
		InodeTypeName,
		"objectfs.v1alpha1.DirEntry",
		"objectfs.v1alpha1.FileChunk",
		"objectfs.v1alpha1.XAttr",
		VolumeInfoTypeName,
	}
	for _, name := range streamRecordTypes {
		oldDefinition, _, okOld := initialRegistry.LookupByName(name)
		newDefinition, _, okNew := reversedRegistry.LookupByName(name)
		if !okOld || !okNew {
			t.Fatalf("type %s missing in registry", name)
		}
		if oldDefinition.GetId() != newDefinition.GetId() {
			t.Errorf("type %s ID mismatch: old=%d, new=%d", name, oldDefinition.GetId(), newDefinition.GetId())
		}
	}

	attr, err := vol2.GetAttr(ctx, 1)
	if err != nil || !attr.GetInode().GetIsDir() {
		t.Fatalf("GetAttr root inode failed: attr=%v, err=%v", attr, err)
	}
	entries, err := vol2.ReadDir(ctx, 1)
	if err != nil || len(entries) != 1 || entries[0].GetName() != "test.txt" {
		t.Fatalf("ReadDir failed or unexpected entries: %v, %v", entries, err)
	}
	xattrValue, err := vol2.GetXAttr(ctx, 1, "user.tag")
	if err != nil || string(xattrValue) != "val" {
		t.Fatalf("GetXAttr failed or mismatch: val=%q, err=%v", string(xattrValue), err)
	}
	if vol2.ConsistencyMode() != pb.ConsistencyMode_STANDARD {
		t.Errorf("got consistency mode %v, want STANDARD (legacy stream row ignored)", vol2.ConsistencyMode())
	}
}

func TestMetadataStreamTypeResolution_SecondWriterRegistersOnlyVolumeInfo(t *testing.T) {
	broadcaster := NewEventBroadcaster()
	vol := MustNewVolume(t, "vol-second-writer-test", NewMemoryBackend(), broadcaster)
	t.Cleanup(func() {
		if closeErr := vol.Close(); closeErr != nil {
			t.Errorf("vol.Close failed: %v", closeErr)
		}
	})

	ctx := t.Context()
	if _, err := vol.CreateFile(ctx, &pb.CreateFileRequest{ParentInode: 1, Name: "test.txt", Mode: 0644, InitialContent: []byte("data")}); err != nil {
		t.Fatalf("CreateFile failed: %v", err)
	}
	insertLegacyVolumeInfoRow(t, vol, "vol-second-writer-test")
	if err := vol.stream.Flush(ctx); err != nil {
		t.Fatalf("stream.Flush failed: %v", err)
	}

	volumeInfoDefinition, _, ok := vol.metadataStream.Registry().LookupByName(VolumeInfoTypeName)
	if !ok {
		t.Fatalf("expected %s in registry", VolumeInfoTypeName)
	}
	expectedID := volumeInfoDefinition.GetId()

	localHead, witnessHead, _ := vol.stream.Watermarks()
	targetHead := witnessHead
	if targetHead == 0 {
		targetHead = localHead
	}

	secondWriter := sds.NewWriter(sds.NewWALAppender(vol.stream, walclient.Local))
	decoder := record.NewDecoder(record.WithDecoderRegistry(secondWriter.Registry()))
	tailIterator, err := vol.stream.Tail(ctx, 0)
	if err != nil {
		t.Fatalf("Tail failed: %v", err)
	}
	for seq, payload := range tailIterator {
		if _, decodeErr := decoder.Decode(payload); decodeErr != nil {
			t.Fatalf("Decode failed: %v", decodeErr)
		}
		if seq >= targetHead {
			break
		}
	}

	typeID, err := secondWriter.RegisterType(&pb.VolumeInfo{}, 1)
	if err != nil {
		t.Fatalf("RegisterType failed: %v", err)
	}
	if typeID != expectedID {
		t.Errorf("second writer got VolumeInfo ID %d, want stream ID %d", typeID, expectedID)
	}
	if typeID == 16 {
		t.Errorf("second writer got ID 16 instead of stream-defined ID %d", expectedID)
	}
}

func TestMetadataStreamTypeResolution_NewStreamRoundTrip(t *testing.T) {
	broadcaster := NewEventBroadcaster()
	vol := MustNewVolume(t, "vol-new-stream-roundtrip", NewMemoryBackend(), broadcaster)
	t.Cleanup(func() {
		if closeErr := vol.Close(); closeErr != nil {
			t.Errorf("vol.Close failed: %v", closeErr)
		}
	})

	ctx := t.Context()
	fileAttr, err := vol.CreateFile(ctx, &pb.CreateFileRequest{ParentInode: 1, Name: "roundtrip.txt", Mode: 0644, InitialContent: []byte("roundtrip content")})
	if err != nil {
		t.Fatalf("CreateFile failed: %v", err)
	}
	if err := vol.stream.Flush(ctx); err != nil {
		t.Fatalf("stream.Flush failed: %v", err)
	}

	localHead, witnessHead, _ := vol.stream.Watermarks()
	targetHead := witnessHead
	if targetHead == 0 {
		targetHead = localHead
	}

	tailIterator, err := vol.stream.Tail(ctx, 0)
	if err != nil {
		t.Fatalf("Tail failed: %v", err)
	}

	freshRegistry := record.NewRegistry()
	decoder := record.NewDecoder(record.WithDecoderRegistry(freshRegistry))
	changeReader := sds.NewChangeReader(record.WithDecoderRegistry(freshRegistry))

	var typeDefinitionCount int
	var changesCount int
	for seq, payload := range tailIterator {
		rec, decodeErr := decoder.Decode(payload)
		if decodeErr != nil {
			t.Fatalf("failed decoding record at seq %d: %v", seq, decodeErr)
		}
		if rec.TypeID == record.TypeIDTypeDefinition {
			typeDefinitionCount++
		}
		changes, feedErr := changeReader.Feed(seq, payload)
		if feedErr != nil {
			t.Fatalf("failed feeding record at seq %d: %v", seq, feedErr)
		}
		changesCount += len(changes)
		if seq >= targetHead {
			break
		}
	}

	if typeDefinitionCount == 0 || changesCount == 0 {
		t.Fatalf("expected TypeDefinitions (%d) and changes (%d)", typeDefinitionCount, changesCount)
	}

	attr, err := vol.GetAttr(ctx, fileAttr.GetInode().GetIno())
	if err != nil {
		t.Fatalf("GetAttr failed: %v", err)
	}
	if attr.GetInode().GetSize() != int64(len("roundtrip content")) {
		t.Errorf("size mismatch: got %d, want %d", attr.GetInode().GetSize(), len("roundtrip content"))
	}
}

func TestSyncCoalesceState(t *testing.T) {
	var state syncCoalesceState
	state.coalesceWindow = 50 * time.Millisecond

	state.armTimer(func() {})
	if state.timer == nil {
		t.Fatal("expected timer to be non-nil after armTimer")
	}
	existingTimer := state.timer
	state.armTimer(func() {})
	if state.timer != existingTimer {
		t.Fatal("armTimer overwrote active timer")
	}
	state.stopTimer()
	if state.timer != nil {
		t.Fatal("expected timer to be nil after stopTimer")
	}

	channel1, channel2, channel3 := make(chan syncResult, 1), make(chan syncResult, 1), make(chan syncResult, 1)
	state.addWaiter(10, 1, channel1)
	state.addWaiter(20, 2, channel2)
	state.addWaiter(30, 1, channel3)

	state.answerWaiters(20, nil, 100, map[uint64]struct{}{1: {}})
	select {
	case result := <-channel1:
		if result.pos != 100 || result.err != nil {
			t.Fatalf("unexpected result: %+v", result)
		}
	default:
		t.Fatal("channel1 was not answered")
	}
	select {
	case <-channel2:
		t.Fatal("channel2 should not be answered")
	default:
	}
	if len(state.waiters) != 2 {
		t.Fatalf("expected 2 remaining waiters, got %d", len(state.waiters))
	}

	testErr := errors.New("volume closed")
	state.failWaiters(testErr)
	if len(state.waiters) != 0 {
		t.Fatalf("expected 0 waiters after failWaiters, got %d", len(state.waiters))
	}
	for _, channel := range []chan syncResult{channel2, channel3} {
		if result := <-channel; !errors.Is(result.err, testErr) {
			t.Fatalf("unexpected err: %v", result.err)
		}
	}
}

func TestConcurrentGetAttrLookup_ColdVolume_NoDataRace(t *testing.T) {
	ctx := t.Context()
	storageBackend := inmemorystorage.New()
	broadcaster := NewEventBroadcaster()
	volumeID := "test-cold-volume-race"
	localDirectory := t.TempDir()

	initialVolume := MustNewVolume(t, volumeID, storageBackend, broadcaster,
		WithMetadataIndex("sqlite"),
		WithLocalStorageDir(localDirectory),
	)
	if err := initialVolume.LoadFromBackend(ctx); err != nil {
		t.Fatalf("LoadFromBackend failed on initial volume: %v", err)
	}

	var directoryInodeIDs []uint64
	var directoryNames []string
	for index := 0; index < 4; index++ {
		directoryName := fmt.Sprintf("test_dir_%d", index)
		entryAttribute, err := initialVolume.Mkdir(ctx, &pb.MkdirRequest{ParentInode: 1, Name: directoryName, Mode: 0755})
		if err != nil {
			t.Fatalf("Mkdir %s failed: %v", directoryName, err)
		}
		directoryInodeIDs = append(directoryInodeIDs, entryAttribute.GetInode().GetIno())
		directoryNames = append(directoryNames, directoryName)
	}

	if err := initialVolume.Close(); err != nil {
		t.Fatalf("Close failed on initial volume: %v", err)
	}

	coldVolume := MustNewVolume(t, volumeID, storageBackend, broadcaster,
		WithMetadataIndex("sqlite"),
		WithLocalStorageDir(localDirectory),
	)
	t.Cleanup(func() {
		if closeErr := coldVolume.Close(); closeErr != nil {
			t.Errorf("coldVolume.Close failed: %v", closeErr)
		}
	})
	if err := coldVolume.LoadFromBackend(ctx); err != nil {
		t.Fatalf("LoadFromBackend failed on cold volume: %v", err)
	}

	const workerCount = 16
	const iterationsPerWorker = 50
	var waitGroup sync.WaitGroup
	startSignal := make(chan struct{})

	for workerIndex := 0; workerIndex < workerCount; workerIndex++ {
		waitGroup.Add(1)
		go func(workerID int) {
			defer waitGroup.Done()
			<-startSignal
			for iteration := 0; iteration < iterationsPerWorker; iteration++ {
				targetIndex := (workerID + iteration) % len(directoryInodeIDs)
				entryAttribute, err := coldVolume.GetAttr(ctx, directoryInodeIDs[targetIndex])
				if err != nil {
					t.Errorf("GetAttr failed for inode %d: %v", directoryInodeIDs[targetIndex], err)
					return
				}
				if !entryAttribute.GetInode().GetIsDir() {
					t.Errorf("expected directory for inode %d", directoryInodeIDs[targetIndex])
					return
				}

				lookupAttribute, err := coldVolume.Lookup(ctx, 1, directoryNames[targetIndex])
				if err != nil {
					t.Errorf("Lookup failed for %s: %v", directoryNames[targetIndex], err)
					return
				}
				if lookupAttribute.GetInode().GetIno() != directoryInodeIDs[targetIndex] {
					t.Errorf("Lookup ino mismatch for %s: got %d, want %d", directoryNames[targetIndex], lookupAttribute.GetInode().GetIno(), directoryInodeIDs[targetIndex])
					return
				}
			}
		}(workerIndex)
	}

	close(startSignal)
	waitGroup.Wait()
}

func TestRename_DirectoryIntoOwnSubtree_ColdVolumeFailsWithEINVAL(t *testing.T) {
	ctx := t.Context()
	storageBackend := inmemorystorage.New()
	broadcaster := NewEventBroadcaster()
	volumeID := "test-cold-rename-cycle"
	localDirectory := t.TempDir()

	initialVolume := MustNewVolume(t, volumeID, storageBackend, broadcaster,
		WithMetadataIndex("sqlite"),
		WithLocalStorageDir(localDirectory),
	)
	if err := initialVolume.LoadFromBackend(ctx); err != nil {
		t.Fatalf("LoadFromBackend failed on initial volume: %v", err)
	}

	entryAttributeA, err := initialVolume.Mkdir(ctx, &pb.MkdirRequest{ParentInode: 1, Name: "a", Mode: 0755})
	if err != nil {
		t.Fatalf("Mkdir a failed: %v", err)
	}
	directoryInodeIDA := entryAttributeA.GetInode().GetIno()

	entryAttributeB, err := initialVolume.Mkdir(ctx, &pb.MkdirRequest{ParentInode: directoryInodeIDA, Name: "b", Mode: 0755})
	if err != nil {
		t.Fatalf("Mkdir b failed: %v", err)
	}
	directoryInodeIDB := entryAttributeB.GetInode().GetIno()

	entryAttributeC, err := initialVolume.Mkdir(ctx, &pb.MkdirRequest{ParentInode: directoryInodeIDB, Name: "c", Mode: 0755})
	if err != nil {
		t.Fatalf("Mkdir c failed: %v", err)
	}
	directoryInodeIDC := entryAttributeC.GetInode().GetIno()

	if err := initialVolume.Close(); err != nil {
		t.Fatalf("Close failed on initial volume: %v", err)
	}

	coldVolume := MustNewVolume(t, volumeID, storageBackend, broadcaster,
		WithMetadataIndex("sqlite"),
		WithLocalStorageDir(localDirectory),
	)
	t.Cleanup(func() {
		if closeErr := coldVolume.Close(); closeErr != nil {
			t.Errorf("coldVolume.Close failed: %v", closeErr)
		}
	})
	if err := coldVolume.LoadFromBackend(ctx); err != nil {
		t.Fatalf("LoadFromBackend failed on cold volume: %v", err)
	}

	// Renaming a into its direct child b must fail with EINVAL.
	_, renameToChildError := coldVolume.Rename(ctx, &pb.RenameRequest{OldParentInode: 1, OldName: "a", NewParentInode: directoryInodeIDB, NewName: "loop"})
	if !errors.Is(renameToChildError, syscall.EINVAL) {
		t.Fatalf("expected EINVAL when renaming a into child b, got: %v", renameToChildError)
	}

	// Renaming a into its grandchild c must fail with EINVAL.
	_, renameToGrandchildError := coldVolume.Rename(ctx, &pb.RenameRequest{OldParentInode: 1, OldName: "a", NewParentInode: directoryInodeIDC, NewName: "loop"})
	if !errors.Is(renameToGrandchildError, syscall.EINVAL) {
		t.Fatalf("expected EINVAL when renaming a into grandchild c, got: %v", renameToGrandchildError)
	}
}

func TestRename_DirectoryAncestryCycle_FailsWithELOOP(t *testing.T) {
	ctx := t.Context()
	storageBackend := inmemorystorage.New()
	broadcaster := NewEventBroadcaster()
	volumeID := "test-rename-cycle-guard"
	localDirectory := t.TempDir()

	initialVolume := MustNewVolume(t, volumeID, storageBackend, broadcaster,
		WithMetadataIndex("sqlite"),
		WithLocalStorageDir(localDirectory),
	)
	if err := initialVolume.LoadFromBackend(ctx); err != nil {
		t.Fatalf("LoadFromBackend failed on initial volume: %v", err)
	}

	entryAttributeA, err := initialVolume.Mkdir(ctx, &pb.MkdirRequest{ParentInode: 1, Name: "dir_a", Mode: 0755})
	if err != nil {
		t.Fatalf("Mkdir dir_a failed: %v", err)
	}
	directoryInodeIDA := entryAttributeA.GetInode().GetIno()

	entryAttributeB, err := initialVolume.Mkdir(ctx, &pb.MkdirRequest{ParentInode: 1, Name: "dir_b", Mode: 0755})
	if err != nil {
		t.Fatalf("Mkdir dir_b failed: %v", err)
	}
	directoryInodeIDB := entryAttributeB.GetInode().GetIno()

	_, err = initialVolume.Mkdir(ctx, &pb.MkdirRequest{ParentInode: 1, Name: "dir_target", Mode: 0755})
	if err != nil {
		t.Fatalf("Mkdir dir_target failed: %v", err)
	}

	if err := initialVolume.Close(); err != nil {
		t.Fatalf("Close failed on initial volume: %v", err)
	}

	coldVolume := MustNewVolume(t, volumeID, storageBackend, broadcaster,
		WithMetadataIndex("sqlite"),
		WithLocalStorageDir(localDirectory),
	)
	t.Cleanup(func() {
		if closeErr := coldVolume.Close(); closeErr != nil {
			t.Errorf("coldVolume.Close failed: %v", closeErr)
		}
	})
	if err := coldVolume.LoadFromBackend(ctx); err != nil {
		t.Fatalf("LoadFromBackend failed on cold volume: %v", err)
	}

	// Synthesize a cycle where dir_a's parent is dir_b and dir_b's parent is dir_a.
	inodeRowA := &pb.Inode{
		Ino:       proto.Uint64(directoryInodeIDA),
		Mode:      0755 | syscall.S_IFDIR,
		IsDir:     true,
		Nlink:     2,
		ParentIno: proto.Uint64(directoryInodeIDB),
	}
	keyBytesA, valueBytesA, err := sds.SplitKeyAndNonKey(inodeRowA, []int32{1})
	if err != nil {
		t.Fatalf("SplitKeyAndNonKey inode A failed: %v", err)
	}

	inodeRowB := &pb.Inode{
		Ino:       proto.Uint64(directoryInodeIDB),
		Mode:      0755 | syscall.S_IFDIR,
		IsDir:     true,
		Nlink:     2,
		ParentIno: proto.Uint64(directoryInodeIDA),
	}
	keyBytesB, valueBytesB, err := sds.SplitKeyAndNonKey(inodeRowB, []int32{1})
	if err != nil {
		t.Fatalf("SplitKeyAndNonKey inode B failed: %v", err)
	}

	cycleChanges := []sds.Change{
		{
			TypeName: InodeTypeName,
			Op:       sds.OpUpdate,
			Key:      sds.NewKeyFromBytes(keyBytesA),
			RawKey:   keyBytesA,
			RawVal:   valueBytesA,
			Row:      inodeRowA,
		},
		{
			TypeName: InodeTypeName,
			Op:       sds.OpUpdate,
			Key:      sds.NewKeyFromBytes(keyBytesB),
			RawKey:   keyBytesB,
			RawVal:   valueBytesB,
			Row:      inodeRowB,
		},
	}
	if err := coldVolume.metadataView.ApplyChangesSync(ctx, cycleChanges); err != nil {
		t.Fatalf("ApplyChangesSync failed: %v", err)
	}
	coldVolume.metadataView.ClearCache()

	// Attempting to move dir_target into dir_a must fail with ELOOP without hanging.
	renameDoneChannel := make(chan error, 1)
	go func() {
		_, renameError := coldVolume.Rename(ctx, &pb.RenameRequest{OldParentInode: 1, OldName: "dir_target", NewParentInode: directoryInodeIDA, NewName: "dir_target"})
		renameDoneChannel <- renameError
	}()

	select {
	case renameError := <-renameDoneChannel:
		if !errors.Is(renameError, syscall.ELOOP) {
			t.Fatalf("expected error wrapping syscall.ELOOP, got: %v", renameError)
		}
		if !strings.Contains(renameError.Error(), "directory ancestry forms a cycle") {
			t.Fatalf("expected error to mention 'directory ancestry forms a cycle', got: %v", renameError)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Rename hung due to cycle in directory ancestry")
	}
}

// TestRename_DirectoryMovedColdVolume_LookupDotDotReturnsNewParent proves that
// a directory move persists ParentIno on the directory's inode row, ensuring
// that looking up ".." resolves to the new parent after a cold reopen.
func TestRename_DirectoryMovedColdVolume_LookupDotDotReturnsNewParent(t *testing.T) {
	ctx := t.Context()
	storageBackend := inmemorystorage.New()
	broadcaster := NewEventBroadcaster()
	volumeID := "test-cold-rename-lookup-dotdot"
	localDirectory := t.TempDir()

	initialVolume := MustNewVolume(t, volumeID, storageBackend, broadcaster,
		WithMetadataIndex("sqlite"),
		WithLocalStorageDir(localDirectory),
	)
	if err := initialVolume.LoadFromBackend(ctx); err != nil {
		t.Fatalf("LoadFromBackend failed on initial volume: %v", err)
	}

	// 1. Create parent1 and parent2 under root (inode 1).
	parent1Attr, err := initialVolume.Mkdir(ctx, &pb.MkdirRequest{ParentInode: 1, Name: "parent1", Mode: 0755})
	if err != nil {
		t.Fatalf("Mkdir parent1 failed: %v", err)
	}
	parent1Ino := parent1Attr.GetInode().GetIno()

	parent2Attr, err := initialVolume.Mkdir(ctx, &pb.MkdirRequest{ParentInode: 1, Name: "parent2", Mode: 0755})
	if err != nil {
		t.Fatalf("Mkdir parent2 failed: %v", err)
	}
	parent2Ino := parent2Attr.GetInode().GetIno()

	// 2. Create child_dir under parent1.
	childAttr, err := initialVolume.Mkdir(ctx, &pb.MkdirRequest{ParentInode: parent1Ino, Name: "child_dir", Mode: 0755})
	if err != nil {
		t.Fatalf("Mkdir child_dir failed: %v", err)
	}
	childIno := childAttr.GetInode().GetIno()

	// Verify child_dir's ".." points to parent1 initially.
	dotDotAttr, err := initialVolume.Lookup(ctx, childIno, "..")
	if err != nil {
		t.Fatalf("Lookup '..' on child_dir failed: %v", err)
	}
	if dotDotAttr.GetInode().GetIno() != parent1Ino {
		t.Fatalf("expected child_dir '..' before rename to be %d, got %d", parent1Ino, dotDotAttr.GetInode().GetIno())
	}

	// 3. Rename child_dir from parent1 to parent2.
	_, err = initialVolume.Rename(ctx, &pb.RenameRequest{OldParentInode: parent1Ino, OldName: "child_dir", NewParentInode: parent2Ino, NewName: "child_moved"})
	if err != nil {
		t.Fatalf("Rename child_dir to parent2 failed: %v", err)
	}

	// Verify child_dir's ".." points to parent2 before closing.
	dotDotAttr, err = initialVolume.Lookup(ctx, childIno, "..")
	if err != nil {
		t.Fatalf("Lookup '..' on child_dir after rename failed: %v", err)
	}
	if dotDotAttr.GetInode().GetIno() != parent2Ino {
		t.Fatalf("expected child_dir '..' after rename to be %d, got %d", parent2Ino, dotDotAttr.GetInode().GetIno())
	}

	if err := initialVolume.Close(); err != nil {
		t.Fatalf("Close failed on initial volume: %v", err)
	}

	// 4. Open a cold volume on the same storage and check '..' from child_dir.
	coldVolume := MustNewVolume(t, volumeID, storageBackend, broadcaster,
		WithMetadataIndex("sqlite"),
		WithLocalStorageDir(localDirectory),
	)
	t.Cleanup(func() {
		if closeErr := coldVolume.Close(); closeErr != nil {
			t.Errorf("coldVolume.Close failed: %v", closeErr)
		}
	})
	if err := coldVolume.LoadFromBackend(ctx); err != nil {
		t.Fatalf("LoadFromBackend failed on cold volume: %v", err)
	}

	// Lookup '..' on child_dir on the cold volume; must return parent2.
	coldDotDotAttr, err := coldVolume.Lookup(ctx, childIno, "..")
	if err != nil {
		t.Fatalf("Lookup '..' on child_dir on cold volume failed: %v", err)
	}
	if coldDotDotAttr.GetInode().GetIno() != parent2Ino {
		t.Fatalf("expected child_dir '..' on cold volume to be %d, got %d", parent2Ino, coldDotDotAttr.GetInode().GetIno())
	}

	// Verify parent2's '..' on cold volume points to root (1).
	parent2DotDotAttr, err := coldVolume.Lookup(ctx, parent2Ino, "..")
	if err != nil {
		t.Fatalf("Lookup '..' on parent2 on cold volume failed: %v", err)
	}
	if parent2DotDotAttr.GetInode().GetIno() != 1 {
		t.Fatalf("expected parent2 '..' on cold volume to be 1, got %d", parent2DotDotAttr.GetInode().GetIno())
	}

	// Verify root's '..' on cold volume points to root (1).
	rootDirDotDotAttr, err := coldVolume.Lookup(ctx, 1, "..")
	if err != nil {
		t.Fatalf("Lookup '..' on root on cold volume failed: %v", err)
	}
	if rootDirDotDotAttr.GetInode().GetIno() != 1 {
		t.Fatalf("expected root '..' on cold volume to be 1, got %d", rootDirDotDotAttr.GetInode().GetIno())
	}
}

func TestVolumeSettings_ConfiguredAndEffective(t *testing.T) {
	ctx := t.Context()
	server := NewTestServer(t, NewMemoryBackend(),
		WithServerDurability(walclient.Witness),
		WithServerMetadataDurability(pb.MetadataDurability_BARRIER),
	)
	volume := mustCreateVolume(t, server, "vol-settings-test")

	// Before explicit configuration, configured is zero/unspecified while effective resolves defaults.
	if mode := volume.StoredConsistencyMode(); mode != pb.ConsistencyMode_CONSISTENCY_MODE_UNSPECIFIED {
		t.Errorf("stored consistency mode = %v, want UNSPECIFIED", mode)
	}
	if mode := volume.ConsistencyMode(); mode != pb.ConsistencyMode_STANDARD {
		t.Errorf("effective consistency mode = %v, want STANDARD", mode)
	}
	if mode := volume.StoredMetadataDurability(); mode != pb.MetadataDurability_METADATA_DURABILITY_UNSPECIFIED {
		t.Errorf("stored metadata durability = %v, want UNSPECIFIED", mode)
	}
	if mode := volume.MetadataDurability(); mode != pb.MetadataDurability_BARRIER {
		t.Errorf("effective metadata durability = %v, want BARRIER", mode)
	}
	if level := volume.WalDurability(); level != pb.WalDurability_WITNESS {
		t.Errorf("effective wal durability = %v, want WITNESS", level)
	}

	// Persisting updates configured and recomputes effective.
	if err := volume.PersistConsistencyMode(ctx, pb.ConsistencyMode_CLOSE_TO_OPEN); err != nil {
		t.Fatalf("PersistConsistencyMode failed: %v", err)
	}
	if err := volume.PersistMetadataDurability(ctx, pb.MetadataDurability_OPERATION); err != nil {
		t.Fatalf("PersistMetadataDurability failed: %v", err)
	}
	if mode := volume.StoredConsistencyMode(); mode != pb.ConsistencyMode_CLOSE_TO_OPEN {
		t.Errorf("stored consistency mode = %v, want CLOSE_TO_OPEN", mode)
	}
	if mode := volume.ConsistencyMode(); mode != pb.ConsistencyMode_CLOSE_TO_OPEN {
		t.Errorf("effective consistency mode = %v, want CLOSE_TO_OPEN", mode)
	}
	if mode := volume.StoredMetadataDurability(); mode != pb.MetadataDurability_OPERATION {
		t.Errorf("stored metadata durability = %v, want OPERATION", mode)
	}
	if mode := volume.MetadataDurability(); mode != pb.MetadataDurability_OPERATION {
		t.Errorf("effective metadata durability = %v, want OPERATION", mode)
	}
}

func TestVolumeSettings_MakeWaitFn_UnspecifiedOrUnknownFails(t *testing.T) {
	ctx := t.Context()
	broadcaster := NewEventBroadcaster()
	volume := MustNewVolume(t, "vol-wait-test", NewMemoryBackend(), broadcaster)
	t.Cleanup(func() {
		if err := volume.Close(); err != nil {
			t.Errorf("volume.Close failed: %v", err)
		}
	})

	if waitFn := volume.makeWaitFn(0, pb.WalDurability_WAL_DURABILITY_UNSPECIFIED); waitFn != nil {
		t.Errorf("expected commitSeq=0 to return nil waitFn, got non-nil")
	}

	unspecifiedWait := volume.makeWaitFn(1, pb.WalDurability_WAL_DURABILITY_UNSPECIFIED)
	if unspecifiedWait == nil {
		t.Fatalf("expected non-nil waitFn for commitSeq=1")
	}
	if err := unspecifiedWait(ctx); err == nil {
		t.Errorf("expected waitFn to fail for UNSPECIFIED wal durability, got nil")
	}

	unknownWait := volume.makeWaitFn(1, pb.WalDurability(999))
	if unknownWait == nil {
		t.Fatalf("expected non-nil waitFn for commitSeq=1")
	}
	if err := unknownWait(ctx); err == nil {
		t.Errorf("expected waitFn to fail for unknown wal durability, got nil")
	}
}

func TestVolumeSettings_ConcurrentFsyncAndSettingsMutation_NoRace(t *testing.T) {
	ctx := t.Context()
	server := NewTestServer(t, NewMemoryBackend())
	volume := mustCreateVolume(t, server, "vol-race-test")

	var wg sync.WaitGroup
	stop := make(chan struct{})

	// Goroutine alternating PersistMetadataDurability and SetConsistencyMode.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			mode := pb.MetadataDurability_OPERATION
			if i%2 == 0 {
				mode = pb.MetadataDurability_BARRIER
			}
			_ = volume.PersistMetadataDurability(ctx, mode)

			consistency := pb.ConsistencyMode_STANDARD
			if i%2 == 0 {
				consistency = pb.ConsistencyMode_CLOSE_TO_OPEN
			}
			volume.SetConsistencyMode(consistency)
		}
	}()

	// Run blocking Fsync on the volume with nothing staged.
	for i := 0; i < 50; i++ {
		if err := volume.Fsync(ctx, 1); err != nil {
			t.Fatalf("Fsync failed: %v", err)
		}
	}

	close(stop)
	wg.Wait()
}
