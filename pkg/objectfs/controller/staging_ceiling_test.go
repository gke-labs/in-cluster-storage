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
	"sync"
	"syscall"
	"testing"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// createTestInode creates a file and returns its inode number.
// Requires no locks held.
func createTestInode(ctx context.Context, t *testing.T, server *Server, volumeID, filePath string) uint64 {
	t.Helper()
	createResponse, err := testCreateFile(ctx, server, volumeID, filePath, 0644, nil, 0, 0)
	if err != nil || createResponse.GetError() != 0 {
		t.Fatalf("CreateFile %s %s failed: %v", volumeID, filePath, err)
	}
	return createResponse.GetAttr().GetInode().GetIno()
}

// awaitWriteResult waits for an asynchronous WriteFile RPC to complete and returns its response.
// Requires no locks held.
func awaitWriteResult(t *testing.T, responseChannel <-chan *pb.WriteFileResponse, errorChannel <-chan error) *pb.WriteFileResponse {
	t.Helper()
	select {
	case err := <-errorChannel:
		if err != nil {
			t.Fatalf("WriteFile returned RPC error: %v", err)
		}
		response := <-responseChannel
		if response.GetError() != 0 {
			t.Fatalf("WriteFile returned unexpected syscall error code: %d", response.GetError())
		}
		return response
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for WriteFile result")
		return nil
	}
}

// awaitGateEntered waits for a background upload to enter the storage gate.
// Requires no locks held.
func awaitGateEntered(t *testing.T, gateEntered <-chan struct{}) {
	t.Helper()
	select {
	case <-gateEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for storage upload gate")
	}
}

// setupStagedCeilingServer sets up a Server with Volume 1 holding ceilingBytes of
// unuploaded BLOB_DURABILITY_LOCAL pack data, and arms a storage upload gate to park uploads.
// Requires no locks held.
func setupStagedCeilingServer(t *testing.T, ceilingBytes int64) (*Server, string, chan struct{}, func()) {
	t.Helper()
	ctx := t.Context()
	backend := newRecordingBackend(NewMemoryBackend())
	server := NewTestServer(t, backend,
		WithServerMaxLocalStagingBytes(ceilingBytes),
		WithServerBlobDurability(pb.BlobDurability_BLOB_DURABILITY_LOCAL),
		WithServerMetadataDurability(pb.MetadataDurability_BARRIER),
		WithServerSyncCoalesceWindow(10*time.Minute),
	)

	volume1ID := "test-ceiling-vol1"
	inode1 := createTestInode(ctx, t, server, volume1ID, "/file1.bin")

	writeResponse1, err := server.WriteFile(ctx, &pb.WriteFileRequest{
		VolumeId: volume1ID,
		Inode:    inode1,
		Offset:   0,
		Data:     make([]byte, ceilingBytes),
	})
	if err != nil || writeResponse1.GetError() != 0 {
		t.Fatalf("WriteFile volume 1 failed: %v", err)
	}

	gateEntered := make(chan struct{}, 1)
	gateRelease := make(chan struct{})
	backend.setGate(gateEntered, gateRelease)
	unblock := sync.OnceFunc(func() { close(gateRelease) })

	return server, volume1ID, gateEntered, unblock
}

// startAsyncWrite starts an asynchronous WriteFile call on volumeID and inodeID.
// Requires no locks held.
func startAsyncWrite(ctx context.Context, server *Server, volumeID string, inodeID uint64, data []byte) (<-chan *pb.WriteFileResponse, <-chan error) {
	responseChannel := make(chan *pb.WriteFileResponse, 1)
	errorChannel := make(chan error, 1)
	go func() {
		response, writeErr := server.WriteFile(ctx, &pb.WriteFileRequest{
			VolumeId: volumeID,
			Inode:    inodeID,
			Offset:   0,
			Data:     data,
		})
		responseChannel <- response
		errorChannel <- writeErr
	}()
	return responseChannel, errorChannel
}

func makeTestIncompressibleData(volumeID string, size int64) []byte {
	state := uint64(0x9e3779b97f4a7c15)
	for i := 0; i < len(volumeID); i++ {
		state ^= uint64(volumeID[i])
		state *= 0xbf58476d1ce4e5b9
	}
	if state == 0 {
		state = 1
	}
	data := make([]byte, size)
	for offset := 0; offset < len(data); offset += 8 {
		state ^= state << 13
		state ^= state >> 7
		state ^= state << 17
		remaining := len(data) - offset
		for j := 0; j < 8 && j < remaining; j++ {
			data[offset+j] = byte(state >> (j * 8))
		}
	}
	return data
}

// setupTestVolume creates a file, registers an optional upload trigger hook, and writes dataBytes into it.
// Requires no locks held.
func setupTestVolume(ctx context.Context, t *testing.T, server *Server, volumeID string, dataBytes int64, hook func()) *Volume {
	t.Helper()
	inode := createTestInode(ctx, t, server, volumeID, "/file.bin")
	volume, getError := server.getOrCreateVolume(t.Context(), volumeID)
	if getError != nil {
		t.Fatalf("getOrCreateVolume %s failed: %v", volumeID, getError)
	}
	if hook != nil {
		volume.setUploadTriggerHook(hook)
	}
	writeResponse, err := server.WriteFile(ctx, &pb.WriteFileRequest{
		VolumeId: volumeID,
		Inode:    inode,
		Offset:   0,
		Data:     makeTestIncompressibleData(volumeID, dataBytes),
	})
	if err != nil || writeResponse.GetError() != 0 {
		t.Fatalf("WriteFile %s failed: %v", volumeID, err)
	}
	return volume
}

// TestStagingCeiling_BlocksThenProceeds verifies that when the controller-wide unuploaded
// pack ceiling is reached, a new write blocks, triggers pack uploads on the volume holding
// unuploaded bytes, and proceeds once uploads complete and free space.
// Requires no locks held.
func TestStagingCeiling_BlocksThenProceeds(t *testing.T) {
	ctx := t.Context()
	ceilingBytes := int64(64 * 1024)
	server, volume1ID, gateEntered, unblock := setupStagedCeilingServer(t, ceilingBytes)
	defer unblock()

	if staged := server.Stats().LocalStagingBytes; staged != ceilingBytes {
		t.Fatalf("expected LocalStagingBytes = %d, got %d", ceilingBytes, staged)
	}

	volume2ID := "test-ceiling-vol2"
	inode2 := createTestInode(ctx, t, server, volume2ID, "/file2.bin")

	writeResponseChannel, errorChannel := startAsyncWrite(ctx, server, volume2ID, inode2, make([]byte, 10*1024))
	awaitGateEntered(t, gateEntered)

	// Assert the write had not returned when upload was parked.
	select {
	case earlyResponse := <-writeResponseChannel:
		t.Fatalf("write returned early while upload was parked: %+v", earlyResponse)
	default:
	}

	unblock()
	awaitWriteResult(t, writeResponseChannel, errorChannel)

	if staged := server.Stats().LocalStagingBytes; staged != 10*1024 {
		t.Fatalf("expected LocalStagingBytes = %d after upload and unblock, got %d", 10*1024, staged)
	}

	volume1, getError := server.getOrCreateVolume(t.Context(), volume1ID)
	if getError != nil {
		t.Fatalf("getOrCreateVolume failed: %v", getError)
	}
	if err := volume1.drainLocalPackUploads(ctx); err != nil {
		t.Fatalf("drainLocalPackUploads failed: %v", err)
	}
}

// TestStagingCeiling_TimeoutReturnsENOSPC verifies that when uploads are parked and cannot free space,
// a write exceeding the ceiling blocks until its deadline margin passes and returns ENOSPC.
// Requires no locks held.
func TestStagingCeiling_TimeoutReturnsENOSPC(t *testing.T) {
	ctx := t.Context()
	ceilingBytes := int64(64 * 1024)
	server, volume1ID, gateEntered, unblock := setupStagedCeilingServer(t, ceilingBytes)
	defer unblock()

	volume2ID := "test-timeout-vol2"
	inode2 := createTestInode(ctx, t, server, volume2ID, "/file2.bin")

	timeoutContext, cancel := context.WithTimeout(ctx, 700*time.Millisecond)
	defer cancel()

	startTime := time.Now()
	writeResponseChannel, errorChannel := startAsyncWrite(timeoutContext, server, volume2ID, inode2, make([]byte, 10*1024))
	awaitGateEntered(t, gateEntered)

	select {
	case writeErr := <-errorChannel:
		if writeErr != nil {
			t.Fatalf("WriteFile returned unexpected RPC error: %v", writeErr)
		}
		response := <-writeResponseChannel
		elapsed := time.Since(startTime)
		if response.GetError() != int32(syscall.ENOSPC) {
			t.Fatalf("expected error ENOSPC (%d), got %d", syscall.ENOSPC, response.GetError())
		}
		if elapsed > 600*time.Millisecond {
			t.Fatalf("expected ENOSPC before deadline margin expired, took %v", elapsed)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for ENOSPC")
	}

	unblock()
	volume1, getError := server.getOrCreateVolume(t.Context(), volume1ID)
	if getError != nil {
		t.Fatalf("getOrCreateVolume failed: %v", getError)
	}
	if err := volume1.drainLocalPackUploads(ctx); err != nil {
		t.Fatalf("drainLocalPackUploads failed: %v", err)
	}
}

// TestStagingCeiling_NeverFitsRefusesImmediately verifies that a write exceeding the ceiling
// by itself is refused immediately with ENOSPC without waiting.
// Requires no locks held.
func TestStagingCeiling_NeverFitsRefusesImmediately(t *testing.T) {
	ctx := t.Context()
	backend := newRecordingBackend(NewMemoryBackend())
	ceilingBytes := int64(64 * 1024)
	server := NewTestServer(t, backend,
		WithServerMaxLocalStagingBytes(ceilingBytes),
		WithServerBlobDurability(pb.BlobDurability_BLOB_DURABILITY_LOCAL),
	)

	volumeID := "test-never-fits-vol"
	inodeID := createTestInode(ctx, t, server, volumeID, "/large.bin")

	startTime := time.Now()
	// Write 128 KiB (2 chunks = 128 KiB > 64 KiB ceiling) on an empty controller.
	writeResponse, err := server.WriteFile(ctx, &pb.WriteFileRequest{
		VolumeId: volumeID,
		Inode:    inodeID,
		Offset:   0,
		Data:     make([]byte, 128*1024),
	})
	elapsed := time.Since(startTime)
	if err != nil {
		t.Fatalf("WriteFile failed: %v", err)
	}
	if writeResponse.GetError() != int32(syscall.ENOSPC) {
		t.Fatalf("expected error ENOSPC (%d), got %d", syscall.ENOSPC, writeResponse.GetError())
	}
	if elapsed > 200*time.Millisecond {
		t.Fatalf("expected immediate refusal, took %v", elapsed)
	}
}

// TestStagingCeiling_CancellationReturnsContextError verifies that when a waiting write's context
// is cancelled, it returns the context's error without logging.
// Requires no locks held.
func TestStagingCeiling_CancellationReturnsContextError(t *testing.T) {
	ctx := t.Context()
	ceilingBytes := int64(64 * 1024)
	server, volume1ID, gateEntered, unblock := setupStagedCeilingServer(t, ceilingBytes)
	defer unblock()

	volume2ID := "test-cancel-vol2"
	inode2 := createTestInode(ctx, t, server, volume2ID, "/file2.bin")

	cancelContext, cancelFunc := context.WithCancel(ctx)

	_, errorChannel := startAsyncWrite(cancelContext, server, volume2ID, inode2, make([]byte, 10*1024))
	awaitGateEntered(t, gateEntered)

	cancelFunc()

	select {
	case writeErr := <-errorChannel:
		if writeErr == nil || status.Code(writeErr) != codes.Canceled {
			t.Fatalf("expected Canceled RPC error, got: %v", writeErr)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for cancelled write to return")
	}

	unblock()
	volume1, getError := server.getOrCreateVolume(t.Context(), volume1ID)
	if getError != nil {
		t.Fatalf("getOrCreateVolume failed: %v", getError)
	}
	if err := volume1.drainLocalPackUploads(ctx); err != nil {
		t.Fatalf("drainLocalPackUploads failed: %v", err)
	}
}

// TestStagingCeiling_Stats verifies that Server.Stats reports the configured ceiling alongside current total.
// Requires no locks held.
func TestStagingCeiling_Stats(t *testing.T) {
	ctx := t.Context()
	backend := newRecordingBackend(NewMemoryBackend())
	ceilingBytes := int64(16 * 1024 * 1024 * 1024)
	server := NewTestServer(t, backend, WithServerMaxLocalStagingBytes(ceilingBytes))

	_ = createTestInode(ctx, t, server, "test-stats-vol", "/file.bin")

	stats := server.Stats()
	if stats.MaxLocalStagingBytes != ceilingBytes {
		t.Fatalf("expected MaxLocalStagingBytes = %d, got %d", ceilingBytes, stats.MaxLocalStagingBytes)
	}
	if stats.LocalStagingBytes != 0 {
		t.Fatalf("expected LocalStagingBytes = 0, got %d", stats.LocalStagingBytes)
	}
}

// setUploadTriggerHook configures a callback invoked when a local pack upload is triggered under disk backpressure (testing only).
// Requires no locks held; acquires stagingMu.
func (v *Volume) setUploadTriggerHook(hook func()) {
	v.stagingMu.Lock()
	defer v.stagingMu.Unlock()
	v.uploadTriggerHook = hook
}

// setLocalUploadInitialBackoff overrides the initial retry backoff after a failed
// BLOB_DURABILITY_LOCAL background upload (testing only).
// Requires no locks held; acquires stagingMu.
func (v *Volume) setLocalUploadInitialBackoff(backoff time.Duration) {
	v.stagingMu.Lock()
	defer v.stagingMu.Unlock()
	v.localUploadInitialBackoff = backoff
}

// TestStagingCeiling_SyncsLargestStagedVolumesFirst verifies that when the ceiling is reached,
// local pack uploads are triggered in descending order of each volume's unuploaded bytes.
// Candidate volume names are chosen so alphabetical order differs from unuploaded byte order.
// Requires no locks held.
func TestStagingCeiling_SyncsLargestStagedVolumesFirst(t *testing.T) {
	ctx := t.Context()
	backend := NewMemoryBackend()
	ceilingBytes := int64(384 * 1024)
	server := NewTestServer(t, backend,
		WithServerMaxLocalStagingBytes(ceilingBytes),
		WithServerBlobDurability(pb.BlobDurability_BLOB_DURABILITY_LOCAL),
		WithServerMetadataDurability(pb.MetadataDurability_BARRIER),
		WithServerSyncCoalesceWindow(10*time.Minute),
	)

	volumeLowID := "test-vol-a-low"
	volumeHighID := "test-vol-b-high"
	volumeMidID := "test-vol-c-mid"

	orderSignal := make(chan string)
	makeOrderHook := func(volumeID string) func() {
		return func() {
			orderSignal <- volumeID
		}
	}

	setupTestVolume(ctx, t, server, volumeLowID, 64*1024, makeOrderHook(volumeLowID))
	setupTestVolume(ctx, t, server, volumeHighID, 192*1024, makeOrderHook(volumeHighID))
	setupTestVolume(ctx, t, server, volumeMidID, 128*1024, makeOrderHook(volumeMidID))

	triggerVolumeID := "test-vol-d-trigger"
	triggerInode := createTestInode(ctx, t, server, triggerVolumeID, "/trigger.bin")
	writeResponseChannel, errorChannel := startAsyncWrite(ctx, server, triggerVolumeID, triggerInode, make([]byte, 10*1024))

	expectedOrder := []string{volumeHighID, volumeMidID, volumeLowID}
	for index, expectedVolumeID := range expectedOrder {
		select {
		case gotVolumeID := <-orderSignal:
			if gotVolumeID != expectedVolumeID {
				t.Fatalf("upload trigger order[%d] = %s, want %s", index, gotVolumeID, expectedVolumeID)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for upload trigger %d (%s)", index, expectedVolumeID)
		}
	}

	awaitWriteResult(t, writeResponseChannel, errorChannel)
}

// TestStagingCeiling_ZeroLengthWriteDoesNotStage verifies that a zero-length write
// on an empty file does not allocate an open local pack or trigger uploads.
// Requires no locks held.
func TestStagingCeiling_ZeroLengthWriteDoesNotStage(t *testing.T) {
	ctx := t.Context()
	server := NewTestServer(t, NewMemoryBackend(),
		WithServerBlobDurability(pb.BlobDurability_BLOB_DURABILITY_LOCAL),
	)
	volumeID := "test-zero-len-vol"
	inode := createTestInode(ctx, t, server, volumeID, "/empty.bin")
	volume, err := server.getOrCreateVolume(t.Context(), volumeID)
	if err != nil {
		t.Fatalf("getOrCreateVolume failed: %v", err)
	}

	for _, offset := range []int64{0, 100} {
		writeResponse, err := server.WriteFile(ctx, &pb.WriteFileRequest{
			VolumeId: volumeID,
			Inode:    inode,
			Offset:   offset,
			Data:     []byte{},
		})
		if err != nil || writeResponse.GetError() != 0 {
			t.Fatalf("WriteFile(offset=%d) failed: resp=%v err=%v", offset, writeResponse, err)
		}
		if writeResponse.GetBytesWritten() != 0 || writeResponse.GetNewSize() != 0 {
			t.Fatalf("WriteFile(offset=%d) = (%d, %d), want (0, 0)", offset, writeResponse.GetBytesWritten(), writeResponse.GetNewSize())
		}
	}

	if got := volume.UnuploadedPackBytes(); got != 0 {
		t.Fatalf("zero-length WriteFile accounted %d unuploaded bytes, want 0", got)
	}

	uploadTriggered := false
	volume.setUploadTriggerHook(func() {
		uploadTriggered = true
	})

	volume.triggerLocalPackUpload()

	if uploadTriggered {
		t.Fatal("triggerLocalPackUpload started an upload after a zero-length write")
	}
}
