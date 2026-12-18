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
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/blob"
	"github.com/gke-labs/in-cluster-storage/pkg/scoped"
	"go.opentelemetry.io/otel/attribute"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func waitForPackState(t *testing.T, vol *Volume, packID uint64, want packState) {
	t.Helper()
	vol.stagingMu.Lock()
	defer vol.stagingMu.Unlock()
	deadlineTimer := time.AfterFunc(5*time.Second, func() {
		vol.stagingMu.Lock()
		vol.syncCond.Broadcast()
		vol.stagingMu.Unlock()
	})
	defer deadlineTimer.Stop()

	deadline := time.Now().Add(5 * time.Second)
	for {
		info, ok := vol.packs[packID]
		if ok && info.state == want {
			break
		}
		if time.Now().After(deadline) {
			var got packState
			if ok {
				got = info.state
			}
			t.Fatalf("timed out waiting for pack %d to reach state %v, current state %v", packID, want, got)
		}
		vol.syncCond.Wait()
	}
}

func fillAndSealPack(t *testing.T, vol *Volume, ctx context.Context, inodeID uint64) {
	t.Helper()
	fillAndSealPackWithSeed(t, vol, ctx, inodeID, 0)
}

func fillAndSealPackWithSeed(t *testing.T, vol *Volume, ctx context.Context, inodeID uint64, seed uint64) {
	t.Helper()
	for i := 0; i < int(blob.DefaultPackSlots); i++ {
		data := make([]byte, 16)
		binary.BigEndian.PutUint64(data[0:8], uint64(i)+seed)
		binary.BigEndian.PutUint64(data[8:16], uint64(i+1)+seed)
		offset := int64(i) * 64 * 1024
		if _, _, _, _, err := vol.WriteFileWithEpoch(ctx, inodeID, offset, data, pb.WriteMode_LAZY); err != nil {
			t.Fatalf("WriteFileWithEpoch chunk %d failed: %v", i, err)
		}
	}
}

func TestSync_WaitsForInFlightUpload(t *testing.T) {
	ctx := t.Context()
	gateEntered := make(chan struct{}, 1)
	gateRelease := make(chan struct{})
	backend := newRecordingBackend(NewMemoryBackend())
	backend.setGate(gateEntered, gateRelease)
	server := NewTestServer(t, backend)
	defer func() {
		if closeError := server.Close(); closeError != nil {
			t.Errorf("server.Close failed: %v", closeError)
		}
	}()

	volumeID := "test-sync-wait-vol"
	vol := mustCreateVolume(t, server, volumeID)

	createResponse, err := testCreateFile(ctx, server, volumeID, "/test.bin", 0644, nil, 0, 0)
	if err != nil || createResponse.GetError() != 0 {
		t.Fatalf("CreateFile failed: %v", err)
	}
	inodeID := createResponse.GetAttr().GetInode().GetIno()

	fillAndSealPack(t, vol, ctx, inodeID)

	select {
	case <-gateEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for background upload to enter gate")
	}

	vol.stagingMu.Lock()
	state := vol.packs[1].state
	vol.stagingMu.Unlock()
	if state != packUploading {
		t.Fatalf("expected pack 1 state packUploading, got %v", state)
	}

	syncDone := make(chan error, 1)
	go func() {
		syncDone <- vol.Fsync(ctx, inodeID)
	}()

	select {
	case syncErr := <-syncDone:
		t.Fatalf("Fsync returned prematurely while upload was in-flight: %v", syncErr)
	case <-time.After(50 * time.Millisecond):
	}

	close(gateRelease)

	select {
	case syncErr := <-syncDone:
		if syncErr != nil {
			t.Fatalf("Fsync failed after release: %v", syncErr)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for Fsync to finish after release")
	}

	waitForPackState(t, vol, 1, packUploaded)
}

func TestSync_FailedBackgroundUploadRetriedBySync(t *testing.T) {
	ctx := t.Context()

	t.Run("retry succeeds", func(t *testing.T) {
		backend := newRecordingBackend(NewMemoryBackend())
		server := NewTestServer(t, backend)
		defer func() {
			if closeError := server.Close(); closeError != nil {
				t.Errorf("server.Close failed: %v", closeError)
			}
		}()

		volumeID := "test-fail-retry-success-vol"
		vol := mustCreateVolume(t, server, volumeID)

		createResponse, err := testCreateFile(ctx, server, volumeID, "/retry.bin", 0644, nil, 0, 0)
		if err != nil || createResponse.GetError() != 0 {
			t.Fatalf("CreateFile failed: %v", err)
		}
		inodeID := createResponse.GetAttr().GetInode().GetIno()

		for i := 0; i < int(blob.DefaultPackSlots)-1; i++ {
			data := make([]byte, 16)
			binary.BigEndian.PutUint64(data[0:8], uint64(i))
			binary.BigEndian.PutUint64(data[8:16], uint64(i+1))
			if _, _, _, _, err := vol.WriteFileWithEpoch(ctx, inodeID, int64(i*64*1024), data, pb.WriteMode_LAZY); err != nil {
				t.Fatalf("WriteFileWithEpoch chunk %d failed: %v", i, err)
			}
		}

		backend.mu.Lock()
		backend.failPut = true
		backend.mu.Unlock()

		lastChunk := make([]byte, 16)
		binary.BigEndian.PutUint64(lastChunk[0:8], uint64(1023))
		binary.BigEndian.PutUint64(lastChunk[8:16], uint64(1024))
		if _, _, _, _, err := vol.WriteFileWithEpoch(ctx, inodeID, int64(1023*64*1024), lastChunk, pb.WriteMode_LAZY); err != nil {
			t.Fatalf("WriteFileWithEpoch final chunk failed: %v", err)
		}

		waitForPackState(t, vol, 1, packFailed)

		vol.stagingMu.Lock()
		packError := vol.packs[1].uploadError
		vol.stagingMu.Unlock()
		if packError == nil {
			t.Fatal("expected pack uploadError to be recorded, got nil")
		}

		backend.mu.Lock()
		backend.failPut = false
		backend.mu.Unlock()

		if err := vol.Fsync(ctx, inodeID); err != nil {
			t.Fatalf("Fsync failed to retry and succeed: %v", err)
		}

		waitForPackState(t, vol, 1, packUploaded)

		vol.stagingMu.Lock()
		clearedError := vol.packs[1].uploadError
		vol.stagingMu.Unlock()
		if clearedError != nil {
			t.Fatalf("expected pack uploadError to be cleared, got %v", clearedError)
		}
	})

	t.Run("retry fails and surfaces", func(t *testing.T) {
		backend := newRecordingBackend(NewMemoryBackend())
		server := NewTestServer(t, backend)
		defer func() {
			if closeError := server.Close(); closeError != nil {
				t.Errorf("server.Close failed: %v", closeError)
			}
		}()

		volumeID := "test-fail-retry-surfaces-vol"
		vol := mustCreateVolume(t, server, volumeID)

		createResponse, err := testCreateFile(ctx, server, volumeID, "/retry_fail.bin", 0644, nil, 0, 0)
		if err != nil || createResponse.GetError() != 0 {
			t.Fatalf("CreateFile failed: %v", err)
		}
		inodeID := createResponse.GetAttr().GetInode().GetIno()

		for i := 0; i < int(blob.DefaultPackSlots)-1; i++ {
			data := make([]byte, 16)
			binary.BigEndian.PutUint64(data[0:8], uint64(i))
			binary.BigEndian.PutUint64(data[8:16], uint64(i+1))
			if _, _, _, _, err := vol.WriteFileWithEpoch(ctx, inodeID, int64(i*64*1024), data, pb.WriteMode_LAZY); err != nil {
				t.Fatalf("WriteFileWithEpoch chunk %d failed: %v", i, err)
			}
		}

		backend.mu.Lock()
		backend.failPut = true
		backend.mu.Unlock()

		lastChunk := make([]byte, 16)
		binary.BigEndian.PutUint64(lastChunk[0:8], uint64(1023))
		binary.BigEndian.PutUint64(lastChunk[8:16], uint64(1024))
		if _, _, _, _, err := vol.WriteFileWithEpoch(ctx, inodeID, int64(1023*64*1024), lastChunk, pb.WriteMode_LAZY); err != nil {
			t.Fatalf("WriteFileWithEpoch final chunk failed: %v", err)
		}

		waitForPackState(t, vol, 1, packFailed)

		err = vol.Fsync(ctx, inodeID)
		if err == nil {
			t.Fatal("expected Fsync to fail when retry fails, got nil")
		}
		if !strings.Contains(err.Error(), "injected PutObject failure") {
			t.Fatalf("expected error containing injected PutObject failure, got %v", err)
		}

		backend.mu.Lock()
		backend.failPut = false
		backend.mu.Unlock()
	})
}

func TestSync_DoesNotPayForPacksSealedEarlier(t *testing.T) {
	ctx := t.Context()
	backend := newRecordingBackend(NewMemoryBackend())
	server := NewTestServer(t, backend)
	defer func() {
		if closeError := server.Close(); closeError != nil {
			t.Errorf("server.Close failed: %v", closeError)
		}
	}()

	volumeID := "test-sync-early-sealed-vol"
	vol := mustCreateVolume(t, server, volumeID)

	createResponse, err := testCreateFile(ctx, server, volumeID, "/early.bin", 0644, nil, 0, 0)
	if err != nil || createResponse.GetError() != 0 {
		t.Fatalf("CreateFile failed: %v", err)
	}
	inodeID := createResponse.GetAttr().GetInode().GetIno()

	fillAndSealPack(t, vol, ctx, inodeID)

	waitForPackState(t, vol, 1, packUploaded)

	putsBeforeFsync := backend.getPackCount()
	if putsBeforeFsync != 1 {
		t.Fatalf("expected 1 pack uploaded before Fsync, got %d", putsBeforeFsync)
	}

	syncStartTime := time.Now()
	if err := vol.Fsync(ctx, inodeID); err != nil {
		t.Fatalf("Fsync failed: %v", err)
	}
	syncDuration := time.Since(syncStartTime)
	t.Logf("Fsync completed in %v", syncDuration)

	putsAfterFsync := backend.getPackCount()
	if putsAfterFsync != putsBeforeFsync {
		t.Fatalf("expected no blob Put to occur during Fsync (got %d puts, want %d)", putsAfterFsync, putsBeforeFsync)
	}
}

type testClock struct {
	mu   sync.Mutex
	now  time.Time
	step time.Duration
}

func (c *testClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	current := c.now
	c.now = c.now.Add(c.step)
	return current
}

func (c *testClock) Advance(duration time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(duration)
}

func createAndUploadPack(t *testing.T, server *Server, volume *Volume, filePath string, seed uint64, packID uint64) uint64 {
	t.Helper()
	ctx := t.Context()
	createResponse, err := testCreateFile(ctx, server, volume.volumeID, filePath, 0644, nil, 0, 0)
	if err != nil || createResponse.GetError() != 0 {
		t.Fatalf("CreateFile %s failed: %v", filePath, err)
	}
	inodeID := createResponse.GetAttr().GetInode().GetIno()
	fillAndSealPackWithSeed(t, volume, ctx, inodeID, seed)
	if err := volume.Fsync(ctx, inodeID); err != nil {
		t.Fatalf("Fsync %s failed: %v", filePath, err)
	}
	waitForPackState(t, volume, packID, packUploaded)
	return inodeID
}

func TestSync_UploadsPackUnderVolumePrefix(t *testing.T) {
	ctx := t.Context()
	sealedAt := time.Date(2026, 12, 14, 15, 0, 0, 123456789, time.UTC)
	clock := &testClock{now: sealedAt}
	backend := NewMemoryBackend()
	server := NewTestServer(t, backend, WithServerClock(clock))
	defer func() {
		if closeError := server.Close(); closeError != nil {
			t.Errorf("server.Close failed: %v", closeError)
		}
	}()

	volumeID := "pack-key-vol"
	volume := mustCreateVolume(t, server, volumeID)
	createResponse, err := testCreateFile(ctx, server, volumeID, "/data.bin", 0644, nil, 0, 0)
	if err != nil || createResponse.GetError() != 0 {
		t.Fatalf("CreateFile failed: %v", err)
	}
	inodeID := createResponse.GetAttr().GetInode().GetIno()

	payload := bytes.Repeat([]byte("pack-time-payload-"), 512)
	if _, _, _, _, err := volume.WriteFileWithEpoch(ctx, inodeID, 0, payload, pb.WriteMode_LAZY); err != nil {
		t.Fatalf("WriteFileWithEpoch failed: %v", err)
	}
	if err := volume.Fsync(ctx, inodeID); err != nil {
		t.Fatalf("Fsync failed: %v", err)
	}

	var entries []blob.ObjectEntry
	for entry, err := range backend.ListObjects(ctx, "", "packs/"+volumeID+"/") {
		if err != nil {
			t.Fatalf("ListObjects failed: %v", err)
		}
		entries = append(entries, entry)
	}
	if len(entries) != 1 {
		t.Fatalf("expected 1 pack under packs/%s/, got %v", volumeID, entries)
	}

	var packBytes bytes.Buffer
	if _, err := backend.GetObject(ctx, "", entries[0].Key, 0, 0, &packBytes); err != nil {
		t.Fatalf("GetObject(%s) failed: %v", entries[0].Key, err)
	}
	packHash := fmt.Sprintf("%x", sha256.Sum256(packBytes.Bytes()))
	wantKey := fmt.Sprintf("packs/%s/%019d-%019d-%s.pack", volumeID, sealedAt.UnixNano(), sealedAt.UnixNano(), packHash)
	if entries[0].Key != wantKey {
		t.Fatalf("pack key = %q, want %q", entries[0].Key, wantKey)
	}

	freshStore := blob.NewStore(backend, 0)
	chunkSHA := fmt.Sprintf("%x", sha256.Sum256(payload))
	stream, err := freshStore.GetBlob(ctx, chunkSHA)
	if err != nil {
		t.Fatalf("freshStore.GetBlob(%s) failed: %v", chunkSHA, err)
	}
	got, readErr := io.ReadAll(stream)
	closeErr := stream.Close()
	if readErr != nil || closeErr != nil {
		t.Fatalf("reading blob failed: read=%v close=%v", readErr, closeErr)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("read back %d bytes, want %d matching bytes", len(got), len(payload))
	}
}

func TestFileChunk_RecordsPackTime(t *testing.T) {
	ctx := t.Context()
	// Advance the clock on every call so a second clock read would not match the pack key.
	clock := &testClock{now: time.Date(2026, 12, 14, 16, 0, 0, 987654321, time.UTC), step: time.Second}
	backend := NewMemoryBackend()
	server := NewTestServer(t, backend, WithServerClock(clock))
	defer func() {
		if err := server.Close(); err != nil {
			t.Errorf("server.Close failed: %v", err)
		}
	}()

	volumeID := "chunk-pack-time-vol"
	volume := mustCreateVolume(t, server, volumeID)
	readPackTime := func(ino uint64) int64 {
		t.Helper()
		message, ok, err := volume.View().Get(ctx, "objectfs.v1alpha1.FileChunk", pb.FileChunkKey(ino, 0))
		if err != nil || !ok {
			t.Fatalf("View.Get(FileChunk %d/0) ok=%v err=%v", ino, ok, err)
		}
		return message.(*pb.FileChunk).GetPackTimeUnixNano()
	}
	latestPackKeyTime := func(wantCount int) int64 {
		t.Helper()
		var entries []blob.ObjectEntry
		for entry, err := range backend.ListObjects(ctx, "", "packs/"+volumeID+"/") {
			if err != nil {
				t.Fatalf("ListObjects failed: %v", err)
			}
			entries = append(entries, entry)
		}
		if len(entries) != wantCount {
			t.Fatalf("ListObjects packs = %d; want %d", len(entries), wantCount)
		}
		var nanoseconds int64
		if _, err := fmt.Sscanf(strings.TrimPrefix(entries[wantCount-1].Key, "packs/"+volumeID+"/"), "%d-", &nanoseconds); err != nil {
			t.Fatalf("parse pack time from %q: %v", entries[wantCount-1].Key, err)
		}
		return nanoseconds
	}

	// 1. Write + Fsync of a packed chunk records the exact seal time in the pack's key.
	response, err := testCreateFile(ctx, server, volumeID, "/packed.bin", 0644, nil, 0, 0)
	if err != nil || response.GetError() != 0 {
		t.Fatalf("CreateFile /packed.bin failed: err=%v code=%v", err, response.GetError())
	}
	packedIno := response.GetAttr().GetInode().GetIno()
	if _, _, _, _, err := volume.WriteFileWithEpoch(ctx, packedIno, 0, bytes.Repeat([]byte("chunk-pack-time-"), 512), pb.WriteMode_LAZY); err != nil {
		t.Fatalf("WriteFileWithEpoch failed: %v", err)
	}
	if err := volume.Fsync(ctx, packedIno); err != nil {
		t.Fatalf("Fsync failed: %v", err)
	}
	if got, want := readPackTime(packedIno), latestPackKeyTime(1); got != want || got == 0 {
		t.Fatalf("packed chunk PackTimeUnixNano = %d, want %d", got, want)
	}

	// 2. Inline file carries no pack time.
	response, err = testCreateFile(ctx, server, volumeID, "/inline.txt", 0644, nil, 0, 0)
	if err != nil || response.GetError() != 0 {
		t.Fatalf("CreateFile /inline.txt failed: err=%v code=%v", err, response.GetError())
	}
	inlineIno := response.GetAttr().GetInode().GetIno()
	if _, _, _, _, err := volume.WriteFileWithEpoch(ctx, inlineIno, 0, []byte("small"), pb.WriteMode_LAZY); err != nil {
		t.Fatalf("WriteFileWithEpoch inline failed: %v", err)
	}
	if err := volume.Fsync(ctx, inlineIno); err != nil {
		t.Fatalf("Fsync inline failed: %v", err)
	}
	if got := readPackTime(inlineIno); got != 0 {
		t.Fatalf("inline chunk PackTimeUnixNano = %d, want 0", got)
	}

	// 3. CreateFile records the exact pack key time for a packed chunk.
	if response, err = testCreateFile(ctx, server, volumeID, "/create-packed.bin", 0644, bytes.Repeat([]byte("P"), 6*1024), 0, 0); err != nil || response.GetError() != 0 {
		t.Fatalf("CreateFile /create-packed.bin failed: err=%v code=%v", err, response.GetError())
	}
	if got, want := readPackTime(response.GetAttr().GetInode().GetIno()), latestPackKeyTime(3); got != want || got == 0 {
		t.Fatalf("CreateFile packed chunk PackTimeUnixNano = %d, want %d", got, want)
	}
}

func TestManifestAndGetBlob_CarryPackTime(t *testing.T) {
	watcher := watchSpans(t)
	ctx := t.Context()
	backend := NewMemoryBackend()
	clock := &testClock{now: time.Date(2026, 12, 14, 17, 0, 0, 123456789, time.UTC), step: time.Second}
	server := NewTestServer(t, backend, WithServerClock(clock), WithServerMutationCheck())
	defer func() {
		if err := server.Close(); err != nil {
			t.Errorf("server.Close failed: %v", err)
		}
	}()

	const volumeID = "manifest-pack-time-vol"
	volume := mustCreateVolume(t, server, volumeID)

	const chunkSize = 64 * 1024
	chunks := [][]byte{bytes.Repeat([]byte("A"), chunkSize), bytes.Repeat([]byte("B"), chunkSize)}
	createResponse, err := testCreateFile(ctx, server, volumeID, "/two-chunks.bin", 0644, nil, 0, 0)
	if err != nil || createResponse.GetError() != 0 {
		t.Fatalf("CreateFile /two-chunks.bin failed: err=%v code=%v", err, createResponse.GetError())
	}
	ino := createResponse.GetAttr().GetInode().GetIno()
	for i, chunkBytes := range chunks {
		if _, _, _, _, err := volume.WriteFileWithEpoch(ctx, ino, int64(i*chunkSize), chunkBytes, pb.WriteMode_LAZY); err != nil {
			t.Fatalf("WriteFileWithEpoch chunk %d failed: %v", i, err)
		}
		if err := volume.Fsync(ctx, ino); err != nil {
			t.Fatalf("Fsync chunk %d failed: %v", i, err)
		}
	}

	manifest, err := server.GetManifest(ctx, &pb.GetManifestRequest{VolumeId: volumeID, Inode: ino})
	if err != nil || manifest.GetError() != 0 {
		t.Fatalf("GetManifest failed: err=%v code=%v", err, manifest.GetError())
	}
	if len(manifest.GetChunkSha256()) != len(chunks) || len(manifest.GetChunkPackTimeUnixNano()) != len(chunks) {
		t.Fatalf("manifest chunk counts = (%d, %d), want %d", len(manifest.GetChunkSha256()), len(manifest.GetChunkPackTimeUnixNano()), len(chunks))
	}

	spanOutcomes := func(name string) []string {
		spans := watcher.spansNamed(name)
		var outcomes []string
		for _, event := range spans[len(spans)-1].Events() {
			if event.Name != "blob.lookup" {
				continue
			}
			attributes := attribute.NewSet(event.Attributes...)
			if value, ok := attributes.Value(attribute.Key("blob.lookup.outcome")); ok {
				outcomes = append(outcomes, value.AsString())
			}
		}
		return outcomes
	}
	fetchBlob := func(spanName, requestVolumeID, sha256Hex string, packTimeUnixNano int64) []byte {
		t.Helper()
		spanCtx, span := scoped.StartSpan(ctx, spanName)
		stream := &testGetBlobServer{ctx: spanCtx}
		err := server.GetBlob(&pb.GetBlobRequest{VolumeId: requestVolumeID, Sha256: sha256Hex, PackTimeUnixNano: packTimeUnixNano}, stream)
		scoped.EndSpan(span, &err)
		if err != nil {
			t.Fatalf("GetBlob(%s, %s, %d) failed: %v", requestVolumeID, sha256Hex, packTimeUnixNano, err)
		}
		return bytes.Join(stream.chunks, nil)
	}

	for i, wantBytes := range chunks {
		message, ok, err := volume.View().Get(ctx, "objectfs.v1alpha1.FileChunk", pb.FileChunkKey(ino, uint32(i)))
		if err != nil || !ok {
			t.Fatalf("View.Get(FileChunk %d/%d) ok=%v err=%v", ino, i, ok, err)
		}
		rowPackTime := message.(*pb.FileChunk).GetPackTimeUnixNano()
		gotPackTime := manifest.GetChunkPackTimeUnixNano()[i]
		if gotPackTime != rowPackTime || gotPackTime == 0 {
			t.Fatalf("chunk %d manifest pack time = %d, row = %d", i, gotPackTime, rowPackTime)
		}
		sha256Hex := manifest.GetChunkSha256()[i]
		if !bytes.Equal(fetchBlob("test.getblob.warm", "", sha256Hex, gotPackTime), wantBytes) || !bytes.Equal(fetchBlob("test.getblob.zero", "", sha256Hex, 0), wantBytes) {
			t.Fatalf("chunk %d GetBlob payload mismatch", i)
		}
	}
	if manifest.GetChunkPackTimeUnixNano()[0] == manifest.GetChunkPackTimeUnixNano()[1] {
		t.Fatalf("expected distinct pack times across separate packs, both = %d", manifest.GetChunkPackTimeUnixNano()[0])
	}

	// Inline file manifest carries inline_data and no chunk_sha256.
	inlineData := bytes.Repeat([]byte("I"), 4096)
	inlineResp, err := testCreateFile(ctx, server, volumeID, "/inline.bin", 0644, nil, 0, 0)
	if err != nil || inlineResp.GetError() != 0 {
		t.Fatalf("CreateFile /inline.bin failed: err=%v code=%v", err, inlineResp.GetError())
	}
	inlineIno := inlineResp.GetAttr().GetInode().GetIno()
	if _, _, _, _, err := volume.WriteFileWithEpoch(ctx, inlineIno, 0, inlineData, pb.WriteMode_LAZY); err != nil {
		t.Fatalf("WriteFileWithEpoch inline failed: %v", err)
	}
	if err := volume.Fsync(ctx, inlineIno); err != nil {
		t.Fatalf("Fsync inline failed: %v", err)
	}
	if inlineManifest, err := server.GetManifest(ctx, &pb.GetManifestRequest{VolumeId: volumeID, Inode: inlineIno}); err != nil || inlineManifest.GetError() != 0 || !bytes.Equal(inlineManifest.GetInlineData(), inlineData) || len(inlineManifest.GetChunkSha256()) != 0 {
		t.Fatalf("inline GetManifest: err=%v code=%d inlineLen=%d chunkSHAs=%v", err, inlineManifest.GetError(), len(inlineManifest.GetInlineData()), inlineManifest.GetChunkSha256())
	}

	// Swap in a cold blob store (empty SHA-256 map) and prime its per-volume range list.
	coldStore := blob.NewStore(backend, 0)
	server.blobStore = coldStore
	volume.blobStore = coldStore
	chunk0SHA, chunk0Time := manifest.GetChunkSha256()[0], manifest.GetChunkPackTimeUnixNano()[0]
	chunk1SHA, chunk1Time := manifest.GetChunkSha256()[1], manifest.GetChunkPackTimeUnixNano()[1]
	if !bytes.Equal(fetchBlob("test.getblob.prime", volumeID, chunk0SHA, chunk0Time), chunks[0]) {
		t.Fatalf("prime GetBlob chunk 0 mismatch")
	}

	// ReadFile and partial-chunk WriteFile (fetchChunkBlobs) hit the range path with empty SHA-256 map.
	readCtx, readSpan := scoped.StartSpan(ctx, "test.readfile")
	readResponse, err := server.ReadFile(readCtx, &pb.ReadFileRequest{VolumeId: volumeID, Inode: ino, Offset: 0, Size: int64(2 * chunkSize)})
	scoped.EndSpan(readSpan, &err)
	if err != nil || readResponse.GetError() != 0 || !bytes.Equal(readResponse.GetData(), bytes.Join(chunks, nil)) || !slices.Equal(spanOutcomes("test.readfile"), []string{"range", "range"}) {
		t.Fatalf("ReadFile err=%v code=%d outcomes=%v", err, readResponse.GetError(), spanOutcomes("test.readfile"))
	}
	writeCtx, writeSpan := scoped.StartSpan(ctx, "test.partialwrite")
	writeResponse, err := server.WriteFile(writeCtx, &pb.WriteFileRequest{VolumeId: volumeID, Inode: ino, Offset: chunkSize, Data: []byte("patch"), WriteMode: pb.WriteMode_LAZY})
	scoped.EndSpan(writeSpan, &err)
	if err != nil || writeResponse.GetError() != 0 || !slices.Equal(spanOutcomes("test.partialwrite"), []string{"range"}) {
		t.Fatalf("partial WriteFile err=%v code=%d outcomes=%v", err, writeResponse.GetError(), spanOutcomes("test.partialwrite"))
	}

	// GetBlob separates range hit, no_hint (missing volume), and hint_missed (wrong pack time).
	withVolume := fetchBlob("test.getblob.withvol", volumeID, chunk1SHA, chunk1Time)
	withoutVolume := fetchBlob("test.getblob.novol", "", chunk1SHA, chunk1Time)
	wrongTime := fetchBlob("test.getblob.wrongtime", volumeID, chunk1SHA, chunk0Time)
	if !slices.Equal(spanOutcomes("test.getblob.withvol"), []string{"range"}) || !slices.Equal(spanOutcomes("test.getblob.novol"), []string{"no_hint"}) || !slices.Equal(spanOutcomes("test.getblob.wrongtime"), []string{"hint_missed"}) || !bytes.Equal(withVolume, chunks[1]) || !bytes.Equal(withoutVolume, chunks[1]) || !bytes.Equal(wrongTime, chunks[1]) {
		t.Fatalf("GetBlob outcomes mismatch (withvol=%v novol=%v wrongtime=%v)", spanOutcomes("test.getblob.withvol"), spanOutcomes("test.getblob.novol"), spanOutcomes("test.getblob.wrongtime"))
	}
	if err := server.GetBlob(&pb.GetBlobRequest{VolumeId: "../bad", Sha256: chunk1SHA}, &testGetBlobServer{ctx: ctx}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("GetBlob invalid volume code = %v, want InvalidArgument", status.Code(err))
	}
}
