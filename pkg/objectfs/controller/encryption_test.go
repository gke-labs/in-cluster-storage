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
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	walpb "github.com/gke-labs/in-cluster-storage/pkg/api/wal/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/crypto/aead"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/blob"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/meta"
	walclient "github.com/gke-labs/in-cluster-storage/pkg/wal/client"
	"github.com/gke-labs/in-cluster-storage/pkg/wal/streamserver/streamservertest"
	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
)

func makeTestEncryptionKEK(seed byte) [aead.KeySize]byte {
	var key [aead.KeySize]byte
	for i := range key {
		key[i] = seed + byte(i)
	}
	return key
}

func TestVolumeEncryptionKeysPersistRotateAndReload(t *testing.T) {
	ctx := t.Context()
	backend := NewMemoryBackend()
	bufferTest, _ := streamservertest.Start(ctx, t, streamservertest.WithBackend(backend))
	clock := streamservertest.NewFakeClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))

	kekV1 := makeTestEncryptionKEK(0x21)
	kekV2 := makeTestEncryptionKEK(0x63)
	providerV1, err := aead.NewFileKeyProvider("kek-v1", map[string][aead.KeySize]byte{
		"kek-v1": kekV1,
	})
	if err != nil {
		t.Fatalf("NewFileKeyProvider(v1): %v", err)
	}

	newServer := func(t *testing.T, provider aead.KeyProvider) *Server {
		t.Helper()
		return NewTestServer(t, backend,
			WithServerWAL(t.TempDir(), bufferTest.Target, walclient.Witness),
			WithServerWALClient(bufferTest.Client),
			WithServerWALDialOptions(bufferTest.DialOpts...),
			WithServerClock(clock),
			WithServerKeyProvider(provider),
		)
	}

	server1 := newServer(t, providerV1)
	volume1, err := server1.getOrCreateVolume(ctx, "encrypted-vol")
	if err != nil {
		t.Fatalf("getOrCreateVolume: %v", err)
	}
	if !volume1.EncryptionEnabled() {
		t.Fatalf("expected EncryptionEnabled() = true")
	}

	// Verify EncryptionKey is registered after pinned types 16..20 (at ID 21).
	definition, _, ok := volume1.metadataStream.Registry().LookupByName(EncryptionKeyTypeName)
	if !ok || definition.GetId() != 21 {
		t.Fatalf("EncryptionKey registry entry = (%v, %v), want ID 21", ok, definition)
	}

	// Concurrent first ActiveDEK calls must serialize and produce a single key.
	const callers = 8
	var wg sync.WaitGroup
	firstKeyIDs := make([]string, callers)
	firstDEKs := make([][aead.KeySize]byte, callers)
	firstErrors := make([]error, callers)
	for i := range callers {
		wg.Add(1)
		go func(index int) {
			defer wg.Done()
			firstKeyIDs[index], firstDEKs[index], firstErrors[index] = volume1.ActiveDEK(ctx)
		}(i)
	}
	wg.Wait()

	keyID1 := firstKeyIDs[0]
	dek1 := firstDEKs[0]
	for i := range callers {
		if firstErrors[i] != nil {
			t.Fatalf("concurrent ActiveDEK[%d] failed: %v", i, firstErrors[i])
		}
		if firstKeyIDs[i] != keyID1 || firstDEKs[i] != dek1 {
			t.Fatalf("concurrent ActiveDEK[%d] returned different key %q vs %q", i, firstKeyIDs[i], keyID1)
		}
	}
	if keyID1 == "" || len(keyID1) > aead.MaxKeyIDLength {
		t.Fatalf("unexpected keyID1 %q (len=%d, max=%d)", keyID1, len(keyID1), aead.MaxKeyIDLength)
	}

	// Verify keyID1 works with pkg/crypto/aead chunked object encryption.
	ciphertext, err := aead.EncryptObject(dek1, keyID1, "packs/encrypted-vol/p1", []byte("secret-payload"))
	if err != nil {
		t.Fatalf("aead.EncryptObject: %v", err)
	}

	// Rotate by bytes written (without advancing the clock).
	volume1.RecordDEKBytes(defaultDEKMaxBytes)
	keyID2, dek2, err := volume1.ActiveDEK(ctx)
	if err != nil {
		t.Fatalf("ActiveDEK after byte limit: %v", err)
	}
	if keyID2 == keyID1 || dek2 == dek1 {
		t.Fatalf("expected DEK rotation after byte threshold, got same key %q", keyID2)
	}

	// Rotate by age (advance clock past defaultDEKMaxAge).
	clock.Advance(defaultDEKMaxAge + time.Minute)
	keyID3, dek3, err := volume1.ActiveDEK(ctx)
	if err != nil {
		t.Fatalf("ActiveDEK after age limit: %v", err)
	}
	if keyID3 == keyID2 || keyID3 == keyID1 || dek3 == dek2 {
		t.Fatalf("expected DEK rotation after age threshold, got %q", keyID3)
	}

	// Verify StreamKey matches aead.DeriveKey(K_vol, nil, "objectfs-v1-stream/"+streamID).
	streamKey1, hasStreamKey, err := volume1.StreamKey(volume1.streamID)
	if err != nil || !hasStreamKey {
		t.Fatalf("StreamKey: hasKey=%v err=%v", hasStreamKey, err)
	}
	expectedStreamKey, err := aead.DeriveKey(volume1.keyRing.volumeKey[:], nil, "objectfs-v1-stream/"+volume1.streamID.String())
	if err != nil {
		t.Fatalf("aead.DeriveKey: %v", err)
	}
	if streamKey1 != expectedStreamKey {
		t.Fatalf("StreamKey = %x, want %x", streamKey1, expectedStreamKey)
	}
	otherStreamKey, _, err := volume1.StreamKey(uuid.New())
	if err != nil {
		t.Fatalf("StreamKey(other): %v", err)
	}
	if streamKey1 == otherStreamKey {
		t.Fatalf("expected distinct stream keys for distinct stream IDs")
	}
	if _, _, err := volume1.StreamKey(uuid.Nil); err == nil {
		t.Fatalf("expected error for nil stream ID")
	}

	// Client-facing Server.ListVolumes must strip wrapped_volume_key.
	listResponse, err := server1.ListVolumes(ctx, &pb.ListVolumesRequest{})
	if err != nil {
		t.Fatalf("ListVolumes: %v", err)
	}
	if len(listResponse.GetVolumes()) != 1 || len(listResponse.GetVolumes()[0].GetWrappedVolumeKey()) != 0 {
		t.Fatalf("Server.ListVolumes leaked wrapped_volume_key: %v", listResponse.GetVolumes())
	}

	if err := server1.Close(); err != nil {
		t.Fatalf("server1.Close: %v", err)
	}

	// Closing the volume must zero in-memory keys and fail subsequent key operations.
	var zeroKey [aead.KeySize]byte
	if volume1.keyRing.volumeKey != zeroKey || volume1.keyRing.activeDEK != zeroKey || len(volume1.keyRing.deks) != 0 {
		t.Fatalf("expected volume1 key ring to be zeroed after Close")
	}
	if _, _, err := volume1.StreamKey(volume1.streamID); !errors.Is(err, errVolumeKeyRingClosed) {
		t.Fatalf("StreamKey after Close = %v, want %v", err, errVolumeKeyRingClosed)
	}
	if _, _, err := volume1.ActiveDEK(ctx); !errors.Is(err, errVolumeKeyRingClosed) {
		t.Fatalf("ActiveDEK after Close = %v, want %v", err, errVolumeKeyRingClosed)
	}
	if _, err := volume1.ResolveDEK(ctx, keyID1); !errors.Is(err, errVolumeKeyRingClosed) {
		t.Fatalf("ResolveDEK after Close = %v, want %v", err, errVolumeKeyRingClosed)
	}

	// Reload on a fresh server with rotated KEK (kek-v2 primary, kek-v1 retained).
	providerV2, err := aead.NewFileKeyProvider("kek-v2", map[string][aead.KeySize]byte{
		"kek-v1": kekV1,
		"kek-v2": kekV2,
	})
	if err != nil {
		t.Fatalf("NewFileKeyProvider(v2): %v", err)
	}
	server2 := newServer(t, providerV2)
	volume2, err := server2.getOrCreateVolume(ctx, "encrypted-vol")
	if err != nil {
		t.Fatalf("getOrCreateVolume after reload: %v", err)
	}

	// ActiveDEK on reload should reuse keyID3 (not expired yet) without creating a 4th key.
	reloadedKeyID, reloadedDEK, err := volume2.ActiveDEK(ctx)
	if err != nil {
		t.Fatalf("ActiveDEK after reload: %v", err)
	}
	if reloadedKeyID != keyID3 || reloadedDEK != dek3 {
		t.Fatalf("reloaded ActiveDEK = (%q, %x), want (%q, %x)", reloadedKeyID, reloadedDEK, keyID3, dek3)
	}

	// Older DEKs must still resolve from the persisted SDS EncryptionKey table.
	resolved1, err := volume2.ResolveDEK(ctx, keyID1)
	if err != nil {
		t.Fatalf("ResolveDEK(keyID1) after reload: %v", err)
	}
	if resolved1 != dek1 {
		t.Fatalf("ResolveDEK(keyID1) mismatch: got %x, want %x", resolved1, dek1)
	}
	resolved2, err := volume2.ResolveDEK(ctx, keyID2)
	if err != nil {
		t.Fatalf("ResolveDEK(keyID2) after reload: %v", err)
	}
	if resolved2 != dek2 {
		t.Fatalf("ResolveDEK(keyID2) mismatch: got %x, want %x", resolved2, dek2)
	}

	// Decrypt the earlier ciphertext via volume2.ResolveDEK.
	plaintext, err := aead.DecryptObject(func(keyID string) ([aead.KeySize]byte, error) {
		return volume2.ResolveDEK(ctx, keyID)
	}, "packs/encrypted-vol/p1", ciphertext)
	if err != nil {
		t.Fatalf("aead.DecryptObject via ResolveDEK: %v", err)
	}
	if !bytes.Equal(plaintext, []byte("secret-payload")) {
		t.Fatalf("decrypted payload = %q, want %q", plaintext, "secret-payload")
	}

	// StreamKey must be deterministic across reload.
	reloadedStreamKey, hasReloadedStreamKey, err := volume2.StreamKey(volume2.streamID)
	if err != nil || !hasReloadedStreamKey || reloadedStreamKey != streamKey1 {
		t.Fatalf("reloaded StreamKey = (%x, %v, %v), want (%x, true, nil)",
			reloadedStreamKey, hasReloadedStreamKey, err, streamKey1)
	}

	// Unknown key ID fails clearly.
	if _, err := volume2.ResolveDEK(ctx, "dek-missing"); err == nil {
		t.Fatalf("expected error resolving unknown key ID")
	}
	if err := server2.Close(); err != nil {
		t.Fatalf("server2.Close: %v", err)
	}

	// Opening an encrypted volume with no KeyProvider fails clearly.
	serverNoKey := newServer(t, nil)
	if _, err := serverNoKey.getOrCreateVolume(ctx, "encrypted-vol"); err == nil || !strings.Contains(err.Error(), "no KeyProvider") {
		t.Fatalf("getOrCreateVolume without KeyProvider = %v, want missing-KeyProvider error", err)
	}
}

func TestVolumeEncryptionDisabledNoOp(t *testing.T) {
	ctx := t.Context()
	server := NewTestServer(t, NewMemoryBackend())

	volume, err := server.getOrCreateVolume(ctx, "plaintext-vol")
	if err != nil {
		t.Fatalf("getOrCreateVolume: %v", err)
	}
	if volume.EncryptionEnabled() {
		t.Fatalf("expected EncryptionEnabled() = false when KeyProvider is nil")
	}

	keyID, dek, err := volume.ActiveDEK(ctx)
	if err != nil || keyID != "" || dek != ([aead.KeySize]byte{}) {
		t.Fatalf("ActiveDEK on unencrypted volume = (%q, %x, %v), want (empty, zero, nil)", keyID, dek, err)
	}
	volume.RecordDEKBytes(defaultDEKMaxBytes * 2)

	streamKey, encrypted, err := volume.StreamKey(volume.streamID)
	if err != nil || encrypted || streamKey != ([aead.KeySize]byte{}) {
		t.Fatalf("StreamKey on unencrypted volume = (%x, %v, %v), want (zero, false, nil)", streamKey, encrypted, err)
	}
	if _, err := volume.ResolveDEK(ctx, "dek-00000001-00000000"); err == nil {
		t.Fatalf("expected error from ResolveDEK on unencrypted volume")
	}

	// Verify no EncryptionKey rows were written to the volume SDS table.
	volume.mu.RLock()
	rows, err := volume.scanSQLiteRowsLocked(ctx, nil, EncryptionKeyTypeName, nil)
	volume.mu.RUnlock()
	if err != nil {
		t.Fatalf("scan EncryptionKey rows: %v", err)
	}
	if len(rows) != 0 {
		t.Fatalf("expected 0 EncryptionKey rows on unencrypted volume, got %d", len(rows))
	}
}

type encryptedFixture struct {
	sourceVolumeID      string
	cloneVolumeID       string
	secretDirectoryName string
	secretFileAlpha     string
	secretContentAlpha  string
	secretFileBeta      string
	secretContentBeta   string
	cloneFileName       string
	cloneContent        string
	overwrittenValue    string
}

func defaultEncryptedFixture() encryptedFixture {
	return encryptedFixture{
		sourceVolumeID:      "secret-volume-alpha",
		cloneVolumeID:       "secret-clone-beta",
		secretDirectoryName: "classified-folder-name",
		secretFileAlpha:     "top-secret-filename-alpha.txt",
		secretContentAlpha:  "super-secret-inline-payload-42",
		secretFileBeta:      "second-confidential-file.txt",
		secretContentBeta:   "confidential-inline-body-99",
		cloneFileName:       "clone-exclusive-secret.txt",
		cloneContent:        "clone-inline-secret-payload-77",
		overwrittenValue:    "mutated-before-restore-content",
	}
}

func (f encryptedFixture) sentinels() [][]byte {
	return [][]byte{
		[]byte(f.sourceVolumeID), []byte(f.cloneVolumeID), []byte(f.secretDirectoryName),
		[]byte(f.secretFileAlpha), []byte(f.secretContentAlpha), []byte(f.secretFileBeta),
		[]byte(f.secretContentBeta), []byte(f.cloneFileName), []byte(f.cloneContent), []byte(f.overwrittenValue),
	}
}

func writeTestInlineFile(t *testing.T, server *Server, volumeID string, parentInode uint64, name, content string) uint64 {
	t.Helper()
	ctx := t.Context()
	created, err := server.CreateFile(ctx, &pb.CreateFileRequest{VolumeId: volumeID, ParentInode: parentInode, Name: name, Mode: 0644})
	if err != nil || created.GetError() != 0 {
		t.Fatalf("CreateFile(%s/%s): err=%v errno=%d", volumeID, name, err, created.GetError())
	}
	inode := created.GetAttr().GetInode().GetIno()
	written, err := server.WriteFile(ctx, &pb.WriteFileRequest{VolumeId: volumeID, Inode: inode, Offset: 0, Data: []byte(content)})
	if err != nil || written.GetError() != 0 {
		t.Fatalf("WriteFile(%s/%s): err=%v errno=%d", volumeID, name, err, written.GetError())
	}
	return inode
}

func readTestInlineFile(t *testing.T, server *Server, volumeID string, parentInode uint64, name string) string {
	t.Helper()
	ctx := t.Context()
	lookedUp, err := server.Lookup(ctx, &pb.LookupRequest{VolumeId: volumeID, ParentInode: parentInode, Name: name})
	if err != nil || lookedUp.GetError() != 0 {
		t.Fatalf("Lookup(%s/%s): err=%v errno=%d", volumeID, name, err, lookedUp.GetError())
	}
	readResponse, err := server.ReadFile(ctx, &pb.ReadFileRequest{VolumeId: volumeID, Inode: lookedUp.GetAttr().GetInode().GetIno(), Offset: 0, Size: 1024})
	if err != nil || readResponse.GetError() != 0 {
		t.Fatalf("ReadFile(%s/%s): err=%v errno=%d", volumeID, name, err, readResponse.GetError())
	}
	return string(readResponse.GetData())
}

func populateEncryptedVolumes(t *testing.T, server *Server, fixture encryptedFixture) {
	t.Helper()
	ctx := t.Context()
	mkdirResponse, err := server.Mkdir(ctx, &pb.MkdirRequest{VolumeId: fixture.sourceVolumeID, ParentInode: 1, Name: fixture.secretDirectoryName, Mode: 0755})
	if err != nil || mkdirResponse.GetError() != 0 {
		t.Fatalf("Mkdir: err=%v errno=%d", err, mkdirResponse.GetError())
	}
	directoryInode := mkdirResponse.GetAttr().GetInode().GetIno()
	fileAlphaInode := writeTestInlineFile(t, server, fixture.sourceVolumeID, directoryInode, fixture.secretFileAlpha, fixture.secretContentAlpha)
	writeTestInlineFile(t, server, fixture.sourceVolumeID, 1, fixture.secretFileBeta, fixture.secretContentBeta)

	sourceVolume, err := server.getOrCreateVolume(ctx, fixture.sourceVolumeID)
	if err != nil {
		t.Fatalf("getOrCreateVolume(source): %v", err)
	}
	if keyID, _, err := sourceVolume.ActiveDEK(ctx); err != nil || keyID == "" {
		t.Fatalf("source ActiveDEK = (%q, %v)", keyID, err)
	}
	if _, err := server.CreateSnapshot(ctx, &pb.CreateSnapshotRequest{VolumeId: fixture.sourceVolumeID, Name: "snap-v1"}); err != nil {
		t.Fatalf("CreateSnapshot(snap-v1): %v", err)
	}
	if err := server.CreateVolumeFromSnapshot(ctx, fixture.cloneVolumeID, fixture.sourceVolumeID, "snap-v1"); err != nil {
		t.Fatalf("CreateVolumeFromSnapshot: %v", err)
	}
	writeTestInlineFile(t, server, fixture.cloneVolumeID, 1, fixture.cloneFileName, fixture.cloneContent)
	cloneVolume, err := server.getOrCreateVolume(ctx, fixture.cloneVolumeID)
	if err != nil {
		t.Fatalf("getOrCreateVolume(clone): %v", err)
	}
	if keyID, _, err := cloneVolume.ActiveDEK(ctx); err != nil || keyID == "" {
		t.Fatalf("clone ActiveDEK = (%q, %v)", keyID, err)
	}
	if _, err := server.CreateSnapshot(ctx, &pb.CreateSnapshotRequest{VolumeId: fixture.cloneVolumeID, Name: "clone-snap"}); err != nil {
		t.Fatalf("CreateSnapshot(clone-snap): %v", err)
	}
	if response, err := server.WriteFile(ctx, &pb.WriteFileRequest{VolumeId: fixture.sourceVolumeID, Inode: fileAlphaInode, Offset: 0, Data: []byte(fixture.overwrittenValue)}); err != nil || response.GetError() != 0 {
		t.Fatalf("overwrite fileAlpha: err=%v errno=%d", err, response.GetError())
	}
	if _, err := server.RestoreSnapshot(ctx, &pb.RestoreSnapshotRequest{VolumeId: fixture.sourceVolumeID, SnapshotName: "snap-v1"}); err != nil {
		t.Fatalf("RestoreSnapshot(snap-v1): %v", err)
	}
	if _, err := server.GarbageCollectVolume(ctx, &pb.GarbageCollectVolumeRequest{VolumeId: fixture.sourceVolumeID, Apply: false}); err != nil {
		t.Fatalf("GarbageCollectVolume: %v", err)
	}
	metaController, err := server.getMetaController(ctx)
	if err != nil {
		t.Fatalf("getMetaController: %v", err)
	}
	if location, position, err := metaController.Snapshot(ctx); err != nil || location == "" || position == 0 {
		t.Fatalf("metaController.Snapshot() = (%q, %d, %v)", location, position, err)
	}
}

func assertRawStreamsHaveNoPlaintext(t *testing.T, backend ObjectStorageBackend, sentinels [][]byte) {
	t.Helper()
	ctx := t.Context()
	var walObjectCount, snapshotObjectCount, metaSnapshotCount int
	metaSnapshotPrefix := "streams/" + meta.MetaStreamID.String() + "/snapshots/"
	for entry, listErr := range backend.ListObjects(ctx, "", "streams/") {
		if listErr != nil {
			t.Fatalf("ListObjects(streams/): %v", listErr)
		}
		var raw bytes.Buffer
		if _, err := backend.GetObject(ctx, "", entry.Key, 0, 0, &raw); err != nil {
			t.Fatalf("GetObject(%q): %v", entry.Key, err)
		}
		if strings.Contains(entry.Key, "/snapshots/") {
			snapshotObjectCount++
			if strings.HasPrefix(entry.Key, metaSnapshotPrefix) {
				metaSnapshotCount++
			}
		} else {
			walObjectCount++
		}
		for _, sentinel := range sentinels {
			if bytes.Contains(raw.Bytes(), sentinel) {
				t.Fatalf("raw object %q leaked plaintext %q", entry.Key, string(sentinel))
			}
		}
	}
	if walObjectCount == 0 || snapshotObjectCount == 0 || metaSnapshotCount == 0 {
		t.Fatalf("expected non-zero encrypted objects, got wal=%d snapshots=%d metaSnapshots=%d", walObjectCount, snapshotObjectCount, metaSnapshotCount)
	}
}

func verifyRecoveredEncryptedVolumes(t *testing.T, server *Server, fixture encryptedFixture) {
	t.Helper()
	ctx := t.Context()
	directoryLookup, err := server.Lookup(ctx, &pb.LookupRequest{VolumeId: fixture.sourceVolumeID, ParentInode: 1, Name: fixture.secretDirectoryName})
	if err != nil || directoryLookup.GetError() != 0 {
		t.Fatalf("Lookup(source dir): err=%v errno=%d", err, directoryLookup.GetError())
	}
	if got := readTestInlineFile(t, server, fixture.sourceVolumeID, directoryLookup.GetAttr().GetInode().GetIno(), fixture.secretFileAlpha); got != fixture.secretContentAlpha {
		t.Fatalf("source/%s = %q, want %q", fixture.secretFileAlpha, got, fixture.secretContentAlpha)
	}
	if got := readTestInlineFile(t, server, fixture.sourceVolumeID, 1, fixture.secretFileBeta); got != fixture.secretContentBeta {
		t.Fatalf("source/%s = %q, want %q", fixture.secretFileBeta, got, fixture.secretContentBeta)
	}
	cloneDirectoryLookup, err := server.Lookup(ctx, &pb.LookupRequest{VolumeId: fixture.cloneVolumeID, ParentInode: 1, Name: fixture.secretDirectoryName})
	if err != nil || cloneDirectoryLookup.GetError() != 0 {
		t.Fatalf("Lookup(clone dir): err=%v errno=%d", err, cloneDirectoryLookup.GetError())
	}
	if got := readTestInlineFile(t, server, fixture.cloneVolumeID, cloneDirectoryLookup.GetAttr().GetInode().GetIno(), fixture.secretFileAlpha); got != fixture.secretContentAlpha {
		t.Fatalf("clone/%s = %q, want %q", fixture.secretFileAlpha, got, fixture.secretContentAlpha)
	}
	if got := readTestInlineFile(t, server, fixture.cloneVolumeID, 1, fixture.cloneFileName); got != fixture.cloneContent {
		t.Fatalf("clone/%s = %q, want %q", fixture.cloneFileName, got, fixture.cloneContent)
	}
}

func TestEncryptedWALStreamsAndSnapshots(t *testing.T) {
	for _, indexFormat := range []string{"sqlite", "table"} {
		t.Run(indexFormat, func(t *testing.T) {
			testEncryptedWALStreamsAndSnapshots(t, indexFormat)
		})
	}
}

func testEncryptedWALStreamsAndSnapshots(t *testing.T, indexFormat string) {
	t.Helper()
	ctx := t.Context()
	backend := NewMemoryBackend()
	bufferTest, _ := streamservertest.Start(ctx, t, streamservertest.WithBackend(backend))
	clock := streamservertest.NewFakeClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))

	kekV1 := makeTestEncryptionKEK(0x11)
	providerV1, err := aead.NewFileKeyProvider("kek-v1", map[string][aead.KeySize]byte{"kek-v1": kekV1})
	if err != nil {
		t.Fatalf("NewFileKeyProvider(v1): %v", err)
	}
	providerV2, err := aead.NewFileKeyProvider("kek-v2", map[string][aead.KeySize]byte{"kek-v1": kekV1, "kek-v2": makeTestEncryptionKEK(0x55)})
	if err != nil {
		t.Fatalf("NewFileKeyProvider(v2): %v", err)
	}
	wrongProvider, err := aead.NewFileKeyProvider("kek-v1", map[string][aead.KeySize]byte{"kek-v1": makeTestEncryptionKEK(0xAA)})
	if err != nil {
		t.Fatalf("NewFileKeyProvider(wrong): %v", err)
	}

	newServer := func(t *testing.T, provider aead.KeyProvider) *Server {
		t.Helper()
		return NewTestServer(t, backend,
			WithServerWAL(t.TempDir(), bufferTest.Target, walclient.Witness),
			WithServerWALClient(bufferTest.Client),
			WithServerWALDialOptions(bufferTest.DialOpts...),
			WithServerMetadataDir(t.TempDir()),
			WithServerMetadataIndex(indexFormat),
			WithServerClock(clock),
			WithServerKeyProvider(provider),
		)
	}

	fixture := defaultEncryptedFixture()
	server1 := newServer(t, providerV1)
	populateEncryptedVolumes(t, server1, fixture)
	if err := server1.Close(); err != nil {
		t.Fatalf("server1.Close: %v", err)
	}
	if _, err := bufferTest.Client.Flush(ctx, &walpb.FlushRequest{}); err != nil {
		t.Fatalf("streamserver Flush: %v", err)
	}
	assertRawStreamsHaveNoPlaintext(t, backend, fixture.sentinels())

	server2 := newServer(t, providerV2)
	verifyRecoveredEncryptedVolumes(t, server2, fixture)
	if err := server2.Close(); err != nil {
		t.Fatalf("server2.Close: %v", err)
	}

	lookupRequest := &pb.LookupRequest{VolumeId: fixture.sourceVolumeID, ParentInode: 1, Name: fixture.secretFileBeta}
	if _, err := newServer(t, nil).Lookup(ctx, lookupRequest); err == nil || !strings.Contains(err.Error(), "no KeyProvider") {
		t.Fatalf("Lookup without KeyProvider = %v, want missing-KeyProvider error", err)
	}
	if _, err := newServer(t, wrongProvider).Lookup(ctx, lookupRequest); err == nil {
		t.Fatalf("Lookup with wrong KEK succeeded, want error")
	}
}

func writeTestEncryptionKeyFile(t *testing.T, path, primaryKeyID string, keys map[string][aead.KeySize]byte) aead.KeyProvider {
	t.Helper()
	encoded := make(map[string]string, len(keys))
	for keyID, rawKey := range keys {
		encoded[keyID] = base64.StdEncoding.EncodeToString(rawKey[:])
	}
	payload, err := json.Marshal(map[string]any{"primary_key_id": primaryKeyID, "keys": encoded})
	if err != nil {
		t.Fatalf("marshal encryption key file: %v", err)
	}
	if err := os.WriteFile(path, payload, 0600); err != nil {
		t.Fatalf("write encryption key file %s: %v", path, err)
	}
	provider, err := aead.LoadFileKeyProvider(path)
	if err != nil {
		t.Fatalf("LoadFileKeyProvider(%s): %v", path, err)
	}
	return provider
}

func makeLargeSecretPayload(marker string, size int) []byte {
	output := make([]byte, size)
	for offset := 0; offset < size; offset += len(marker) {
		copy(output[offset:], marker)
	}
	return output
}

func assertAllBackendObjectsEncrypted(t *testing.T, backend ObjectStorageBackend, sentinels [][]byte) {
	t.Helper()
	var streamCount, snapshotCount, packCount int
	for entry, err := range backend.ListObjects(t.Context(), "", "") {
		if err != nil {
			t.Fatalf("ListObjects(%q): %v", entry.Key, err)
		}
		var raw bytes.Buffer
		if _, err := backend.GetObject(t.Context(), "", entry.Key, 0, 0, &raw); err != nil {
			t.Fatalf("GetObject(%q): %v", entry.Key, err)
		}
		rawBytes := raw.Bytes()
		for _, sentinel := range sentinels {
			if bytes.Contains(rawBytes, sentinel) {
				t.Fatalf("backend object %q leaked plaintext sentinel %q", entry.Key, sentinel)
			}
		}
		switch {
		case strings.HasPrefix(entry.Key, "packs/"):
			packCount++
			if !bytes.HasPrefix(rawBytes, []byte("OFEC")) {
				t.Fatalf("pack object %q missing OFEC header", entry.Key)
			}
		case strings.HasPrefix(entry.Key, "streams/") && strings.Contains(entry.Key, "/snapshots/"):
			snapshotCount++
			if !bytes.HasPrefix(rawBytes, []byte("OFEC")) {
				t.Fatalf("snapshot object %q missing OFEC header", entry.Key)
			}
		case strings.HasPrefix(entry.Key, "streams/"):
			streamCount++
		}
	}
	if streamCount == 0 || snapshotCount == 0 || packCount == 0 {
		t.Fatalf("expected objects in all three tiers, got streams=%d snapshots=%d packs=%d", streamCount, snapshotCount, packCount)
	}
}

func TestEndToEndEncryption_ZeroPlaintextAcrossAllBackendObjects(t *testing.T) {
	ctx := t.Context()
	backend := NewMemoryBackend()
	bufferTest, _ := streamservertest.Start(ctx, t, streamservertest.WithBackend(backend))
	clock := streamservertest.NewFakeClock(time.Date(2026, 12, 21, 10, 0, 0, 0, time.UTC))

	keyDirectory := t.TempDir()
	kekV1 := makeTestEncryptionKEK(0x21)
	kekV2 := makeTestEncryptionKEK(0x67)
	providerV1 := writeTestEncryptionKeyFile(t, filepath.Join(keyDirectory, "kek-v1.json"), "kek-v1", map[string][aead.KeySize]byte{"kek-v1": kekV1})
	providerV2 := writeTestEncryptionKeyFile(t, filepath.Join(keyDirectory, "kek-v2.json"), "kek-v2", map[string][aead.KeySize]byte{"kek-v1": kekV1, "kek-v2": kekV2})

	newServer := func(t *testing.T, provider aead.KeyProvider) *Server {
		t.Helper()
		return NewTestServer(t, backend,
			WithServerWAL(t.TempDir(), bufferTest.Target, walclient.Witness),
			WithServerWALClient(bufferTest.Client),
			WithServerWALDialOptions(bufferTest.DialOpts...),
			WithServerMetadataDir(t.TempDir()),
			WithServerClock(clock),
			WithServerCompactInterval(0),
			WithServerKeyProvider(provider),
		)
	}

	const (
		volumeID      = "vol-e2e-enc"
		cloneVolumeID = "vol-e2e-clone"
		snapshotName  = "snap-e2e-enc"
		fileAlpha     = "secret-alpha-filename.txt"
		fileBeta      = "secret-beta-filename.txt"
		fileGamma     = "secret-gamma-filename.txt"
		fileDelta     = "secret-delta-filename.txt"
	)
	contentAlpha := makeLargeSecretPayload("ALPHA-TOP-SECRET-CONTENT-9911|", 70*1024)
	contentBeta := makeLargeSecretPayload("BETA-TOP-SECRET-CONTENT-8822|", 70*1024)
	contentGamma := makeLargeSecretPayload("GAMMA-TOP-SECRET-CONTENT-7733|", 70*1024)
	contentDelta := makeLargeSecretPayload("DELTA-TOP-SECRET-CONTENT-6644|", 70*1024)
	sentinels := [][]byte{
		[]byte(fileAlpha), []byte(fileBeta), []byte(fileGamma), []byte(fileDelta),
		[]byte("ALPHA-TOP-SECRET-CONTENT-9911"), []byte("BETA-TOP-SECRET-CONTENT-8822"),
		[]byte("GAMMA-TOP-SECRET-CONTENT-7733"), []byte("DELTA-TOP-SECRET-CONTENT-6644"),
	}

	server1 := newServer(t, providerV1)
	if _, err := server1.getOrCreateVolume(ctx, volumeID); err != nil {
		t.Fatalf("getOrCreateVolume(%s): %v", volumeID, err)
	}

	// Write >64 KiB files via CreateFile (under v.mu), WriteFile, and TruncateFile (under v.mu).
	if createResponse, err := server1.CreateFile(ctx, &pb.CreateFileRequest{
		VolumeId: volumeID, ParentInode: 1, Name: fileAlpha, Mode: 0644, InitialContent: contentAlpha,
	}); err != nil || createResponse.GetError() != 0 {
		t.Fatalf("CreateFile(%s): err=%v code=%d", fileAlpha, err, createResponse.GetError())
	}
	clock.Advance(time.Second)
	betaInode := createAndWriteFile(t, ctx, server1, volumeID, fileBeta, contentBeta)
	truncatedBetaLength := int64(68 * 1024)
	if truncateResponse, err := server1.TruncateFile(ctx, &pb.TruncateFileRequest{
		VolumeId: volumeID, Inode: betaInode, Size: truncatedBetaLength,
	}); err != nil || truncateResponse.GetError() != 0 {
		t.Fatalf("TruncateFile(%s): err=%v code=%d", fileBeta, err, truncateResponse.GetError())
	}
	wantBeta := contentBeta[:truncatedBetaLength]

	// Snapshot volume and meta, rotate DEK (>24h), write gamma+delta, compact across DEKs, then GC gamma.
	if _, err := server1.CreateSnapshot(ctx, &pb.CreateSnapshotRequest{VolumeId: volumeID, Name: snapshotName}); err != nil {
		t.Fatalf("CreateSnapshot: %v", err)
	}
	metaController, err := server1.getMetaController(ctx)
	if err != nil {
		t.Fatalf("getMetaController: %v", err)
	}
	if _, _, err := metaController.Snapshot(ctx); err != nil {
		t.Fatalf("metaController.Snapshot: %v", err)
	}

	clock.Advance(25 * time.Hour)
	_ = createAndWriteFile(t, ctx, server1, volumeID, fileGamma, contentGamma)
	clock.Advance(time.Second)
	deltaInode := createAndWriteFile(t, ctx, server1, volumeID, fileDelta, contentDelta)

	compactResponse, err := server1.CompactPacks(ctx, &pb.CompactPacksRequest{
		VolumeId: volumeID, MaxInputPackBytes: 1024 * 1024, TargetPackBytes: 4 * 1024 * 1024,
	})
	if err != nil || compactResponse.GetOutputPackKey() == "" || len(compactResponse.GetInputPackKeys()) < 2 {
		t.Fatalf("CompactPacks = (%+v, %v)", compactResponse, err)
	}
	var compactedRaw bytes.Buffer
	if _, err := backend.GetObject(ctx, "", compactResponse.GetOutputPackKey(), 0, 0, &compactedRaw); err != nil {
		t.Fatalf("GetObject(compacted pack): %v", err)
	}
	compactedHeader, err := aead.ParseHeader(compactedRaw.Bytes()[:aead.HeaderSize])
	if err != nil || !strings.HasPrefix(compactedHeader.KeyID, "dek-00000002-") {
		t.Fatalf("compacted pack header = (%+v, %v), want dek-00000002-*", compactedHeader, err)
	}

	if unlinkResponse, err := server1.Unlink(ctx, &pb.UnlinkRequest{VolumeId: volumeID, ParentInode: 1, Name: fileGamma}); err != nil || unlinkResponse.GetError() != 0 {
		t.Fatalf("Unlink(%s): err=%v code=%d", fileGamma, err, unlinkResponse.GetError())
	}
	clock.Advance(time.Hour)
	garbageCollectResponse, err := server1.GarbageCollectVolume(ctx, &pb.GarbageCollectVolumeRequest{
		VolumeId: volumeID, Apply: true, GracePeriodSeconds: proto.Int64(60),
	})
	if err != nil || garbageCollectResponse.GetPacksScanned() == 0 {
		t.Fatalf("GarbageCollectVolume = (%+v, %v)", garbageCollectResponse, err)
	}

	// Clone from snapshot (re-encrypts under clone's own DEK) and write an extra unreferenced pack on the clone.
	if err := server1.CreateVolumeFromSnapshot(ctx, cloneVolumeID, volumeID, snapshotName); err != nil {
		t.Fatalf("CreateVolumeFromSnapshot: %v", err)
	}
	clock.Advance(time.Second)
	_ = createAndWriteFile(t, ctx, server1, cloneVolumeID, "clone-unreferenced.txt", makeLargeSecretPayload("CLONE-TEMP|", 70*1024))

	if err := server1.Close(); err != nil {
		t.Fatalf("server1.Close: %v", err)
	}
	if _, err := bufferTest.Client.Flush(ctx, &walpb.FlushRequest{}); err != nil {
		t.Fatalf("streamserver Flush: %v", err)
	}
	assertAllBackendObjectsEncrypted(t, backend, sentinels)

	// Cold restart with rotated KEK file (kek-v2 primary, kek-v1 retained).
	server2 := newServer(t, providerV2)
	defer func() {
		if err := server2.Close(); err != nil {
			t.Errorf("server2.Close: %v", err)
		}
	}()

	verifyFile := func(volume, name string, want []byte) {
		t.Helper()
		lookup, err := server2.Lookup(ctx, &pb.LookupRequest{VolumeId: volume, ParentInode: 1, Name: name})
		if err != nil || lookup.GetError() != 0 {
			t.Fatalf("Lookup(%s/%s): err=%v code=%d", volume, name, err, lookup.GetError())
		}
		readResponse, err := server2.ReadFile(ctx, &pb.ReadFileRequest{
			VolumeId: volume, Inode: lookup.GetAttr().GetInode().GetIno(), Offset: 0, Size: int64(len(want) + 1024),
		})
		if err != nil || readResponse.GetError() != 0 || !bytes.Equal(readResponse.GetData(), want) {
			t.Fatalf("ReadFile(%s/%s): err=%v code=%d len=%d want=%d", volume, name, err, readResponse.GetError(), len(readResponse.GetData()), len(want))
		}
	}
	verifyFile(volumeID, fileAlpha, contentAlpha)
	verifyFile(volumeID, fileBeta, wantBeta)
	verifyFile(volumeID, fileDelta, contentDelta)
	verifyFile(cloneVolumeID, fileAlpha, contentAlpha)
	verifyFile(cloneVolumeID, fileBeta, wantBeta)

	// Cold GetBlob RPC with VolumeId succeeds for encrypted packs.
	manifestResponse, err := server2.GetManifest(ctx, &pb.GetManifestRequest{VolumeId: volumeID, Inode: deltaInode})
	if err != nil || manifestResponse.GetError() != 0 || len(manifestResponse.GetChunkSha256()) == 0 {
		t.Fatalf("GetManifest(%s): err=%v code=%d", fileDelta, err, manifestResponse.GetError())
	}
	blobStream := &testGetBlobServer{ctx: ctx}
	if err := server2.GetBlob(&pb.GetBlobRequest{
		VolumeId:         volumeID,
		Sha256:           manifestResponse.GetChunkSha256()[0],
		PackTimeUnixNano: manifestResponse.GetChunkPackTimeUnixNano()[0],
	}, blobStream); err != nil {
		t.Fatalf("GetBlob(%s): %v", fileDelta, err)
	}
	if sum := sha256.Sum256(bytes.Join(blobStream.chunks, nil)); !bytes.Equal(sum[:], manifestResponse.GetChunkSha256()[0]) {
		t.Fatal("GetBlob chunk checksum mismatch")
	}

	// Soft-delete cloneVolumeID (which still has its retained initial snapshot) and run GC on a
	// cold controller where cloneVolumeID is NOT loaded: retained pack must survive, unreferenced pack must be deleted.
	if _, err := server2.DeleteVolume(ctx, &pb.DeleteVolumeRequest{VolumeId: cloneVolumeID}); err != nil {
		t.Fatalf("DeleteVolume(%s): %v", cloneVolumeID, err)
	}
	if err := server2.Close(); err != nil {
		t.Fatalf("server2.Close: %v", err)
	}
	server3 := newServer(t, providerV2)
	defer func() {
		if err := server3.Close(); err != nil {
			t.Errorf("server3.Close: %v", err)
		}
	}()
	clock.Advance(time.Hour)
	deletedWithSnapshotGC, err := server3.GarbageCollectVolume(ctx, &pb.GarbageCollectVolumeRequest{
		VolumeId: cloneVolumeID, Apply: true, GracePeriodSeconds: proto.Int64(60),
	})
	if err != nil {
		t.Fatalf("GarbageCollectVolume(soft-deleted with snapshot): %v", err)
	}
	if deletedWithSnapshotGC.GetPacksRetained() == 0 || len(deletedWithSnapshotGC.GetDeletedPackKeys()) == 0 || deletedWithSnapshotGC.GetRewrittenPacks() != 0 {
		t.Fatalf("soft-deleted GC with retained snapshot = %+v, want retained>=1 deleted>=1 rewritten=0", deletedWithSnapshotGC)
	}
}

func createAndWriteFile(t *testing.T, ctx context.Context, server *Server, volumeID, name string, data []byte) uint64 {
	t.Helper()
	createResponse, err := server.CreateFile(ctx, &pb.CreateFileRequest{VolumeId: volumeID, ParentInode: 1, Name: name, Mode: 0644})
	if err != nil || createResponse.GetError() != 0 {
		t.Fatalf("CreateFile(%s): err=%v code=%d", name, err, createResponse.GetError())
	}
	inode := createResponse.GetAttr().GetInode().GetIno()
	if writeResponse, err := server.WriteFile(ctx, &pb.WriteFileRequest{VolumeId: volumeID, Inode: inode, Offset: 0, Data: data}); err != nil || writeResponse.GetError() != 0 {
		t.Fatalf("WriteFile(%s): err=%v code=%d", name, err, writeResponse.GetError())
	}
	if fsyncResponse, err := server.Fsync(ctx, &pb.FsyncRequest{VolumeId: volumeID, Inode: inode, Blocking: true}); err != nil || fsyncResponse.GetError() != 0 {
		t.Fatalf("Fsync(%s): err=%v code=%d", name, err, fsyncResponse.GetError())
	}
	return inode
}

type hookPutBackend struct {
	ObjectStorageBackend
	onPut atomic.Pointer[func(context.Context, string) error]
}

func (b *hookPutBackend) PutObject(ctx context.Context, volumeID, key string, stream blob.ByteStream) (blob.ObjectVersion, error) {
	if hook := b.onPut.Load(); hook != nil && *hook != nil {
		if err := (*hook)(ctx, key); err != nil {
			return blob.ObjectVersion{}, err
		}
	}
	return b.ObjectStorageBackend.PutObject(ctx, volumeID, key, stream)
}

func TestEncryptedPackUploadNoServerVolumeLockInversion(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	backend := &hookPutBackend{ObjectStorageBackend: NewMemoryBackend()}
	provider, err := aead.NewFileKeyProvider("kek-lock", map[string][aead.KeySize]byte{"kek-lock": makeTestEncryptionKEK(0x5a)})
	if err != nil {
		t.Fatalf("NewFileKeyProvider: %v", err)
	}
	server := NewTestServer(t, backend, WithServerKeyProvider(provider))
	t.Cleanup(func() {
		if closeErr := server.Close(); closeErr != nil {
			t.Errorf("server.Close: %v", closeErr)
		}
	})

	const volumeA = "vol-a"
	loadedVolumeA, err := server.getOrCreateVolume(ctx, volumeA)
	if err != nil {
		t.Fatalf("getOrCreateVolume(%s): %v", volumeA, err)
	}
	inode := createAndWriteFile(t, ctx, server, volumeA, "target.bin", bytes.Repeat([]byte("A"), 2*lockTestChunkSize))

	loadedVolumeA.keyRing.mu.Lock()
	bytesBefore := loadedVolumeA.keyRing.activeBytes
	loadedVolumeA.keyRing.mu.Unlock()

	putEntered, releasePut := make(chan struct{}), make(chan struct{})
	var enterOnce sync.Once
	putHook := func(putCtx context.Context, key string) error {
		if !strings.HasPrefix(key, "packs/"+volumeA+"/") {
			return nil
		}
		blocked := false
		enterOnce.Do(func() { blocked = true; close(putEntered) })
		if blocked {
			select {
			case <-releasePut:
			case <-putCtx.Done():
				return putCtx.Err()
			}
		}
		return nil
	}
	backend.onPut.Store(&putHook)

	punchDone := make(chan error, 1)
	go func() {
		response, callErr := server.PunchHole(ctx, &pb.PunchHoleRequest{VolumeId: volumeA, Inode: inode, Offset: 1024, Length: 4096})
		punchDone <- checkRPCError("PunchHole", response.GetError(), callErr)
	}()
	select {
	case <-putEntered:
	case err := <-punchDone:
		t.Fatalf("PunchHole returned before pack PutObject: %v", err)
	case <-ctx.Done():
		t.Fatal("timed out waiting for PunchHole encrypted pack upload")
	}

	// Goroutine 2 borrows vol-a (Server.mu.RLock -> LostLeadership -> Volume.mu.RLock).
	borrowDone := make(chan error, 1)
	go func() {
		borrowed, release, borrowErr := server.borrowVolume(ctx, volumeA)
		if borrowErr == nil {
			if borrowed != loadedVolumeA {
				borrowErr = fmt.Errorf("borrowed unexpected volume instance")
			}
			release()
		}
		borrowDone <- borrowErr
	}()

	// Goroutine 3 acquires Server.mu.Lock via an unloaded volume while vol-a holds Volume.mu.Lock.
	if _, err := server.GetVolumeStats(ctx, &pb.GetVolumeStatsRequest{VolumeId: "vol-b"}); err != nil {
		t.Fatalf("GetVolumeStats(vol-b) failed while vol-a held Volume.mu: %v", err)
	}

	// Hold Server.mu.Lock while PunchHole completes PutObject + RecordDEKBytes.
	server.mu.Lock()
	close(releasePut)
	select {
	case err := <-punchDone:
		server.mu.Unlock()
		if err != nil {
			t.Fatalf("PunchHole failed: %v", err)
		}
	case <-ctx.Done():
		server.mu.Unlock()
		t.Fatal("PunchHole deadlocked waiting for Server.mu during encrypted pack upload")
	}
	backend.onPut.Store(nil)

	select {
	case err := <-borrowDone:
		if err != nil {
			t.Fatalf("borrowVolume(%s) failed: %v", volumeA, err)
		}
	case <-ctx.Done():
		t.Fatal("timed out waiting for concurrent borrowVolume(vol-a)")
	}

	loadedVolumeA.keyRing.mu.Lock()
	bytesAfter := loadedVolumeA.keyRing.activeBytes
	loadedVolumeA.keyRing.mu.Unlock()
	if bytesAfter <= bytesBefore {
		t.Fatalf("expected RecordDEKBytes to advance activeBytes: before=%d after=%d", bytesBefore, bytesAfter)
	}

	// Concurrent race coverage across CreateFile, TruncateFile, borrowVolume, ListVolumes, and unloaded opens.
	var wg sync.WaitGroup
	errorsChannel := make(chan error, 3)
	payload := bytes.Repeat([]byte("B"), lockTestChunkSize+4096)
	runWorker := func(body func() error) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if workerErr := body(); workerErr != nil {
				errorsChannel <- workerErr
			}
		}()
	}
	runWorker(func() error {
		for i := range 6 {
			created, createErr := server.CreateFile(ctx, &pb.CreateFileRequest{
				VolumeId: volumeA, ParentInode: 1, Name: fmt.Sprintf("stress-%d.bin", i), Mode: 0644, InitialContent: payload,
			})
			if err := checkRPCError("CreateFile", created.GetError(), createErr); err != nil {
				return err
			}
			truncated, truncateErr := server.TruncateFile(ctx, &pb.TruncateFileRequest{
				VolumeId: volumeA, Inode: created.GetAttr().GetInode().GetIno(), Size: lockTestChunkSize + 1024,
			})
			if err := checkRPCError("TruncateFile", truncated.GetError(), truncateErr); err != nil {
				return err
			}
		}
		return nil
	})
	runWorker(func() error {
		for range 20 {
			_, release, borrowErr := server.borrowVolume(ctx, volumeA)
			if borrowErr != nil {
				return borrowErr
			}
			release()
			if _, listErr := server.ListVolumes(ctx, &pb.ListVolumesRequest{}); listErr != nil {
				return listErr
			}
		}
		return nil
	})
	runWorker(func() error {
		for i := range 6 {
			if _, statsErr := server.GetVolumeStats(ctx, &pb.GetVolumeStatsRequest{VolumeId: fmt.Sprintf("vol-concurrent-%d", i)}); statsErr != nil {
				return statsErr
			}
		}
		return nil
	})
	wg.Wait()
	close(errorsChannel)
	for err := range errorsChannel {
		t.Fatalf("concurrent encrypted pack upload / borrowVolume failed: %v", err)
	}
}
