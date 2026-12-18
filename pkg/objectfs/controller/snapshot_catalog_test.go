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
	"errors"
	"fmt"
	"io"
	"iter"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	sdsv1 "github.com/gke-labs/in-cluster-storage/pkg/api/sds/v1"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/blob"
	"github.com/gke-labs/in-cluster-storage/pkg/objectstore"
	"github.com/gke-labs/in-cluster-storage/pkg/objectstore/inmemorystorage"
	"github.com/gke-labs/in-cluster-storage/pkg/wal/buffer/buffertest"
	walclient "github.com/gke-labs/in-cluster-storage/pkg/wal/client"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type faultRule struct {
	contains string
	err      error
	once     bool
}

type catalogTestBackend struct {
	objectstore.Backend
	getCount  atomic.Int32
	listCount atomic.Int32

	mu       sync.Mutex
	failGet  faultRule
	failList faultRule
	failPut  faultRule
	failDel  faultRule
}

func (b *catalogTestBackend) checkFault(rule *faultRule, key string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if rule.contains == "" || !strings.Contains(key, rule.contains) {
		return nil
	}
	err := rule.err
	if rule.once {
		*rule = faultRule{}
	}
	return err
}

func (b *catalogTestBackend) setFault(rule *faultRule, contains string, err error, once bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	*rule = faultRule{contains: contains, err: err, once: once}
}

func (b *catalogTestBackend) GetObject(ctx context.Context, volumeID, key string, offset, length int64, w io.Writer) (objectstore.ObjectVersion, error) {
	b.getCount.Add(1)
	if err := b.checkFault(&b.failGet, key); err != nil {
		return objectstore.ObjectVersion{}, err
	}
	return b.Backend.GetObject(ctx, volumeID, key, offset, length, w)
}

func (b *catalogTestBackend) ListObjects(ctx context.Context, volumeID, prefix string) iter.Seq2[objectstore.ObjectEntry, error] {
	b.listCount.Add(1)
	if err := b.checkFault(&b.failList, prefix); err != nil {
		return func(yield func(objectstore.ObjectEntry, error) bool) {
			yield(objectstore.ObjectEntry{}, err)
		}
	}
	return b.Backend.ListObjects(ctx, volumeID, prefix)
}

func (b *catalogTestBackend) PutObject(ctx context.Context, volumeID, key string, stream blob.ByteStream) (objectstore.ObjectVersion, error) {
	if err := b.checkFault(&b.failPut, key); err != nil {
		return objectstore.ObjectVersion{}, err
	}
	return b.Backend.PutObject(ctx, volumeID, key, stream)
}

func (b *catalogTestBackend) DeleteObject(ctx context.Context, volumeID, key string) error {
	if err := b.checkFault(&b.failDel, key); err != nil {
		return err
	}
	return b.Backend.DeleteObject(ctx, volumeID, key)
}

type snapshotCatalogEnvironment struct {
	backend           *catalogTestBackend
	walDirectory      string
	metadataDirectory string
	bufferTest        *buffertest.BufferTest
}

func newSnapshotCatalogEnvironment(t *testing.T) *snapshotCatalogEnvironment {
	t.Helper()
	backend := &catalogTestBackend{Backend: inmemorystorage.New()}
	bufferTest, cleanup := buffertest.Start(t.Context(), t, buffertest.WithBackend(backend))
	t.Cleanup(cleanup)
	return &snapshotCatalogEnvironment{
		backend:           backend,
		walDirectory:      t.TempDir(),
		metadataDirectory: t.TempDir(),
		bufferTest:        bufferTest,
	}
}

func (environment *snapshotCatalogEnvironment) startServer(t *testing.T, freshMetadataDirectory bool) *Server {
	t.Helper()
	metadataDirectory := environment.metadataDirectory
	if freshMetadataDirectory {
		metadataDirectory = t.TempDir()
	}
	return NewTestServer(t, environment.backend,
		WithServerMetadataDir(metadataDirectory),
		WithServerMetadataIndex("sqlite"),
		WithServerWAL(environment.walDirectory, environment.bufferTest.Target, walclient.Witness),
		WithServerWALClient(environment.bufferTest.Client),
		WithServerWALDialOptions(environment.bufferTest.DialOpts...),
	)
}

func (environment *snapshotCatalogEnvironment) restart(t *testing.T, server *Server, freshMetadataDirectory bool) *Server {
	t.Helper()
	if err := server.Close(); err != nil {
		t.Fatalf("server.Close failed: %v", err)
	}
	return environment.startServer(t, freshMetadataDirectory)
}

func listedSnapshotNames(t *testing.T, ctx context.Context, server *Server, volumeID string) []string {
	t.Helper()
	response, err := server.ListSnapshots(ctx, &pb.ListSnapshotsRequest{VolumeId: volumeID})
	if err != nil {
		t.Fatalf("ListSnapshots(%s) failed: %v", volumeID, err)
	}
	names := make([]string, 0, len(response.GetSnapshots()))
	for _, snapshot := range response.GetSnapshots() {
		names = append(names, snapshot.GetName())
	}
	return names
}

func writeFileContent(t *testing.T, ctx context.Context, server *Server, volumeID, filePath, content string, create bool) {
	t.Helper()
	if create {
		if _, err := testCreateFile(ctx, server, volumeID, filePath, 0644, []byte(content), 0, 0); err != nil {
			t.Fatalf("testCreateFile(%s, %s) failed: %v", volumeID, filePath, err)
		}
		return
	}
	if _, err := testWriteFile(ctx, server, volumeID, filePath, 0, []byte(content), pb.WriteMode_WRITE_MODE_UNSPECIFIED); err != nil {
		t.Fatalf("testWriteFile(%s, %s) failed: %v", volumeID, filePath, err)
	}
}

func createNamedSnapshot(t *testing.T, ctx context.Context, server *Server, volumeID, name string) {
	t.Helper()
	response, err := server.CreateSnapshot(ctx, &pb.CreateSnapshotRequest{VolumeId: volumeID, Name: name})
	if err != nil {
		t.Fatalf("CreateSnapshot(%s, %q) failed: %v", volumeID, name, err)
	}
	if response.GetSnapshotName() != name {
		t.Fatalf("CreateSnapshot(%s, %q) returned name %q", volumeID, name, response.GetSnapshotName())
	}
}

func writeAndSnapshot(t *testing.T, ctx context.Context, server *Server, volumeID, filePath, content string, create bool, name string) {
	t.Helper()
	writeFileContent(t, ctx, server, volumeID, filePath, content, create)
	createNamedSnapshot(t, ctx, server, volumeID, name)
}

func readFileContent(t *testing.T, ctx context.Context, server *Server, volumeID, filePath string) string {
	t.Helper()
	response, err := testReadFile(ctx, server, volumeID, filePath, 0, 1024)
	if err != nil {
		t.Fatalf("testReadFile(%s, %s) failed: %v", volumeID, filePath, err)
	}
	return string(response.Data)
}

func runBothMetadataModes(t *testing.T, body func(t *testing.T, environment *snapshotCatalogEnvironment, fresh bool)) {
	for _, fresh := range []bool{false, true} {
		name := "same_metadata_dir"
		if fresh {
			name = "fresh_metadata_dir"
		}
		t.Run(name, func(t *testing.T) { body(t, newSnapshotCatalogEnvironment(t), fresh) })
	}
}

func TestSnapshotCatalog_NamesSurviveRestart(t *testing.T) {
	runBothMetadataModes(t, func(t *testing.T, environment *snapshotCatalogEnvironment, fresh bool) {
		ctx, volumeID := t.Context(), "catalog-names-survive-restart"
		server := environment.startServer(t, false)
		volume := mustCreateVolume(t, server, volumeID)
		writeAndSnapshot(t, ctx, server, volumeID, "/a.txt", "alpha", true, "alpha")
		writeFileContent(t, ctx, server, volumeID, "/p1.txt", "periodic-1", true)
		if err := volume.FlushToBackend(ctx); err != nil {
			t.Fatalf("FlushToBackend 1 failed: %v", err)
		}
		writeAndSnapshot(t, ctx, server, volumeID, "/b.txt", "beta", true, "beta")
		writeFileContent(t, ctx, server, volumeID, "/p2.txt", "periodic-2", true)
		if err := volume.FlushToBackend(ctx); err != nil {
			t.Fatalf("FlushToBackend 2 failed: %v", err)
		}
		writeAndSnapshot(t, ctx, server, volumeID, "/g.txt", "gamma", true, "gamma")

		server = environment.restart(t, server, fresh)
		names := listedSnapshotNames(t, ctx, server, volumeID)
		if len(names) != 5 {
			t.Fatalf("expected 5 snapshots (3 named + 2 periodic), got %v", names)
		}
		var err error
		volume, err = server.GetVolume(volumeID)
		if err != nil {
			t.Fatalf("GetVolume after restart failed: %v", err)
		}
		for _, expected := range []string{"alpha", "beta", "gamma"} {
			if !slices.Contains(names, expected) {
				t.Fatalf("expected %q in listed snapshots %v", expected, names)
			}
			getsBefore, listsBefore := environment.backend.getCount.Load(), environment.backend.listCount.Load()
			info, err := volume.GetSnapshotInfo(ctx, expected)
			if err != nil || info.GetName() != expected {
				t.Fatalf("GetSnapshotInfo(%q) = (%v, %v)", expected, info, err)
			}
			if getsDelta := environment.backend.getCount.Load() - getsBefore; getsDelta != 1 {
				t.Fatalf("GetSnapshotInfo(%q) issued %d GetObject calls, want 1", expected, getsDelta)
			}
			if listsDelta := environment.backend.listCount.Load() - listsBefore; listsDelta != 0 {
				t.Fatalf("GetSnapshotInfo(%q) issued %d ListObjects calls, want 0", expected, listsDelta)
			}
		}
	})
}

func TestSnapshotCatalog_RestoreAndCreateAcrossRestarts(t *testing.T) {
	runBothMetadataModes(t, func(t *testing.T, environment *snapshotCatalogEnvironment, fresh bool) {
		ctx, volumeID := t.Context(), "catalog-restore-create"
		server := environment.startServer(t, false)
		mustCreateVolume(t, server, volumeID)
		writeAndSnapshot(t, ctx, server, volumeID, "/doc.txt", "v-alpha", true, "alpha")
		writeAndSnapshot(t, ctx, server, volumeID, "/doc.txt", "v-beta", false, "beta")
		writeAndSnapshot(t, ctx, server, volumeID, "/doc.txt", "v-gamma", false, "gamma")

		server = environment.restart(t, server, fresh)
		if _, err := server.RestoreSnapshot(ctx, &pb.RestoreSnapshotRequest{VolumeId: volumeID, SnapshotName: "alpha"}); err != nil {
			t.Fatalf("RestoreSnapshot(alpha) failed: %v", err)
		}
		if got := readFileContent(t, ctx, server, volumeID, "/doc.txt"); got != "v-alpha" {
			t.Fatalf("after restore got %q, want v-alpha", got)
		}

		server = environment.restart(t, server, fresh)
		if got := readFileContent(t, ctx, server, volumeID, "/doc.txt"); got != "v-alpha" {
			t.Fatalf("after second restart got %q, want v-alpha", got)
		}
		writeAndSnapshot(t, ctx, server, volumeID, "/doc.txt", "v-delta", false, "delta")
		names := listedSnapshotNames(t, ctx, server, volumeID)
		for _, expected := range []string{"alpha", "beta", "gamma", "delta"} {
			if !slices.Contains(names, expected) {
				t.Fatalf("expected %q in listed snapshots %v", expected, names)
			}
		}
	})
}

func TestSnapshotCatalog_CloneAfterRestart(t *testing.T) {
	runBothMetadataModes(t, func(t *testing.T, environment *snapshotCatalogEnvironment, fresh bool) {
		ctx, sourceID, cloneID := t.Context(), "catalog-clone-source", "catalog-clone-target"
		server := environment.startServer(t, false)
		mustCreateVolume(t, server, sourceID)
		writeAndSnapshot(t, ctx, server, sourceID, "/doc.txt", "from-alpha", true, "alpha")
		writeAndSnapshot(t, ctx, server, sourceID, "/doc.txt", "from-beta", false, "beta")

		server = environment.restart(t, server, fresh)
		if err := server.CreateVolumeFromSnapshot(ctx, cloneID, sourceID, "alpha"); err != nil {
			t.Fatalf("CreateVolumeFromSnapshot failed: %v", err)
		}
		if got := readFileContent(t, ctx, server, cloneID, "/doc.txt"); got != "from-alpha" {
			t.Fatalf("clone read got %q, want from-alpha", got)
		}
		if names := listedSnapshotNames(t, ctx, server, cloneID); slices.Contains(names, "alpha") || slices.Contains(names, "beta") {
			t.Fatalf("clone unexpectedly listed source snapshots: %v", names)
		}
		writeAndSnapshot(t, ctx, server, cloneID, "/clone.txt", "clone-only", true, "clone-snap")

		server = environment.restart(t, server, fresh)
		cloneNames := listedSnapshotNames(t, ctx, server, cloneID)
		if !slices.Contains(cloneNames, "clone-snap") || slices.Contains(cloneNames, "alpha") || slices.Contains(cloneNames, "beta") {
			t.Fatalf("unexpected clone snapshot names after restart: %v", cloneNames)
		}
		cloneVolume, err := server.GetVolume(cloneID)
		if err != nil {
			t.Fatalf("GetVolume(%s) failed: %v", cloneID, err)
		}
		clonePointers, err := cloneVolume.ListSnapshots(ctx)
		if err != nil {
			t.Fatalf("clone ListSnapshots failed: %v", err)
		}
		if !slices.ContainsFunc(clonePointers, func(pointer *sdsv1.SnapshotPointer) bool {
			return pointer.GetClonedFrom() == sourceID+"/alpha"
		}) {
			t.Fatalf("clone initial snapshot lost cloned_from %q after restart: %v", sourceID+"/alpha", clonePointers)
		}
	})
}

func TestSnapshotCatalog_DeleteAndRetry(t *testing.T) {
	runBothMetadataModes(t, func(t *testing.T, environment *snapshotCatalogEnvironment, fresh bool) {
		ctx, volumeID := t.Context(), "catalog-delete-retry"
		server := environment.startServer(t, false)
		mustCreateVolume(t, server, volumeID)
		writeAndSnapshot(t, ctx, server, volumeID, "/a.txt", "alpha", true, "alpha")
		writeAndSnapshot(t, ctx, server, volumeID, "/b.txt", "beta", true, "beta")
		writeAndSnapshot(t, ctx, server, volumeID, "/c.txt", "gamma", true, "gamma")

		injectedError := fmt.Errorf("injected delete error: %w", objectstore.ErrUnavailable)
		for _, target := range []string{"/snapshots/sqlite/", fmt.Sprintf("volumes/%s/snapshots/beta.json", volumeID)} {
			environment.backend.setFault(&environment.backend.failDel, target, injectedError, false)
			if _, err := server.DeleteSnapshot(ctx, &pb.DeleteSnapshotRequest{VolumeId: volumeID, SnapshotName: "beta"}); !errors.Is(err, objectstore.ErrUnavailable) {
				t.Fatalf("expected ErrUnavailable deleting %s, got %v", target, err)
			}
			environment.backend.setFault(&environment.backend.failDel, "", nil, false)
			if !slices.Contains(listedSnapshotNames(t, ctx, server, volumeID), "beta") {
				t.Fatalf("expected beta still listed after failed delete on %s", target)
			}
		}

		if _, err := server.DeleteSnapshot(ctx, &pb.DeleteSnapshotRequest{VolumeId: volumeID, SnapshotName: "beta"}); err != nil {
			t.Fatalf("repeat DeleteSnapshot(beta) failed: %v", err)
		}
		server = environment.restart(t, server, fresh)
		names := listedSnapshotNames(t, ctx, server, volumeID)
		if slices.Contains(names, "beta") || !slices.Contains(names, "alpha") || !slices.Contains(names, "gamma") {
			t.Fatalf("unexpected snapshots after delete + restart: %v", names)
		}
		volume, err := server.GetVolume(volumeID)
		if err != nil {
			t.Fatalf("GetVolume after restart failed: %v", err)
		}
		if _, err := volume.GetSnapshotInfo(ctx, "beta"); !errors.Is(err, ErrSnapshotNotFound) {
			t.Fatalf("expected ErrSnapshotNotFound for deleted beta, got %v", err)
		}
		if _, err := server.RestoreSnapshot(ctx, &pb.RestoreSnapshotRequest{VolumeId: volumeID, SnapshotName: "beta"}); status.Code(err) != codes.NotFound {
			t.Fatalf("expected NotFound restoring deleted beta, got %v", err)
		}
	})
}

func TestSnapshotCatalog_DuplicateRefusedAndSharedObject(t *testing.T) {
	runBothMetadataModes(t, func(t *testing.T, environment *snapshotCatalogEnvironment, fresh bool) {
		ctx, volumeID := t.Context(), "catalog-duplicate-shared"
		server := environment.startServer(t, false)
		mustCreateVolume(t, server, volumeID)
		writeAndSnapshot(t, ctx, server, volumeID, "/doc.txt", "shared-v1", true, "first")

		if _, err := server.CreateSnapshot(ctx, &pb.CreateSnapshotRequest{VolumeId: volumeID, Name: "first"}); status.Code(err) != codes.AlreadyExists {
			t.Fatalf("expected AlreadyExists for duplicate name, got %v", err)
		}
		for _, badName := range []string{"a/b", "..", ".", "bad name"} {
			if _, err := server.CreateSnapshot(ctx, &pb.CreateSnapshotRequest{VolumeId: volumeID, Name: badName}); status.Code(err) != codes.InvalidArgument {
				t.Fatalf("expected InvalidArgument for %q, got %v", badName, err)
			}
		}

		createNamedSnapshot(t, ctx, server, volumeID, "second")
		if _, err := server.DeleteSnapshot(ctx, &pb.DeleteSnapshotRequest{VolumeId: volumeID, SnapshotName: "first"}); err != nil {
			t.Fatalf("DeleteSnapshot(first) with shared object failed: %v", err)
		}
		if _, err := server.DeleteSnapshot(ctx, &pb.DeleteSnapshotRequest{VolumeId: volumeID, SnapshotName: "second"}); status.Code(err) != codes.FailedPrecondition {
			t.Fatalf("expected FailedPrecondition deleting sole newest second, got %v", err)
		}
		writeAndSnapshot(t, ctx, server, volumeID, "/doc.txt", "later-v2", false, "third")

		server = environment.restart(t, server, fresh)
		if _, err := server.CreateSnapshot(ctx, &pb.CreateSnapshotRequest{VolumeId: volumeID, Name: "second"}); status.Code(err) != codes.AlreadyExists {
			t.Fatalf("expected AlreadyExists for duplicate after restart, got %v", err)
		}
		if names := listedSnapshotNames(t, ctx, server, volumeID); slices.Contains(names, "first") || !slices.Contains(names, "second") {
			t.Fatalf("unexpected names after restart: %v", names)
		}
		if _, err := server.RestoreSnapshot(ctx, &pb.RestoreSnapshotRequest{VolumeId: volumeID, SnapshotName: "second"}); err != nil {
			t.Fatalf("RestoreSnapshot(second) failed: %v", err)
		}
		if got := readFileContent(t, ctx, server, volumeID, "/doc.txt"); got != "shared-v1" {
			t.Fatalf("after restoring second got %q, want shared-v1", got)
		}
	})
}

func TestSnapshotCatalog_MissingObjectEntry(t *testing.T) {
	runBothMetadataModes(t, func(t *testing.T, environment *snapshotCatalogEnvironment, fresh bool) {
		ctx, volumeID := t.Context(), "catalog-missing-object"
		server := environment.startServer(t, false)
		volume := mustCreateVolume(t, server, volumeID)
		writeAndSnapshot(t, ctx, server, volumeID, "/doc.txt", "v1", true, "alpha")
		pointers, err := volume.ListSnapshots(ctx)
		if err != nil || len(pointers) != 1 {
			t.Fatalf("ListSnapshots = (%v, %v)", pointers, err)
		}
		writeAndSnapshot(t, ctx, server, volumeID, "/doc.txt", "v2", false, "beta")
		if err := environment.backend.DeleteObject(ctx, "", pointers[0].GetLocation()); err != nil {
			t.Fatalf("DeleteObject(%s) failed: %v", pointers[0].GetLocation(), err)
		}

		server = environment.restart(t, server, fresh)
		if names := listedSnapshotNames(t, ctx, server, volumeID); !slices.Contains(names, "alpha") || !slices.Contains(names, "beta") {
			t.Fatalf("expected missing-object alpha and live beta listed, got %v", names)
		}
		if _, err := server.RestoreSnapshot(ctx, &pb.RestoreSnapshotRequest{VolumeId: volumeID, SnapshotName: "alpha"}); status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "missing") {
			t.Fatalf("expected FailedPrecondition mentioning missing on restore, got %v", err)
		}
		if got := readFileContent(t, ctx, server, volumeID, "/doc.txt"); got != "v2" {
			t.Fatalf("volume changed after failed restore: got %q, want v2", got)
		}
		if err := server.CreateVolumeFromSnapshot(ctx, "clone-from-missing", volumeID, "alpha"); status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "missing") {
			t.Fatalf("expected FailedPrecondition mentioning missing on clone, got %v", err)
		}
		if _, err := server.DeleteSnapshot(ctx, &pb.DeleteSnapshotRequest{VolumeId: volumeID, SnapshotName: "alpha"}); err != nil {
			t.Fatalf("DeleteSnapshot(alpha) failed: %v", err)
		}

		server = environment.restart(t, server, fresh)
		if names := listedSnapshotNames(t, ctx, server, volumeID); slices.Contains(names, "alpha") || !slices.Contains(names, "beta") {
			t.Fatalf("unexpected snapshots after deleting missing entry: %v", names)
		}
	})
}

func TestSnapshotCatalog_FailedEntryWriteListsByFileNameAndRetries(t *testing.T) {
	runBothMetadataModes(t, func(t *testing.T, environment *snapshotCatalogEnvironment, fresh bool) {
		ctx, volumeID := t.Context(), "catalog-failed-entry-write"
		server := environment.startServer(t, false)
		mustCreateVolume(t, server, volumeID)
		writeAndSnapshot(t, ctx, server, volumeID, "/a.txt", "alpha", true, "alpha")

		writeFileContent(t, ctx, server, volumeID, "/x.txt", "xray", true)
		environment.backend.setFault(&environment.backend.failPut, fmt.Sprintf("volumes/%s/snapshots/retry-name.json", volumeID), objectstore.ErrUnavailable, false)
		if _, err := server.CreateSnapshot(ctx, &pb.CreateSnapshotRequest{VolumeId: volumeID, Name: "retry-name"}); err == nil {
			t.Fatalf("expected CreateSnapshot to fail when catalogue PutObject fails")
		}
		environment.backend.setFault(&environment.backend.failPut, "", nil, false)

		server = environment.restart(t, server, fresh)
		names := listedSnapshotNames(t, ctx, server, volumeID)
		if len(names) != 2 || !slices.Contains(names, "alpha") || slices.Contains(names, "retry-name") ||
			!slices.ContainsFunc(names, func(name string) bool { return strings.HasSuffix(name, ".sqlite") }) {
			t.Fatalf("expected alpha plus .sqlite file-named snapshot (not retry-name), got %v", names)
		}

		createNamedSnapshot(t, ctx, server, volumeID, "retry-name")
		server = environment.restart(t, server, fresh)
		if !slices.Contains(listedSnapshotNames(t, ctx, server, volumeID), "retry-name") {
			t.Fatalf("expected retried snapshot retry-name listed after restart")
		}
	})
}

func TestSnapshotCatalog_UntrustedEntriesAndBackendErrors(t *testing.T) {
	ctx, volumeID := t.Context(), "catalog-errors"
	catalogPrefix := fmt.Sprintf("volumes/%s/snapshots/", volumeID)
	environment := newSnapshotCatalogEnvironment(t)

	server := environment.startServer(t, false)
	volume := mustCreateVolume(t, server, volumeID)
	writeAndSnapshot(t, ctx, server, volumeID, "/a.txt", "alpha", true, "alpha")
	writeAndSnapshot(t, ctx, server, volumeID, "/b.txt", "beta", true, "beta")

	environment.backend.setFault(&environment.backend.failList, catalogPrefix, objectstore.ErrUnavailable, false)
	if _, err := server.ListSnapshots(ctx, &pb.ListSnapshotsRequest{VolumeId: volumeID}); err == nil {
		t.Fatalf("expected ListSnapshots to fail on catalogue ListObjects error")
	}
	environment.backend.setFault(&environment.backend.failList, "", nil, false)

	environment.backend.setFault(&environment.backend.failGet, catalogPrefix+"alpha.json", objectstore.ErrUnavailable, false)
	if _, err := server.ListSnapshots(ctx, &pb.ListSnapshotsRequest{VolumeId: volumeID}); err == nil {
		t.Fatalf("expected ListSnapshots to fail on unreadable catalogue entry")
	}
	if _, err := server.DeleteSnapshot(ctx, &pb.DeleteSnapshotRequest{VolumeId: volumeID, SnapshotName: "beta"}); err == nil {
		t.Fatalf("expected DeleteSnapshot to fail on unreadable catalogue entry")
	}
	environment.backend.setFault(&environment.backend.failGet, "", nil, false)

	listsBefore := environment.backend.listCount.Load()
	environment.backend.setFault(&environment.backend.failGet, catalogPrefix+"alpha.json", objectstore.ErrUnavailable, true)
	if _, err := volume.GetSnapshotInfo(ctx, "alpha"); !errors.Is(err, objectstore.ErrUnavailable) {
		t.Fatalf("expected ErrUnavailable from GetSnapshotInfo, got %v", err)
	}
	if listsDelta := environment.backend.listCount.Load() - listsBefore; listsDelta != 0 {
		t.Fatalf("lookup fell back to ListObjects (%d calls) after GetObject error", listsDelta)
	}

	environment.backend.setFault(&environment.backend.failGet, catalogPrefix+"gamma.json", objectstore.ErrUnavailable, false)
	if _, err := server.CreateSnapshot(ctx, &pb.CreateSnapshotRequest{VolumeId: volumeID, Name: "gamma"}); err == nil || status.Code(err) == codes.AlreadyExists {
		t.Fatalf("expected Internal error on create uniqueness check GetObject failure, got %v", err)
	}
	environment.backend.setFault(&environment.backend.failGet, "", nil, false)

	for _, testCase := range []struct {
		name, key, lookupName, body string
	}{
		{"without_json_suffix", catalogPrefix + "stray", "", `{}`},
		{"undecodable_json", catalogPrefix + "corrupt.json", "corrupt", `{bad`},
		{"empty_entry", catalogPrefix + "empty.json", "empty", `{}`},
		{"mismatched_inner_name", catalogPrefix + "alias.json", "alias", `{"name":"other","location":"streams/x/snapshots/sqlite/00000000000000000001.sqlite"}`},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			stream := blob.NewByteStreamFromBytes([]byte(testCase.body))
			if _, err := environment.backend.PutObject(ctx, "", testCase.key, stream); err != nil {
				t.Fatalf("PutObject(%s) failed: %v", testCase.key, err)
			}
			if err := stream.Close(); err != nil {
				t.Fatalf("stream.Close failed: %v", err)
			}
			defer func() {
				if err := environment.backend.DeleteObject(ctx, "", testCase.key); err != nil {
					t.Fatalf("cleanup DeleteObject(%s) failed: %v", testCase.key, err)
				}
			}()
			if _, err := server.ListSnapshots(ctx, &pb.ListSnapshotsRequest{VolumeId: volumeID}); err == nil || !strings.Contains(err.Error(), testCase.key) {
				t.Fatalf("ListSnapshots error = %v, want error naming %s", err, testCase.key)
			}
			if _, err := server.DeleteSnapshot(ctx, &pb.DeleteSnapshotRequest{VolumeId: volumeID, SnapshotName: "alpha"}); err == nil || !strings.Contains(err.Error(), testCase.key) {
				t.Fatalf("DeleteSnapshot error = %v, want error naming %s", err, testCase.key)
			}
			if testCase.lookupName != "" {
				if _, err := volume.GetSnapshotInfo(ctx, testCase.lookupName); err == nil || !strings.Contains(err.Error(), testCase.key) {
					t.Fatalf("GetSnapshotInfo(%q) error = %v, want error naming %s", testCase.lookupName, err, testCase.key)
				}
			}
		})
	}
}
