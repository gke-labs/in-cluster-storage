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
	"syscall"
	"testing"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/grpcutil"
)

func runBlockedDuringLockLoss(t *testing.T, volumeID string, call func(ctx context.Context, server *Server) error) (*Server, error) {
	t.Helper()
	ctx := t.Context()
	fixture := newWriterLockReloadFixture(t)
	serverA, _ := fixture.startServer("controller-A", fixture.dialOptionsA)
	if response, err := serverA.CreateFile(ctx, &pb.CreateFileRequest{
		VolumeId: volumeID, ParentInode: 1, Name: "from-a-initial.txt", Mode: 0644, InitialContent: []byte("initial"),
	}); err != nil || response.GetError() != 0 {
		t.Fatalf("initial CreateFile failed: err=%v errno=%v", err, syscall.Errno(response.GetError()))
	}
	serverA.mu.RLock()
	volumeA := serverA.volumes[volumeID]
	serverA.mu.RUnlock()

	// Synchronously guarantee the writer lock is lost while the handler is
	// blocked waiting for its WAL record to be witnessed on controller A.
	recordBlocked := fixture.walServerA.armNextRecordBlock()

	results := make(chan error, 1)
	go func() {
		results <- call(ctx, serverA)
	}()

	select {
	case <-recordBlocked:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for WAL record to reach stream server")
	}

	fixture.cutControllerA()
	fixture.takeoverByControllerBAndHealA(volumeID, volumeA, []byte("from B"))

	select {
	case err := <-results:
		return serverA, err
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for blocked request to complete")
		return nil, nil
	}
}

func TestServer_ResendAfterMidRequestWriterLockLoss(t *testing.T) {
	const volumeID = "test-writer-lock-resend-volume"

	t.Run("with_retry", func(t *testing.T) {
		var mkdirResponse *pb.MkdirResponse
		server, err := runBlockedDuringLockLoss(t, volumeID, func(ctx context.Context, server *Server) error {
			var retryErr error
			mkdirResponse, retryErr = grpcutil.Retry(ctx, func(ctx context.Context) (*pb.MkdirResponse, error) {
				return server.Mkdir(ctx, &pb.MkdirRequest{VolumeId: volumeID, ParentInode: 1, Name: "blocked-dir", Mode: 0755})
			})
			return retryErr
		})
		if err != nil || mkdirResponse.GetError() != 0 {
			t.Fatalf("Mkdir with grpcutil.Retry failed: err=%v errno=%v", err, syscall.Errno(mkdirResponse.GetError()))
		}
		readDirResponse, err := server.ReadDir(t.Context(), &pb.ReadDirRequest{VolumeId: volumeID, Inode: 1})
		if err != nil || readDirResponse.GetError() != 0 {
			t.Fatalf("ReadDir failed: err=%v errno=%v", err, syscall.Errno(readDirResponse.GetError()))
		}
		directoryCount := 0
		sawFileFromB := false
		for _, entry := range readDirResponse.GetEntries() {
			if entry.GetName() == "blocked-dir" {
				directoryCount++
			}
			if entry.GetName() == "from-b.txt" {
				sawFileFromB = true
			}
		}
		if directoryCount != 1 || !sawFileFromB {
			t.Fatalf("ReadDir: blocked-dir count=%d sawFileFromB=%v, want (1, true)", directoryCount, sawFileFromB)
		}
	})

	t.Run("create_snapshot", func(t *testing.T) {
		_, err := runBlockedDuringLockLoss(t, volumeID, func(ctx context.Context, server *Server) error {
			_, callErr := server.CreateSnapshot(ctx, &pb.CreateSnapshotRequest{VolumeId: volumeID, Name: "snap-1"})
			return callErr
		})
		delay, resend := grpcutil.ResendDelay(err)
		if !resend || delay != writerLockLostResendDelay {
			t.Fatalf("CreateSnapshot ResendDelay(%v) = (%v, %v), want (%v, true)", err, delay, resend, writerLockLostResendDelay)
		}
	})
}

func TestServer_WithVolumePreservesSuccessAfterLockLoss(t *testing.T) {
	ctx := t.Context()
	const volumeID = "test-writer-lock-success-volume"
	fixture := newWriterLockReloadFixture(t)
	serverA, _ := fixture.startServer("controller-A", fixture.dialOptionsA)
	if response, err := testCreateFile(ctx, serverA, volumeID, "/initial.txt", 0644, []byte("init"), 0, 0); err != nil || response.GetError() != 0 {
		t.Fatalf("initial CreateFile failed: err=%v errno=%v", err, syscall.Errno(response.GetError()))
	}
	serverA.mu.RLock()
	volumeA := serverA.volumes[volumeID]
	serverA.mu.RUnlock()

	expected := &pb.MkdirResponse{StreamPosition: 42}
	got, err := withVolume(ctx, serverA, volumeID, func(*Volume) (*pb.MkdirResponse, error) {
		fixture.cutControllerA()
		fixture.takeoverByControllerBAndHealA(volumeID, volumeA, []byte("from B"))
		return expected, nil
	})
	if err != nil || got != expected {
		t.Fatalf("got (%v, %v), want (%v, nil)", got, err, expected)
	}
}

func TestServer_WithVolumeReturnsRealErrorAfterPriorLockLoss(t *testing.T) {
	ctx := t.Context()
	const volumeID = "test-writer-lock-already-lost-volume"
	fixture := newWriterLockReloadFixture(t)
	serverA, _ := fixture.startServer("controller-A", fixture.dialOptionsA)
	if response, err := testCreateFile(ctx, serverA, volumeID, "/initial.txt", 0644, []byte("init"), 0, 0); err != nil || response.GetError() != 0 {
		t.Fatalf("initial CreateFile failed: err=%v errno=%v", err, syscall.Errno(response.GetError()))
	}
	serverA.mu.RLock()
	volumeA := serverA.volumes[volumeID]
	serverA.mu.RUnlock()

	fixture.cutControllerA()
	fixture.takeoverByControllerBAndHealA(volumeID, volumeA, []byte("from B"))

	// The volume already lost its lock before the handler runs: getOrCreateVolume
	// reloads it (picking up B's /from-b.txt), and Mkdir returns the real EEXIST
	// answer from the reloaded volume rather than a resend status.
	response, err := serverA.Mkdir(ctx, &pb.MkdirRequest{VolumeId: volumeID, ParentInode: 1, Name: "from-b.txt", Mode: 0755})
	if err != nil || response.GetError() != int32(syscall.EEXIST) {
		t.Fatalf("Mkdir after prior lock loss: err=%v errno=%v, want EEXIST", err, syscall.Errno(response.GetError()))
	}
}
