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
	"testing"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/grpcutil"
	"github.com/gke-labs/in-cluster-storage/pkg/objectstore/inmemorystorage"
)

func TestVolumeLoad_ResendsWhenObjectStoreUnavailable(t *testing.T) {
	ctx := t.Context()
	backend := &snapshotFaultBackend{Backend: inmemorystorage.New()}
	volumeID := "test-volume-load-resend"
	wantContent := []byte("snapshot content across outage")

	writerServer := NewTestServer(t, backend)
	mustCreateVolume(t, writerServer, volumeID)
	created, err := writerServer.CreateFile(ctx, &pb.CreateFileRequest{
		VolumeId:       volumeID,
		ParentInode:    1,
		Name:           "hello.txt",
		Mode:           0644,
		InitialContent: wantContent,
	})
	if err != nil || created.GetError() != 0 {
		t.Fatalf("CreateFile failed: err=%v errno=%d", err, created.GetError())
	}
	inodeID := created.GetAttr().GetInode().GetIno()
	if _, err := writerServer.CreateSnapshot(ctx, &pb.CreateSnapshotRequest{VolumeId: volumeID, Name: "snap-1"}); err != nil {
		t.Fatalf("CreateSnapshot failed: %v", err)
	}
	if err := writerServer.Close(); err != nil {
		t.Fatalf("writerServer.Close failed: %v", err)
	}

	readerServer := NewTestServer(t, backend)
	t.Cleanup(func() {
		backend.failList.Store(false)
		backend.failGet.Store(false)
	})

	backend.failList.Store(true)
	request := &pb.ReadFileRequest{VolumeId: volumeID, Inode: inodeID, Offset: 0, Size: int64(len(wantContent))}
	response, err := readerServer.ReadFile(ctx, request)
	if err == nil || response != nil {
		t.Fatalf("expected resend error with nil response, got response=%v err=%v", response, err)
	}
	if delay, resend := grpcutil.ResendDelay(err); !resend || delay != time.Second {
		t.Fatalf("ResendDelay(%v) = (%v, %v), want (%v, true)", err, delay, resend, time.Second)
	}

	readerServer.mu.Lock()
	_, cached := readerServer.volumes[volumeID]
	readerServer.mu.Unlock()
	if cached {
		t.Fatal("expected volume not to be cached after failed load")
	}

	attempts := 0
	response, err = grpcutil.Retry(ctx, func(ctx context.Context) (*pb.ReadFileResponse, error) {
		attempts++
		if attempts == 2 {
			backend.failList.Store(false)
		}
		return readerServer.ReadFile(ctx, request)
	})
	if err != nil || response.GetError() != 0 {
		t.Fatalf("ReadFile through Retry failed: err=%v errno=%d", err, response.GetError())
	}
	if attempts < 2 {
		t.Fatalf("expected Retry to resend after outage, got %d attempt(s)", attempts)
	}
	if !bytes.Equal(response.GetData(), wantContent) {
		t.Fatalf("content mismatch: got %q, want %q", response.GetData(), wantContent)
	}
}
