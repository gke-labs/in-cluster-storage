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
	"fmt"
	"strings"
	"syscall"
	"testing"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/grpcutil"
)

func stageCloseToOpenFile(t *testing.T, ctx context.Context, server *Server, volumeID string, payload []byte) (*Volume, uint64) {
	t.Helper()
	volume, err := server.getOrCreateVolume(volumeID)
	if err != nil {
		t.Fatalf("getOrCreateVolume failed: %v", err)
	}
	volume.SetConsistencyMode(pb.ConsistencyMode_CLOSE_TO_OPEN)
	created, err := server.CreateFile(ctx, &pb.CreateFileRequest{VolumeId: volumeID, ParentInode: 1, Name: "staged.bin", Mode: 0644})
	if err != nil || created.GetError() != 0 {
		t.Fatalf("CreateFile failed: err=%v errno=%d", err, created.GetError())
	}
	inodeID := created.GetAttr().GetInode().GetIno()
	written, err := server.WriteFile(ctx, &pb.WriteFileRequest{VolumeId: volumeID, Inode: inodeID, Offset: 0, Data: payload, WriteMode: pb.WriteMode_LAZY})
	if err != nil || written.GetError() != 0 {
		t.Fatalf("WriteFile failed: err=%v errno=%d", err, written.GetError())
	}
	return volume, inodeID
}

func TestOpen_ResendsWhenObjectStoreUnavailable(t *testing.T) {
	ctx := t.Context()
	payload := bytes.Repeat([]byte("close-to-open-outage-"), 512)

	t.Run("OutageReturnsResendStatusAndRecoversWithRetry", func(t *testing.T) {
		backend := &unavailablePutBackend{ObjectStorageBackend: NewMemoryBackend(), putFailed: make(chan struct{}, 1)}
		server := NewTestServer(t, backend)
		t.Cleanup(func() { backend.unavailable.Store(false) })

		volumeID := "test-open-resend-recover"
		_, inodeID := stageCloseToOpenFile(t, ctx, server, volumeID, payload)
		backend.unavailable.Store(true)

		response, err := server.Open(ctx, &pb.OpenRequest{VolumeId: volumeID, Inode: inodeID})
		if err == nil || response != nil {
			t.Fatalf("expected resend gRPC status with nil response, got response=%v err=%v", response, err)
		}
		if delay, resend := grpcutil.ResendDelay(err); !resend || delay != time.Second {
			t.Fatalf("ResendDelay(%v) = (%v, %v), want (%v, true)", err, delay, resend, time.Second)
		}
		select {
		case <-backend.putFailed:
		default:
		}

		openDone := make(chan error, 1)
		go func() {
			retriedResponse, retryErr := grpcutil.Retry(ctx, func(ctx context.Context) (*pb.OpenResponse, error) {
				return server.Open(ctx, &pb.OpenRequest{VolumeId: volumeID, Inode: inodeID})
			})
			if retryErr == nil && retriedResponse.GetError() != 0 {
				retryErr = fmt.Errorf("unexpected errno %d", retriedResponse.GetError())
			}
			openDone <- retryErr
		}()

		select {
		case <-backend.putFailed:
		case err := <-openDone:
			t.Fatalf("Open returned before outage: %v", err)
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for Open to hit outage")
		}
		backend.unavailable.Store(false)

		select {
		case err := <-openDone:
			if err != nil {
				t.Fatalf("Open failed after recovery: %v", err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("timed out waiting for Open after recovery")
		}

		readResponse, err := server.ReadFile(ctx, &pb.ReadFileRequest{VolumeId: volumeID, Inode: inodeID, Offset: 0, Size: int64(len(payload))})
		if err != nil || readResponse.GetError() != 0 || !bytes.Equal(readResponse.GetData(), payload) {
			t.Fatalf("ReadFile after recovery failed: err=%v errno=%d len=%d", err, readResponse.GetError(), len(readResponse.GetData()))
		}
	})

	t.Run("HealthyStoreBarrierTimeoutReturnsTimeoutError", func(t *testing.T) {
		blockingBackend := &blockingPutBackend{ObjectStorageBackend: NewMemoryBackend(), blockCh: make(chan struct{})}
		server := NewTestServer(t, blockingBackend, WithServerOpenBarrierTimeout(50*time.Millisecond))
		t.Cleanup(func() { close(blockingBackend.blockCh) })

		volumeID := "test-open-barrier-timeout-healthy"
		volume, inodeID := stageCloseToOpenFile(t, ctx, server, volumeID, payload)

		_, _, _, err := volume.Open(ctx, inodeID, 0)
		if err == nil || !strings.Contains(err.Error(), "open barrier timed out") {
			t.Fatalf("expected open barrier timeout error, got %v", err)
		}
		if mapped := checkRPCErr(err); mapped != nil {
			t.Fatalf("expected barrier timeout not to map to an RPC error, got %v", mapped)
		}
		response, err := server.Open(ctx, &pb.OpenRequest{VolumeId: volumeID, Inode: inodeID})
		if err != nil || response.GetError() != int32(syscall.EIO) {
			t.Fatalf("expected EIO with nil gRPC error on barrier timeout, got response=%v err=%v", response, err)
		}
	})
}
