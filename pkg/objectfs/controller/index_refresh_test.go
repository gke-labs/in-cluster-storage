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
	"fmt"
	"iter"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/container-storage-interface/spec/lib/go/csi"
	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/blob"
	"github.com/gke-labs/in-cluster-storage/pkg/objectstore"
)

type countingBlockableBackend struct {
	ObjectStorageBackend
	listCalls   atomic.Int64
	failList    atomic.Bool
	releaseList chan struct{}
}

func (b *countingBlockableBackend) ListObjects(ctx context.Context, volumeID, prefix string) iter.Seq2[objectstore.ObjectEntry, error] {
	if prefix == "blobs/" {
		b.listCalls.Add(1)
		if b.releaseList != nil {
			<-b.releaseList
		}
		if b.failList.Load() {
			return func(yield func(objectstore.ObjectEntry, error) bool) {
				yield(objectstore.ObjectEntry{}, objectstore.ErrUnavailable)
			}
		}
	}
	return b.ObjectStorageBackend.ListObjects(ctx, volumeID, prefix)
}

func seedPackedBlob(t *testing.T, payload []byte) (ObjectStorageBackend, string) {
	t.Helper()
	backend := NewMemoryBackend()
	hash := fmt.Sprintf("%x", sha256.Sum256(payload))
	store := blob.NewStore(backend, 1024*1024)
	if err := store.PutBlobs(t.Context(), "test-volume", store.Now(), map[string]blob.ByteStream{
		hash: blob.NewByteStreamFromBytes(payload),
	}); err != nil {
		t.Fatalf("PutBlobs failed: %v", err)
	}
	return backend, hash
}

func TestBackgroundIndexRefresh_ReadyAndJoin(t *testing.T) {
	payload := []byte("background-refresh-packed-blob")
	baseBackend, hash := seedPackedBlob(t, payload)

	synctest.Test(t, func(t *testing.T) {
		backend := &countingBlockableBackend{
			ObjectStorageBackend: baseBackend,
			releaseList:          make(chan struct{}),
		}
		var releaseOnce sync.Once
		release := func() { releaseOnce.Do(func() { close(backend.releaseList) }) }
		defer release()

		server, err := NewServer(backend)
		if err != nil {
			t.Fatalf("NewServer failed: %v", err)
		}
		if err := server.Start(t.Context()); err != nil {
			t.Fatalf("server.Start failed: %v", err)
		}
		defer func() {
			if err := server.Close(); err != nil {
				t.Errorf("server.Close failed: %v", err)
			}
		}()

		synctest.Wait()
		if got := backend.listCalls.Load(); got != 1 {
			t.Fatalf("ListObjects calls after Start = %d, want 1", got)
		}
		if _, err := NewCSIController(server).Probe(t.Context(), &csi.ProbeRequest{}); err != nil {
			t.Fatalf("CSI Probe failed while listing blocked: %v", err)
		}

		stream := &testGetBlobServer{ctx: t.Context()}
		getBlobErr := make(chan error, 1)
		go func() { getBlobErr <- server.GetBlob(&pb.GetBlobRequest{Sha256: hash}, stream) }()

		synctest.Wait()
		if got := backend.listCalls.Load(); got != 1 {
			t.Fatalf("ListObjects calls with GetBlob waiting = %d, want 1", got)
		}

		release()
		if err := <-getBlobErr; err != nil {
			t.Fatalf("GetBlob failed: %v", err)
		}
		if got := bytes.Join(stream.chunks, nil); !bytes.Equal(got, payload) {
			t.Fatalf("GetBlob payload = %q, want %q", got, payload)
		}
		if got := backend.listCalls.Load(); got != 1 {
			t.Fatalf("ListObjects calls after GetBlob = %d, want 1", got)
		}
	})
}

func TestBackgroundIndexRefresh_StartFailsThenReadSucceeds(t *testing.T) {
	payload := []byte("refresh-recovers-after-start-outage")
	baseBackend, hash := seedPackedBlob(t, payload)

	synctest.Test(t, func(t *testing.T) {
		backend := &countingBlockableBackend{ObjectStorageBackend: baseBackend}
		backend.failList.Store(true)

		server, err := NewServer(backend)
		if err != nil {
			t.Fatalf("NewServer failed: %v", err)
		}
		if err := server.Start(t.Context()); err != nil {
			t.Fatalf("server.Start failed with unreachable backend: %v", err)
		}
		defer func() {
			if err := server.Close(); err != nil {
				t.Errorf("server.Close failed: %v", err)
			}
		}()

		synctest.Wait()
		if got := backend.listCalls.Load(); got != 1 {
			t.Fatalf("ListObjects calls after failed startup refresh = %d, want 1", got)
		}

		backend.failList.Store(false)
		stream := &testGetBlobServer{ctx: t.Context()}
		if err := server.GetBlob(&pb.GetBlobRequest{Sha256: hash}, stream); err != nil {
			t.Fatalf("GetBlob after backend recovery failed: %v", err)
		}
		if got := bytes.Join(stream.chunks, nil); !bytes.Equal(got, payload) {
			t.Fatalf("GetBlob payload = %q, want %q", got, payload)
		}
		if got := backend.listCalls.Load(); got != 2 {
			t.Fatalf("ListObjects calls after recovery read = %d, want 2", got)
		}
	})
}
