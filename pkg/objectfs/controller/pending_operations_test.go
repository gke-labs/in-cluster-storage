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
	"sync"
	"testing"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/wal/buffer/buffertest"
	walclient "github.com/gke-labs/in-cluster-storage/pkg/wal/client"
)

func TestTruncateDuringInFlightSync(t *testing.T) {
	initial := bytes.Repeat([]byte("A"), 200_000)
	for _, testCase := range []struct {
		name     string
		size     int64
		expected []byte
	}{
		{"TruncateDown", 100, initial[:100]},
		{"TruncateUp", 250_000, append(append([]byte(nil), initial...), make([]byte, 50_000)...)},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			ctx := t.Context()
			must := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}

			backend := newRecordingBackend(NewMemoryBackend())
			gateEntered, gateRelease := make(chan struct{}, 1), make(chan struct{})
			backend.setGate(gateEntered, gateRelease)
			release := sync.OnceFunc(func() { close(gateRelease) })
			defer release()

			bufferTest, _ := buffertest.Start(ctx, t, buffertest.WithBackend(backend))
			volumeID := "truncate-inflight-" + testCase.name
			newServer := func() *Server {
				return NewTestServer(t, backend, WithServerWAL(t.TempDir(), bufferTest.Target, walclient.Witness), WithServerWALDialOptions(bufferTest.DialOpts...))
			}

			server1 := newServer()
			volume1 := mustCreateVolume(t, server1, volumeID)
			created, err := volume1.CreateFile(ctx, &pb.CreateFileRequest{ParentInode: 1, Name: "file.bin", Mode: 0644})
			must(err)
			inodeID := created.GetInode().GetIno()
			_, _, _, err = volume1.WriteFile(ctx, inodeID, 0, initial, pb.WriteMode_LAZY)
			must(err)

			fsyncDone := make(chan error, 1)
			go func() { fsyncDone <- volume1.Fsync(ctx, inodeID) }()
			select {
			case <-gateEntered:
			case err := <-fsyncDone:
				t.Fatalf("Fsync returned before upload blocked: %v", err)
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for upload gate")
			}

			truncateDone := make(chan error, 1)
			go func() { _, err := volume1.TruncateFile(ctx, inodeID, testCase.size); truncateDone <- err }()
			select {
			case err := <-truncateDone:
				t.Fatalf("TruncateFile returned while upload was held: %v", err)
			case <-time.After(50 * time.Millisecond):
			}

			release()
			must(<-fsyncDone)
			must(<-truncateDone)
			must(volume1.Fsync(ctx, inodeID))

			verify := func(label string, volume *Volume) {
				t.Helper()
				attr, err := volume.GetAttr(ctx, inodeID)
				if err != nil || attr.GetInode().GetSize() != testCase.size {
					t.Fatalf("%s GetAttr: size=%d want=%d err=%v", label, attr.GetInode().GetSize(), testCase.size, err)
				}
				data, _, _, err := volume.ReadFile(ctx, inodeID, 0, testCase.size+4096)
				if err != nil || !bytes.Equal(data, testCase.expected) {
					t.Fatalf("%s ReadFile: len=%d want=%d err=%v", label, len(data), len(testCase.expected), err)
				}
			}

			verify("live", volume1)
			must(server1.Close())
			server2 := newServer()
			volume2, err := server2.getOrCreateVolume(ctx, volumeID)
			must(err)
			verify("reloaded", volume2)
		})
	}
}
