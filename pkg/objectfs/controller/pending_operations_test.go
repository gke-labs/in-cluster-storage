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
	walclient "github.com/gke-labs/in-cluster-storage/pkg/wal/client"
	"github.com/gke-labs/in-cluster-storage/pkg/wal/streamserver/streamservertest"
)

func TestTruncateDuringInFlightSync(t *testing.T) {
	initial := bytes.Repeat([]byte("A"), 200_000)
	for _, testCase := range []struct {
		name     string
		size     int64
		wantSize int64
		expected []byte
	}{
		{"TruncateDown", 100, int64(len(initial)), initial},
		{"TruncateUp", 250_000, 250_000, append(append([]byte(nil), initial...), make([]byte, 50_000)...)},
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

			bufferTest, _ := streamservertest.Start(ctx, t, streamservertest.WithBackend(backend))
			volumeID := "truncate-inflight-" + testCase.name
			openVolume := func() (*Server, *Volume) {
				server := NewTestServer(t, backend,
					WithServerWAL(t.TempDir(), bufferTest.Target, walclient.Witness),
					WithServerWALDialOptions(bufferTest.DialOpts...),
					WithServerBlobDurability(pb.BlobDurability_BLOB_DURABILITY_OBJECT_STORE),
				)
				volume, err := server.getOrCreateVolume(ctx, volumeID)
				must(err)
				return server, volume
			}

			server1, volume1 := openVolume()
			created, err := volume1.CreateFile(ctx, &pb.CreateFileRequest{ParentInode: 1, Name: "file.bin", Mode: 0644})
			must(err)
			inodeID := created.GetInode().GetIno()

			writeDone := make(chan error, 1)
			go func() {
				_, _, _, err := volume1.WriteFile(ctx, inodeID, 0, initial)
				writeDone <- err
			}()
			select {
			case <-gateEntered:
			case err := <-writeDone:
				t.Fatalf("WriteFile returned before upload blocked: %v", err)
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for upload gate")
			}

			// TruncateFile must not block while WriteFile's object-store upload is in flight.
			if _, err := volume1.TruncateFile(ctx, inodeID, testCase.size); err != nil {
				t.Fatalf("TruncateFile during in-flight WriteFile upload failed: %v", err)
			}

			release()
			must(<-writeDone)

			verify := func(label string, volume *Volume) {
				t.Helper()
				attr, err := volume.GetAttr(ctx, inodeID)
				if err != nil || attr.GetInode().GetSize() != testCase.wantSize {
					t.Fatalf("%s GetAttr: size=%d want=%d err=%v", label, attr.GetInode().GetSize(), testCase.wantSize, err)
				}
				data, _, _, err := volume.ReadFile(ctx, inodeID, 0, testCase.wantSize+4096)
				if err != nil || !bytes.Equal(data, testCase.expected) {
					t.Fatalf("%s ReadFile: len=%d want=%d err=%v", label, len(data), len(testCase.expected), err)
				}
			}

			verify("live", volume1)
			must(server1.Close())
			_, volume2 := openVolume()
			verify("reloaded", volume2)
		})
	}
}

func TestSetAttrDuringInFlightSyncAndMonotonicCtime(t *testing.T) {
	ctx := t.Context()
	backend := newRecordingBackend(NewMemoryBackend())
	gateEntered, gateRelease := make(chan struct{}, 1), make(chan struct{})
	backend.setGate(gateEntered, gateRelease)
	release := sync.OnceFunc(func() { close(gateRelease) })
	defer release()

	server := NewTestServer(t, backend, WithServerBlobDurability(pb.BlobDurability_BLOB_DURABILITY_OBJECT_STORE))
	volume, err := server.getOrCreateVolume(ctx, "setattr-inflight")
	if err != nil {
		t.Fatalf("getOrCreateVolume failed: %v", err)
	}

	targetFile, err := volume.CreateFile(ctx, &pb.CreateFileRequest{ParentInode: 1, Name: "target.bin", Mode: 0644})
	if err != nil {
		t.Fatalf("CreateFile target failed: %v", err)
	}
	targetInode := targetFile.GetInode().GetIno()

	unrelatedFile, err := volume.CreateFile(ctx, &pb.CreateFileRequest{ParentInode: 1, Name: "unrelated.bin", Mode: 0644})
	if err != nil {
		t.Fatalf("CreateFile unrelated failed: %v", err)
	}
	unrelatedInode := unrelatedFile.GetInode().GetIno()

	writeDone := make(chan error, 1)
	go func() {
		_, _, _, err := volume.WriteFile(ctx, targetInode, 0, bytes.Repeat([]byte("X"), 200_000))
		writeDone <- err
	}()
	select {
	case <-gateEntered:
	case err := <-writeDone:
		t.Fatalf("WriteFile returned before upload blocked: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for upload gate")
	}

	// SetAttr on both an unrelated inode and the uploading inode must not block on object-store I/O.
	unrelatedMode := uint32(0600)
	if _, err := volume.SetAttr(ctx, unrelatedInode, &unrelatedMode, nil, nil, nil, false, nil, false, nil, false); err != nil {
		t.Fatalf("SetAttr on unrelated clean inode failed: %v", err)
	}
	targetMode := uint32(0640)
	if _, err := volume.SetAttr(ctx, targetInode, &targetMode, nil, nil, nil, false, nil, false, nil, false); err != nil {
		t.Fatalf("SetAttr on target inode during upload failed: %v", err)
	}

	release()
	if err := <-writeDone; err != nil {
		t.Fatalf("WriteFile failed: %v", err)
	}

	attr, err := volume.GetAttr(ctx, targetInode)
	if err != nil {
		t.Fatalf("GetAttr failed: %v", err)
	}
	if got := attr.GetInode().GetMode() & 0777; got != 0640 {
		t.Fatalf("GetAttr mode=%o, want 0640", got)
	}

	// Writing a file whose current timestamp is older than Inode.Ctime must not move ctime backwards.
	futureCtime := time.Now().Add(1 * time.Hour).UTC().Truncate(time.Nanosecond)
	if _, err := volume.SetAttr(ctx, unrelatedInode, nil, nil, nil, nil, false, nil, false, &futureCtime, false); err != nil {
		t.Fatalf("SetAttr future ctime failed: %v", err)
	}
	if _, _, _, err := volume.WriteFile(ctx, unrelatedInode, 0, []byte("small-write")); err != nil {
		t.Fatalf("WriteFile unrelated failed: %v", err)
	}
	afterInlineWrite, err := volume.GetAttr(ctx, unrelatedInode)
	if err != nil {
		t.Fatalf("GetAttr unrelated after inline write failed: %v", err)
	}
	if got := afterInlineWrite.GetInode().GetCtime().AsTime(); got.Before(futureCtime) {
		t.Fatalf("inline WriteFile regressed ctime: got %v, want >= %v", got, futureCtime)
	}
	if _, _, _, err := volume.WriteFile(ctx, unrelatedInode, 0, bytes.Repeat([]byte("B"), 8192)); err != nil {
		t.Fatalf("WriteFile chunked unrelated failed: %v", err)
	}
	afterChunkedWrite, err := volume.GetAttr(ctx, unrelatedInode)
	if err != nil {
		t.Fatalf("GetAttr unrelated after chunked write failed: %v", err)
	}
	if got := afterChunkedWrite.GetInode().GetCtime().AsTime(); got.Before(futureCtime) {
		t.Fatalf("chunked WriteFile regressed ctime: got %v, want >= %v", got, futureCtime)
	}
}
