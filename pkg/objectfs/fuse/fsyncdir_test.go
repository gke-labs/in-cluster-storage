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

package fuse

import (
	"bytes"
	"context"
	"errors"
	"net"
	"sync"
	"syscall"
	"testing"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	walpb "github.com/gke-labs/in-cluster-storage/pkg/api/wal/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/controller"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/controller/controllertest"
	"github.com/gke-labs/in-cluster-storage/pkg/wal/buffer/buffertest"
	walclient "github.com/gke-labs/in-cluster-storage/pkg/wal/client"
	"github.com/hanwen/go-fuse/v2/fuse"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

type gatedWalBufferClient struct {
	walpb.WalBufferClient
	mu            sync.Mutex
	gate          chan struct{}
	recordBlocked chan struct{}
	aborted       bool
}

func newGatedWalBufferClient(inner walpb.WalBufferClient) *gatedWalBufferClient {
	return &gatedWalBufferClient{WalBufferClient: inner, recordBlocked: make(chan struct{}, 1)}
}

func (client *gatedWalBufferClient) setHold(hold bool) {
	client.mu.Lock()
	var toClose chan struct{}
	if hold && client.gate == nil {
		client.gate = make(chan struct{})
	} else if !hold && client.gate != nil {
		toClose, client.gate = client.gate, nil
	}
	client.mu.Unlock()
	if toClose != nil {
		close(toClose)
	}
}

func (client *gatedWalBufferClient) abort() {
	client.mu.Lock()
	client.aborted = true
	toClose := client.gate
	client.gate = nil
	client.mu.Unlock()
	if toClose != nil {
		close(toClose)
	}
}

func (client *gatedWalBufferClient) Append(ctx context.Context, options ...grpc.CallOption) (grpc.BidiStreamingClient[walpb.AppendRequest, walpb.AppendResponse], error) {
	client.mu.Lock()
	aborted := client.aborted
	client.mu.Unlock()
	if aborted {
		return nil, status.Error(codes.Unavailable, "simulated controller crash")
	}
	stream, err := client.WalBufferClient.Append(ctx, options...)
	if err != nil {
		return nil, err
	}
	return &gatedAppendStream{BidiStreamingClient: stream, client: client}, nil
}

type gatedAppendStream struct {
	grpc.BidiStreamingClient[walpb.AppendRequest, walpb.AppendResponse]
	client *gatedWalBufferClient
}

func (stream *gatedAppendStream) Send(request *walpb.AppendRequest) error {
	if request.GetRecord() != nil {
		stream.client.mu.Lock()
		gate := stream.client.gate
		aborted := stream.client.aborted
		stream.client.mu.Unlock()
		if aborted {
			return status.Error(codes.Unavailable, "simulated controller crash")
		}
		if gate != nil {
			select {
			case stream.client.recordBlocked <- struct{}{}:
			default:
			}
			select {
			case <-gate:
			case <-stream.Context().Done():
				return stream.Context().Err()
			}
			stream.client.mu.Lock()
			aborted = stream.client.aborted
			stream.client.mu.Unlock()
			if aborted {
				return status.Error(codes.Unavailable, "simulated controller crash")
			}
		}
	}
	return stream.BidiStreamingClient.Send(request)
}

func newDurabilityController(t *testing.T, backend *controller.MemoryBackend, bufferTest *buffertest.BufferTest, walClient walpb.WalBufferClient, durability pb.MetadataDurability) (*controller.Server, func()) {
	t.Helper()
	server := controller.NewServer(backend,
		controller.WithServerWAL(t.TempDir(), bufferTest.Target, walclient.Witness),
		controller.WithServerWALClient(walClient),
		controller.WithServerWALDialOptions(bufferTest.DialOpts...),
		controller.WithServerMetadataDir(t.TempDir()),
		controller.WithServerWithoutFsync(),
		controller.WithServerMetadataDurability(durability),
	)
	if err := server.Start(t.Context()); err != nil {
		t.Fatalf("server.Start failed: %v", err)
	}
	closeServer := sync.OnceFunc(func() {
		if err := server.Close(); err != nil {
			t.Errorf("server.Close failed: %v", err)
		}
	})
	t.Cleanup(closeServer)
	return server, closeServer
}

func dialController(t *testing.T, server pb.ObjectFSControllerServer) (pb.ObjectFSControllerClient, func()) {
	t.Helper()
	listener := bufconn.Listen(1024 * 1024)
	grpcServer := grpc.NewServer()
	pb.RegisterObjectFSControllerServer(grpcServer, server)
	serveDone := make(chan error, 1)
	go func() { serveDone <- grpcServer.Serve(listener) }()

	connection, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("grpc.NewClient failed: %v", err)
	}
	stop := sync.OnceFunc(func() {
		if err := connection.Close(); err != nil {
			t.Errorf("connection.Close failed: %v", err)
		}
		grpcServer.Stop()
		if err := <-serveDone; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Errorf("grpcServer.Serve failed: %v", err)
		}
		if err := listener.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			t.Errorf("listener.Close failed: %v", err)
		}
	})
	t.Cleanup(stop)
	return pb.NewObjectFSControllerClient(connection), stop
}

func TestFsyncDir_BarrierModeRenameSurvivesControllerCrash(t *testing.T) {
	payload := []byte("atomic rename payload")

	runScenario := func(t *testing.T, volumeID string, syncDirectory bool) {
		ctx := t.Context()
		backend := controller.NewMemoryBackend()
		bufferTest, _ := buffertest.Start(ctx, t, buffertest.WithBackend(backend))
		gatedClient := newGatedWalBufferClient(bufferTest.Client)
		t.Cleanup(func() { gatedClient.setHold(false) })

		server1, closeServer1 := newDurabilityController(t, backend, bufferTest, gatedClient, pb.MetadataDurability_BARRIER)
		controllertest.MustCreateVolume(t, server1, volumeID)
		client1, stopTransport1 := dialController(t, server1)
		objectFS := NewObjectFS(client1, volumeID, pb.WriteMode_FSYNC, NewNodeCache(1024*1024))

		var directoryOut fuse.EntryOut
		if fuseStatus := objectFS.Mkdir(nil, &fuse.MkdirIn{InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID}, Mode: 0755}, "dir", &directoryOut); fuseStatus != fuse.OK {
			t.Fatalf("Mkdir failed: %v", fuseStatus)
		}
		directoryInode := directoryOut.NodeId

		var createOut fuse.CreateOut
		if fuseStatus := objectFS.Create(nil, &fuse.CreateIn{InHeader: fuse.InHeader{NodeId: directoryInode}, Mode: 0644}, "tmp.txt", &createOut); fuseStatus != fuse.OK {
			t.Fatalf("Create failed: %v", fuseStatus)
		}
		fileInode := createOut.EntryOut.NodeId
		if written, fuseStatus := objectFS.Write(nil, &fuse.WriteIn{InHeader: fuse.InHeader{NodeId: fileInode}}, payload); fuseStatus != fuse.OK || int(written) != len(payload) {
			t.Fatalf("Write failed: written=%d status=%v", written, fuseStatus)
		}
		if fuseStatus := objectFS.Fsync(nil, &fuse.FsyncIn{InHeader: fuse.InHeader{NodeId: fileInode}}); fuseStatus != fuse.OK {
			t.Fatalf("Fsync file failed: %v", fuseStatus)
		}

		// Hold WAL record replication so Rename returns in barrier mode before Witness durability.
		gatedClient.setHold(true)
		if fuseStatus := objectFS.Rename(nil, &fuse.RenameIn{InHeader: fuse.InHeader{NodeId: directoryInode}, Newdir: directoryInode}, "tmp.txt", "final.txt"); fuseStatus != fuse.OK {
			t.Fatalf("Rename failed: %v", fuseStatus)
		}
		select {
		case <-gatedClient.recordBlocked:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for rename WAL record to reach replication gate")
		}

		if syncDirectory {
			fsyncDirDone := make(chan fuse.Status, 1)
			go func() {
				fsyncDirDone <- objectFS.FsyncDir(nil, &fuse.FsyncIn{InHeader: fuse.InHeader{NodeId: directoryInode}})
			}()
			select {
			case earlyStatus := <-fsyncDirDone:
				t.Fatalf("FsyncDir returned before WAL replication completed: %v", earlyStatus)
			case <-time.After(50 * time.Millisecond):
			}

			gatedClient.setHold(false)
			select {
			case fuseStatus := <-fsyncDirDone:
				if fuseStatus != fuse.OK {
					t.Fatalf("FsyncDir failed: %v", fuseStatus)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for FsyncDir after releasing replication gate")
			}
		} else {
			// Crash while the rename record is still held back from the WAL buffer.
			gatedClient.abort()
		}

		// Drop controller 1 without clean stop and reload on controller 2 with fresh local WAL.
		stopTransport1()
		closeServer1()
		server2, _ := newDurabilityController(t, backend, bufferTest, bufferTest.Client, pb.MetadataDurability_BARRIER)

		lookupFinal, err := server2.Lookup(ctx, &pb.LookupRequest{VolumeId: volumeID, ParentInode: directoryInode, Name: "final.txt"})
		if err != nil {
			t.Fatalf("Lookup final.txt RPC failed: %v", err)
		}
		lookupTemporary, err := server2.Lookup(ctx, &pb.LookupRequest{VolumeId: volumeID, ParentInode: directoryInode, Name: "tmp.txt"})
		if err != nil {
			t.Fatalf("Lookup tmp.txt RPC failed: %v", err)
		}

		if !syncDirectory {
			if lookupFinal.GetError() != int32(syscall.ENOENT) {
				t.Fatalf("expected final.txt ENOENT after crash without FsyncDir, got errno=%d", lookupFinal.GetError())
			}
			if lookupTemporary.GetError() != 0 {
				t.Fatalf("expected tmp.txt to remain after crash without FsyncDir, got errno=%d", lookupTemporary.GetError())
			}
			return
		}

		if lookupFinal.GetError() != 0 {
			t.Fatalf("Lookup final.txt after reload failed: errno=%d", lookupFinal.GetError())
		}
		readResponse, err := server2.ReadFile(ctx, &pb.ReadFileRequest{VolumeId: volumeID, Inode: lookupFinal.GetAttr().GetInode().GetIno(), Size: int64(len(payload))})
		if err != nil || readResponse.GetError() != 0 || !bytes.Equal(readResponse.GetData(), payload) {
			t.Fatalf("ReadFile final.txt after reload: err=%v errno=%d data=%q", err, readResponse.GetError(), readResponse.GetData())
		}
		if lookupTemporary.GetError() != int32(syscall.ENOENT) {
			t.Fatalf("expected tmp.txt ENOENT after reload, got errno=%d", lookupTemporary.GetError())
		}
	}

	t.Run("without FsyncDir rename is lost", func(t *testing.T) {
		runScenario(t, "vol-fsyncdir-barrier-loss", false)
	})
	t.Run("with FsyncDir rename survives", func(t *testing.T) {
		runScenario(t, "vol-fsyncdir-barrier-survives", true)
	})
}

func TestFsyncDir_SendsRequestAndReturnsControllerStatus(t *testing.T) {
	const volumeID = "vol-fsyncdir-rpc"
	client, cleanup := createTestClient(t, volumeID)
	defer cleanup()

	recordingClient := &recordingControllerClient{ObjectFSControllerClient: client}
	objectFS := NewObjectFS(recordingClient, volumeID, pb.WriteMode_FSYNC, NewNodeCache(1024*1024))

	var directoryOut fuse.EntryOut
	if fuseStatus := objectFS.Mkdir(nil, &fuse.MkdirIn{InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID}, Mode: 0755}, "sub", &directoryOut); fuseStatus != fuse.OK {
		t.Fatalf("Mkdir failed: %v", fuseStatus)
	}
	if fuseStatus := objectFS.FsyncDir(nil, &fuse.FsyncIn{InHeader: fuse.InHeader{NodeId: directoryOut.NodeId}}); fuseStatus != fuse.OK {
		t.Fatalf("FsyncDir failed: %v", fuseStatus)
	}

	lastRequest := recordingClient.getLastRequest()
	if lastRequest == nil || lastRequest.GetVolumeId() != volumeID || lastRequest.GetInode() != directoryOut.NodeId || !lastRequest.GetBlocking() || lastRequest.GetTrigger() != pb.FsyncRequest_SYNC_TRIGGER_CLIENT_REQUEST {
		t.Fatalf("unexpected FsyncRequest: %+v", lastRequest)
	}
	if fuseStatus := objectFS.FsyncDir(nil, &fuse.FsyncIn{InHeader: fuse.InHeader{NodeId: 999999}}); fuseStatus != fuse.ENOENT {
		t.Fatalf("FsyncDir on missing inode returned %v, want ENOENT", fuseStatus)
	}
}

func TestFsyncDir_PerOperationModeReturnsPromptly(t *testing.T) {
	ctx := t.Context()
	backend := controller.NewMemoryBackend()
	bufferTest, _ := buffertest.Start(ctx, t, buffertest.WithBackend(backend))
	gatedClient := newGatedWalBufferClient(bufferTest.Client)
	t.Cleanup(func() { gatedClient.setHold(false) })

	server, _ := newDurabilityController(t, backend, bufferTest, gatedClient, pb.MetadataDurability_OPERATION)
	controllertest.MustCreateVolume(t, server, "vol-fsyncdir-operation")
	client, _ := dialController(t, server)
	objectFS := NewObjectFS(client, "vol-fsyncdir-operation", pb.WriteMode_FSYNC, NewNodeCache(1024*1024))

	var createOut fuse.CreateOut
	if fuseStatus := objectFS.Create(nil, &fuse.CreateIn{InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID}, Mode: 0644}, "before.txt", &createOut); fuseStatus != fuse.OK {
		t.Fatalf("Create failed: %v", fuseStatus)
	}
	if fuseStatus := objectFS.Rename(nil, &fuse.RenameIn{InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID}, Newdir: fuse.FUSE_ROOT_ID}, "before.txt", "after.txt"); fuseStatus != fuse.OK {
		t.Fatalf("Rename failed: %v", fuseStatus)
	}

	// Hold any future WAL records; Rename already waited for Witness in per-operation mode.
	gatedClient.setHold(true)
	done := make(chan fuse.Status, 1)
	go func() {
		done <- objectFS.FsyncDir(nil, &fuse.FsyncIn{InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID}})
	}()
	select {
	case fuseStatus := <-done:
		if fuseStatus != fuse.OK {
			t.Fatalf("FsyncDir in per-operation mode returned %v, want OK", fuseStatus)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("FsyncDir in per-operation mode did not return promptly")
	}
}
