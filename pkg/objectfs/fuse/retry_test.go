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
	"go/ast"
	"go/parser"
	"go/token"
	"net"
	"os"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/controller"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/controller/controllertest"
	"github.com/hanwen/go-fuse/v2/fuse"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

type retryFaultControllerServer struct {
	pb.ObjectFSControllerServer
	Server *controller.Server

	mu                sync.Mutex
	remainingFailures map[string]int
	alwaysFail        map[string]bool
	attempts          map[string]int
	applied           map[string]int
	mkdirRequestIDs   [][]byte
}

func newRetryFaultControllerServer(delegate *controller.Server) *retryFaultControllerServer {
	return &retryFaultControllerServer{
		ObjectFSControllerServer: delegate,
		Server:                   delegate,
		remainingFailures:        make(map[string]int),
		alwaysFail:               make(map[string]bool),
		attempts:                 make(map[string]int),
		applied:                  make(map[string]int),
	}
}

func (s *retryFaultControllerServer) setFailFirst(method string, count int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.remainingFailures[method] = count
}

func (s *retryFaultControllerServer) setAlwaysFail(method string, enabled bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.alwaysFail[method] = enabled
}

func (s *retryFaultControllerServer) counts(method string) (attempts, applied int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.attempts[method], s.applied[method]
}

func (s *retryFaultControllerServer) shouldFail(method string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.attempts[method]++
	if s.alwaysFail[method] {
		return true
	}
	if s.remainingFailures[method] > 0 {
		s.remainingFailures[method]--
		return true
	}
	s.applied[method]++
	return false
}

func (s *retryFaultControllerServer) Mkdir(ctx context.Context, request *pb.MkdirRequest) (*pb.MkdirResponse, error) {
	s.mu.Lock()
	s.mkdirRequestIDs = append(s.mkdirRequestIDs, append([]byte(nil), request.GetRequestId()...))
	s.mu.Unlock()
	if s.shouldFail("Mkdir") {
		return nil, status.Error(codes.Unavailable, "transient mkdir unavailable")
	}
	return s.ObjectFSControllerServer.Mkdir(ctx, request)
}

func (s *retryFaultControllerServer) GetAttr(ctx context.Context, request *pb.GetAttrRequest) (*pb.GetAttrResponse, error) {
	if s.shouldFail("GetAttr") {
		return nil, status.Error(codes.Unavailable, "controller unavailable")
	}
	return s.ObjectFSControllerServer.GetAttr(ctx, request)
}

func (s *retryFaultControllerServer) ReadFile(ctx context.Context, request *pb.ReadFileRequest) (*pb.ReadFileResponse, error) {
	if s.shouldFail("ReadFile") {
		return nil, status.Error(codes.Unavailable, "transient read unavailable")
	}
	return s.ObjectFSControllerServer.ReadFile(ctx, request)
}

func (s *retryFaultControllerServer) Fsync(ctx context.Context, request *pb.FsyncRequest) (*pb.FsyncResponse, error) {
	if s.shouldFail("Fsync") {
		return nil, status.Error(codes.Unavailable, "transient fsync unavailable")
	}
	return s.ObjectFSControllerServer.Fsync(ctx, request)
}

func startRetryFaultController(t *testing.T) (pb.ObjectFSControllerClient, *retryFaultControllerServer) {
	t.Helper()

	listener := bufconn.Listen(1024 * 1024)
	t.Cleanup(func() {
		if err := listener.Close(); err != nil {
			t.Errorf("close listener: %v", err)
		}
	})

	grpcServer := grpc.NewServer()
	wrapper := newRetryFaultControllerServer(controllertest.NewTestServer(nil))
	pb.RegisterObjectFSControllerServer(grpcServer, wrapper)

	serveDone := make(chan error, 1)
	go func() {
		serveDone <- grpcServer.Serve(listener)
	}()
	t.Cleanup(func() {
		grpcServer.Stop()
		if err := <-serveDone; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Errorf("grpcServer.Serve: %v", err)
		}
	})

	connection, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
			return listener.Dial()
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	t.Cleanup(func() {
		if err := connection.Close(); err != nil {
			t.Errorf("close connection: %v", err)
		}
	})

	return pb.NewObjectFSControllerClient(connection), wrapper
}

func TestFUSERetry_MkdirSucceedsAfterUnavailable(t *testing.T) {
	client, wrapper := startRetryFaultController(t)
	volumeID := "vol-retry-mkdir"
	controllertest.MustCreateVolume(t, wrapper.Server, volumeID)
	objectFS := NewObjectFS(client, volumeID, pb.WriteMode_FSYNC, NewNodeCache(1024*1024))

	wrapper.setFailFirst("Mkdir", 1)

	var entryOut fuse.EntryOut
	if fuseStatus := objectFS.Mkdir(nil, &fuse.MkdirIn{
		InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID},
		Mode:     0755,
	}, "retried-dir", &entryOut); fuseStatus != fuse.OK {
		t.Fatalf("Mkdir failed after transient Unavailable: %v", fuseStatus)
	}
	if entryOut.NodeId == 0 {
		t.Fatalf("Mkdir returned zero inode")
	}

	attempts, applied := wrapper.counts("Mkdir")
	if attempts != 2 || applied != 1 {
		t.Fatalf("Mkdir attempts=%d applied=%d, want 2 and 1", attempts, applied)
	}

	wrapper.mu.Lock()
	requestIDs := append([][]byte(nil), wrapper.mkdirRequestIDs...)
	wrapper.mu.Unlock()
	if len(requestIDs) != 2 {
		t.Fatalf("captured %d Mkdir request IDs, want 2", len(requestIDs))
	}
	if len(requestIDs[0]) == 0 || !bytes.Equal(requestIDs[0], requestIDs[1]) {
		t.Fatalf("Mkdir retries did not reuse the same request_id: %x vs %x", requestIDs[0], requestIDs[1])
	}

	readDirResponse, err := client.ReadDir(t.Context(), &pb.ReadDirRequest{
		VolumeId: volumeID,
		Inode:    fuse.FUSE_ROOT_ID,
	})
	if err != nil {
		t.Fatalf("ReadDir failed: %v", err)
	}
	if len(readDirResponse.GetEntries()) != 1 || readDirResponse.GetEntries()[0].GetName() != "retried-dir" {
		t.Fatalf("unexpected root entries: %v", readDirResponse.GetEntries())
	}
}

func TestFUSERetry_ReadSucceedsAfterUnavailable(t *testing.T) {
	client, wrapper := startRetryFaultController(t)
	volumeID := "vol-retry-read"
	controllertest.MustCreateVolume(t, wrapper.Server, volumeID)
	cache := NewNodeCache(1024 * 1024)
	objectFS := NewObjectFS(client, volumeID, pb.WriteMode_FSYNC, cache)

	var createOut fuse.CreateOut
	if fuseStatus := objectFS.Create(nil, &fuse.CreateIn{
		InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID},
		Mode:     0644,
	}, "read-target.txt", &createOut); fuseStatus != fuse.OK {
		t.Fatalf("Create failed: %v", fuseStatus)
	}
	fileInode := createOut.EntryOut.NodeId

	payload := []byte("hello retried read payload")
	written, fuseStatus := objectFS.Write(nil, &fuse.WriteIn{
		InHeader: fuse.InHeader{NodeId: fileInode},
		Offset:   0,
	}, payload)
	if fuseStatus != fuse.OK || int(written) != len(payload) {
		t.Fatalf("Write failed: written=%d status=%v", written, fuseStatus)
	}
	if fuseStatus := objectFS.Fsync(nil, &fuse.FsyncIn{InHeader: fuse.InHeader{NodeId: fileInode}}); fuseStatus != fuse.OK {
		t.Fatalf("Fsync failed: %v", fuseStatus)
	}

	// Clear cache so Read must issue a controller ReadFile RPC.
	cache.Clear()
	wrapper.setFailFirst("ReadFile", 1)

	buffer := make([]byte, len(payload))
	readResult, fuseStatus := objectFS.Read(nil, &fuse.ReadIn{
		InHeader: fuse.InHeader{NodeId: fileInode},
		Offset:   0,
		Size:     uint32(len(payload)),
	}, buffer)
	if fuseStatus != fuse.OK {
		t.Fatalf("Read failed after transient Unavailable: %v", fuseStatus)
	}
	got, fuseStatus := readResult.Bytes(buffer)
	if fuseStatus != fuse.OK {
		t.Fatalf("ReadResult.Bytes failed: %v", fuseStatus)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("Read returned %q, want %q", got, payload)
	}

	attempts, applied := wrapper.counts("ReadFile")
	if attempts != 2 || applied != 1 {
		t.Fatalf("ReadFile attempts=%d applied=%d, want 2 and 1", attempts, applied)
	}
}

func TestFUSERetry_FsyncSucceedsAfterUnavailable(t *testing.T) {
	client, wrapper := startRetryFaultController(t)
	volumeID := "vol-retry-fsync"
	controllertest.MustCreateVolume(t, wrapper.Server, volumeID)
	cache := NewNodeCache(1024 * 1024)
	objectFS := NewObjectFS(client, volumeID, pb.WriteMode_FSYNC, cache)

	var createOut fuse.CreateOut
	if fuseStatus := objectFS.Create(nil, &fuse.CreateIn{
		InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID},
		Mode:     0644,
	}, "fsync-target.txt", &createOut); fuseStatus != fuse.OK {
		t.Fatalf("Create failed: %v", fuseStatus)
	}
	fileInode := createOut.EntryOut.NodeId

	payload := []byte("hello retried fsync payload")
	written, fuseStatus := objectFS.Write(nil, &fuse.WriteIn{
		InHeader: fuse.InHeader{NodeId: fileInode},
		Offset:   0,
	}, payload)
	if fuseStatus != fuse.OK || int(written) != len(payload) {
		t.Fatalf("Write failed: written=%d status=%v", written, fuseStatus)
	}

	wrapper.setFailFirst("Fsync", 1)
	if fuseStatus := objectFS.Fsync(nil, &fuse.FsyncIn{InHeader: fuse.InHeader{NodeId: fileInode}}); fuseStatus != fuse.OK {
		t.Fatalf("Fsync failed after transient Unavailable: %v", fuseStatus)
	}

	attempts, applied := wrapper.counts("Fsync")
	if attempts != 2 || applied != 1 {
		t.Fatalf("Fsync attempts=%d applied=%d, want 2 and 1", attempts, applied)
	}

	readResponse, err := client.ReadFile(t.Context(), &pb.ReadFileRequest{
		VolumeId: volumeID,
		Inode:    fileInode,
		Offset:   0,
		Size:     int64(len(payload)),
	})
	if err != nil {
		t.Fatalf("ReadFile failed: %v", err)
	}
	if !bytes.Equal(readResponse.GetData(), payload) {
		t.Fatalf("controller ReadFile returned %q, want %q", readResponse.GetData(), payload)
	}
}

func TestFUSERetry_FsyncDirSucceedsAfterUnavailable(t *testing.T) {
	client, wrapper := startRetryFaultController(t)
	controllertest.MustCreateVolume(t, wrapper.Server, "vol-retry-fsyncdir")
	objectFS := NewObjectFS(client, "vol-retry-fsyncdir", pb.WriteMode_FSYNC, NewNodeCache(1024*1024))

	wrapper.setFailFirst("Fsync", 1)
	if fuseStatus := objectFS.FsyncDir(nil, &fuse.FsyncIn{InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID}}); fuseStatus != fuse.OK {
		t.Fatalf("FsyncDir failed after transient Unavailable: %v", fuseStatus)
	}

	attempts, applied := wrapper.counts("Fsync")
	if attempts != 2 || applied != 1 {
		t.Fatalf("FsyncDir attempts=%d applied=%d, want 2 and 1", attempts, applied)
	}
}

func TestFUSERetry_DeadlineReturnsEIOOnPersistentUnavailable(t *testing.T) {
	client, wrapper := startRetryFaultController(t)
	volumeID := "vol-retry-deadline"
	controllertest.MustCreateVolume(t, wrapper.Server, volumeID)
	deadline := 150 * time.Millisecond
	objectFS := NewObjectFSWithTimeout(client, volumeID, pb.WriteMode_FSYNC, NewNodeCache(1024*1024), deadline)

	// Establish the gRPC connection before enabling faults so the short
	// deadline covers only the retry loop.
	if _, err := client.ReadDir(t.Context(), &pb.ReadDirRequest{
		VolumeId: volumeID,
		Inode:    fuse.FUSE_ROOT_ID,
	}); err != nil {
		t.Fatalf("warm-up ReadDir failed: %v", err)
	}

	wrapper.setAlwaysFail("GetAttr", true)

	var attrOut fuse.AttrOut
	start := time.Now()
	fuseStatus := objectFS.GetAttr(nil, &fuse.GetAttrIn{InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID}}, &attrOut)
	elapsed := time.Since(start)

	if fuseStatus != fuse.Status(syscall.EIO) {
		t.Fatalf("GetAttr returned status %v, want EIO", fuseStatus)
	}
	if elapsed < 120*time.Millisecond || elapsed > 2*time.Second {
		t.Fatalf("GetAttr elapsed %v, want near %v deadline", elapsed, deadline)
	}
	attempts, applied := wrapper.counts("GetAttr")
	if attempts < 2 || applied != 0 {
		t.Fatalf("GetAttr attempts=%d applied=%d, want >=2 and 0", attempts, applied)
	}
}

func TestFUSEUnaryControllerCallsUseRetry(t *testing.T) {
	allowedStreamingCalls := map[string]bool{
		"GetBlob":     true,
		"WatchVolume": true,
	}

	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("read package directory: %v", err)
	}

	fileSet := token.NewFileSet()
	wrappedUnaryCalls := 0
	seenStreamingCalls := make(map[string]bool)

	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}

		parsedFile, err := parser.ParseFile(fileSet, name, nil, 0)
		if err != nil {
			t.Fatalf("parse %s: %v", name, err)
		}

		retryCallbacks := make(map[*ast.FuncLit]bool)
		ast.Inspect(parsedFile, func(node ast.Node) bool {
			call, ok := node.(*ast.CallExpr)
			if !ok {
				return true
			}
			selector, ok := call.Fun.(*ast.SelectorExpr)
			if !ok || selector.Sel.Name != "Retry" {
				return true
			}
			packageIdentifier, ok := selector.X.(*ast.Ident)
			if !ok || packageIdentifier.Name != "grpcutil" || len(call.Args) != 2 {
				return true
			}
			if callback, ok := call.Args[1].(*ast.FuncLit); ok {
				retryCallbacks[callback] = true
			}
			return true
		})

		var stack []ast.Node
		inRetryCallback := func() bool {
			for i := len(stack) - 1; i >= 0; i-- {
				if functionLiteral, ok := stack[i].(*ast.FuncLit); ok && retryCallbacks[functionLiteral] {
					return true
				}
			}
			return false
		}

		ast.Inspect(parsedFile, func(node ast.Node) bool {
			if node == nil {
				stack = stack[:len(stack)-1]
				return false
			}
			stack = append(stack, node)

			call, ok := node.(*ast.CallExpr)
			if !ok {
				return true
			}
			selector, ok := call.Fun.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			if !isControllerClientExpression(selector.X) {
				return true
			}

			method := selector.Sel.Name
			position := fileSet.Position(call.Pos())
			if allowedStreamingCalls[method] {
				seenStreamingCalls[method] = true
				if inRetryCallback() {
					t.Errorf("%s: streaming call %s should not be wrapped in grpcutil.Retry", position, method)
				}
				return true
			}

			if !inRetryCallback() {
				t.Errorf("%s: unary controller call %s is not wrapped in grpcutil.Retry", position, method)
				return true
			}
			if len(call.Args) < 2 {
				t.Errorf("%s: unary controller call %s has fewer than 2 arguments", position, method)
				return true
			}
			if _, ok := call.Args[1].(*ast.Ident); !ok {
				t.Errorf("%s: unary controller call %s must build its request once outside grpcutil.Retry", position, method)
				return true
			}
			wrappedUnaryCalls++
			return true
		})
	}

	if wrappedUnaryCalls < 30 {
		t.Fatalf("found only %d wrapped unary controller calls, expected at least 30", wrappedUnaryCalls)
	}
	for method := range allowedStreamingCalls {
		if !seenStreamingCalls[method] {
			t.Errorf("expected streaming call %s was not found in pkg/objectfs/fuse", method)
		}
	}
}

func isControllerClientExpression(expression ast.Expr) bool {
	switch typed := expression.(type) {
	case *ast.Ident:
		return typed.Name == "client"
	case *ast.SelectorExpr:
		return typed.Sel.Name == "client"
	default:
		return false
	}
}
