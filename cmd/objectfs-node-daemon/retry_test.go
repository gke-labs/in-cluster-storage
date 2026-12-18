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

package main

import (
	"bytes"
	"context"
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/controller"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/controller/controllertest"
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
	failForever       map[string]bool
	attempts          map[string]int
	applied           map[string]int
}

func newRetryFaultControllerServer(delegate *controller.Server) *retryFaultControllerServer {
	return &retryFaultControllerServer{
		ObjectFSControllerServer: delegate,
		Server:                   delegate,
		remainingFailures:        make(map[string]int),
		failForever:              make(map[string]bool),
		attempts:                 make(map[string]int),
		applied:                  make(map[string]int),
	}
}

func (s *retryFaultControllerServer) setFailFirst(method string, count int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.remainingFailures[method] = count
}

func (s *retryFaultControllerServer) setFailForever(method string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.failForever[method] = true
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
	if s.failForever[method] {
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
	if s.shouldFail("Mkdir") {
		return nil, status.Error(codes.Unavailable, "transient mkdir unavailable")
	}
	return s.ObjectFSControllerServer.Mkdir(ctx, request)
}

func (s *retryFaultControllerServer) CreateFile(ctx context.Context, request *pb.CreateFileRequest) (*pb.CreateFileResponse, error) {
	if s.shouldFail("CreateFile") {
		return nil, status.Error(codes.Unavailable, "transient create unavailable")
	}
	return s.ObjectFSControllerServer.CreateFile(ctx, request)
}

func (s *retryFaultControllerServer) WriteFile(ctx context.Context, request *pb.WriteFileRequest) (*pb.WriteFileResponse, error) {
	if s.shouldFail("WriteFile") {
		return nil, status.Error(codes.Unavailable, "transient write unavailable")
	}
	return s.ObjectFSControllerServer.WriteFile(ctx, request)
}

func (s *retryFaultControllerServer) Fsync(ctx context.Context, request *pb.FsyncRequest) (*pb.FsyncResponse, error) {
	if s.shouldFail("Fsync") {
		return nil, status.Error(codes.Unavailable, "transient fsync unavailable")
	}
	return s.ObjectFSControllerServer.Fsync(ctx, request)
}

func (s *retryFaultControllerServer) RenewExclusive(ctx context.Context, request *pb.RenewExclusiveRequest) (*pb.RenewExclusiveResponse, error) {
	if s.shouldFail("RenewExclusive") {
		return nil, status.Error(codes.Unavailable, "transient renew unavailable")
	}
	return s.ObjectFSControllerServer.RenewExclusive(ctx, request)
}

func (s *retryFaultControllerServer) ReleaseExclusive(ctx context.Context, request *pb.ReleaseExclusiveRequest) (*pb.ReleaseExclusiveResponse, error) {
	if s.shouldFail("ReleaseExclusive") {
		return nil, status.Error(codes.Unavailable, "transient release unavailable")
	}
	return s.ObjectFSControllerServer.ReleaseExclusive(ctx, request)
}

func startRetryFaultController(t *testing.T, extraDialOptions ...grpc.DialOption) (pb.ObjectFSControllerClient, *retryFaultControllerServer) {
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

	dialOptions := append([]grpc.DialOption{
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
			return listener.Dial()
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	}, extraDialOptions...)

	connection, err := grpc.NewClient("passthrough:///bufnet", dialOptions...)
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

func TestReplayOperations_RetriesUnavailable(t *testing.T) {
	ctx := t.Context()
	client, wrapper := startRetryFaultController(t)
	volumeID := "vol-retry-replay"
	controllertest.MustCreateVolume(t, wrapper.Server, volumeID)

	wrapper.setFailFirst("CreateFile", 1)
	wrapper.setFailFirst("Fsync", 1)

	operations := []FileOp{
		{Type: OpMkdir, Path: "dir", Parent: "", Name: "dir", Mode: 0755},
		{Type: OpCreateFile, Path: "dir/file.txt", Parent: "dir", Name: "file.txt", Mode: 0644, Data: []byte("hello ")},
		{Type: OpWriteFile, Path: "dir/file.txt", Offset: 6, Data: []byte("world")},
	}

	commitPosition, err := ReplayOperations(ctx, client, volumeID, operations)
	if err != nil {
		t.Fatalf("ReplayOperations failed after transient Unavailable: %v", err)
	}
	if commitPosition == 0 {
		t.Fatalf("ReplayOperations returned zero commit position")
	}

	if attempts, applied := wrapper.counts("Mkdir"); attempts != 1 || applied != 1 {
		t.Fatalf("Mkdir attempts=%d applied=%d, want 1 and 1", attempts, applied)
	}
	if attempts, applied := wrapper.counts("CreateFile"); attempts != 2 || applied != 1 {
		t.Fatalf("CreateFile attempts=%d applied=%d, want 2 and 1", attempts, applied)
	}
	if attempts, applied := wrapper.counts("WriteFile"); attempts != 1 || applied != 1 {
		t.Fatalf("WriteFile attempts=%d applied=%d, want 1 and 1", attempts, applied)
	}
	if attempts, applied := wrapper.counts("Fsync"); attempts != 4 || applied != 3 {
		t.Fatalf("Fsync attempts=%d applied=%d, want 4 and 3", attempts, applied)
	}

	dirResponse, err := client.Lookup(ctx, &pb.LookupRequest{VolumeId: volumeID, ParentInode: 1, Name: "dir"})
	if err != nil || dirResponse.GetError() != 0 {
		t.Fatalf("Lookup dir failed: err=%v code=%d", err, dirResponse.GetError())
	}
	fileResponse, err := client.Lookup(ctx, &pb.LookupRequest{
		VolumeId:    volumeID,
		ParentInode: dirResponse.GetAttr().GetInode().GetIno(),
		Name:        "file.txt",
	})
	if err != nil || fileResponse.GetError() != 0 {
		t.Fatalf("Lookup file.txt failed: err=%v code=%d", err, fileResponse.GetError())
	}
	readResponse, err := client.ReadFile(ctx, &pb.ReadFileRequest{
		VolumeId: volumeID,
		Inode:    fileResponse.GetAttr().GetInode().GetIno(),
		Offset:   0,
		Size:     11,
	})
	if err != nil || readResponse.GetError() != 0 {
		t.Fatalf("ReadFile failed: err=%v code=%d", err, readResponse.GetError())
	}
	if !bytes.Equal(readResponse.GetData(), []byte("hello world")) {
		t.Fatalf("ReadFile returned %q, want %q", readResponse.GetData(), "hello world")
	}
}

func TestExclusiveLocal_RetriesUnavailable(t *testing.T) {
	ctx := t.Context()
	client, wrapper := startRetryFaultController(t)
	volumeID := "vol-retry-exclusive"
	controllertest.MustCreateVolume(t, wrapper.Server, volumeID)
	targetPath := filepath.Join(t.TempDir(), "target")
	cacheDir := t.TempDir()
	volumeDir := filepath.Join(cacheDir, volumeID)
	lowerDir := filepath.Join(volumeDir, "lower")
	upperDir := filepath.Join(volumeDir, "upper")

	if err := os.MkdirAll(lowerDir, 0755); err != nil {
		t.Fatalf("mkdir lower: %v", err)
	}
	if err := os.MkdirAll(upperDir, 0755); err != nil {
		t.Fatalf("mkdir upper: %v", err)
	}
	if err := os.WriteFile(filepath.Join(upperDir, "note.txt"), []byte("saved"), 0644); err != nil {
		t.Fatalf("write upper file: %v", err)
	}

	if _, err := client.AcquireExclusive(ctx, &pb.AcquireExclusiveRequest{
		VolumeId: volumeID,
		NodeId:   "node-1",
		MountId:  targetPath,
	}); err != nil {
		t.Fatalf("AcquireExclusive failed: %v", err)
	}

	wrapper.setFailFirst("RenewExclusive", 1)
	wrapper.setFailFirst("ReleaseExclusive", 1)

	driver := &objectFSDriver{
		nodeID:   "node-1",
		cacheDir: cacheDir,
		client:   client,
		mounts:   make(map[string]*activeMount),
	}
	t.Cleanup(func() {
		if err := driver.Close(); err != nil {
			t.Errorf("driver.Close: %v", err)
		}
	})

	mountInfo := &activeMount{
		volumeID:  volumeID,
		mode:      "exclusive-local",
		volumeDir: volumeDir,
		mountID:   targetPath,
	}

	if _, err := driver.unpublishExclusiveLocal(ctx, &csi.NodeUnpublishVolumeRequest{
		VolumeId:   volumeID,
		TargetPath: targetPath,
	}, volumeID, volumeDir, mountInfo); err != nil {
		t.Fatalf("unpublishExclusiveLocal failed after transient Unavailable: %v", err)
	}

	if attempts, applied := wrapper.counts("RenewExclusive"); attempts != 2 || applied != 1 {
		t.Fatalf("RenewExclusive attempts=%d applied=%d, want 2 and 1", attempts, applied)
	}
	if attempts, applied := wrapper.counts("ReleaseExclusive"); attempts != 2 || applied != 1 {
		t.Fatalf("ReleaseExclusive attempts=%d applied=%d, want 2 and 1", attempts, applied)
	}

	holdResponse, err := client.GetExclusiveHold(ctx, &pb.GetExclusiveHoldRequest{VolumeId: volumeID})
	if err != nil {
		t.Fatalf("GetExclusiveHold failed: %v", err)
	}
	if holdResponse.GetHold() != nil {
		t.Fatalf("expected hold to be released, got %v", holdResponse.GetHold())
	}
}

func TestStartExclusiveLocalSync_PeriodicCheckpointBoundedOnUnavailable(t *testing.T) {
	interval := 120 * time.Millisecond

	var mu sync.Mutex
	var firstDeadline time.Time
	var secondDeadline time.Time
	var firstTickStart time.Time
	var secondTickStart time.Time
	var firstTickAttempts int
	var deadlineProblem string
	secondTickSeen := make(chan struct{})
	var signalOnce sync.Once

	interceptor := grpc.WithUnaryInterceptor(func(
		callCtx context.Context,
		method string,
		request, reply any,
		connection *grpc.ClientConn,
		invoker grpc.UnaryInvoker,
		options ...grpc.CallOption,
	) error {
		if strings.HasSuffix(method, "/CreateFile") {
			now := time.Now()
			deadline, hasDeadline := callCtx.Deadline()
			mu.Lock()
			if !hasDeadline {
				deadlineProblem = "periodic checkpoint CreateFile had no context deadline"
			} else if remaining := deadline.Sub(now); remaining > interval {
				deadlineProblem = "periodic checkpoint deadline exceeded interval"
			} else if firstDeadline.IsZero() {
				firstDeadline = deadline
				firstTickStart = now
				firstTickAttempts = 1
			} else if deadline.Equal(firstDeadline) {
				firstTickAttempts++
			} else if secondDeadline.IsZero() && deadline.After(firstDeadline) {
				secondDeadline = deadline
				secondTickStart = now
				signalOnce.Do(func() { close(secondTickSeen) })
			}
			mu.Unlock()
		}
		return invoker(callCtx, method, request, reply, connection, options...)
	})

	client, wrapper := startRetryFaultController(t, interceptor)
	wrapper.setFailForever("CreateFile")

	volumeID := "vol-periodic-bounded"
	controllertest.MustCreateVolume(t, wrapper.Server, volumeID)
	volumeDir := filepath.Join(t.TempDir(), volumeID)
	lowerDir := filepath.Join(volumeDir, "lower")
	upperDir := filepath.Join(volumeDir, "upper")
	if err := os.MkdirAll(lowerDir, 0755); err != nil {
		t.Fatalf("mkdir lower: %v", err)
	}
	if err := os.MkdirAll(upperDir, 0755); err != nil {
		t.Fatalf("mkdir upper: %v", err)
	}
	if err := os.WriteFile(filepath.Join(upperDir, "pending.txt"), []byte("data"), 0644); err != nil {
		t.Fatalf("write upper file: %v", err)
	}

	driver := &objectFSDriver{nodeID: "node-1"}
	watchCtx, watchCancel := context.WithCancel(t.Context())
	var syncGroup sync.WaitGroup
	defer func() {
		watchCancel()
		syncGroup.Wait()
	}()

	driver.startExclusiveLocalSync(watchCtx, &syncGroup, nil, nil, client, volumeID, volumeDir, lowerDir, upperDir, "/mnt/target", interval)

	select {
	case <-secondTickSeen:
	case <-time.After(3 * time.Second):
		t.Fatalf("periodic checkpoint did not finish its first tick and start the next tick within 3s")
	}

	watchCancel()
	syncGroup.Wait()

	mu.Lock()
	defer mu.Unlock()
	if deadlineProblem != "" {
		t.Fatalf("unexpected periodic checkpoint deadline: %s", deadlineProblem)
	}
	if firstTickAttempts < 2 {
		t.Fatalf("first periodic tick made %d CreateFile attempts, want at least 2 retries before deadline", firstTickAttempts)
	}
	if elapsed := secondTickStart.Sub(firstTickStart); elapsed < interval/2 || elapsed > 10*interval {
		t.Fatalf("elapsed time between first and second periodic ticks was %v, want bounded near %v", elapsed, interval)
	}
	if attempts, applied := wrapper.counts("CreateFile"); attempts < 3 || applied != 0 {
		t.Fatalf("CreateFile attempts=%d applied=%d, want >=3 attempts and 0 applied", attempts, applied)
	}
}

func TestNodeDaemonUnaryControllerCallsUseRetry(t *testing.T) {
	allowedUnwrappedCalls := map[string]bool{
		"WatchVolume":   true,
		"AckCheckpoint": true,
	}

	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("read package directory: %v", err)
	}

	fileSet := token.NewFileSet()
	wrappedUnaryCalls := 0
	seenUnwrappedCalls := make(map[string]bool)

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
			if !ok || !isControllerClientExpression(selector.X) {
				return true
			}

			method := selector.Sel.Name
			position := fileSet.Position(call.Pos())
			if allowedUnwrappedCalls[method] {
				seenUnwrappedCalls[method] = true
				if inRetryCallback() {
					t.Errorf("%s: call %s should not be wrapped in grpcutil.Retry", position, method)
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

	if wrappedUnaryCalls < 25 {
		t.Fatalf("found only %d wrapped unary controller calls, expected at least 25", wrappedUnaryCalls)
	}
	for method := range allowedUnwrappedCalls {
		if !seenUnwrappedCalls[method] {
			t.Errorf("expected unwrapped call %s was not found in cmd/objectfs-node-daemon", method)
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
