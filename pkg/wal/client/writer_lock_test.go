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

package client

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/wal/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/grpcutil"
	"github.com/gke-labs/in-cluster-storage/pkg/objectstore/inmemorystorage"
	"github.com/gke-labs/in-cluster-storage/pkg/wal/buffer/buffertest"
	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

type appendFuncServer struct {
	pb.WalBufferServer
	appendFunc func(pb.WalBuffer_AppendServer) error
	tailFunc   func(*pb.TailRequest, pb.WalBuffer_TailServer) error
}

func (s *appendFuncServer) Append(stream pb.WalBuffer_AppendServer) error {
	return s.appendFunc(stream)
}

func (s *appendFuncServer) Tail(request *pb.TailRequest, stream pb.WalBuffer_TailServer) error {
	if s.tailFunc != nil {
		return s.tailFunc(request, stream)
	}
	return s.WalBufferServer.Tail(request, stream)
}

type helloRecordingStream struct {
	pb.WalBuffer_AppendServer
	recorder *recordingBuffer
}

func (s *helloRecordingStream) Recv() (*pb.AppendRequest, error) {
	request, err := s.WalBuffer_AppendServer.Recv()
	if err == nil {
		if hello := request.GetHello(); hello != nil {
			s.recorder.mu.Lock()
			s.recorder.recordedIDs = append(s.recorder.recordedIDs, string(hello.GetClientId()))
			s.recorder.mu.Unlock()
		}
	}
	return request, err
}

func (s *helloRecordingStream) Send(response *pb.AppendResponse) error {
	if response.GetHelloAck() != nil && s.recorder.dropNextHelloAck.CompareAndSwap(true, false) {
		return status.Error(codes.Unavailable, "dropped HelloAck")
	}
	return s.WalBuffer_AppendServer.Send(response)
}

type recordingBuffer struct {
	clock            *buffertest.FakeClock
	dialOptions      []grpc.DialOption
	listener         *bufconn.Listener
	sessionEnded     chan struct{}
	failTailOnce     atomic.Bool
	dropNextHelloAck atomic.Bool

	mu          sync.Mutex
	recordedIDs []string
}

func (r *recordingBuffer) helloCount(clientID string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	count := 0
	for _, id := range r.recordedIDs {
		if id == clientID {
			count++
		}
	}
	return count
}

func (r *recordingBuffer) allIDs() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.recordedIDs...)
}

// serveWalBuffer serves an in-memory bufconn WalBufferServer delegating Append
// to appendFunc and optional Tail interception to tailFunc.
func serveWalBuffer(t *testing.T, base pb.WalBufferServer, appendFunc func(pb.WalBuffer_AppendServer) error, tailFunc func(*pb.TailRequest, pb.WalBuffer_TailServer) error) (*bufconn.Listener, []grpc.DialOption) {
	t.Helper()
	listener := bufconn.Listen(4 * 1024 * 1024)
	grpcServer := grpc.NewServer()
	pb.RegisterWalBufferServer(grpcServer, &appendFuncServer{WalBufferServer: base, appendFunc: appendFunc, tailFunc: tailFunc})
	go func() {
		if err := grpcServer.Serve(listener); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Errorf("bufconn grpcServer.Serve: %v", err)
		}
	}()
	t.Cleanup(func() {
		grpcServer.Stop()
		if err := listener.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			t.Errorf("bufconn listener.Close: %v", err)
		}
	})
	dialOptions := []grpc.DialOption{
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	}
	return listener, dialOptions
}

func serveAppendFunc(t *testing.T, appendFunc func(pb.WalBuffer_AppendServer) error) (*bufconn.Listener, []grpc.DialOption) {
	t.Helper()
	return serveWalBuffer(t, pb.UnimplementedWalBufferServer{}, appendFunc, nil)
}

func startRecordingBuffer(t *testing.T) *recordingBuffer {
	t.Helper()
	clock := buffertest.NewFakeClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	bufferTest, _ := buffertest.Start(t.Context(), t, buffertest.WithWriterLockGrace(15*time.Second), buffertest.WithClock(clock))
	recorder := &recordingBuffer{
		clock:        clock,
		sessionEnded: make(chan struct{}, 8),
	}
	recorder.listener, recorder.dialOptions = serveWalBuffer(t, bufferTest.Server, func(stream pb.WalBuffer_AppendServer) error {
		err := bufferTest.Server.Append(&helloRecordingStream{WalBuffer_AppendServer: stream, recorder: recorder})
		signalNonBlocking(recorder.sessionEnded)
		return err
	}, func(request *pb.TailRequest, stream pb.WalBuffer_TailServer) error {
		if recorder.failTailOnce.CompareAndSwap(true, false) {
			return status.Error(codes.Unavailable, "transient tail failure")
		}
		return bufferTest.Server.Tail(request, stream)
	})
	return recorder
}

func openTestStream(t *testing.T, streamID uuid.UUID, dialOptions []grpc.DialOption, extraOptions ...Option) Stream {
	t.Helper()
	options := append([]Option{WithDialOptions(dialOptions...), WithoutFsync()}, extraOptions...)
	stream, err := Open(t.Context(), t.TempDir(), streamID, "passthrough://bufnet", options...)
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	t.Cleanup(func() {
		if err := stream.Close(); err != nil {
			t.Errorf("stream.Close failed: %v", err)
		}
	})
	return stream
}

func appendAndWaitWitness(t *testing.T, stream Stream, payload string) {
	t.Helper()
	sequence, err := stream.Append(t.Context(), []byte(payload))
	if err != nil {
		t.Fatalf("Append(%q) failed: %v", payload, err)
	}
	if err := stream.Wait(t.Context(), sequence, Witness, false); err != nil {
		t.Fatalf("Wait(Witness) for %q failed: %v", payload, err)
	}
}

func sendHelloAck(stream pb.WalBuffer_AppendServer) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	return stream.Send(&pb.AppendResponse{Msg: &pb.AppendResponse_HelloAck{HelloAck: &pb.HelloAck{}}})
}

func TestWriterLock_TwoClientsReleaseOnCloseAndRefusalFailsAtOnce(t *testing.T) {
	recorder := startRecordingBuffer(t)
	streamID := uuid.New()
	streamA := openTestStream(t, streamID, recorder.dialOptions, WithClientID("client-A"))
	appendAndWaitWitness(t, streamA, "from-client-A")

	// Refused first Hello: Open returns at once, satisfies grpcutil.ResendDelay,
	// and sends exactly one Hello from client B.
	start := time.Now()
	_, err := Open(t.Context(), t.TempDir(), streamID, "passthrough://bufnet",
		WithDialOptions(recorder.dialOptions...), WithClientID("client-B"), WithoutFsync())
	if elapsed := time.Since(start); err == nil || elapsed >= 500*time.Millisecond {
		t.Fatalf("expected immediate refusal from client B Open, err=%v elapsed=%v", err, elapsed)
	}
	if status.Code(err) != codes.Unavailable || !strings.Contains(err.Error(), "held by another client") {
		t.Fatalf("expected Unavailable 'held by another client', got code=%v err=%v", status.Code(err), err)
	}
	if delay, resend := grpcutil.ResendDelay(err); !resend || delay <= 0 {
		t.Fatalf("expected grpcutil.ResendDelay true with positive delay, got delay=%v resend=%v err=%v", delay, resend, err)
	}
	if got := recorder.helloCount("client-B"); got != 1 {
		t.Fatalf("expected 1 Hello from refused client B, got %d", got)
	}

	// Client A closes synchronously, releasing the lock without reconnecting;
	// client B succeeds immediately without advancing the clock.
	if err := streamA.Close(); err != nil {
		t.Fatalf("client A Close failed: %v", err)
	}
	if got := recorder.helloCount("client-A"); got != 1 {
		t.Fatalf("expected no reconnect Hello from closed client A (want 1), got %d", got)
	}

	streamB := openTestStream(t, streamID, recorder.dialOptions, WithClientID("client-B"))
	appendAndWaitWitness(t, streamB, "from-client-B")
}

// newCuttableDialer returns dial options backed by listener together with cut
// (severing open connections and rejecting new dials) and resume functions.
func newCuttableDialer(t *testing.T, listener *bufconn.Listener) ([]grpc.DialOption, func(), func()) {
	t.Helper()
	var mu sync.Mutex
	var cut bool
	var connections []net.Conn
	dialOptions := []grpc.DialOption{
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
			mu.Lock()
			defer mu.Unlock()
			if cut {
				return nil, errors.New("connection cut")
			}
			connection, err := listener.Dial()
			if err == nil {
				connections = append(connections, connection)
			}
			return connection, err
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	}
	cutFunc := func() {
		mu.Lock()
		cut = true
		open := connections
		connections = nil
		mu.Unlock()
		for _, connection := range open {
			if err := connection.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
				t.Errorf("close cut connection: %v", err)
			}
		}
	}
	resumeFunc := func() {
		mu.Lock()
		cut = false
		mu.Unlock()
	}
	return dialOptions, cutFunc, resumeFunc
}

func TestWriterLock_CutConnectionIsNotRelease(t *testing.T) {
	recorder := startRecordingBuffer(t)
	dialOptionsA, cutA, _ := newCuttableDialer(t, recorder.listener)

	streamID := uuid.New()
	streamA := openTestStream(t, streamID, dialOptionsA, WithClientID("client-A"))
	appendAndWaitWitness(t, streamA, "before-cut")

	cutA()
	<-recorder.sessionEnded

	_, err := Open(t.Context(), t.TempDir(), streamID, "passthrough://bufnet",
		WithDialOptions(recorder.dialOptions...), WithClientID("client-B"), WithoutFsync())
	if status.Code(err) != codes.Unavailable || !strings.Contains(err.Error(), "reserved for its previous holder") {
		t.Fatalf("expected Unavailable grace-period refusal, got code=%v err=%v", status.Code(err), err)
	}
	if _, resend := grpcutil.ResendDelay(err); !resend {
		t.Fatalf("expected grpcutil.ResendDelay true for grace-period refusal, got err=%v", err)
	}

	recorder.clock.Advance(15 * time.Second)
	openTestStream(t, streamID, recorder.dialOptions, WithClientID("client-B"))
}

func TestWriterLock_DefaultClientIDSharedInProcess(t *testing.T) {
	recorder := startRecordingBuffer(t)
	streamID := uuid.New()
	openTestStream(t, streamID, recorder.dialOptions)
	openTestStream(t, streamID, recorder.dialOptions)

	recorded := recorder.allIDs()
	if len(recorded) != 2 || recorded[0] == "" || recorded[0] != recorded[1] {
		t.Fatalf("expected two handles to send the same non-empty default client ID, got %v", recorded)
	}
}

func TestOpen_SilentServerRespectsDeadline(t *testing.T) {
	_, dialOptions := serveAppendFunc(t, func(stream pb.WalBuffer_AppendServer) error {
		<-stream.Context().Done()
		return stream.Context().Err()
	})

	deadlineCtx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := Open(deadlineCtx, t.TempDir(), uuid.New(), "passthrough://bufnet", WithDialOptions(dialOptions...), WithoutFsync())
	if elapsed := time.Since(start); err == nil || elapsed >= 600*time.Millisecond {
		t.Fatalf("expected Open with 300ms deadline against silent server to fail within 600ms, err=%v elapsed=%v", err, elapsed)
	}
}

func TestClose_ReleaseTimeoutBoundsWait(t *testing.T) {
	_, dialOptions := serveAppendFunc(t, func(stream pb.WalBuffer_AppendServer) error {
		if err := sendHelloAck(stream); err != nil {
			return err
		}
		<-stream.Context().Done()
		return stream.Context().Err()
	})

	const testReleaseTimeout = 150 * time.Millisecond
	stream, err := openStream(t.Context(), t.TempDir(), uuid.New(), "passthrough://bufnet", testReleaseTimeout, WithDialOptions(dialOptions...), WithoutFsync())
	if err != nil {
		t.Fatalf("openStream failed: %v", err)
	}

	start := time.Now()
	if err := stream.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	if elapsed := time.Since(start); elapsed < testReleaseTimeout-30*time.Millisecond || elapsed >= time.Second {
		t.Fatalf("expected Close to wait ~%v then cancel, took %v", testReleaseTimeout, elapsed)
	}
}

func TestClose_StopsReconnectBackoff(t *testing.T) {
	var attempts atomic.Int32
	dropFirst := make(chan struct{})
	fourthFailed := make(chan struct{})
	_, dialOptions := serveAppendFunc(t, func(stream pb.WalBuffer_AppendServer) error {
		attempt := attempts.Add(1)
		if attempt == 1 {
			if err := sendHelloAck(stream); err != nil {
				return err
			}
			select {
			case <-dropFirst:
				return status.Error(codes.Unavailable, "transient drop")
			case <-stream.Context().Done():
				return stream.Context().Err()
			}
		}
		if attempt == 4 {
			close(fourthFailed)
		}
		return status.Error(codes.Unavailable, "still down")
	})

	stream, err := Open(t.Context(), t.TempDir(), uuid.New(), "passthrough://bufnet", WithDialOptions(dialOptions...), WithoutFsync())
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	close(dropFirst)
	<-fourthFailed
	time.Sleep(50 * time.Millisecond)

	start := time.Now()
	if err := stream.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	if elapsed := time.Since(start); elapsed >= 150*time.Millisecond {
		t.Fatalf("expected Close to interrupt reconnect backoff promptly, took %v", elapsed)
	}
	if got := attempts.Load(); got != 4 {
		t.Fatalf("expected no reconnect attempt after Close (want 4), got %d", got)
	}
}

// appendAndStartWait appends payload locally, starts a background Wait(Witness)
// for the new sequence, and waits until the waiter is registered on stream.
func appendAndStartWait(t *testing.T, stream Stream, payload string) <-chan error {
	t.Helper()
	sequence, err := stream.Append(t.Context(), []byte(payload))
	if err != nil {
		t.Fatalf("Append(%q) failed: %v", payload, err)
	}
	waitErrors := make(chan error, 1)
	go func() {
		waitErrors <- stream.Wait(t.Context(), sequence, Witness, false)
	}()
	implementation := stream.(*streamImpl)
	for start := time.Now(); ; {
		implementation.mu.RLock()
		waiting := len(implementation.waiters) > 0
		implementation.mu.RUnlock()
		if waiting {
			return waitErrors
		}
		if time.Since(start) > 2*time.Second {
			t.Fatal("timed out waiting for pending Wait to register")
		}
		time.Sleep(time.Millisecond)
	}
}

// awaitSignal waits up to timeout for signal to receive or close.
func awaitSignal(t *testing.T, signal <-chan struct{}, timeout time.Duration, what string) {
	t.Helper()
	select {
	case <-signal:
	case <-time.After(timeout):
		t.Fatalf("timed out waiting for %s", what)
	}
}

// awaitError waits up to timeout for an error value from errorsChan.
func awaitError(t *testing.T, errorsChan <-chan error, timeout time.Duration, what string) error {
	t.Helper()
	select {
	case err := <-errorsChan:
		return err
	case <-time.After(timeout):
		t.Fatalf("timed out waiting for %s", what)
		return nil
	}
}

func TestWriterLock_Lost(t *testing.T) {
	cases := []struct {
		name             string
		recordsByClientB int
		failFirstTail    bool
		dropNextHelloAck bool
	}{
		{name: "EqualHeads", recordsByClientB: 1},
		{name: "ServerHeadBeyond", recordsByClientB: 2},
		{name: "AfterTailError", recordsByClientB: 1, failFirstTail: true},
		{name: "AfterDroppedHelloAck", recordsByClientB: 1, dropNextHelloAck: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			recorder := startRecordingBuffer(t)
			dialOptionsA, cutA, resumeA := newCuttableDialer(t, recorder.listener)

			streamID := uuid.New()
			streamA := openTestStream(t, streamID, dialOptionsA, WithClientID("client-A"))
			implementationA := streamA.(*streamImpl)

			// Cut A synchronously before advancing the clock, then append record 1 locally.
			cutA()
			<-recorder.sessionEnded
			waitErrors := appendAndStartWait(t, streamA, "from-client-A-1")

			// After the 15s grace period, B writes recordsByClientB acknowledged records and closes.
			recorder.clock.Advance(15 * time.Second)
			streamB := openTestStream(t, streamID, recorder.dialOptions, WithClientID("client-B"))
			for i := 1; i <= tc.recordsByClientB; i++ {
				appendAndWaitWitness(t, streamB, fmt.Sprintf("from-client-B-%d", i))
			}
			if err := streamB.Close(); err != nil {
				t.Fatalf("client B Close failed: %v", err)
			}

			recorder.failTailOnce.Store(tc.failFirstTail)
			recorder.dropNextHelloAck.Store(tc.dropNextHelloAck)
			resumeA()

			if err := awaitError(t, waitErrors, 5*time.Second, "client A pending Wait"); !errors.Is(err, ErrWriterLockLost) {
				t.Fatalf("expected pending Wait to fail with ErrWriterLockLost, got: %v", err)
			}
			if degraded := streamA.Degraded(); !errors.Is(degraded, ErrWriterLockLost) {
				t.Fatalf("expected Degraded() to report ErrWriterLockLost, got: %v", degraded)
			}
			if _, err := streamA.Append(t.Context(), []byte("after-loss")); !errors.Is(err, ErrWriterLockLost) {
				t.Fatalf("expected Append after loss to fail with ErrWriterLockLost, got: %v", err)
			}
			if err := streamA.Flush(t.Context()); !errors.Is(err, ErrWriterLockLost) {
				t.Fatalf("expected Flush after loss to fail with ErrWriterLockLost, got: %v", err)
			}

			awaitSignal(t, implementationA.replicationDone, 2*time.Second, "client A replication loop exit")
			wantHellos := 2
			if tc.failFirstTail || tc.dropNextHelloAck {
				wantHellos = 3
				if recorder.failTailOnce.Load() || recorder.dropNextHelloAck.Load() {
					t.Fatal("expected injected fault to be triggered")
				}
			}
			if got := recorder.helloCount("client-A"); got != wantHellos {
				t.Fatalf("expected client A to stop after detecting loss (want %d Hellos), got %d", wantHellos, got)
			}

			// A half-closed its reconnect session, so C is granted without advancing the clock.
			streamC := openTestStream(t, streamID, recorder.dialOptions, WithClientID("client-C"))
			appendAndWaitWitness(t, streamC, "from-client-C")
		})
	}
}

func TestWriterLock_NotLostOnServerRestart(t *testing.T) {
	backend := inmemorystorage.New()
	dataDirectory := t.TempDir()
	handle1 := startBufferServerOnAddr(t, backend, dataDirectory, "127.0.0.1:0")

	streamA, err := Open(t.Context(), t.TempDir(), uuid.New(), handle1.addr, WithClientID("client-A"), WithoutFsync())
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	t.Cleanup(func() {
		if err := streamA.Close(); err != nil {
			t.Errorf("streamA.Close failed: %v", err)
		}
	})
	appendAndWaitWitness(t, streamA, "from-client-A-1")

	handle1.StopGraceful()
	waitErrors := appendAndStartWait(t, streamA, "from-client-A-2")

	startBufferServerOnAddr(t, backend, dataDirectory, handle1.addr)
	if err := awaitError(t, waitErrors, 5*time.Second, "client A pending Wait after restart"); err != nil {
		t.Fatalf("expected pending Wait to complete after server restart, got: %v", err)
	}
	if degraded := streamA.Degraded(); degraded != nil {
		t.Fatalf("expected stream A not degraded after server restart, got: %v", degraded)
	}
}

// serveTwoSessionBuffer starts a fake WalBuffer whose first Append session sends
// HelloAck{}, optionally acks one record, and drops when dropFirst is closed;
// subsequent sessions send HelloAck{WitnessAckedStreamSeq: secondWitnessHead}
// and run afterSecondHelloAck. Optional tailFunc handles Tail RPCs.
func serveTwoSessionBuffer(t *testing.T, ackOneRecordOnFirst bool, secondWitnessHead uint64, afterSecondHelloAck func(pb.WalBuffer_AppendServer) error, tailFunc func(*pb.TailRequest, pb.WalBuffer_TailServer) error) (chan struct{}, []grpc.DialOption) {
	t.Helper()
	var attempts atomic.Int32
	dropFirst := make(chan struct{})
	_, dialOptions := serveWalBuffer(t, pb.UnimplementedWalBufferServer{}, func(stream pb.WalBuffer_AppendServer) error {
		if _, err := stream.Recv(); err != nil {
			return err
		}
		if attempts.Add(1) == 1 {
			if err := stream.Send(&pb.AppendResponse{Msg: &pb.AppendResponse_HelloAck{HelloAck: &pb.HelloAck{}}}); err != nil {
				return err
			}
			if ackOneRecordOnFirst {
				request, err := stream.Recv()
				if err != nil {
					return err
				}
				if err := stream.Send(&pb.AppendResponse{Msg: &pb.AppendResponse_Ack{Ack: &pb.Ack{WitnessAckedStreamSeq: request.GetRecord().GetStreamSeq()}}}); err != nil {
					return err
				}
			}
			select {
			case <-dropFirst:
				return status.Error(codes.Unavailable, "transient drop")
			case <-stream.Context().Done():
				return stream.Context().Err()
			}
		}
		if err := stream.Send(&pb.AppendResponse{Msg: &pb.AppendResponse_HelloAck{HelloAck: &pb.HelloAck{WitnessAckedStreamSeq: secondWitnessHead}}}); err != nil {
			return err
		}
		return afterSecondHelloAck(stream)
	}, tailFunc)
	return dropFirst, dialOptions
}

// signalNonBlocking sends on a buffered notification channel if not already signaled.
func signalNonBlocking(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

func TestWriterLock_AppendDoesNotWaitWhileReverifying(t *testing.T) {
	tailEntered := make(chan struct{}, 1)
	releaseTail := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseTail) }) }
	t.Cleanup(release)

	dropFirst, dialOptions := serveTwoSessionBuffer(t, true, 1,
		func(stream pb.WalBuffer_AppendServer) error {
			for {
				request, err := stream.Recv()
				if err != nil {
					return nil
				}
				if request.GetRecord() != nil {
					t.Errorf("unexpected record sent after writer lock loss: seq=%d", request.GetRecord().GetStreamSeq())
				}
			}
		},
		func(_ *pb.TailRequest, stream pb.WalBuffer_TailServer) error {
			signalNonBlocking(tailEntered)
			select {
			case <-releaseTail:
			case <-stream.Context().Done():
				return stream.Context().Err()
			}
			return stream.Send(&pb.TailResponse{Record: &pb.LogRecord{StreamSeq: 1, Payload: []byte("from-client-B-1")}})
		},
	)

	stream := openTestStream(t, uuid.New(), dialOptions, WithClientID("client-A"))
	appendAndWaitWitness(t, stream, "from-client-A-1")
	close(dropFirst)
	awaitSignal(t, tailEntered, 5*time.Second, "reverifying Tail call")

	appendCtx, cancelAppend := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancelAppend()
	sequence2, err := stream.Append(appendCtx, []byte("during-reverify"))
	if err != nil || sequence2 != 2 {
		t.Fatalf("Append while reverifying: got (seq=%d, err=%v), want (2, nil)", sequence2, err)
	}
	release()

	waitCtx, cancelWait := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancelWait()
	if err := stream.Wait(waitCtx, sequence2, Witness, false); !errors.Is(err, ErrWriterLockLost) {
		t.Fatalf("expected Wait after lock loss to fail with ErrWriterLockLost, got: %v", err)
	}
}

func TestWriterLock_CloseAfterLossDoesNotWaitForReleaseTimeout(t *testing.T) {
	halfClosed := make(chan struct{}, 1)
	dropFirst, dialOptions := serveTwoSessionBuffer(t, false, 2, func(stream pb.WalBuffer_AppendServer) error {
		if _, err := stream.Recv(); errors.Is(err, io.EOF) {
			signalNonBlocking(halfClosed)
		}
		// Keep the stream open after CloseSend so Close must interrupt
		// releaseLostLock via s.closing instead of waiting out releaseTimeout.
		<-stream.Context().Done()
		return stream.Context().Err()
	}, nil)

	stream := openTestStream(t, uuid.New(), dialOptions, WithClientID("client-A"))
	close(dropFirst)
	awaitSignal(t, halfClosed, 5*time.Second, "client half-close after writer lock loss")

	start := time.Now()
	if err := stream.Close(); err != nil {
		t.Fatalf("Close after writer lock loss failed: %v", err)
	}
	if elapsed := time.Since(start); elapsed >= 500*time.Millisecond {
		t.Fatalf("expected Close after writer lock loss not to wait for releaseTimeout, took %v", elapsed)
	}
	if degraded := stream.Degraded(); !errors.Is(degraded, ErrWriterLockLost) {
		t.Fatalf("expected Degraded() after Close to report ErrWriterLockLost, got: %v", degraded)
	}
	if _, err := stream.Append(t.Context(), []byte("after-close")); !errors.Is(err, ErrClosed) {
		t.Fatalf("expected Append after Close to return ErrClosed, got: %v", err)
	}
}
