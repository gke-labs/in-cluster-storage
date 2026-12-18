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
	"github.com/gke-labs/in-cluster-storage/pkg/objectstore/inmemorystorage"
	"github.com/gke-labs/in-cluster-storage/pkg/wal/buffer/buffertest"
	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

// cuttableDialer wraps a bufconn.Listener so tests can sever active connections
// and block reconnects until Restore is called.
type cuttableDialer struct {
	listener *bufconn.Listener

	mu          sync.Mutex
	cut         bool
	connections []net.Conn
}

func newCuttableDialer(listener *bufconn.Listener) *cuttableDialer {
	return &cuttableDialer{listener: listener}
}

func (d *cuttableDialer) dialOptions() []grpc.DialOption {
	return []grpc.DialOption{
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
			d.mu.Lock()
			defer d.mu.Unlock()
			if d.cut {
				return nil, errors.New("connection cut")
			}
			connection, err := d.listener.Dial()
			if err == nil {
				d.connections = append(d.connections, connection)
			}
			return connection, err
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	}
}

func (d *cuttableDialer) Cut() {
	d.mu.Lock()
	d.cut = true
	connections := d.connections
	d.connections = nil
	d.mu.Unlock()
	for _, connection := range connections {
		_ = connection.Close()
	}
}

func (d *cuttableDialer) Restore() {
	d.mu.Lock()
	d.cut = false
	d.mu.Unlock()
}

// customBufferServer lets unit tests control Append, Tail, and Flush RPCs directly.
type customBufferServer struct {
	pb.UnimplementedWalBufferServer
	appendFunc func(pb.WalBuffer_AppendServer) error
	tailFunc   func(*pb.TailRequest, pb.WalBuffer_TailServer) error
	flushFunc  func(context.Context, *pb.FlushRequest) (*pb.FlushResponse, error)
}

func (s *customBufferServer) Append(stream pb.WalBuffer_AppendServer) error {
	return s.appendFunc(stream)
}

func (s *customBufferServer) Tail(req *pb.TailRequest, stream pb.WalBuffer_TailServer) error {
	if s.tailFunc != nil {
		return s.tailFunc(req, stream)
	}
	return status.Error(codes.Unimplemented, "unexpected Tail call")
}

func (s *customBufferServer) Flush(ctx context.Context, req *pb.FlushRequest) (*pb.FlushResponse, error) {
	if s.flushFunc != nil {
		return s.flushFunc(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "method Flush not implemented")
}

func serveCustomBuffer(t *testing.T, server *customBufferServer) (*bufconn.Listener, []grpc.DialOption) {
	t.Helper()
	listener := bufconn.Listen(4 * 1024 * 1024)
	grpcServer := grpc.NewServer()
	pb.RegisterWalBufferServer(grpcServer, server)
	go func() { _ = grpcServer.Serve(listener) }()
	t.Cleanup(func() {
		grpcServer.Stop()
		_ = listener.Close()
	})
	dialOptions := []grpc.DialOption{
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	}
	return listener, dialOptions
}

type dropHelloAckAppendServer struct {
	pb.WalBuffer_AppendServer
	dropFunc func(*pb.AppendResponse) error
}

func (s *dropHelloAckAppendServer) Send(resp *pb.AppendResponse) error {
	if s.dropFunc != nil {
		return s.dropFunc(resp)
	}
	return s.WalBuffer_AppendServer.Send(resp)
}

// realBufferHarness wraps an in-process wal/buffer server with a fake clock,
// session-end notifications, optional HelloAck dropping, and cuttable dialers.
type realBufferHarness struct {
	bufferTest       *buffertest.BufferTest
	clock            *buffertest.FakeClock
	listener         *bufconn.Listener
	dialOptions      []grpc.DialOption
	sessionEnded     chan struct{}
	droppedHelloAck  chan struct{}
	dropNextHelloAck atomic.Bool
	droppedCount     atomic.Int32
}

func startRealBufferHarness(t *testing.T, ctx context.Context, extraOptions ...buffertest.Option) *realBufferHarness {
	t.Helper()
	clock := buffertest.NewFakeClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	options := append([]buffertest.Option{
		buffertest.WithWriterLockGrace(15 * time.Second),
		buffertest.WithClock(clock),
	}, extraOptions...)
	bufferTest, _ := buffertest.Start(ctx, t, options...)

	harness := &realBufferHarness{
		bufferTest:      bufferTest,
		clock:           clock,
		sessionEnded:    make(chan struct{}, 8),
		droppedHelloAck: make(chan struct{}, 8),
	}
	harness.listener, harness.dialOptions = serveCustomBuffer(t, &customBufferServer{
		appendFunc: func(stream pb.WalBuffer_AppendServer) error {
			wrapped := &dropHelloAckAppendServer{
				WalBuffer_AppendServer: stream,
				dropFunc: func(resp *pb.AppendResponse) error {
					if resp.GetHelloAck() != nil && harness.dropNextHelloAck.CompareAndSwap(true, false) {
						harness.droppedCount.Add(1)
						select {
						case harness.droppedHelloAck <- struct{}{}:
						default:
						}
						return status.Error(codes.Unavailable, "simulated dropped HelloAck")
					}
					return stream.Send(resp)
				},
			}
			err := bufferTest.Server.Append(wrapped)
			select {
			case harness.sessionEnded <- struct{}{}:
			default:
			}
			return err
		},
		tailFunc:  bufferTest.Server.Tail,
		flushFunc: bufferTest.Server.Flush,
	})
	return harness
}

func (h *realBufferHarness) waitSessionEnded(t *testing.T, ctx context.Context) {
	t.Helper()
	select {
	case <-h.sessionEnded:
	case <-ctx.Done():
		t.Fatalf("timed out waiting for server session to end: %v", ctx.Err())
	}
}

func assertFencedError(t *testing.T, err error, streamID uuid.UUID) *FencedError {
	t.Helper()
	if err == nil {
		t.Fatalf("expected fenced error, got nil")
	}
	if !errors.Is(err, ErrFenced) {
		t.Fatalf("expected errors.Is(err, ErrFenced) to be true, got: %v", err)
	}
	var fencedErr *FencedError
	if !errors.As(err, &fencedErr) {
		t.Fatalf("expected errors.As(err, &fencedErr) to succeed, got: %v", err)
	}
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected gRPC status FailedPrecondition, got %v (err=%v)", status.Code(err), err)
	}
	if fencedErr.StreamID != streamID {
		t.Fatalf("FencedError.StreamID = %s, want %s", fencedErr.StreamID, streamID)
	}
	if fencedErr.WriterEpoch == 0 || fencedErr.AcceptedEpoch == 0 || fencedErr.WriterEpoch == fencedErr.AcceptedEpoch {
		t.Fatalf("unexpected FencedError epochs: writer=%d accepted=%d", fencedErr.WriterEpoch, fencedErr.AcceptedEpoch)
	}
	return fencedErr
}

func assertHandleTerminallyFenced(t *testing.T, ctx context.Context, stream Stream, streamID uuid.UUID, waitSeq uint64) *FencedError {
	t.Helper()
	impl := stream.(*streamImpl)
	select {
	case <-impl.replicationDone:
	case <-ctx.Done():
		t.Fatalf("replication loop did not exit after fencing: %v", ctx.Err())
	}

	if degraded := stream.Degraded(); degraded != nil {
		t.Fatalf("expected Degraded() == nil on fenced handle, got %v", degraded)
	}
	fencedFromStream := stream.Fenced()
	if fencedFromStream == nil {
		t.Fatalf("expected Fenced() != nil on fenced handle")
	}

	_, appendErr := stream.Append(ctx, []byte("post-fence-write"))
	fencedErr := assertFencedError(t, appendErr, streamID)
	if fencedFromStream != fencedErr {
		t.Fatalf("Fenced() = %v, want %v", fencedFromStream, fencedErr)
	}

	if waitErr := stream.Wait(ctx, waitSeq, Witness, false); !errors.Is(waitErr, ErrFenced) {
		t.Fatalf("expected post-fence Wait(%d) to fail with ErrFenced, got: %v", waitSeq, waitErr)
	}
	if flushErr := stream.Flush(ctx); !errors.Is(flushErr, ErrFenced) {
		t.Fatalf("expected post-fence Flush to fail with ErrFenced, got: %v", flushErr)
	}

	closeStart := time.Now()
	if err := stream.Close(); err != nil {
		t.Fatalf("Close on fenced handle failed: %v", err)
	}
	if elapsed := time.Since(closeStart); elapsed >= 500*time.Millisecond {
		t.Fatalf("Close on fenced handle waited too long (%v)", elapsed)
	}
	if afterClose := stream.Fenced(); afterClose != fencedErr {
		t.Fatalf("Fenced() after Close = %v, want %v", afterClose, fencedErr)
	}
	return fencedErr
}

func readStreamPayloads(t *testing.T, ctx context.Context, target string, dialOptions []grpc.DialOption, streamID uuid.UUID, expectedCount int) []string {
	t.Helper()
	tailCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	iter, err := TailStream(tailCtx, target, streamID, 0, WithDialOptions(dialOptions...))
	if err != nil {
		t.Fatalf("TailStream failed: %v", err)
	}
	var payloads []string
	for _, payload := range iter {
		payloads = append(payloads, string(payload))
		if len(payloads) == expectedCount {
			break
		}
	}
	return payloads
}

func TestOpen_ZeroEpochHelloAckFailsTerminally(t *testing.T) {
	var attempts atomic.Int32
	_, dialOptions := serveCustomBuffer(t, &customBufferServer{
		appendFunc: func(stream pb.WalBuffer_AppendServer) error {
			attempts.Add(1)
			if _, err := stream.Recv(); err != nil {
				return err
			}
			return stream.Send(&pb.AppendResponse{
				Msg: &pb.AppendResponse_HelloAck{
					HelloAck: &pb.HelloAck{Epoch: 0},
				},
			})
		},
	})

	start := time.Now()
	stream, err := Open(t.Context(), t.TempDir(), uuid.New(), "passthrough://bufnet",
		WithDialOptions(dialOptions...), WithoutFsync())
	elapsed := time.Since(start)
	if err == nil {
		_ = stream.Close()
		t.Fatal("expected Open to fail when HelloAck returns zero epoch")
	}
	if elapsed >= time.Second {
		t.Fatalf("expected Open to fail promptly on zero epoch, took %v (err=%v)", elapsed, err)
	}
	if !strings.Contains(err.Error(), "zero writer epoch") {
		t.Fatalf("expected error to mention zero writer epoch, got: %v", err)
	}
	if got := attempts.Load(); got != 1 {
		t.Fatalf("expected exactly 1 Hello attempt on zero-epoch refusal, got %d", got)
	}
}

func TestFencedErrorClassification(t *testing.T) {
	streamID := uuid.New()

	plainFailedPrecondition := status.Error(codes.FailedPrecondition, "unrelated precondition")
	if _, ok := fencedErrorFromStatus(plainFailedPrecondition); ok {
		t.Fatalf("plain FailedPrecondition without pb.Fenced detail must not match fencedErrorFromStatus")
	}
	if _, terminal := terminalRefusalError(plainFailedPrecondition); terminal {
		t.Fatalf("plain FailedPrecondition without pb.Fenced detail must not be classified as terminal")
	}

	st, err := status.New(codes.FailedPrecondition, "stale epoch").WithDetails(&pb.Fenced{
		StreamId:      streamID[:],
		WriterEpoch:   4,
		AcceptedEpoch: 9,
	})
	if err != nil {
		t.Fatalf("WithDetails failed: %v", err)
	}
	wrapped := fmt.Errorf("failed to receive HelloAck: %w", st.Err())
	terminalErr, terminal := terminalRefusalError(wrapped)
	if !terminal {
		t.Fatal("expected wrapped Fenced status to be classified as terminal")
	}
	fencedErr := assertFencedError(t, terminalErr, streamID)
	if fencedErr.WriterEpoch != 4 || fencedErr.AcceptedEpoch != 9 {
		t.Fatalf("got epochs (%d, %d), want (4, 9)", fencedErr.WriterEpoch, fencedErr.AcceptedEpoch)
	}
}

func TestReconnect_CarriesIssuedEpochAndValidatesInvariants(t *testing.T) {
	t.Run("confirmed_epoch_witness_ahead_of_local_is_terminal", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()

		streamID := uuid.New()
		var attempts, tailCalls atomic.Int32
		reconnectEpochs := make(chan uint64, 4)

		_, dialOptions := serveCustomBuffer(t, &customBufferServer{
			appendFunc: func(stream pb.WalBuffer_AppendServer) error {
				attempt := attempts.Add(1)
				req, err := stream.Recv()
				if err != nil {
					return err
				}
				hello := req.GetHello()
				if attempt == 1 {
					if hello.GetEpoch() != 0 {
						t.Errorf("first Hello sent epoch %d, want 0", hello.GetEpoch())
					}
					if err := stream.Send(&pb.AppendResponse{
						Msg: &pb.AppendResponse_HelloAck{HelloAck: &pb.HelloAck{Epoch: 7}},
					}); err != nil {
						return err
					}
					recReq, err := stream.Recv()
					if err != nil {
						return err
					}
					if err := stream.Send(&pb.AppendResponse{
						Msg: &pb.AppendResponse_Ack{Ack: &pb.Ack{WitnessAckedStreamSeq: recReq.GetRecord().GetStreamSeq()}},
					}); err != nil {
						return err
					}
					return status.Error(codes.Unavailable, "simulated disconnect")
				}

				reconnectEpochs <- hello.GetEpoch()
				if err := stream.Send(&pb.AppendResponse{
					Msg: &pb.AppendResponse_HelloAck{HelloAck: &pb.HelloAck{Epoch: 7, WitnessAckedStreamSeq: 5}},
				}); err != nil {
					return err
				}
				<-stream.Context().Done()
				return stream.Context().Err()
			},
			tailFunc: func(*pb.TailRequest, pb.WalBuffer_TailServer) error {
				tailCalls.Add(1)
				return status.Error(codes.Internal, "Tail must not be called on confirmed-epoch reconnect")
			},
		})

		stream := openTestStream(t, streamID, dialOptions, WithClientID("client-A"))
		appendAndWaitWitness(t, stream, "record-1")

		select {
		case gotEpoch := <-reconnectEpochs:
			if gotEpoch != 7 {
				t.Fatalf("reconnect Hello sent epoch %d, want 7", gotEpoch)
			}
		case <-ctx.Done():
			t.Fatalf("timed out waiting for reconnect Hello: %v", ctx.Err())
		}

		select {
		case <-stream.(*streamImpl).replicationDone:
		case <-ctx.Done():
			t.Fatalf("replication loop did not exit on confirmed-epoch invariant violation: %v", ctx.Err())
		}

		if localSeq, _, _ := stream.Watermarks(); localSeq != 1 {
			t.Fatalf("localSeq = %d, want 1 (must not adopt witnessHead=5 on confirmed epoch)", localSeq)
		}
		if got := tailCalls.Load(); got != 0 {
			t.Fatalf("Tail was called %d times on confirmed-epoch reconnect, want 0", got)
		}
		if _, err := stream.Append(ctx, []byte("after-violation")); err == nil || !strings.Contains(err.Error(), "invariant violation") {
			t.Fatalf("expected invariant violation error from Append, got: %v", err)
		}
		if got := attempts.Load(); got != 2 {
			t.Fatalf("expected replication loop to stop after 2 attempts, got %d", got)
		}
	})

	t.Run("confirmed_epoch_mismatch_is_terminal", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()

		streamID := uuid.New()
		var attempts atomic.Int32

		_, dialOptions := serveCustomBuffer(t, &customBufferServer{
			appendFunc: func(stream pb.WalBuffer_AppendServer) error {
				attempt := attempts.Add(1)
				req, err := stream.Recv()
				if err != nil {
					return err
				}
				if attempt == 1 {
					if err := stream.Send(&pb.AppendResponse{
						Msg: &pb.AppendResponse_HelloAck{HelloAck: &pb.HelloAck{Epoch: 7}},
					}); err != nil {
						return err
					}
					recReq, err := stream.Recv()
					if err != nil {
						return err
					}
					if err := stream.Send(&pb.AppendResponse{
						Msg: &pb.AppendResponse_Ack{Ack: &pb.Ack{WitnessAckedStreamSeq: recReq.GetRecord().GetStreamSeq()}},
					}); err != nil {
						return err
					}
					return status.Error(codes.Unavailable, "disconnect")
				}
				if req.GetHello().GetEpoch() != 7 {
					t.Errorf("reconnect Hello epoch = %d, want 7", req.GetHello().GetEpoch())
				}
				return stream.Send(&pb.AppendResponse{
					Msg: &pb.AppendResponse_HelloAck{HelloAck: &pb.HelloAck{Epoch: 8, WitnessAckedStreamSeq: 1}},
				})
			},
		})

		stream := openTestStream(t, streamID, dialOptions, WithClientID("client-A"))
		appendAndWaitWitness(t, stream, "record-1")

		select {
		case <-stream.(*streamImpl).replicationDone:
		case <-ctx.Done():
			t.Fatalf("replication loop did not exit on mismatched epoch: %v", ctx.Err())
		}
		if _, err := stream.Append(ctx, []byte("after-mismatch")); err == nil || !strings.Contains(err.Error(), "invariant violation") {
			t.Fatalf("expected invariant violation error from Append, got: %v", err)
		}
		if got := attempts.Load(); got != 2 {
			t.Fatalf("expected 2 attempts, got %d", got)
		}
	})

	t.Run("confirmed_epoch_reconnect_skips_tail_and_replays", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()

		streamID := uuid.New()
		var attempts, tailCalls atomic.Int32
		dropSession := make(chan struct{})

		_, dialOptions := serveCustomBuffer(t, &customBufferServer{
			appendFunc: func(stream pb.WalBuffer_AppendServer) error {
				attempt := attempts.Add(1)
				req, err := stream.Recv()
				if err != nil {
					return err
				}
				if attempt == 1 {
					if err := stream.Send(&pb.AppendResponse{
						Msg: &pb.AppendResponse_HelloAck{HelloAck: &pb.HelloAck{Epoch: 11}},
					}); err != nil {
						return err
					}
					recReq, err := stream.Recv()
					if err != nil {
						return err
					}
					if err := stream.Send(&pb.AppendResponse{
						Msg: &pb.AppendResponse_Ack{Ack: &pb.Ack{WitnessAckedStreamSeq: recReq.GetRecord().GetStreamSeq()}},
					}); err != nil {
						return err
					}
					<-dropSession
					return status.Error(codes.Unavailable, "disconnect")
				}

				if req.GetHello().GetEpoch() != 11 {
					t.Errorf("reconnect Hello epoch = %d, want 11", req.GetHello().GetEpoch())
				}
				if err := stream.Send(&pb.AppendResponse{
					Msg: &pb.AppendResponse_HelloAck{HelloAck: &pb.HelloAck{Epoch: 11, WitnessAckedStreamSeq: 1}},
				}); err != nil {
					return err
				}
				for {
					recReq, err := stream.Recv()
					if errors.Is(err, io.EOF) {
						return nil
					}
					if err != nil {
						return err
					}
					if err := stream.Send(&pb.AppendResponse{
						Msg: &pb.AppendResponse_Ack{Ack: &pb.Ack{WitnessAckedStreamSeq: recReq.GetRecord().GetStreamSeq()}},
					}); err != nil {
						return err
					}
				}
			},
			tailFunc: func(*pb.TailRequest, pb.WalBuffer_TailServer) error {
				tailCalls.Add(1)
				return status.Error(codes.Internal, "Tail must not be called on confirmed-epoch reconnect")
			},
		})

		stream := openTestStream(t, streamID, dialOptions, WithClientID("client-A"))
		appendAndWaitWitness(t, stream, "record-1")

		close(dropSession)
		seq2, err := stream.Append(ctx, []byte("record-2"))
		if err != nil {
			t.Fatalf("Append 2 failed: %v", err)
		}
		if err := stream.Wait(ctx, seq2, Witness, false); err != nil {
			t.Fatalf("Wait 2 failed: %v", err)
		}
		if got := tailCalls.Load(); got != 0 {
			t.Fatalf("Tail was called %d times on confirmed-epoch reconnect, want 0", got)
		}
	})
}

func TestFenced_SupersededWriterTakeover(t *testing.T) {
	cases := []struct {
		name           string
		writeInitialA  bool
		bWrites        []string
		closeBBeforeA  bool
		expectedStream []string
	}{
		{
			name:           "B_wrote_and_still_attached",
			writeInitialA:  true,
			bWrites:        []string{"from-B-2", "from-B-3"},
			closeBBeforeA:  false,
			expectedStream: []string{"from-A-1", "from-B-2", "from-B-3"},
		},
		{
			name:           "B_wrote_equal_heads_while_attached",
			writeInitialA:  false,
			bWrites:        []string{"from-B-1"},
			closeBBeforeA:  false,
			expectedStream: []string{"from-B-1"},
		},
		{
			name:           "B_wrote_and_closed",
			writeInitialA:  true,
			bWrites:        []string{"from-B-2"},
			closeBBeforeA:  true,
			expectedStream: []string{"from-A-1", "from-B-2"},
		},
		{
			name:           "B_wrote_nothing_and_released",
			writeInitialA:  true,
			bWrites:        nil,
			closeBBeforeA:  true,
			expectedStream: []string{"from-A-1"},
		},
		{
			name:           "B_wrote_nothing_and_still_attached",
			writeInitialA:  true,
			bWrites:        nil,
			closeBBeforeA:  false,
			expectedStream: []string{"from-A-1"},
		},
	}

	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()

			harness := startRealBufferHarness(t, ctx)
			dialerA := newCuttableDialer(harness.listener)

			streamID := uuid.New()
			streamA := openTestStream(t, streamID, dialerA.dialOptions(), WithClientID("client-A"))
			if testCase.writeInitialA {
				appendAndWaitWitness(t, streamA, "from-A-1")
			}

			dialerA.Cut()
			harness.waitSessionEnded(t, ctx)

			// While disconnected, A appends a local record and starts Wait(Witness).
			// For the equal-heads case this gives A localSeq=1 while B writes seq 1.
			unackedSeqA, err := streamA.Append(ctx, []byte("from-A-unacked"))
			if err != nil {
				t.Fatalf("A Append while disconnected failed: %v", err)
			}
			waitErrCh := make(chan error, 1)
			go func() {
				waitErrCh <- streamA.Wait(ctx, unackedSeqA, Witness, false)
			}()

			harness.clock.Advance(15 * time.Second)

			streamB := openTestStream(t, streamID, harness.dialOptions, WithClientID("client-B"))
			for _, payload := range testCase.bWrites {
				appendAndWaitWitness(t, streamB, payload)
			}
			if testCase.closeBBeforeA {
				if err := streamB.Close(); err != nil {
					t.Fatalf("B Close failed: %v", err)
				}
			}

			dialerA.Restore()

			select {
			case waitErr := <-waitErrCh:
				assertFencedError(t, waitErr, streamID)
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for A's pending Wait to fail with ErrFenced")
			}

			assertHandleTerminallyFenced(t, ctx, streamA, streamID, unackedSeqA)

			payloads := readStreamPayloads(t, ctx, "passthrough://bufnet", harness.dialOptions, streamID, len(testCase.expectedStream))
			if len(payloads) != len(testCase.expectedStream) {
				t.Fatalf("stream payloads = %v, want %v", payloads, testCase.expectedStream)
			}
			for i, want := range testCase.expectedStream {
				if payloads[i] != want {
					t.Fatalf("payload[%d] = %q, want %q (all=%v)", i, payloads[i], want, payloads)
				}
			}
		})
	}
}

func TestFenced_MidSessionSupersede(t *testing.T) {
	t.Run("idle_session_fenced_mid_session", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()

		bufferTest, _ := buffertest.Start(ctx, t, buffertest.WithWriterLockGrace(15*time.Second))
		streamID := uuid.New()

		streamA := openTestStream(t, streamID, bufferTest.DialOpts, WithClientID("shared-client"))
		appendAndWaitWitness(t, streamA, "from-A-1")

		streamB := openTestStream(t, streamID, bufferTest.DialOpts, WithClientID("shared-client"))
		appendAndWaitWitness(t, streamB, "from-B-2")

		assertHandleTerminallyFenced(t, ctx, streamA, streamID, 1)
	})

	t.Run("send_eof_delivers_fenced_status", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()

		bufferTest, _ := buffertest.Start(ctx, t, buffertest.WithWriterLockGrace(15*time.Second))
		streamID := uuid.New()

		streamA := openTestStream(t, streamID, bufferTest.DialOpts, WithClientID("shared-client"))
		appendAndWaitWitness(t, streamA, "from-A-1")

		streamB := openTestStream(t, streamID, bufferTest.DialOpts, WithClientID("shared-client"))

		var lastSeq uint64 = 1
		var fencedErr error
		for i := 0; i < 64; i++ {
			seq, err := streamA.Append(ctx, []byte(fmt.Sprintf("burst-%d", i)))
			if err != nil {
				fencedErr = err
				break
			}
			lastSeq = seq
		}
		if fencedErr == nil {
			fencedErr = streamA.Wait(ctx, lastSeq, Witness, false)
		}
		assertFencedError(t, fencedErr, streamID)
		assertHandleTerminallyFenced(t, ctx, streamA, streamID, lastSeq)

		appendAndWaitWitness(t, streamB, "from-B-2")
	})
}

func TestEpoch_NotFencedAcrossBufferRestartAndIdleEviction(t *testing.T) {
	t.Run("buffer_restart_same_data_dir", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()

		backend := inmemorystorage.New()
		dataDir := t.TempDir()

		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("reserve port: %v", err)
		}
		addr := listener.Addr().String()
		_ = listener.Close()

		handle1 := startBufferServerOnAddr(t, backend, dataDir, addr)
		streamID := uuid.New()
		streamA, err := Open(ctx, t.TempDir(), streamID, addr, WithClientID("client-A"), WithoutFsync())
		if err != nil {
			t.Fatalf("Open failed: %v", err)
		}
		defer func() {
			if err := streamA.Close(); err != nil {
				t.Errorf("streamA.Close failed: %v", err)
			}
		}()

		appendAndWaitWitness(t, streamA, "before-restart")
		handle1.StopGraceful()

		seq2, err := streamA.Append(ctx, []byte("during-restart"))
		if err != nil {
			t.Fatalf("Append during restart failed: %v", err)
		}

		handle2 := startBufferServerOnAddr(t, backend, dataDir, addr)
		defer handle2.StopGraceful()

		if err := streamA.Wait(ctx, seq2, Witness, false); err != nil {
			t.Fatalf("Wait(2) after buffer restart failed: %v", err)
		}
		appendAndWaitWitness(t, streamA, "after-restart")
	})

	t.Run("grace_expiry_and_idle_eviction", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()

		harness := startRealBufferHarness(t, ctx, buffertest.WithStreamSealInterval(20*time.Millisecond))
		dialerA := newCuttableDialer(harness.listener)

		streamID := uuid.New()
		streamA := openTestStream(t, streamID, dialerA.dialOptions(), WithClientID("client-A"))
		appendAndWaitWitness(t, streamA, "before-eviction")
		if err := streamA.Flush(ctx); err != nil {
			t.Fatalf("Flush failed: %v", err)
		}

		dialerA.Cut()
		harness.waitSessionEnded(t, ctx)

		harness.clock.Advance(30 * time.Second)
		deadline := time.Now().Add(5 * time.Second)
		for harness.bufferTest.Server.StreamCount() != 0 {
			if time.Now().After(deadline) {
				t.Fatalf("stream was not idle-evicted after grace expiry (StreamCount=%d)", harness.bufferTest.Server.StreamCount())
			}
			time.Sleep(15 * time.Millisecond)
		}

		dialerA.Restore()
		appendAndWaitWitness(t, streamA, "after-eviction")
	})
}

func TestEpoch_DroppedHelloAckBehavesCleanly(t *testing.T) {
	t.Run("initial_open_dropped_hello_ack", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()

		harness := startRealBufferHarness(t, ctx)
		harness.dropNextHelloAck.Store(true)

		streamA := openTestStream(t, uuid.New(), harness.dialOptions, WithClientID("client-A"))
		if got := harness.droppedCount.Load(); got != 1 {
			t.Fatalf("expected 1 dropped initial HelloAck, got %d", got)
		}
		appendAndWaitWitness(t, streamA, "after-initial-drop-1")
		appendAndWaitWitness(t, streamA, "after-initial-drop-2")
	})

	t.Run("reconnect_dropped_hello_ack_no_takeover", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()

		harness := startRealBufferHarness(t, ctx)
		dialerA := newCuttableDialer(harness.listener)

		streamA := openTestStream(t, uuid.New(), dialerA.dialOptions(), WithClientID("client-A"))
		appendAndWaitWitness(t, streamA, "record-1")

		harness.dropNextHelloAck.Store(true)
		dialerA.Cut()
		harness.waitSessionEnded(t, ctx)

		seq2, err := streamA.Append(ctx, []byte("record-2"))
		if err != nil {
			t.Fatalf("Append 2 failed: %v", err)
		}
		dialerA.Restore()

		if err := streamA.Wait(ctx, seq2, Witness, false); err != nil {
			t.Fatalf("Wait 2 after dropped reconnect HelloAck failed: %v", err)
		}
		if got := harness.droppedCount.Load(); got != 1 {
			t.Fatalf("expected 1 dropped reconnect HelloAck, got %d", got)
		}
	})

	t.Run("reconnect_dropped_hello_ack_then_takeover_fences_A", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()

		harness := startRealBufferHarness(t, ctx)
		dialerA := newCuttableDialer(harness.listener)

		streamID := uuid.New()
		streamA := openTestStream(t, streamID, dialerA.dialOptions(), WithClientID("client-A"))
		appendAndWaitWitness(t, streamA, "from-A-1")

		harness.dropNextHelloAck.Store(true)
		dialerA.Cut()
		harness.waitSessionEnded(t, ctx)

		dialerA.Restore()
		select {
		case <-harness.droppedHelloAck:
		case <-ctx.Done():
			t.Fatalf("timed out waiting for reconnect HelloAck to be dropped: %v", ctx.Err())
		}
		dialerA.Cut()
		harness.waitSessionEnded(t, ctx)

		harness.clock.Advance(15 * time.Second)
		streamB := openTestStream(t, streamID, harness.dialOptions, WithClientID("client-B"))
		appendAndWaitWitness(t, streamB, "from-B-2")

		unackedSeqA, err := streamA.Append(ctx, []byte("from-A-divergent-2"))
		if err != nil {
			t.Fatalf("A Append failed: %v", err)
		}
		waitErrCh := make(chan error, 1)
		go func() {
			waitErrCh <- streamA.Wait(ctx, unackedSeqA, Witness, false)
		}()

		dialerA.Restore()

		select {
		case waitErr := <-waitErrCh:
			assertFencedError(t, waitErr, streamID)
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for A's Wait to fail with ErrFenced")
		}
		assertHandleTerminallyFenced(t, ctx, streamA, streamID, unackedSeqA)

		payloads := readStreamPayloads(t, ctx, "passthrough://bufnet", harness.dialOptions, streamID, 2)
		if len(payloads) != 2 || payloads[0] != "from-A-1" || payloads[1] != "from-B-2" {
			t.Fatalf("stream payloads = %v, want [from-A-1 from-B-2]", payloads)
		}
	})
}
