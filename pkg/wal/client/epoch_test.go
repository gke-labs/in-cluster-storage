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
	"github.com/gke-labs/in-cluster-storage/pkg/wal/streamserver/streamservertest"
	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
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
		grpc.WithConnectParams(grpc.ConnectParams{
			Backoff: backoff.Config{
				BaseDelay:  20 * time.Millisecond,
				Multiplier: 1.5,
				MaxDelay:   100 * time.Millisecond,
			},
		}),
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

// customBufferServer lets unit tests control Append, Tail, Flush, and TrimStreamHistory RPCs directly.
type customBufferServer struct {
	pb.UnimplementedStreamServerServer
	appendFunc func(pb.StreamServer_AppendServer) error
	tailFunc   func(*pb.TailRequest, pb.StreamServer_TailServer) error
	flushFunc  func(context.Context, *pb.FlushRequest) (*pb.FlushResponse, error)
	trimFunc   func(context.Context, *pb.TrimStreamHistoryRequest) (*pb.TrimStreamHistoryResponse, error)
}

func (s *customBufferServer) Append(stream pb.StreamServer_AppendServer) error {
	return s.appendFunc(stream)
}

func (s *customBufferServer) Tail(req *pb.TailRequest, stream pb.StreamServer_TailServer) error {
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

func (s *customBufferServer) TrimStreamHistory(ctx context.Context, request *pb.TrimStreamHistoryRequest) (*pb.TrimStreamHistoryResponse, error) {
	if s.trimFunc != nil {
		return s.trimFunc(ctx, request)
	}
	return nil, status.Error(codes.Unimplemented, "method TrimStreamHistory not implemented")
}

func serveCustomBuffer(t *testing.T, server *customBufferServer) (*bufconn.Listener, []grpc.DialOption) {
	t.Helper()
	listener := bufconn.Listen(4 * 1024 * 1024)
	grpcServer := grpc.NewServer(grpcutil.ServerKeepaliveOptions()...)
	pb.RegisterStreamServerServer(grpcServer, server)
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
	pb.StreamServer_AppendServer
	dropFunc func(*pb.AppendResponse) error
}

func (s *dropHelloAckAppendServer) Send(resp *pb.AppendResponse) error {
	if s.dropFunc != nil {
		return s.dropFunc(resp)
	}
	return s.StreamServer_AppendServer.Send(resp)
}

// realBufferHarness wraps an in-process wal/buffer server with a fake clock,
// session-end notifications, optional HelloAck dropping, and cuttable dialers.
type realBufferHarness struct {
	bufferTest       *streamservertest.BufferTest
	clock            *streamservertest.FakeClock
	listener         *bufconn.Listener
	dialOptions      []grpc.DialOption
	sessionEnded     chan struct{}
	droppedHelloAck  chan struct{}
	dropNextHelloAck atomic.Bool
	onDropHelloAck   atomic.Pointer[func()]
	droppedCount     atomic.Int32
}

func startRealBufferHarness(t *testing.T, ctx context.Context, extraOptions ...streamservertest.Option) *realBufferHarness {
	t.Helper()
	clock := streamservertest.NewFakeClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	options := append([]streamservertest.Option{
		streamservertest.WithWriterLockGrace(15 * time.Second),
		streamservertest.WithClock(clock),
	}, extraOptions...)
	bufferTest, _ := streamservertest.Start(ctx, t, options...)

	harness := &realBufferHarness{
		bufferTest:      bufferTest,
		clock:           clock,
		sessionEnded:    make(chan struct{}, 8),
		droppedHelloAck: make(chan struct{}, 8),
	}
	harness.listener, harness.dialOptions = serveCustomBuffer(t, &customBufferServer{
		appendFunc: func(stream pb.StreamServer_AppendServer) error {
			wrapped := &dropHelloAckAppendServer{
				StreamServer_AppendServer: stream,
				dropFunc: func(resp *pb.AppendResponse) error {
					if resp.GetHelloAck() != nil && harness.dropNextHelloAck.CompareAndSwap(true, false) {
						harness.droppedCount.Add(1)
						if onDrop := harness.onDropHelloAck.Swap(nil); onDrop != nil {
							(*onDrop)()
						}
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
		trimFunc:  bufferTest.Server.TrimStreamHistory,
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

func assertNotLeaderError(t *testing.T, err error, streamID uuid.UUID) *NotLeaderError {
	t.Helper()
	if err == nil {
		t.Fatalf("expected not-leader error, got nil")
	}
	if !errors.Is(err, ErrNotLeader) {
		t.Fatalf("expected errors.Is(err, ErrNotLeader) to be true, got: %v", err)
	}
	var notLeaderError *NotLeaderError
	if !errors.As(err, &notLeaderError) {
		t.Fatalf("expected errors.As(err, &notLeaderError) to succeed, got: %v", err)
	}
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected gRPC status FailedPrecondition, got %v (err=%v)", status.Code(err), err)
	}
	if notLeaderError.StreamID != streamID {
		t.Fatalf("NotLeaderError.StreamID = %s, want %s", notLeaderError.StreamID, streamID)
	}
	if notLeaderError.WriterEpoch == 0 || notLeaderError.AcceptedEpoch == 0 || notLeaderError.WriterEpoch == notLeaderError.AcceptedEpoch {
		t.Fatalf("unexpected NotLeaderError epochs: writer=%d accepted=%d", notLeaderError.WriterEpoch, notLeaderError.AcceptedEpoch)
	}
	return notLeaderError
}

func assertHandleTerminallyNotLeader(t *testing.T, ctx context.Context, stream Stream, streamID uuid.UUID, waitSeq uint64) *NotLeaderError {
	t.Helper()
	impl := stream.(*streamImpl)
	select {
	case <-impl.replicationDone:
	case <-ctx.Done():
		t.Fatalf("replication loop did not exit after losing leadership: %v", ctx.Err())
	}

	if degraded := stream.Degraded(); degraded != nil {
		t.Fatalf("expected Degraded() == nil on superseded handle, got %v", degraded)
	}
	lostLeadershipFromStream := stream.LostLeadership()
	if lostLeadershipFromStream == nil {
		t.Fatalf("expected LostLeadership() != nil on handle that lost leadership")
	}

	_, appendErr := stream.Append(ctx, []byte("post-takeover-write"))
	notLeaderError := assertNotLeaderError(t, appendErr, streamID)
	if lostLeadershipFromStream != notLeaderError {
		t.Fatalf("LostLeadership() = %v, want %v", lostLeadershipFromStream, notLeaderError)
	}

	if _, witnessWatermark, _ := stream.Watermarks(); witnessWatermark > 0 {
		if waitErr := stream.Wait(ctx, witnessWatermark, Witness, false); waitErr != nil {
			t.Fatalf("expected post-takeover Wait(%d, Witness) to succeed for already-witnessed sequence, got: %v", witnessWatermark, waitErr)
		}
	}
	if waitErr := stream.Wait(ctx, waitSeq, Witness, false); !errors.Is(waitErr, ErrNotLeader) {
		t.Fatalf("expected post-takeover Wait(%d) to fail with ErrNotLeader, got: %v", waitSeq, waitErr)
	}
	if flushErr := stream.Flush(ctx); !errors.Is(flushErr, ErrNotLeader) {
		t.Fatalf("expected post-takeover Flush to fail with ErrNotLeader, got: %v", flushErr)
	}

	closeStart := time.Now()
	if err := stream.Close(); err != nil {
		t.Fatalf("Close on superseded handle failed: %v", err)
	}
	if elapsed := time.Since(closeStart); elapsed >= impl.releaseTimeout {
		t.Fatalf("Close on superseded handle waited for releaseTimeout (%v >= %v)", elapsed, impl.releaseTimeout)
	}
	if afterClose := stream.LostLeadership(); afterClose != notLeaderError {
		t.Fatalf("LostLeadership() after Close = %v, want %v", afterClose, notLeaderError)
	}
	return notLeaderError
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
		appendFunc: func(stream pb.StreamServer_AppendServer) error {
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

func TestNotLeaderErrorClassification(t *testing.T) {
	streamID := uuid.New()

	plainFailedPrecondition := status.Error(codes.FailedPrecondition, "unrelated precondition")
	if _, ok := notLeaderErrorFromStatus(plainFailedPrecondition); ok {
		t.Fatalf("plain FailedPrecondition without pb.NotLeader detail must not match notLeaderErrorFromStatus")
	}
	if _, terminal := terminalRefusalError(plainFailedPrecondition); terminal {
		t.Fatalf("plain FailedPrecondition without pb.NotLeader detail must not be classified as terminal")
	}

	st, err := status.New(codes.FailedPrecondition, "stale epoch").WithDetails(&pb.NotLeader{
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
		t.Fatal("expected wrapped NotLeader status to be classified as terminal")
	}
	notLeaderError := assertNotLeaderError(t, terminalErr, streamID)
	if notLeaderError.WriterEpoch != 4 || notLeaderError.AcceptedEpoch != 9 {
		t.Fatalf("got epochs (%d, %d), want (4, 9)", notLeaderError.WriterEpoch, notLeaderError.AcceptedEpoch)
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
			appendFunc: func(stream pb.StreamServer_AppendServer) error {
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
			tailFunc: func(*pb.TailRequest, pb.StreamServer_TailServer) error {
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
		if err := stream.Wait(ctx, 1, Witness, false); err == nil || !strings.Contains(err.Error(), "invariant violation") {
			t.Fatalf("expected invariant violation error from Wait on non-leadership refusal, got: %v", err)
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
			appendFunc: func(stream pb.StreamServer_AppendServer) error {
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
			appendFunc: func(stream pb.StreamServer_AppendServer) error {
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
			tailFunc: func(*pb.TailRequest, pb.StreamServer_TailServer) error {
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

func TestNotLeader_SupersededWriterTakeover(t *testing.T) {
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
				assertNotLeaderError(t, waitErr, streamID)
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for A's pending Wait to fail with ErrNotLeader")
			}

			assertHandleTerminallyNotLeader(t, ctx, streamA, streamID, unackedSeqA)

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

func TestNotLeader_MidSessionSupersede(t *testing.T) {
	t.Run("idle_session_superseded_mid_session", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()

		bufferTest, _ := streamservertest.Start(ctx, t, streamservertest.WithWriterLockGrace(15*time.Second))
		streamID := uuid.New()

		streamA := openTestStream(t, streamID, bufferTest.DialOpts, WithClientID("shared-client"))
		appendAndWaitWitness(t, streamA, "from-A-1")

		streamB := openTestStream(t, streamID, bufferTest.DialOpts, WithClientID("shared-client"))
		appendAndWaitWitness(t, streamB, "from-B-2")

		assertHandleTerminallyNotLeader(t, ctx, streamA, streamID, 2)
	})

	t.Run("send_eof_delivers_not_leader_status", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()

		bufferTest, _ := streamservertest.Start(ctx, t, streamservertest.WithWriterLockGrace(15*time.Second))
		streamID := uuid.New()

		streamA := openTestStream(t, streamID, bufferTest.DialOpts, WithClientID("shared-client"))
		appendAndWaitWitness(t, streamA, "from-A-1")

		streamB := openTestStream(t, streamID, bufferTest.DialOpts, WithClientID("shared-client"))

		var lastSeq uint64 = 1
		var notLeaderError error
		for i := 0; i < 64; i++ {
			seq, err := streamA.Append(ctx, []byte(fmt.Sprintf("burst-%d", i)))
			if err != nil {
				notLeaderError = err
				break
			}
			lastSeq = seq
		}
		if notLeaderError == nil {
			notLeaderError = streamA.Wait(ctx, lastSeq, Witness, false)
		}
		assertNotLeaderError(t, notLeaderError, streamID)
		_, witnessWatermark, _ := streamA.Watermarks()
		unwitnessedSeq := max(lastSeq, witnessWatermark+1)
		assertHandleTerminallyNotLeader(t, ctx, streamA, streamID, unwitnessedSeq)

		appendAndWaitWitness(t, streamB, "from-B-2")
	})
}

func TestWait_AfterLostLeadership(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	harness := startRealBufferHarness(t, ctx)
	dialerA := newCuttableDialer(harness.listener)

	streamID := uuid.New()
	streamA := openTestStream(t, streamID, dialerA.dialOptions(), WithClientID("client-A"))

	// seq 1 reaches Permanent, seq 2 reaches Witness only, seq 3 is Local only.
	const (
		seq1 uint64 = 1
		seq2 uint64 = 2
	)
	appendAndWaitWitness(t, streamA, "permanent-1")
	if err := streamA.Flush(ctx); err != nil {
		t.Fatalf("Flush(seq1) failed: %v", err)
	}
	appendAndWaitWitness(t, streamA, "witness-2")

	dialerA.Cut()
	harness.waitSessionEnded(t, ctx)

	seq3, err := streamA.Append(ctx, []byte("local-3"))
	if err != nil {
		t.Fatalf("Append(seq3) while disconnected failed: %v", err)
	}

	harness.clock.Advance(15 * time.Second)
	streamB := openTestStream(t, streamID, harness.dialOptions, WithClientID("client-B"))
	appendAndWaitWitness(t, streamB, "from-B-3")

	dialerA.Restore()
	select {
	case <-streamA.(*streamImpl).replicationDone:
	case <-ctx.Done():
		t.Fatalf("replication loop did not exit after losing leadership: %v", ctx.Err())
	}

	if streamA.LostLeadership() == nil {
		t.Fatal("expected streamA.LostLeadership() != nil")
	}
	localWatermark, witnessWatermark, permanentWatermark := streamA.Watermarks()
	if localWatermark != seq3 || witnessWatermark != seq2 || permanentWatermark != seq1 {
		t.Fatalf("watermarks = (%d, %d, %d), want (%d, %d, %d)",
			localWatermark, witnessWatermark, permanentWatermark, seq3, seq2, seq1)
	}

	for _, testCase := range []struct {
		name          string
		sequence      uint64
		level         Level
		requestFlush  bool
		wantNotLeader bool
	}{
		{name: "permanent_seq_local", sequence: seq1, level: Local},
		{name: "permanent_seq_witness", sequence: seq1, level: Witness},
		{name: "permanent_seq_permanent", sequence: seq1, level: Permanent},
		{name: "permanent_seq_permanent_request_flush", sequence: seq1, level: Permanent, requestFlush: true},
		{name: "witness_seq_local", sequence: seq2, level: Local},
		{name: "witness_seq_witness", sequence: seq2, level: Witness},
		{name: "witness_seq_permanent_fails", sequence: seq2, level: Permanent, wantNotLeader: true},
		{name: "local_seq_local", sequence: seq3, level: Local},
		{name: "local_seq_witness_fails", sequence: seq3, level: Witness, wantNotLeader: true},
		{name: "local_seq_permanent_fails", sequence: seq3, level: Permanent, wantNotLeader: true},
		{name: "beyond_local_local_fails", sequence: seq3 + 1, level: Local, wantNotLeader: true},
		{name: "beyond_local_witness_fails", sequence: seq3 + 1, level: Witness, wantNotLeader: true},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			waitError := streamA.Wait(ctx, testCase.sequence, testCase.level, testCase.requestFlush)
			if testCase.wantNotLeader {
				assertNotLeaderError(t, waitError, streamID)
			} else if waitError != nil {
				t.Fatalf("Wait(%d, %s, requestFlush=%v) = %v, want nil",
					testCase.sequence, testCase.level, testCase.requestFlush, waitError)
			}
		})
	}

	if err := streamA.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	for _, level := range []Level{Local, Witness, Permanent} {
		if waitError := streamA.Wait(ctx, seq1, level, false); !errors.Is(waitError, ErrClosed) {
			t.Fatalf("Wait(%d, %s) after Close = %v, want ErrClosed", seq1, level, waitError)
		}
	}
}

func TestEpoch_LeadershipRetainedAcrossBufferRestartAndIdleEviction(t *testing.T) {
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

		harness := startRealBufferHarness(t, ctx, streamservertest.WithStreamSealInterval(20*time.Millisecond))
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
		streamA.(*streamImpl).grpcConn.ResetConnectBackoff()

		if err := streamA.Wait(ctx, seq2, Witness, false); err != nil {
			t.Fatalf("Wait 2 after dropped reconnect HelloAck failed: %v", err)
		}
		if got := harness.droppedCount.Load(); got != 1 {
			t.Fatalf("expected 1 dropped reconnect HelloAck, got %d", got)
		}
	})

	t.Run("reconnect_dropped_hello_ack_then_takeover_supersedes_A", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()

		harness := startRealBufferHarness(t, ctx)
		dialerA := newCuttableDialer(harness.listener)

		streamID := uuid.New()
		streamA := openTestStream(t, streamID, dialerA.dialOptions(), WithClientID("client-A"))
		appendAndWaitWitness(t, streamA, "from-A-1")

		cutOnDrop := dialerA.Cut
		harness.onDropHelloAck.Store(&cutOnDrop)
		harness.dropNextHelloAck.Store(true)
		dialerA.Cut()
		harness.waitSessionEnded(t, ctx)

		dialerA.Restore()
		streamA.(*streamImpl).grpcConn.ResetConnectBackoff()
		select {
		case <-harness.droppedHelloAck:
		case <-ctx.Done():
			t.Fatalf("timed out waiting for reconnect HelloAck to be dropped: %v", ctx.Err())
		}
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
		streamA.(*streamImpl).grpcConn.ResetConnectBackoff()

		select {
		case waitErr := <-waitErrCh:
			assertNotLeaderError(t, waitErr, streamID)
		case <-ctx.Done():
			t.Fatalf("timed out waiting for A's Wait to fail with ErrNotLeader: %v", ctx.Err())
		}
		assertHandleTerminallyNotLeader(t, ctx, streamA, streamID, unackedSeqA)

		payloads := readStreamPayloads(t, ctx, "passthrough://bufnet", harness.dialOptions, streamID, 2)
		if len(payloads) != 2 || payloads[0] != "from-A-1" || payloads[1] != "from-B-2" {
			t.Fatalf("stream payloads = %v, want [from-A-1 from-B-2]", payloads)
		}
	})
}

func TestTrimHistory_ValidAndSupersededEpoch(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	harness := startRealBufferHarness(t, ctx)
	dialerA := newCuttableDialer(harness.listener)
	streamID := uuid.New()

	streamA := openTestStream(t, streamID, dialerA.dialOptions(), WithClientID("client-A"))
	appendAndWaitWitness(t, streamA, "batch-1")
	seq1, _, _ := streamA.Watermarks()
	if err := harness.bufferTest.Server.SealStream(ctx, streamID); err != nil {
		t.Fatalf("SealStream(1) failed: %v", err)
	}
	appendAndWaitWitness(t, streamA, "batch-2")
	seq2, _, _ := streamA.Watermarks()
	if err := harness.bufferTest.Server.SealStream(ctx, streamID); err != nil {
		t.Fatalf("SealStream(2) failed: %v", err)
	}

	// Active leader trims through seq1; sealed batch-1 is removed while batch-2 remains.
	if err := streamA.TrimHistory(ctx, seq1, seq1); err != nil {
		t.Fatalf("streamA.TrimHistory(%d) failed: %v", seq1, err)
	}
	payloads := readStreamPayloads(t, ctx, "passthrough://bufnet", harness.dialOptions, streamID, 1)
	if len(payloads) != 1 || payloads[0] != "batch-2" {
		t.Fatalf("remaining payloads after trim = %v, want [batch-2]", payloads)
	}

	// Partition A and let B take over with a higher epoch.
	dialerA.Cut()
	harness.waitSessionEnded(t, ctx)
	harness.clock.Advance(15 * time.Second)
	streamB := openTestStream(t, streamID, harness.dialOptions, WithClientID("client-B"))
	appendAndWaitWitness(t, streamB, "batch-3")

	// Restoring A's network lets TrimHistory send A's stale epoch once gRPC exits
	// TRANSIENT_FAILURE left behind by the cut dialer.
	dialerA.Restore()
	streamA.(*streamImpl).grpcConn.ResetConnectBackoff()
	var err error
	for {
		err = streamA.TrimHistory(ctx, seq2, seq2)
		if status.Code(err) != codes.Unavailable {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("timed out waiting for TrimHistory to reach server after Restore: %v", err)
		case <-time.After(10 * time.Millisecond):
		}
	}
	assertNotLeaderError(t, err, streamID)
	if streamA.LostLeadership() == nil {
		t.Fatal("expected streamA.LostLeadership() to be non-nil after NotLeader from TrimHistory")
	}
}
