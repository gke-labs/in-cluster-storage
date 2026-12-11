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
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/wal/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/grpcutil"
	"github.com/gke-labs/in-cluster-storage/pkg/objectstore"
	"github.com/gke-labs/in-cluster-storage/pkg/objectstore/inmemorystorage"
	"github.com/gke-labs/in-cluster-storage/pkg/wal"
	"github.com/gke-labs/in-cluster-storage/pkg/wal/buffer"
	"github.com/gke-labs/in-cluster-storage/pkg/wal/buffer/buffertest"
	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

type testServerHandle struct {
	t          testing.TB
	srv        *buffer.Server
	addr       string
	grpcServer *grpc.Server
	listener   net.Listener
	closeOnce  sync.Once
}

func (h *testServerHandle) StopGraceful() {
	h.t.Helper()
	h.closeOnce.Do(func() {
		h.grpcServer.Stop()
		if err := h.srv.Close(); err != nil {
			h.t.Errorf("srv.Close failed: %v", err)
		}
		if err := h.listener.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			h.t.Errorf("listener.Close failed: %v", err)
		}
	})
}

// StopWithoutClose stops the gRPC listener and server WITHOUT calling srv.Close(),
// simulating an ungraceful crash where no final flush occurs.
func (h *testServerHandle) StopWithoutClose() {
	h.t.Helper()
	h.grpcServer.Stop()
	if err := h.listener.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
		h.t.Errorf("listener.Close failed: %v", err)
	}
}

func startBufferServer(t *testing.T, backend objectstore.Backend, dataDir string) *testServerHandle {
	ctx := t.Context()
	srv, err := buffer.NewServer(ctx, buffer.ServerConfig{
		Backend:       backend,
		DataDir:       dataDir,
		FlushInterval: 10 * time.Second,
		BatchMaxDelay: 2 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("failed to start buffer server: %v", err)
	}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen: %v", err)
	}

	grpcServer := grpc.NewServer()
	pb.RegisterWalBufferServer(grpcServer, srv)

	go func() {
		_ = grpcServer.Serve(listener)
	}()

	handle := &testServerHandle{
		t:          t,
		srv:        srv,
		addr:       listener.Addr().String(),
		grpcServer: grpcServer,
		listener:   listener,
	}
	t.Cleanup(func() {
		handle.StopGraceful()
	})
	return handle
}

// 1. Append, witness ack, then permanent ack after Flush; local file deleted only after permanent ack.
func TestAppendWitnessAndPermanentAck(t *testing.T) {
	backend := inmemorystorage.New()
	handle := startBufferServer(t, backend, t.TempDir())
	defer handle.StopGraceful()

	clientDir := t.TempDir()
	streamID := uuid.New()

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	// Use small maxSegmentSize so segments rotate quickly
	stream, err := Open(ctx, clientDir, streamID, handle.addr, WithMaxSegmentSize(100))
	if err != nil {
		t.Fatalf("failed to open client stream: %v", err)
	}
	defer stream.Close()

	// Append 10 records
	for i := 1; i <= 10; i++ {
		seq, err := stream.Append(ctx, []byte(fmt.Sprintf("data-%d", i)))
		if err != nil {
			t.Fatalf("failed to append record %d: %v", i, err)
		}
		if err := stream.Wait(ctx, seq, Witness, false); err != nil {
			t.Fatalf("failed waiting for witness ack on %d: %v", seq, err)
		}
	}

	local, witness, permanent := stream.Watermarks()
	if local != 10 || witness != 10 {
		t.Fatalf("expected local=10, witness=10, got local=%d, witness=%d, permanent=%d", local, witness, permanent)
	}

	// Verify local files exist before flush
	filesBefore, _ := os.ReadDir(clientDir)
	if len(filesBefore) == 0 {
		t.Fatalf("expected local segment files to exist before permanent flush")
	}

	// Flush to permanent storage
	if err := stream.Flush(ctx); err != nil {
		t.Fatalf("failed to flush to permanent storage: %v", err)
	}

	local, witness, permanent = stream.Watermarks()
	if permanent != 10 {
		t.Fatalf("expected permanent=10 after flush, got %d", permanent)
	}

	// Check that inactive permanent-acked segment files are deleted
	time.Sleep(50 * time.Millisecond)
	filesAfter, _ := os.ReadDir(clientDir)
	if len(filesAfter) > 1 {
		t.Errorf("expected only active segment file to remain after permanent ack, got %d files", len(filesAfter))
	}
}

// 2. Buffer service restarted (ungracefully without flush) with empty data dir:
// Client reconnects, replays un-permanently-acked records, restarted buffer assigns positions starting at last_position + 1,
// all witness-acked records reappear via Tail, and a Tail resumed from a provisional cursor is clamped and reports resumed_from.
func TestBufferServiceRestartWithoutClose(t *testing.T) {
	backend := inmemorystorage.New()
	handle1 := startBufferServer(t, backend, t.TempDir())

	clientDir := t.TempDir()
	streamID := uuid.New()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	stream, err := Open(ctx, clientDir, streamID, handle1.addr)
	if err != nil {
		t.Fatalf("failed to open stream: %v", err)
	}
	defer stream.Close()

	// Append 5 records and flush to permanent storage
	for i := 1; i <= 5; i++ {
		seq, err := stream.Append(ctx, []byte(fmt.Sprintf("record-%d", i)))
		if err != nil {
			t.Fatalf("append %d failed: %v", i, err)
		}
		if err := stream.Wait(ctx, seq, Witness, false); err != nil {
			t.Fatalf("wait witness %d failed: %v", seq, err)
		}
	}
	if err := stream.Flush(ctx); err != nil {
		t.Fatalf("flush failed: %v", err)
	}

	// Append 5 more records (witness only, NOT flushed to permanent storage)
	for i := 6; i <= 10; i++ {
		seq, err := stream.Append(ctx, []byte(fmt.Sprintf("record-%d", i)))
		if err != nil {
			t.Fatalf("append %d failed: %v", i, err)
		}
		if err := stream.Wait(ctx, seq, Witness, false); err != nil {
			t.Fatalf("wait witness %d failed: %v", seq, err)
		}
	}

	// Crash stop buffer service WITHOUT Close() (no graceful flush!)
	handle1.StopWithoutClose()

	// Restart buffer service with empty data dir
	handle2 := startBufferServer(t, backend, t.TempDir())
	defer handle2.StopGraceful()

	// Check that restarted server position allocation starts at last_position + 1 (5 + 1 = 6)
	if handle2.srv.LastPosition() != 5 {
		t.Fatalf("expected restarted server last_position to be 5, got %d", handle2.srv.LastPosition())
	}

	// Connect client to new server
	stream2, err := Open(ctx, clientDir, streamID, handle2.addr)
	if err != nil {
		t.Fatalf("failed to reopen client stream: %v", err)
	}
	defer stream2.Close()

	// Wait for client to replay un-permanently-acked records (6..10) and receive witness acks
	if err := stream2.Wait(ctx, 10, Witness, false); err != nil {
		t.Fatalf("failed waiting for witness ack after restart: %v", err)
	}

	// 1. Tail from position 1
	conn, err := grpc.NewClient(handle2.addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	defer conn.Close()

	client := pb.NewWalBufferClient(conn)
	tailCtx, tailCancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer tailCancel()

	tailStream, err := client.Tail(tailCtx, &pb.TailRequest{FromPosition: 1})
	if err != nil {
		t.Fatalf("tail failed: %v", err)
	}

	var tailedRecords []*pb.LogRecord
	positionsSeen := make(map[uint64]bool)

	for i := 1; i <= 10; i++ {
		resp, err := tailStream.Recv()
		if err != nil {
			t.Fatalf("tail recv %d failed: %v", i, err)
		}
		if i == 1 && resp.ResumedFrom != 1 {
			t.Errorf("expected ResumedFrom 1 on first response, got %d", resp.ResumedFrom)
		}
		if positionsSeen[resp.Record.Position] {
			t.Fatalf("duplicate position %d detected in Tail!", resp.Record.Position)
		}
		positionsSeen[resp.Record.Position] = true
		tailedRecords = append(tailedRecords, resp.Record)
	}

	// Check that all 10 stream records are returned
	streamSeqsSeen := make(map[uint64]bool)
	for _, r := range tailedRecords {
		streamSeqsSeen[r.StreamSeq] = true
	}
	for i := uint64(1); i <= 10; i++ {
		if !streamSeqsSeen[i] {
			t.Errorf("expected stream_seq %d in tailed records, but was missing", i)
		}
	}

	// 2. Tail with a provisional cursor (e.g. from_position=11, above last_position+1=6)
	// Must be clamped to 6 and report resumed_from=6
	tailStreamClamped, err := client.Tail(tailCtx, &pb.TailRequest{FromPosition: 11})
	if err != nil {
		t.Fatalf("tail clamped failed: %v", err)
	}
	firstResp, err := tailStreamClamped.Recv()
	if err != nil {
		t.Fatalf("tail clamped recv failed: %v", err)
	}
	if firstResp.ResumedFrom != 6 {
		t.Errorf("expected resumed_from clamped to 6, got %d", firstResp.ResumedFrom)
	}
	if firstResp.Record.Position != 6 {
		t.Errorf("expected first record at position 6, got %d", firstResp.Record.Position)
	}
}

// 3. A consumer tails through a crash, keeps a (stream_id -> max stream_seq) map,
// reconnects with its old cursor, and ends up with exactly one copy of every record.
func TestConsumerTailThroughCrashWithDedup(t *testing.T) {
	backend := inmemorystorage.New()
	handle1 := startBufferServer(t, backend, t.TempDir())

	clientDir := t.TempDir()
	streamID := uuid.New()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	stream, err := Open(ctx, clientDir, streamID, handle1.addr)
	if err != nil {
		t.Fatalf("failed to open stream: %v", err)
	}
	defer stream.Close()

	// Append 5 records and flush to permanent storage
	for i := 1; i <= 5; i++ {
		seq, err := stream.Append(ctx, []byte(fmt.Sprintf("record-%d", i)))
		if err != nil {
			t.Fatalf("append %d failed: %v", i, err)
		}
		if err := stream.Wait(ctx, seq, Witness, false); err != nil {
			t.Fatalf("wait witness %d failed: %v", seq, err)
		}
	}
	if err := stream.Flush(ctx); err != nil {
		t.Fatalf("flush failed: %v", err)
	}

	// Append 5 more records (witness only, unflushed)
	for i := 6; i <= 10; i++ {
		seq, err := stream.Append(ctx, []byte(fmt.Sprintf("record-%d", i)))
		if err != nil {
			t.Fatalf("append %d failed: %v", i, err)
		}
		if err := stream.Wait(ctx, seq, Witness, false); err != nil {
			t.Fatalf("wait witness %d failed: %v", seq, err)
		}
	}

	// Consumer tails all 10 records from incarnation 1
	conn1, err := grpc.NewClient(handle1.addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	defer conn1.Close()

	client1 := pb.NewWalBufferClient(conn1)
	tailStream1, err := client1.Tail(ctx, &pb.TailRequest{FromPosition: 1})
	if err != nil {
		t.Fatalf("tail failed: %v", err)
	}

	var consumerReceivedRecords []*pb.LogRecord
	streamMaxSeq := make(map[string]uint64)
	var lastSeenPosition uint64

	for i := 1; i <= 10; i++ {
		resp, err := tailStream1.Recv()
		if err != nil {
			t.Fatalf("recv %d failed: %v", i, err)
		}
		rec := resp.Record
		lastSeenPosition = rec.Position
		sid := uuid.UUID(rec.StreamId).String()
		if rec.StreamSeq > streamMaxSeq[sid] {
			streamMaxSeq[sid] = rec.StreamSeq
			consumerReceivedRecords = append(consumerReceivedRecords, rec)
		}
	}

	// Consumer cursor is now lastSeenPosition + 1 = 11 (pointing into provisional range of incarnation 1)
	consumerCursor := lastSeenPosition + 1

	// Crash stop server 1
	handle1.StopWithoutClose()

	// Start server 2 (incarnation 2)
	handle2 := startBufferServer(t, backend, t.TempDir())
	defer handle2.StopGraceful()

	// Client reconnects to server 2 and replays unflushed records 6..10
	stream2, err := Open(ctx, clientDir, streamID, handle2.addr)
	if err != nil {
		t.Fatalf("failed to reopen client stream: %v", err)
	}
	defer stream2.Close()

	if err := stream2.Wait(ctx, 10, Witness, false); err != nil {
		t.Fatalf("failed waiting for witness ack on restart: %v", err)
	}

	// Consumer reconnects to server 2 using its old cursor (11)
	conn2, err := grpc.NewClient(handle2.addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial 2 failed: %v", err)
	}
	defer conn2.Close()

	client2 := pb.NewWalBufferClient(conn2)
	tailStream2, err := client2.Tail(ctx, &pb.TailRequest{FromPosition: consumerCursor})
	if err != nil {
		t.Fatalf("tail 2 failed: %v", err)
	}

	// Server 2 clamps cursor 11 to last_flushed_position + 1 = 6, returning resumed_from = 6
	// and re-delivers records 6..10.
	var redeliveredCount int
	for i := 1; i <= 5; i++ {
		resp, err := tailStream2.Recv()
		if err != nil {
			t.Fatalf("recv on reconnect %d failed: %v", i, err)
		}
		if i == 1 && resp.ResumedFrom != 6 {
			t.Errorf("expected resumed_from clamped to 6, got %d", resp.ResumedFrom)
		}
		rec := resp.Record
		sid := uuid.UUID(rec.StreamId).String()
		if rec.StreamSeq > streamMaxSeq[sid] {
			streamMaxSeq[sid] = rec.StreamSeq
			consumerReceivedRecords = append(consumerReceivedRecords, rec)
		} else {
			redeliveredCount++
		}
	}

	if redeliveredCount != 5 {
		t.Errorf("expected 5 redelivered duplicate records, got %d", redeliveredCount)
	}

	// Verify consumer has exactly 10 unique records in order 1..10
	if len(consumerReceivedRecords) != 10 {
		t.Fatalf("expected exactly 10 deduplicated records, got %d", len(consumerReceivedRecords))
	}
	for i, rec := range consumerReceivedRecords {
		expectedSeq := uint64(i + 1)
		if rec.StreamSeq != expectedSeq {
			t.Errorf("record %d: expected stream_seq %d, got %d", i, expectedSeq, rec.StreamSeq)
		}
	}
}

// 4. Client restarted mid-stream: retained records replayed, duplicates dropped, no gaps in stream_seq.
func TestClientRestartMidStream(t *testing.T) {
	backend := inmemorystorage.New()
	handle := startBufferServer(t, backend, t.TempDir())
	defer handle.StopGraceful()

	clientDir := t.TempDir()
	streamID := uuid.New()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	// Client 1 appends 5 records
	stream1, err := Open(ctx, clientDir, streamID, handle.addr)
	if err != nil {
		t.Fatalf("failed to open stream1: %v", err)
	}
	for i := 1; i <= 5; i++ {
		seq, err := stream1.Append(ctx, []byte(fmt.Sprintf("msg-%d", i)))
		if err != nil {
			t.Fatalf("append %d failed: %v", i, err)
		}
		_ = stream1.Wait(ctx, seq, Witness, false)
	}
	_ = stream1.Close()

	// Client 2 reopens same directory and continues appending records 6..10
	stream2, err := Open(ctx, clientDir, streamID, handle.addr)
	if err != nil {
		t.Fatalf("failed to reopen stream2: %v", err)
	}
	defer stream2.Close()

	local, _, _ := stream2.Watermarks()
	if local != 5 {
		t.Fatalf("expected recovered local watermark 5, got %d", local)
	}

	for i := 6; i <= 10; i++ {
		seq, err := stream2.Append(ctx, []byte(fmt.Sprintf("msg-%d", i)))
		if err != nil {
			t.Fatalf("append %d failed: %v", i, err)
		}
		if err := stream2.Wait(ctx, seq, Witness, false); err != nil {
			t.Fatalf("wait witness %d failed: %v", seq, err)
		}
		if seq != uint64(i) {
			t.Errorf("expected stream_seq %d, got %d (gap detected!)", i, seq)
		}
	}
}

// 4. Two clients interleaved: Tail order is strictly monotonic in position.
func TestTwoClientsInterleaved(t *testing.T) {
	backend := inmemorystorage.New()
	handle := startBufferServer(t, backend, t.TempDir())
	defer handle.StopGraceful()

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	stream1, err := Open(ctx, t.TempDir(), uuid.New(), handle.addr)
	if err != nil {
		t.Fatalf("open stream1 failed: %v", err)
	}
	defer stream1.Close()

	stream2, err := Open(ctx, t.TempDir(), uuid.New(), handle.addr)
	if err != nil {
		t.Fatalf("open stream2 failed: %v", err)
	}
	defer stream2.Close()

	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		for i := 1; i <= 10; i++ {
			seq, err := stream1.Append(ctx, []byte(fmt.Sprintf("c1-%d", i)))
			if err == nil {
				_ = stream1.Wait(ctx, seq, Witness, false)
			}
			time.Sleep(1 * time.Millisecond)
		}
	}()

	go func() {
		defer wg.Done()
		for i := 1; i <= 10; i++ {
			seq, err := stream2.Append(ctx, []byte(fmt.Sprintf("c2-%d", i)))
			if err == nil {
				_ = stream2.Wait(ctx, seq, Witness, false)
			}
			time.Sleep(1 * time.Millisecond)
		}
	}()

	wg.Wait()

	// Verify Tail returns 20 records in strictly increasing position
	conn, err := grpc.NewClient(handle.addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	defer conn.Close()

	client := pb.NewWalBufferClient(conn)
	tailCtx, tailCancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer tailCancel()

	tailStream, err := client.Tail(tailCtx, &pb.TailRequest{FromPosition: 1})
	if err != nil {
		t.Fatalf("tail failed: %v", err)
	}

	var lastPos uint64 = 0
	for i := 1; i <= 20; i++ {
		resp, err := tailStream.Recv()
		if err != nil {
			t.Fatalf("tail recv %d failed: %v", i, err)
		}
		if resp.Record.Position <= lastPos {
			t.Fatalf("position not strictly increasing: prev=%d, curr=%d", lastPos, resp.Record.Position)
		}
		lastPos = resp.Record.Position
	}
}

// 5. Service unreachable after connect: Append keeps succeeding until the retained cap, then blocks.
func TestServiceUnreachableBackpressure(t *testing.T) {
	backend := inmemorystorage.New()
	handle := startBufferServer(t, backend, t.TempDir())

	clientDir := t.TempDir()
	streamID := uuid.New()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	// Set small maxRetainedBytes (e.g. 150 bytes, fits ~2 small records)
	stream, err := Open(ctx, clientDir, streamID, handle.addr, WithMaxRetainedBytes(150))
	if err != nil {
		t.Fatalf("open failed: %v", err)
	}
	defer stream.Close()

	// Stop service so it is unreachable for network replication
	handle.StopGraceful()

	// Appends should succeed locally up to cap
	for i := 1; i <= 2; i++ {
		_, err := stream.Append(ctx, []byte("data"))
		if err != nil {
			t.Fatalf("append %d should succeed locally: %v", i, err)
		}
	}

	// Next append should block due to cap
	blockedCtx, blockedCancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer blockedCancel()

	_, err = stream.Append(blockedCtx, []byte("large-payload-that-exceeds-retained-cap-bytes"))
	if err == nil {
		t.Fatalf("expected append to block due to retained cap")
	}
}

// 6. Invalid level in Wait returns error.
func TestInvalidWaitLevel(t *testing.T) {
	backend := inmemorystorage.New()
	handle := startBufferServer(t, backend, t.TempDir())
	defer handle.StopGraceful()

	clientDir := t.TempDir()
	streamID := uuid.New()
	ctx := t.Context()

	stream, err := Open(ctx, clientDir, streamID, handle.addr)
	if err != nil {
		t.Fatalf("open failed: %v", err)
	}
	defer stream.Close()

	seq, err := stream.Append(ctx, []byte("msg"))
	if err != nil {
		t.Fatalf("append failed: %v", err)
	}

	err = stream.Wait(ctx, seq, Level(999), false)
	if err == nil {
		t.Fatalf("expected error on invalid level, got nil")
	}
}

// 7. Wait(Permanent, requestFlush=true) waits for witness first so Flush flushes the newly appended records.
func TestWaitPermanentFlushesAfterWitness(t *testing.T) {
	backend := inmemorystorage.New()
	handle := startBufferServer(t, backend, t.TempDir()) // 10s flush interval
	defer handle.StopGraceful()

	clientDir := t.TempDir()
	streamID := uuid.New()

	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()

	stream, err := Open(ctx, clientDir, streamID, handle.addr)
	if err != nil {
		t.Fatalf("open failed: %v", err)
	}
	defer stream.Close()

	// Append 5 records without waiting for witness individually
	for i := 1; i <= 5; i++ {
		if _, err := stream.Append(ctx, []byte(fmt.Sprintf("msg-%d", i))); err != nil {
			t.Fatalf("append %d failed: %v", i, err)
		}
	}

	// Immediately wait for Permanent with requestFlush=true. Must complete well before 10s periodic flush.
	if err := stream.Wait(ctx, 5, Permanent, true); err != nil {
		t.Fatalf("Wait(Permanent) did not complete before periodic flush: %v", err)
	}

	_, _, permanent := stream.Watermarks()
	if permanent != 5 {
		t.Fatalf("expected permanent watermark 5, got %d", permanent)
	}
}

// 8. Stream.Flush() waits for witness first before issuing Flush RPC.
func TestFlushFlushesAfterWitness(t *testing.T) {
	backend := inmemorystorage.New()
	handle := startBufferServer(t, backend, t.TempDir()) // 10s flush interval
	defer handle.StopGraceful()

	clientDir := t.TempDir()
	streamID := uuid.New()

	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()

	stream, err := Open(ctx, clientDir, streamID, handle.addr)
	if err != nil {
		t.Fatalf("open failed: %v", err)
	}
	defer stream.Close()

	// Append 5 records without waiting for witness individually
	for i := 1; i <= 5; i++ {
		if _, err := stream.Append(ctx, []byte(fmt.Sprintf("msg-%d", i))); err != nil {
			t.Fatalf("append %d failed: %v", i, err)
		}
	}

	// Immediately call Flush. Must complete well before 10s periodic flush.
	if err := stream.Flush(ctx); err != nil {
		t.Fatalf("Flush() did not complete before periodic flush: %v", err)
	}

	_, _, permanent := stream.Watermarks()
	if permanent != 5 {
		t.Fatalf("expected permanent watermark 5, got %d", permanent)
	}
}

// 9. Two servers in one process: a flush on server A must not produce an ack on server B's stream.
func TestTwoServersFlushIsolation(t *testing.T) {
	backendA := inmemorystorage.New()
	handleA := startBufferServer(t, backendA, t.TempDir())
	defer handleA.StopGraceful()

	backendB := inmemorystorage.New()
	handleB := startBufferServer(t, backendB, t.TempDir())
	defer handleB.StopGraceful()

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	streamA, err := Open(ctx, t.TempDir(), uuid.New(), handleA.addr)
	if err != nil {
		t.Fatalf("failed to open stream A: %v", err)
	}
	defer streamA.Close()

	streamB, err := Open(ctx, t.TempDir(), uuid.New(), handleB.addr)
	if err != nil {
		t.Fatalf("failed to open stream B: %v", err)
	}
	defer streamB.Close()

	seqA, err := streamA.Append(ctx, []byte("dataA"))
	if err != nil {
		t.Fatalf("append A failed: %v", err)
	}
	if err := streamA.Wait(ctx, seqA, Witness, false); err != nil {
		t.Fatalf("wait witness A failed: %v", err)
	}

	seqB, err := streamB.Append(ctx, []byte("dataB"))
	if err != nil {
		t.Fatalf("append B failed: %v", err)
	}
	if err := streamB.Wait(ctx, seqB, Witness, false); err != nil {
		t.Fatalf("wait witness B failed: %v", err)
	}

	// Flush server A
	if err := streamA.Flush(ctx); err != nil {
		t.Fatalf("flush A failed: %v", err)
	}

	_, _, permA := streamA.Watermarks()
	if permA != 1 {
		t.Fatalf("expected permanent watermark 1 on stream A, got %d", permA)
	}

	// Give time for any unexpected notification to arrive on stream B
	time.Sleep(100 * time.Millisecond)

	_, _, permB := streamB.Watermarks()
	if permB != 0 {
		t.Fatalf("expected permanent watermark 0 on stream B after server A flush, got %d", permB)
	}
}

// 10. Two streams on one server: a flush containing records from only one advances only that stream's permanent watermark.
func TestTwoStreamsOneServerFlushIsolation(t *testing.T) {
	backend := inmemorystorage.New()
	handle := startBufferServer(t, backend, t.TempDir())
	defer handle.StopGraceful()

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	stream1, err := Open(ctx, t.TempDir(), uuid.New(), handle.addr)
	if err != nil {
		t.Fatalf("failed to open stream 1: %v", err)
	}
	defer stream1.Close()

	stream2, err := Open(ctx, t.TempDir(), uuid.New(), handle.addr)
	if err != nil {
		t.Fatalf("failed to open stream 2: %v", err)
	}
	defer stream2.Close()

	// Initial append on both and flush both
	seq1, _ := stream1.Append(ctx, []byte("s1-1"))
	_ = stream1.Wait(ctx, seq1, Witness, false)
	seq2, _ := stream2.Append(ctx, []byte("s2-1"))
	_ = stream2.Wait(ctx, seq2, Witness, false)

	if err := stream1.Flush(ctx); err != nil {
		t.Fatalf("initial flush failed: %v", err)
	}
	_ = stream2.Wait(ctx, seq2, Permanent, false)

	_, _, perm1 := stream1.Watermarks()
	_, _, perm2 := stream2.Watermarks()
	if perm1 != 1 || perm2 != 1 {
		t.Fatalf("expected perm1=1, perm2=1; got perm1=%d, perm2=%d", perm1, perm2)
	}

	// Append record 2 only to stream 1
	seq1_2, err := stream1.Append(ctx, []byte("s1-2"))
	if err != nil {
		t.Fatalf("append s1-2 failed: %v", err)
	}
	if err := stream1.Wait(ctx, seq1_2, Witness, false); err != nil {
		t.Fatalf("wait witness s1-2 failed: %v", err)
	}

	// Flush server (only stream 1 has unflushed records)
	if err := stream1.Flush(ctx); err != nil {
		t.Fatalf("flush failed: %v", err)
	}

	_, _, perm1After := stream1.Watermarks()
	if perm1After != 2 {
		t.Fatalf("expected perm1=2 after flush, got %d", perm1After)
	}

	time.Sleep(100 * time.Millisecond)

	_, _, perm2After := stream2.Watermarks()
	if perm2After != 1 {
		t.Fatalf("expected perm2=1 to remain unchanged, got %d", perm2After)
	}
}

// 13. TailStream helper: tails a specific stream with from_stream_seq across segment boundaries,
// local/object-storage boundary, and buffer restart with interleaved streams.
func TestTailStreamHelper(t *testing.T) {
	backend := inmemorystorage.New()
	handle := startBufferServer(t, backend, t.TempDir())

	clientDir1 := t.TempDir()
	clientDir2 := t.TempDir()
	streamID1 := uuid.New()
	streamID2 := uuid.New()

	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	stream1, err := Open(ctx, clientDir1, streamID1, handle.addr)
	if err != nil {
		t.Fatalf("open stream1 failed: %v", err)
	}
	defer stream1.Close()

	stream2, err := Open(ctx, clientDir2, streamID2, handle.addr)
	if err != nil {
		t.Fatalf("open stream2 failed: %v", err)
	}
	defer stream2.Close()

	// 1. Interleaved appends seq 1..10 on both streams, then flush (segment 1 in object storage)
	for i := 1; i <= 10; i++ {
		seq1, _ := stream1.Append(ctx, []byte(fmt.Sprintf("s1-msg-%d", i)))
		_ = stream1.Wait(ctx, seq1, Witness, false)
		seq2, _ := stream2.Append(ctx, []byte(fmt.Sprintf("s2-msg-%d", i)))
		_ = stream2.Wait(ctx, seq2, Witness, false)
	}
	if err := stream1.Flush(ctx); err != nil {
		t.Fatalf("flush 1 failed: %v", err)
	}

	// 2. Interleaved appends seq 11..15 on both streams, then flush (segment 2 in object storage)
	for i := 11; i <= 15; i++ {
		seq1, _ := stream1.Append(ctx, []byte(fmt.Sprintf("s1-msg-%d", i)))
		_ = stream1.Wait(ctx, seq1, Witness, false)
		seq2, _ := stream2.Append(ctx, []byte(fmt.Sprintf("s2-msg-%d", i)))
		_ = stream2.Wait(ctx, seq2, Witness, false)
	}
	if err := stream1.Flush(ctx); err != nil {
		t.Fatalf("flush 2 failed: %v", err)
	}

	// 3. Interleaved appends seq 16..20 on both streams (unflushed, in local store)
	for i := 16; i <= 20; i++ {
		seq1, _ := stream1.Append(ctx, []byte(fmt.Sprintf("s1-msg-%d", i)))
		_ = stream1.Wait(ctx, seq1, Witness, false)
		seq2, _ := stream2.Append(ctx, []byte(fmt.Sprintf("s2-msg-%d", i)))
		_ = stream2.Wait(ctx, seq2, Witness, false)
	}

	// 4. Use TailStream helper to tail stream 1 starting after seq 7 across segment 1, segment 2, and local store
	streamIter, err := TailStream(ctx, handle.addr, streamID1, 7)
	if err != nil {
		t.Fatalf("TailStream failed: %v", err)
	}

	var stream1Seqs []uint64
	var stream1Payloads []string

	for seq, payload := range streamIter {
		stream1Seqs = append(stream1Seqs, seq)
		stream1Payloads = append(stream1Payloads, string(payload))
		if seq == 20 {
			break // All 13 expected records (8..20) received
		}
	}

	expectedSeqs := []uint64{8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20}
	if len(stream1Seqs) != len(expectedSeqs) {
		t.Fatalf("expected %d records, got %d: %v", len(expectedSeqs), len(stream1Seqs), stream1Seqs)
	}
	for i, seq := range stream1Seqs {
		if seq != expectedSeqs[i] {
			t.Errorf("at index %d: expected seq %d, got %d", i, expectedSeqs[i], seq)
		}
		expectedPayload := fmt.Sprintf("s1-msg-%d", seq)
		if stream1Payloads[i] != expectedPayload {
			t.Errorf("at index %d: expected payload %s, got %s", i, expectedPayload, stream1Payloads[i])
		}
	}

	// 5. Append seq 21..25 on stream 1 (unflushed) and simulate ungraceful crash of buffer server
	for i := 21; i <= 25; i++ {
		seq1, _ := stream1.Append(ctx, []byte(fmt.Sprintf("s1-msg-%d", i)))
		_ = stream1.Wait(ctx, seq1, Witness, false)
	}

	handle.StopWithoutClose()

	// Restart buffer server on new empty dataDir
	handle2 := startBufferServer(t, backend, t.TempDir())
	defer handle2.StopGraceful()

	// Reopen client stream 1 to reconnect and replay unflushed records
	stream1Restarted, err := Open(ctx, clientDir1, streamID1, handle2.addr)
	if err != nil {
		t.Fatalf("reopen stream1 failed: %v", err)
	}
	defer stream1Restarted.Close()

	if err := stream1Restarted.Wait(ctx, 25, Witness, false); err != nil {
		t.Fatalf("failed waiting for witness ack after restart: %v", err)
	}

	// 6. TailStream helper across buffer restart from seq 18
	restartIter, err := TailStream(ctx, handle2.addr, streamID1, 18)
	if err != nil {
		t.Fatalf("TailStream after restart failed: %v", err)
	}

	var restartedSeqs []uint64
	for seq, payload := range restartIter {
		restartedSeqs = append(restartedSeqs, seq)
		expectedPayload := fmt.Sprintf("s1-msg-%d", seq)
		if string(payload) != expectedPayload {
			t.Errorf("expected payload %s, got %s", expectedPayload, string(payload))
		}
		if seq == 25 {
			break
		}
	}

	expectedRestartSeqs := []uint64{19, 20, 21, 22, 23, 24, 25}
	if len(restartedSeqs) != len(expectedRestartSeqs) {
		t.Fatalf("expected %d records after restart, got %d: %v", len(expectedRestartSeqs), len(restartedSeqs), restartedSeqs)
	}
	for i, seq := range restartedSeqs {
		if seq != expectedRestartSeqs[i] {
			t.Errorf("after restart index %d: expected seq %d, got %d", i, expectedRestartSeqs[i], seq)
		}
	}
}

// 14. Node move: when opening a stream on a new node (empty directory) against a buffer holding seq 1..5,
// Append immediately without sleep must assign seq 6 and succeed (issue #185 reproduction test).
func TestNewNodeStreamContinuesFromBufferHeadWithoutSleep(t *testing.T) {
	backend := inmemorystorage.New()
	handle := startBufferServer(t, backend, t.TempDir())
	defer handle.StopGraceful()

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	streamID := uuid.New()
	clientDir1 := t.TempDir()

	// 1. First client appends 5 records on node 1
	stream1, err := Open(ctx, clientDir1, streamID, handle.addr)
	if err != nil {
		t.Fatalf("open stream1 failed: %v", err)
	}
	defer stream1.Close()

	for i := 1; i <= 5; i++ {
		seq, err := stream1.Append(ctx, []byte(fmt.Sprintf("msg-%d", i)))
		if err != nil {
			t.Fatalf("append %d failed: %v", i, err)
		}
		if err := stream1.Wait(ctx, seq, Witness, false); err != nil {
			t.Fatalf("wait %d failed: %v", i, err)
		}
	}

	// 2. Second client starts with an empty directory (simulating controller moving to a new node)
	clientDir2 := t.TempDir()
	stream2, err := Open(ctx, clientDir2, streamID, handle.addr)
	if err != nil {
		t.Fatalf("open stream2 failed: %v", err)
	}
	defer stream2.Close()

	// Append immediately with NO sleep: must get seq 6 and witness ack
	seq, err := stream2.Append(ctx, []byte("new-node-write"))
	if err != nil {
		t.Fatalf("Append on stream2 failed: %v", err)
	}
	if seq != 6 {
		t.Fatalf("expected stream2 first append to get seq 6, got %d", seq)
	}
	if err := stream2.Wait(ctx, seq, Witness, false); err != nil {
		t.Fatalf("wait on stream2 seq %d failed: %v", seq, err)
	}

	local, witness, _ := stream2.Watermarks()
	if local != 6 || witness != 6 {
		t.Fatalf("expected stream2 local=6, witness=6, got local=%d, witness=%d", local, witness)
	}
}

// 15. Open a stream on an empty directory against a buffer whose witness watermark is W,
// append, and check the first new record gets seq W+1 and is stored by the buffer.
func TestNewNodeAppendsContinueFromWitnessWatermark(t *testing.T) {
	backend := inmemorystorage.New()
	handle := startBufferServer(t, backend, t.TempDir())
	defer handle.StopGraceful()

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	streamID := uuid.New()
	clientDir1 := t.TempDir()

	// Client 1 writes W=10 records
	const W = 10
	stream1, err := Open(ctx, clientDir1, streamID, handle.addr)
	if err != nil {
		t.Fatalf("open stream1 failed: %v", err)
	}
	for i := 1; i <= W; i++ {
		seq, err := stream1.Append(ctx, []byte(fmt.Sprintf("w-data-%d", i)))
		if err != nil {
			t.Fatalf("append %d failed: %v", i, err)
		}
		if err := stream1.Wait(ctx, seq, Witness, false); err != nil {
			t.Fatalf("wait %d failed: %v", seq, err)
		}
	}
	_ = stream1.Close()

	// Client 2 on new empty directory
	clientDir2 := t.TempDir()
	stream2, err := Open(ctx, clientDir2, streamID, handle.addr)
	if err != nil {
		t.Fatalf("open stream2 failed: %v", err)
	}
	defer stream2.Close()

	newSeq, err := stream2.Append(ctx, []byte("w-data-11"))
	if err != nil {
		t.Fatalf("stream2 append failed: %v", err)
	}
	if newSeq != W+1 {
		t.Fatalf("expected newSeq to be %d, got %d", W+1, newSeq)
	}
	if err := stream2.Wait(ctx, newSeq, Witness, false); err != nil {
		t.Fatalf("stream2 wait for witness ack on %d failed: %v", newSeq, err)
	}

	// Verify via Tail that record W+1 is stored by the buffer
	iter, err := TailStream(ctx, handle.addr, streamID, W)
	if err != nil {
		t.Fatalf("TailStream failed: %v", err)
	}
	found := false
	for seq, payload := range iter {
		if seq == W+1 {
			if string(payload) != "w-data-11" {
				t.Fatalf("expected payload w-data-11, got: %s", string(payload))
			}
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("record %d was not found in buffer TailStream", W+1)
	}
}

func writeLocalSegmentRecords(t *testing.T, dir string, streamID uuid.UUID, count int, payloadPrefix string) {
	t.Helper()
	store, _, err := wal.NewClientSegmentStore(dir, fmt.Sprintf("stream-%s", streamID.String()), wal.DefaultMaxSegmentSize)
	if err != nil {
		t.Fatalf("failed to create client segment store: %v", err)
	}
	for i := 1; i <= count; i++ {
		rec := &wal.ClientRecord{
			StreamID:  streamID,
			StreamSeq: uint64(i),
			Payload:   []byte(fmt.Sprintf("%s-%d", payloadPrefix, i)),
		}
		if err := store.Append(rec); err != nil {
			t.Fatalf("store append %d failed: %v", i, err)
		}
	}
	if err := store.Close(); err != nil {
		t.Fatalf("store close failed: %v", err)
	}
}

// 16. Stale local segments (local records at seqs the buffer holds with different content)
// are discarded rather than resent.
func TestStaleLocalSegmentsDiscardedRatherThanResent(t *testing.T) {
	backend := inmemorystorage.New()
	handle := startBufferServer(t, backend, t.TempDir())
	defer handle.StopGraceful()

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	streamID := uuid.New()
	node1Dir := t.TempDir()

	// Node 1 writes records 1..3 locally to segment store
	writeLocalSegmentRecords(t, node1Dir, streamID, 3, "stale-node1-rec")

	// Node 2 writes authoritative records 1..5 to wal-buffer
	node2Dir := t.TempDir()
	stream2, err := Open(ctx, node2Dir, streamID, handle.addr)
	if err != nil {
		t.Fatalf("open stream2 failed: %v", err)
	}
	for i := 1; i <= 5; i++ {
		seq, err := stream2.Append(ctx, []byte(fmt.Sprintf("authoritative-rec-%d", i)))
		if err != nil {
			t.Fatalf("stream2 append %d failed: %v", i, err)
		}
		if err := stream2.Wait(ctx, seq, Witness, false); err != nil {
			t.Fatalf("stream2 wait %d failed: %v", seq, err)
		}
	}
	_ = stream2.Close()

	// Node 1 restarts on node1Dir (which has stale records 1..3) against wal-buffer (which has 1..5)
	stream1Restarted, err := Open(ctx, node1Dir, streamID, handle.addr)
	if err != nil {
		t.Fatalf("open stream1Restarted failed: %v", err)
	}
	defer stream1Restarted.Close()

	// Next append on Node 1 must continue from buffer head 5 -> seq 6
	seq6, err := stream1Restarted.Append(ctx, []byte("node1-new-rec-6"))
	if err != nil {
		t.Fatalf("stream1Restarted append failed: %v", err)
	}
	if seq6 != 6 {
		t.Fatalf("expected seq 6, got %d", seq6)
	}
	if err := stream1Restarted.Wait(ctx, seq6, Witness, false); err != nil {
		t.Fatalf("wait for seq 6 failed: %v", err)
	}

	// Tail from buffer: verify records 1..5 have authoritative content, NOT stale content
	tailIter, err := TailStream(ctx, handle.addr, streamID, 0)
	if err != nil {
		t.Fatalf("TailStream failed: %v", err)
	}

	recordsMap := make(map[uint64]string)
	for seq, payload := range tailIter {
		recordsMap[seq] = string(payload)
		if seq == 6 {
			break
		}
	}

	for i := 1; i <= 5; i++ {
		expected := fmt.Sprintf("authoritative-rec-%d", i)
		if recordsMap[uint64(i)] != expected {
			t.Errorf("seq %d: expected %q, got %q", i, expected, recordsMap[uint64(i)])
		}
	}
	if recordsMap[6] != "node1-new-rec-6" {
		t.Errorf("seq 6: expected %q, got %q", "node1-new-rec-6", recordsMap[6])
	}
}

// 17. Divergent local tail: Node A writes 1..5 locally without witness.
// Node B writes 1..2 to buffer (head = 2).
// Controller moves back to Node A (local records 3..5 are above buffer head, but local 2 != buffer 2).
// Node A must discard divergent local records 3..5, continue sequence numbering from 3,
// and not corrupt the buffer stream.
func TestDivergentLocalTailAboveWitnessWatermarkDiscarded(t *testing.T) {
	backend := inmemorystorage.New()
	handle := startBufferServer(t, backend, t.TempDir())
	defer handle.StopGraceful()

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	streamID := uuid.New()
	node1Dir := t.TempDir()

	// 1. Node A writes records 1..5 locally (no remote target)
	writeLocalSegmentRecords(t, node1Dir, streamID, 5, "nodeA-rec")

	// 2. Node B writes authoritative records 1..2 to wal-buffer (head = 2)
	node2Dir := t.TempDir()
	stream2, err := Open(ctx, node2Dir, streamID, handle.addr)
	if err != nil {
		t.Fatalf("open stream2 failed: %v", err)
	}
	for i := 1; i <= 2; i++ {
		seq, err := stream2.Append(ctx, []byte(fmt.Sprintf("nodeB-rec-%d", i)))
		if err != nil {
			t.Fatalf("stream2 append %d failed: %v", i, err)
		}
		if err := stream2.Wait(ctx, seq, Witness, false); err != nil {
			t.Fatalf("stream2 wait %d failed: %v", seq, err)
		}
	}
	_ = stream2.Close()

	// 3. Move back to Node A (node1Dir has local 1..5, buffer head is 2 with nodeB content)
	stream1Restarted, err := Open(ctx, node1Dir, streamID, handle.addr)
	if err != nil {
		t.Fatalf("open stream1Restarted failed: %v", err)
	}
	defer stream1Restarted.Close()

	// Next append on Node A must continue from buffer head 2 -> seq 3
	seq3, err := stream1Restarted.Append(ctx, []byte("nodeA-new-rec-3"))
	if err != nil {
		t.Fatalf("stream1Restarted append failed: %v", err)
	}
	if seq3 != 3 {
		t.Fatalf("expected next append to get seq 3, got %d", seq3)
	}
	if err := stream1Restarted.Wait(ctx, seq3, Witness, false); err != nil {
		t.Fatalf("wait for seq 3 failed: %v", err)
	}

	// Tail from buffer: verify records 1..2 are from Node B, record 3 is nodeA-new-rec-3, and old nodeA 3..5 were discarded
	tailIter, err := TailStream(ctx, handle.addr, streamID, 0)
	if err != nil {
		t.Fatalf("TailStream failed: %v", err)
	}

	recordsMap := make(map[uint64]string)
	for seq, payload := range tailIter {
		recordsMap[seq] = string(payload)
		if seq == 3 {
			break
		}
	}

	if recordsMap[1] != "nodeB-rec-1" {
		t.Errorf("seq 1: expected 'nodeB-rec-1', got %q", recordsMap[1])
	}
	if recordsMap[2] != "nodeB-rec-2" {
		t.Errorf("seq 2: expected 'nodeB-rec-2', got %q", recordsMap[2])
	}
	if recordsMap[3] != "nodeA-new-rec-3" {
		t.Errorf("seq 3: expected 'nodeA-new-rec-3', got %q", recordsMap[3])
	}

	// RecoveredRecords on stream1Restarted should have discarded divergent local records 3..5
	for _, rec := range stream1Restarted.RecoveredRecords() {
		if rec.StreamSeq > 2 && string(rec.Payload) != "nodeA-new-rec-3" {
			t.Errorf("unexpected recovered record %d with payload %q", rec.StreamSeq, string(rec.Payload))
		}
	}
	_ = stream1Restarted.Close()

	// 4. Reopen node1Dir once more to verify disk truncation persisted and RecoveredRecords is contiguous without duplicates
	stream1Reopened, err := Open(ctx, node1Dir, streamID, handle.addr)
	if err != nil {
		t.Fatalf("open stream1Reopened failed: %v", err)
	}
	defer stream1Reopened.Close()

	recovered := stream1Reopened.RecoveredRecords()
	// Should contain records 1, 2, 3 (where 3 is nodeA-new-rec-3) and NO divergent 4, 5
	for _, rec := range recovered {
		if rec.StreamSeq > 3 {
			t.Errorf("unexpected record %d found on disk after truncation", rec.StreamSeq)
		}
	}

	seq4, err := stream1Reopened.Append(ctx, []byte("nodeA-rec-4"))
	if err != nil {
		t.Fatalf("stream1Reopened append failed: %v", err)
	}
	if seq4 != 4 {
		t.Fatalf("expected seq 4, got %d", seq4)
	}
	if err := stream1Reopened.Wait(ctx, seq4, Witness, false); err != nil {
		t.Fatalf("wait for seq 4 failed: %v", err)
	}
}

func TestWait_FailsWhenRecordDiscardedDueToDivergence(t *testing.T) {
	backend1 := inmemorystorage.New()
	handle1 := startBufferServer(t, backend1, t.TempDir())
	addr := handle1.addr

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	streamID := uuid.New()
	clientDir := t.TempDir()

	// 1. Client connects to server 1 and writes record 1
	stream, err := Open(ctx, clientDir, streamID, addr)
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer stream.Close()

	seq1, err := stream.Append(ctx, []byte("nodeA-rec-1"))
	if err != nil {
		t.Fatalf("Append 1 failed: %v", err)
	}
	if err := stream.Wait(ctx, seq1, Witness, false); err != nil {
		t.Fatalf("Wait 1 failed: %v", err)
	}

	// 2. Stop server 1 so client loses connection and enters reconnect loop
	handle1.StopWithoutClose()

	// 3. Client appends record 2 and record 3 locally while disconnected
	seq2, err := stream.Append(ctx, []byte("nodeA-divergent-2"))
	if err != nil {
		t.Fatalf("Append 2 failed: %v", err)
	}
	_ = seq2
	seq3, err := stream.Append(ctx, []byte("nodeA-divergent-3"))
	if err != nil {
		t.Fatalf("Append 3 failed: %v", err)
	}

	// 4. In-flight waiter blocks waiting for seq 3 at Witness level
	waitErrCh := make(chan error, 1)
	go func() {
		waitErrCh <- stream.Wait(ctx, seq3, Witness, false)
	}()

	// Give the goroutine a moment to enter waitFor and register its waiter
	time.Sleep(50 * time.Millisecond)

	// 5. Seed the divergent record BEFORE anything listens on the shared address.
	// Start server 2 on an ephemeral port, write and witness-ack divergent record 1 through streamB, and stop it.
	backend2 := inmemorystorage.New()
	srv2DataDir := t.TempDir()
	seedHandle := startBufferServer(t, backend2, srv2DataDir)

	nodeBDir := t.TempDir()
	streamB, err := Open(ctx, nodeBDir, streamID, seedHandle.addr)
	if err != nil {
		t.Fatalf("Open streamB failed: %v", err)
	}
	seqB1, err := streamB.Append(ctx, []byte("authoritative-divergent-1"))
	if err != nil {
		t.Fatalf("Append streamB failed: %v", err)
	}
	if err := streamB.Wait(ctx, seqB1, Witness, false); err != nil {
		t.Fatalf("Wait streamB failed: %v", err)
	}
	_ = streamB.Close()
	seedHandle.StopGraceful()

	// 6. Now start server 2 on the original address with the seeded backend and data dir.
	// Startup recovery carries the local segment / backend, so witness 1 with the divergent
	// payload is immediately in HelloAck when stream reconnects.
	handle2 := startBufferServerOnAddr(t, backend2, srv2DataDir, addr)
	defer handle2.StopGraceful()

	// 7. When stream reconnects, handleHelloAck observes divergence at witnessHead=1
	// and discards local records 2 and 3. The in-flight waiter for seq 3 MUST fail promptly!
	select {
	case err := <-waitErrCh:
		if err == nil {
			t.Fatalf("expected error from in-flight waiter for discarded sequence, got nil")
		}
		if !errors.Is(err, ErrRecordDiscarded) {
			t.Fatalf("expected ErrRecordDiscarded, got: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("in-flight waiter for discarded sequence hung!")
	}

	// 8. Any new call to Wait for the discarded sequence must also fail immediately with ErrRecordDiscarded
	err = stream.Wait(ctx, seq3, Witness, false)
	if err == nil || !errors.Is(err, ErrRecordDiscarded) {
		t.Fatalf("expected subsequent Wait for discarded sequence to return ErrRecordDiscarded, got: %v", err)
	}
}

func startBufferServerOnAddr(t *testing.T, backend objectstore.Backend, dataDir string, addr string) *testServerHandle {
	ctx := t.Context()
	srv, err := buffer.NewServer(ctx, buffer.ServerConfig{
		Backend:       backend,
		DataDir:       dataDir,
		FlushInterval: 10 * time.Second,
		BatchMaxDelay: 2 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("failed to start buffer server: %v", err)
	}

	listener, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatalf("failed to listen on %s: %v", addr, err)
	}

	grpcServer := grpc.NewServer()
	pb.RegisterWalBufferServer(grpcServer, srv)

	go func() {
		_ = grpcServer.Serve(listener)
	}()

	handle := &testServerHandle{
		t:          t,
		srv:        srv,
		addr:       listener.Addr().String(),
		grpcServer: grpcServer,
		listener:   listener,
	}
	t.Cleanup(func() {
		handle.StopGraceful()
	})
	return handle
}

func TestClientReconnectAfterBufferCrash(t *testing.T) {
	backend := inmemorystorage.New()
	bufDir1 := t.TempDir()

	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to reserve port: %v", err)
	}
	addr := l.Addr().String()
	_ = l.Close()

	handle1 := startBufferServerOnAddr(t, backend, bufDir1, addr)

	clientDir := t.TempDir()
	streamID := uuid.New()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	stream, err := Open(ctx, clientDir, streamID, addr)
	if err != nil {
		t.Fatalf("failed to open stream: %v", err)
	}
	defer stream.Close()

	// Append 5 records
	for i := 1; i <= 5; i++ {
		seq, err := stream.Append(ctx, []byte(fmt.Sprintf("record-%d", i)))
		if err != nil {
			t.Fatalf("append %d failed: %v", i, err)
		}
		if err := stream.Wait(ctx, seq, Witness, false); err != nil {
			t.Fatalf("wait witness %d failed: %v", seq, err)
		}
	}
	// Flush 1..5 to backend so restarted buffer starts with witness head = 5
	if _, err := handle1.srv.Flush(ctx, &pb.FlushRequest{}); err != nil {
		t.Fatalf("flush failed: %v", err)
	}

	// Append 5 more records (witness only, above buffer's backend watermark 5)
	for i := 6; i <= 10; i++ {
		seq, err := stream.Append(ctx, []byte(fmt.Sprintf("record-%d", i)))
		if err != nil {
			t.Fatalf("append %d failed: %v", i, err)
		}
		if err := stream.Wait(ctx, seq, Witness, false); err != nil {
			t.Fatalf("wait witness %d failed: %v", seq, err)
		}
	}

	// Crash stop buffer service WITHOUT Close()
	handle1.StopWithoutClose()

	// Restart buffer service on the SAME address with empty data dir (failover to another worker node).
	// Restarted buffer recovers segments 1..5 from backend, so its initial witness watermark is 5.
	// The client has local records 6..10 above this witness head.
	handle2 := startBufferServerOnAddr(t, backend, t.TempDir(), addr)
	defer handle2.StopGraceful()

	// Wait for client to reconnect, replay unacknowledged records 6..10, and advance witness ack.
	if err := stream.Wait(ctx, 10, Witness, false); err != nil {
		t.Fatalf("failed waiting for witness ack on running stream after restart: %v", err)
	}

	// Append a new record and ensure it completes on the new buffer
	seq11, err := stream.Append(ctx, []byte("record-11"))
	if err != nil {
		t.Fatalf("append 11 failed: %v", err)
	}
	if err := stream.Wait(ctx, seq11, Witness, false); err != nil {
		t.Fatalf("wait 11 failed: %v", err)
	}

	// Tail all records from restarted buffer to verify 1..11 are all present and contiguous
	tailCtx, tailCancel := context.WithTimeout(ctx, 3*time.Second)
	defer tailCancel()
	tailIter, err := TailStream(tailCtx, handle2.addr, streamID, 0)
	if err != nil {
		t.Fatalf("TailStream failed: %v", err)
	}
	var receivedSeqs []uint64
	for seq := range tailIter {
		receivedSeqs = append(receivedSeqs, seq)
		if len(receivedSeqs) == 11 {
			break
		}
	}
	expectedSeqs := []uint64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11}
	if len(receivedSeqs) != len(expectedSeqs) {
		t.Fatalf("expected %d records after restart, got %d: %v", len(expectedSeqs), len(receivedSeqs), receivedSeqs)
	}
	for i, seq := range receivedSeqs {
		if seq != expectedSeqs[i] {
			t.Errorf("at index %d: expected seq %d, got %d", i, expectedSeqs[i], seq)
		}
	}
}

type faultInjectingStore struct {
	SegmentStore
	mu           sync.Mutex
	failCount    int
	successCount int
}

func (f *faultInjectingStore) TruncateAfter(ctx context.Context, seq uint64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failCount < 2 {
		f.failCount++
		return fmt.Errorf("injected TruncateAfter failure #%d", f.failCount)
	}
	f.successCount++
	return f.SegmentStore.TruncateAfter(ctx, seq)
}

func TestDivergenceTruncateRetryRecovery(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	backend := inmemorystorage.New()
	handle := startBufferServer(t, backend, t.TempDir())
	defer handle.StopGraceful()

	streamID := uuid.New()

	// 1. Another node writes authoritative records 1..2 to wal-buffer (witness watermark = 2)
	nodeBDir := t.TempDir()
	streamB, err := Open(ctx, nodeBDir, streamID, handle.addr)
	if err != nil {
		t.Fatalf("Open streamB failed: %v", err)
	}
	for i := 1; i <= 2; i++ {
		seq, err := streamB.Append(ctx, []byte(fmt.Sprintf("auth-record-%d", i)))
		if err != nil {
			t.Fatalf("streamB append %d failed: %v", i, err)
		}
		if err := streamB.Wait(ctx, seq, Witness, false); err != nil {
			t.Fatalf("streamB wait %d failed: %v", seq, err)
		}
	}
	if err := streamB.Close(); err != nil {
		t.Fatalf("streamB close failed: %v", err)
	}

	// 2. Client writes records 1..5 locally (diverging from authoritative buffer history at seq 2)
	clientDir := t.TempDir()
	writeLocalSegmentRecords(t, clientDir, streamID, 5, "divergent-record")

	// 3. Re-open local store with fault injection wrapping TruncateAfter to fail twice then succeed
	realStore, recovered, err := wal.NewClientSegmentStore(clientDir, fmt.Sprintf("stream-%s", streamID.String()), 100)
	if err != nil {
		t.Fatalf("NewClientSegmentStore failed: %v", err)
	}
	faultStore := &faultInjectingStore{SegmentStore: realStore}

	// 4. Open client stream against wal-buffer with fast retry backoff
	stream, err := Open(ctx, clientDir, streamID, handle.addr,
		WithStore(faultStore, recovered),
		WithDegradedRetryBackoff(10*time.Millisecond, 50*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("expected Open to succeed in degraded state, got: %v", err)
	}
	defer stream.Close()

	// 5. Verify stream is degraded during initial truncate failures
	degErr := stream.Degraded()
	if degErr == nil {
		t.Fatalf("expected stream to be degraded initially")
	}

	// Operations while degraded must fail immediately with DegradedError
	if _, appErr := stream.Append(ctx, []byte("should-fail-while-degraded")); appErr == nil || !errors.Is(appErr, degErr) {
		t.Fatalf("expected Append to fail with DegradedError while degraded, got: %v", appErr)
	}
	if waitErr := stream.Wait(ctx, 1, Witness, false); waitErr == nil || !errors.Is(waitErr, degErr) {
		t.Fatalf("expected Wait to fail with DegradedError while degraded, got: %v", waitErr)
	}

	// 6. Wait for automatic retry to succeed and clear degraded state
	recoveredHealthy := false
	for start := time.Now(); time.Since(start) < 5*time.Second; {
		if stream.Degraded() == nil {
			recoveredHealthy = true
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if !recoveredHealthy {
		t.Fatalf("expected stream to recover to healthy after retry succeeded")
	}

	// 7. Verify subsequent append and wait complete successfully
	seqNew, err := stream.Append(ctx, []byte("recovered-record-new"))
	if err != nil {
		t.Fatalf("append after recovery failed: %v", err)
	}
	if err := stream.Wait(ctx, seqNew, Witness, false); err != nil {
		t.Fatalf("wait after recovery failed: %v", err)
	}
	if seqNew != 3 {
		t.Fatalf("expected new record sequence after recovery to be 3 (resuming from buffer watermark 2), got: %d", seqNew)
	}

	// 8. Verify divergence was resolved exactly once
	faultStore.mu.Lock()
	if faultStore.failCount != 2 {
		t.Errorf("expected exactly 2 truncate failures, got %d", faultStore.failCount)
	}
	faultStore.mu.Unlock()
}

func TestMoveSegmentsAside(t *testing.T) {
	dir := t.TempDir()
	streamID1 := uuid.New()
	streamID2 := uuid.New()

	// Create dummy segment and recover files for stream1
	seg1 := filepath.Join(dir, fmt.Sprintf("stream-%s-0000000000000000001.wal", streamID1.String()))
	rec1 := filepath.Join(dir, fmt.Sprintf("stream-%s-0000000000000000001.wal.123456789.recover", streamID1.String()))
	if err := os.WriteFile(seg1, []byte("seg1-content"), 0644); err != nil {
		t.Fatalf("WriteFile seg1 failed: %v", err)
	}
	if err := os.WriteFile(rec1, []byte("rec1-content"), 0644); err != nil {
		t.Fatalf("WriteFile rec1 failed: %v", err)
	}

	// Create dummy segment and recover files for stream2
	seg2 := filepath.Join(dir, fmt.Sprintf("stream-%s-0000000000000000001.wal", streamID2.String()))
	rec2 := filepath.Join(dir, fmt.Sprintf("stream-%s-0000000000000000001.wal.987654321.recover", streamID2.String()))
	if err := os.WriteFile(seg2, []byte("seg2-content"), 0644); err != nil {
		t.Fatalf("WriteFile seg2 failed: %v", err)
	}
	if err := os.WriteFile(rec2, []byte("rec2-content"), 0644); err != nil {
		t.Fatalf("WriteFile rec2 failed: %v", err)
	}

	// Create unrelated file and directory
	otherFile := filepath.Join(dir, "other.txt")
	if err := os.WriteFile(otherFile, []byte("other-content"), 0644); err != nil {
		t.Fatalf("WriteFile otherFile failed: %v", err)
	}
	otherSubdir := filepath.Join(dir, "otherdir")
	if err := os.Mkdir(otherSubdir, 0755); err != nil {
		t.Fatalf("Mkdir otherSubdir failed: %v", err)
	}

	// Move stream1 aside
	movedDir, err := MoveSegmentsAside(dir, streamID1)
	if err != nil {
		t.Fatalf("MoveSegmentsAside failed: %v", err)
	}
	if !strings.HasSuffix(movedDir, ".degraded") {
		t.Fatalf("expected movedDir to end with .degraded, got: %s", movedDir)
	}
	expectedPrefix := filepath.Join(dir, fmt.Sprintf("stream-%s.", streamID1.String()))
	if !strings.HasPrefix(movedDir, expectedPrefix) {
		t.Fatalf("expected movedDir to have prefix %s, got: %s", expectedPrefix, movedDir)
	}

	// Verify stream1 files moved into movedDir
	if _, err := os.Stat(filepath.Join(movedDir, filepath.Base(seg1))); err != nil {
		t.Errorf("expected seg1 in movedDir: %v", err)
	}
	if _, err := os.Stat(filepath.Join(movedDir, filepath.Base(rec1))); err != nil {
		t.Errorf("expected rec1 in movedDir: %v", err)
	}

	// Verify stream1 files NO LONGER in dir
	if _, err := os.Stat(seg1); !os.IsNotExist(err) {
		t.Errorf("expected seg1 removed from dir: %v", err)
	}
	if _, err := os.Stat(rec1); !os.IsNotExist(err) {
		t.Errorf("expected rec1 removed from dir: %v", err)
	}

	// Verify stream2 files and unrelated files REMAIN in dir untouched
	if _, err := os.Stat(seg2); err != nil {
		t.Errorf("expected seg2 still in dir: %v", err)
	}
	if _, err := os.Stat(rec2); err != nil {
		t.Errorf("expected rec2 still in dir: %v", err)
	}
	if _, err := os.Stat(otherFile); err != nil {
		t.Errorf("expected otherFile still in dir: %v", err)
	}

	// Calling MoveSegmentsAside with empty dir returns empty string without error
	p, err := MoveSegmentsAside("", streamID1)
	if err != nil || p != "" {
		t.Fatalf("expected ('', nil) for empty dir, got (%q, %v)", p, err)
	}
}

func TestClientOpen_RequiresTargetOrGRPCClient(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	streamID := uuid.New()

	_, err := Open(ctx, dir, streamID, "")
	if err == nil {
		t.Fatal("expected Open without target or gRPC client to fail, got nil")
	}
}

type syncCountingSegmentStore struct {
	SegmentStore
	syncCount atomic.Int64
}

func (s *syncCountingSegmentStore) Sync() error {
	s.syncCount.Add(1)
	return s.SegmentStore.Sync()
}

// TestAppendDefersFsyncToWait verifies that streamImpl.Append does not sync
// the local segment store per record, but defers Sync() until Wait(Local) is called.
func TestAppendDefersFsyncToWait(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	backend := inmemorystorage.New()
	handle := startBufferServer(t, backend, t.TempDir())
	defer handle.StopGraceful()

	clientDir := t.TempDir()
	streamID := uuid.New()

	realStore, recovered, err := wal.NewClientSegmentStore(clientDir, fmt.Sprintf("stream-%s", streamID.String()), 1024*1024)
	if err != nil {
		t.Fatalf("NewClientSegmentStore failed: %v", err)
	}

	countingStore := &syncCountingSegmentStore{SegmentStore: realStore}
	stream, err := Open(ctx, clientDir, streamID, handle.addr, WithStore(countingStore, recovered))
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer func() {
		if closeErr := stream.Close(); closeErr != nil {
			t.Errorf("stream.Close failed: %v", closeErr)
		}
	}()

	// Append N records
	const recordCount = 10
	var lastSequence uint64
	for i := 0; i < recordCount; i++ {
		seq, appendErr := stream.Append(ctx, []byte(fmt.Sprintf("record-%d", i)))
		if appendErr != nil {
			t.Fatalf("Append record %d failed: %v", i, appendErr)
		}
		lastSequence = seq
	}

	// Zero syncs should have occurred during Appends
	syncsBeforeWait := countingStore.syncCount.Load()
	if syncsBeforeWait != 0 {
		t.Fatalf("expected 0 syncs during Appends, got %d", syncsBeforeWait)
	}

	// One Wait(Local) must execute exactly one Sync()
	if waitErr := stream.Wait(ctx, lastSequence, Local, false); waitErr != nil {
		t.Fatalf("Wait(Local) failed: %v", waitErr)
	}

	syncsAfterWait := countingStore.syncCount.Load()
	if syncsAfterWait != 1 {
		t.Fatalf("expected exactly 1 sync after Wait(Local), got %d", syncsAfterWait)
	}
}

// 18. Wait(Permanent, requestFlush=true) straddling a buffer restart completes promptly after reconnect.
func TestWaitPermanentAcrossBufferRestart(t *testing.T) {
	backend := inmemorystorage.New()
	bufferDirectory1 := t.TempDir()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to reserve port: %v", err)
	}
	address := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatalf("failed to close listener: %v", err)
	}

	handle1 := startBufferServerOnAddr(t, backend, bufferDirectory1, address)

	clientDir := t.TempDir()
	streamID := uuid.New()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	flushAttempted := make(chan struct{}, 1)
	interceptor := func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		err := invoker(ctx, method, req, reply, cc, opts...)
		if method == "/wal.v1alpha1.WalBuffer/Flush" {
			select {
			case flushAttempted <- struct{}{}:
			default:
			}
		}
		return err
	}

	stream, err := Open(ctx, clientDir, streamID, address, WithDialOptions(grpc.WithUnaryInterceptor(interceptor)))
	if err != nil {
		t.Fatalf("failed to open stream: %v", err)
	}
	defer func() {
		if err := stream.Close(); err != nil {
			t.Errorf("failed to close stream: %v", err)
		}
	}()

	// 1. Append a record and wait for witness on buffer 1
	seq, err := stream.Append(ctx, []byte("record-1"))
	if err != nil {
		t.Fatalf("append failed: %v", err)
	}
	if err := stream.Wait(ctx, seq, Witness, false); err != nil {
		t.Fatalf("wait witness failed: %v", err)
	}

	// 2. Stop buffer 1 without closing it (simulating ungraceful crash)
	handle1.StopWithoutClose()

	// 3. Start Wait(seq, Permanent, true)
	waitErrCh := make(chan error, 1)
	go func() {
		waitErrCh <- stream.Wait(ctx, seq, Permanent, true)
	}()

	// Ensure the initial Flush RPC was attempted (and failed against the stopped buffer 1)
	select {
	case <-flushAttempted:
	case <-ctx.Done():
		t.Fatalf("context cancelled waiting for flush RPC attempt: %v", ctx.Err())
	}

	// 4. Start buffer 2 on the same address with an empty data directory (successor flush interval is 10s)
	handle2 := startBufferServerOnAddr(t, backend, t.TempDir(), address)
	defer handle2.StopGraceful()

	// Wait(Permanent) must complete well inside the 10s flush interval
	select {
	case err := <-waitErrCh:
		if err != nil {
			t.Fatalf("Wait(Permanent) failed: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("Wait(Permanent) did not complete within 3s; stalled waiting for successor periodic flush")
	}

	_, _, permanent := stream.Watermarks()
	if permanent < seq {
		t.Fatalf("expected permanent watermark >= %d, got %d", seq, permanent)
	}
}

type notifyingContext struct {
	context.Context
	onDone func()
}

func (c *notifyingContext) Done() <-chan struct{} {
	if c.onDone != nil {
		c.onDone()
	}
	return c.Context.Done()
}

// 19. A flush requested while a Flush RPC is in flight triggers a trailing flush on completion.
func TestWaitPermanentWhileFlushInFlight(t *testing.T) {
	backend := inmemorystorage.New()
	handle := startBufferServer(t, backend, t.TempDir()) // 10s flush interval
	defer handle.StopGraceful()

	clientDir := t.TempDir()
	streamID := uuid.New()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	firstFlushRunning := make(chan struct{})
	releaseFirstFlush := make(chan struct{})
	var flushCount atomic.Int32

	interceptor := func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if method == "/wal.v1alpha1.WalBuffer/Flush" {
			if flushCount.Add(1) == 1 {
				err := invoker(ctx, method, req, reply, cc, opts...)
				close(firstFlushRunning)
				<-releaseFirstFlush
				return err
			}
		}
		return invoker(ctx, method, req, reply, cc, opts...)
	}

	stream, err := Open(ctx, clientDir, streamID, handle.addr, WithDialOptions(grpc.WithUnaryInterceptor(interceptor)))
	if err != nil {
		t.Fatalf("failed to open stream: %v", err)
	}
	defer func() {
		if err := stream.Close(); err != nil {
			t.Errorf("stream.Close failed: %v", err)
		}
	}()

	// 1. Append record 1 and wait for witness
	seq1, err := stream.Append(ctx, []byte("record-1"))
	if err != nil {
		t.Fatalf("append 1 failed: %v", err)
	}
	if err := stream.Wait(ctx, seq1, Witness, false); err != nil {
		t.Fatalf("wait witness 1 failed: %v", err)
	}

	// 2. Start Wait(seq1, Permanent, true). This triggers the first Flush RPC.
	wait1ErrCh := make(chan error, 1)
	go func() {
		wait1ErrCh <- stream.Wait(ctx, seq1, Permanent, true)
	}()

	// 3. Wait until the first Flush RPC has executed on the server and is held in the interceptor.
	select {
	case <-firstFlushRunning:
	case <-ctx.Done():
		t.Fatalf("context cancelled waiting for first flush to start: %v", ctx.Err())
	}

	// 4. Append record 2 and wait for witness while the first Flush RPC is still in flight on the client.
	seq2, err := stream.Append(ctx, []byte("record-2"))
	if err != nil {
		t.Fatalf("append 2 failed: %v", err)
	}
	if err := stream.Wait(ctx, seq2, Witness, false); err != nil {
		t.Fatalf("wait witness 2 failed: %v", err)
	}

	// 5. Register the second permanent waiter while the first Flush RPC is still in flight.
	waiter2Registered := make(chan struct{})
	var notifyOnce sync.Once
	hookCtx := &notifyingContext{
		Context: ctx,
		onDone: func() {
			notifyOnce.Do(func() {
				close(waiter2Registered)
			})
		},
	}

	wait2ErrCh := make(chan error, 1)
	go func() {
		wait2ErrCh <- stream.Wait(hookCtx, seq2, Permanent, true)
	}()

	select {
	case <-waiter2Registered:
	case <-ctx.Done():
		t.Fatalf("context cancelled waiting for second waiter to register: %v", ctx.Err())
	}

	// 6. Release the first Flush RPC. On completion, triggerFlushLocked must see
	// flushRequestedWhileInFlight and immediately issue a second Flush RPC for record 2.
	close(releaseFirstFlush)

	select {
	case err := <-wait1ErrCh:
		if err != nil {
			t.Fatalf("Wait(Permanent) 1 failed: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("Wait(Permanent) 1 timed out")
	}

	select {
	case err := <-wait2ErrCh:
		if err != nil {
			t.Fatalf("Wait(Permanent) 2 failed: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("Wait(Permanent) 2 did not complete within 3s; stalled waiting for periodic flush")
	}

	if count := flushCount.Load(); count != 2 {
		t.Fatalf("expected 2 Flush RPCs issued, got %d", count)
	}

	_, _, permanent := stream.Watermarks()
	if permanent < seq2 {
		t.Fatalf("expected permanent watermark >= %d, got %d", seq2, permanent)
	}
}

func TestStreamState_ClosedIsTerminal(t *testing.T) {
	stream := &streamImpl{state: stateConnecting{}}
	stream.mu.Lock()
	defer stream.mu.Unlock()

	if previous := stream.setStateLocked(stateVerifying{}); previous != (stateConnecting{}) {
		t.Fatalf("expected previous state stateConnecting, got %T", previous)
	}
	closedState := stateClosed{degraded: &DegradedError{Cause: errors.New("truncate failed")}}
	if previous := stream.setStateLocked(closedState); previous != (stateVerifying{}) {
		t.Fatalf("expected previous state stateVerifying, got %T", previous)
	}

	for _, next := range []streamState{
		stateConnecting{},
		stateVerifying{},
		stateReady{},
		stateDegraded{err: &DegradedError{Cause: errors.New("other")}, truncateSeq: 1},
		stateRefused{err: errors.New("refused")},
		stateClosed{},
	} {
		if previous := stream.setStateLocked(next); previous != closedState {
			t.Fatalf("setStateLocked(%T): expected previous state %+v, got %+v", next, closedState, previous)
		}
		if stream.state != closedState {
			t.Fatalf("setStateLocked(%T): expected state to stay %+v, got %+v", next, closedState, stream.state)
		}
	}
}

func TestStreamState_RefusedIsTerminalUntilClose(t *testing.T) {
	stream := &streamImpl{state: stateReady{}, cancelCtx: t.Context()}
	waiter := &syncWaiter{seq: 1, level: Witness, done: make(chan error, 1)}
	stream.waiters = []*syncWaiter{waiter}

	stream.failRefused(status.Error(codes.InvalidArgument, "gap"))
	if err := <-waiter.done; status.Code(err) != codes.InvalidArgument {
		t.Fatalf("pending waiter error = %v (code %v), want InvalidArgument", err, status.Code(err))
	}

	stream.mu.Lock()
	defer stream.mu.Unlock()
	refusedState := stream.state

	for _, next := range []streamState{
		stateConnecting{},
		stateVerifying{},
		stateReady{},
		stateDegraded{err: &DegradedError{Cause: errors.New("other")}, truncateSeq: 1},
		stateRefused{err: errors.New("other")},
	} {
		if previous := stream.setStateLocked(next); previous != refusedState {
			t.Fatalf("setStateLocked(%T): expected previous state %+v, got %+v", next, refusedState, previous)
		}
		if stream.state != refusedState {
			t.Fatalf("setStateLocked(%T): expected state to stay %+v, got %+v", next, refusedState, stream.state)
		}
	}

	if previous := stream.setStateLocked(stateClosed{}); previous != refusedState {
		t.Fatalf("setStateLocked(stateClosed): expected previous state %+v, got %+v", refusedState, previous)
	}
	if stream.state != (stateClosed{}) {
		t.Fatalf("setStateLocked(stateClosed): expected stateClosed, got %+v", stream.state)
	}
}

func TestClose_PreservesDegradedError(t *testing.T) {
	cancelCtx, cancelFunc := context.WithCancel(t.Context())
	degradedErr := &DegradedError{Cause: errors.New("truncate failed"), At: time.Now()}
	replicationDone := make(chan struct{})
	close(replicationDone)
	stream := &streamImpl{
		state:               stateDegraded{err: degradedErr, truncateSeq: 2},
		closing:             make(chan struct{}),
		replicationDone:     replicationDone,
		initialHelloAckDone: make(chan struct{}),
		cancelCtx:           cancelCtx,
		cancelFunc:          cancelFunc,
	}

	if err := stream.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	if got := stream.Degraded(); got != degradedErr {
		t.Fatalf("Degraded after Close = %v, want %v", got, degradedErr)
	}
	if _, err := stream.Append(t.Context(), []byte("x")); !errors.Is(err, ErrClosed) {
		t.Fatalf("Append after Close = %v, want ErrClosed", err)
	}
}

func TestAppendWaitsWhileVerifying(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	handle := startBufferServer(t, inmemorystorage.New(), t.TempDir())
	streamID := uuid.New()

	seedStream, err := Open(ctx, t.TempDir(), streamID, handle.addr, WithoutFsync())
	if err != nil {
		t.Fatalf("Open seedStream failed: %v", err)
	}
	appendAndWaitWitness(t, seedStream, "auth-record-1")
	if err := seedStream.Close(); err != nil {
		t.Fatalf("seedStream.Close failed: %v", err)
	}

	clientDir := t.TempDir()
	writeLocalSegmentRecords(t, clientDir, streamID, 2, "divergent-record")
	realStore, recovered, err := wal.NewClientSegmentStore(clientDir, fmt.Sprintf("stream-%s", streamID.String()), 100)
	if err != nil {
		t.Fatalf("NewClientSegmentStore failed: %v", err)
	}

	// Hold the second Append stream open so the stream stays in stateVerifying
	// after degraded truncate recovery succeeds.
	var appendCalls atomic.Int32
	secondHandshakeStarted := make(chan struct{})
	releaseHandshake := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseHandshake) }) }

	interceptor := func(ctx context.Context, description *grpc.StreamDesc, connection *grpc.ClientConn, method string, streamer grpc.Streamer, callOptions ...grpc.CallOption) (grpc.ClientStream, error) {
		if method == "/wal.v1alpha1.WalBuffer/Append" && appendCalls.Add(1) == 2 {
			close(secondHandshakeStarted)
			select {
			case <-releaseHandshake:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		return streamer(ctx, description, connection, method, callOptions...)
	}

	stream, err := Open(ctx, clientDir, streamID, handle.addr,
		WithStore(&faultInjectingStore{SegmentStore: realStore}, recovered),
		WithDegradedRetryBackoff(10*time.Millisecond, 50*time.Millisecond),
		WithDialOptions(grpc.WithStreamInterceptor(interceptor)),
	)
	if err != nil {
		t.Fatalf("expected Open to succeed in degraded state, got: %v", err)
	}
	defer func() {
		release()
		if err := stream.Close(); err != nil {
			t.Errorf("stream.Close failed: %v", err)
		}
	}()

	select {
	case <-secondHandshakeStarted:
	case <-ctx.Done():
		t.Fatalf("timed out waiting for post-recovery handshake: %v", ctx.Err())
	}

	type appendResult struct {
		sequence uint64
		err      error
	}
	appendDone := make(chan appendResult, 1)
	appendBlocked := make(chan struct{})
	var doneCalls atomic.Int32
	appendCtx := &notifyingContext{
		Context: ctx,
		onDone: func() {
			if doneCalls.Add(1) == 2 {
				close(appendBlocked)
			}
		},
	}
	go func() {
		sequence, err := stream.Append(appendCtx, []byte("after-recovery"))
		appendDone <- appendResult{sequence: sequence, err: err}
	}()

	select {
	case result := <-appendDone:
		t.Fatalf("Append returned while state was verifying (seq=%d, err=%v)", result.sequence, result.err)
	case <-appendBlocked:
	case <-ctx.Done():
		t.Fatalf("timed out waiting for Append to block while verifying: %v", ctx.Err())
	}

	release()

	select {
	case result := <-appendDone:
		if result.err != nil || result.sequence != 2 {
			t.Fatalf("Append after handshake: got (seq=%d, err=%v), want (2, nil)", result.sequence, result.err)
		}
	case <-ctx.Done():
		t.Fatalf("timed out waiting for Append to complete after handshake: %v", ctx.Err())
	}
}

func TestSequenceGapRefusalIsTerminal(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	recorder := startRecordingBuffer(t)
	streamID := uuid.New()
	clientDir := t.TempDir()

	store, _, err := wal.NewClientSegmentStore(clientDir, fmt.Sprintf("stream-%s", streamID.String()), 16*1024*1024)
	if err != nil {
		t.Fatalf("NewClientSegmentStore failed: %v", err)
	}
	payload := make([]byte, 64*1024)
	// Exceed the HTTP/2 and bufconn buffers so stream.Send hits io.EOF
	// after the server refuses sequence 5 and ends the stream.
	for sequence := uint64(5); sequence < 105; sequence++ {
		if err := store.Append(&wal.ClientRecord{StreamID: streamID, StreamSeq: sequence, Payload: payload}); err != nil {
			t.Fatalf("store.Append(%d) failed: %v", sequence, err)
		}
	}
	if err := store.Close(); err != nil {
		t.Fatalf("store.Close failed: %v", err)
	}

	gapStream, err := Open(ctx, clientDir, streamID, "passthrough://bufnet",
		WithDialOptions(recorder.dialOptions...), WithClientID("gap-client"), WithoutFsync())
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	t.Cleanup(func() {
		if err := gapStream.Close(); err != nil {
			t.Errorf("gapStream.Close failed: %v", err)
		}
	})
	healthyStream := openTestStream(t, uuid.New(), recorder.dialOptions, WithClientID("healthy-client"))

	waitError := gapStream.Wait(ctx, 5, Witness, false)
	if status.Code(waitError) != codes.InvalidArgument || !strings.Contains(waitError.Error(), "sequence gap: expected 1, got 5") {
		t.Fatalf("Wait(Witness) error = %v (code %v), want InvalidArgument sequence gap: expected 1, got 5", waitError, status.Code(waitError))
	}
	if _, appendError := gapStream.Append(ctx, []byte("after-refusal")); status.Code(appendError) != codes.InvalidArgument || !strings.Contains(appendError.Error(), "sequence gap") {
		t.Fatalf("Append after refusal = %v (code %v), want InvalidArgument sequence gap", appendError, status.Code(appendError))
	}
	if flushError := gapStream.Flush(ctx); status.Code(flushError) != codes.InvalidArgument {
		t.Fatalf("Flush after refusal = %v (code %v), want InvalidArgument", flushError, status.Code(flushError))
	}
	if degraded := gapStream.Degraded(); degraded != nil {
		t.Fatalf("Degraded after refusal = %v, want nil", degraded)
	}

	select {
	case <-gapStream.(*streamImpl).replicationDone:
	case <-ctx.Done():
		t.Fatalf("replication loop did not exit after terminal refusal: %v", ctx.Err())
	}
	select {
	case <-recorder.sessionEnded:
	case <-ctx.Done():
		t.Fatalf("server session did not end after terminal refusal: %v", ctx.Err())
	}
	if sessions := recorder.helloCount("gap-client"); sessions != 1 {
		t.Fatalf("server saw %d sessions from gap-client, want 1", sessions)
	}

	appendAndWaitWitness(t, healthyStream, "healthy-1")
	appendAndWaitWitness(t, healthyStream, "healthy-2")
}

func TestRetryableRefusalsReconnectAndCommit(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	bufferTest, _ := buffertest.Start(ctx, t)
	var sessionNumber atomic.Int32
	_, dialOptions := serveAppendFunc(t, func(stream pb.WalBuffer_AppendServer) error {
		switch sessionNumber.Add(1) {
		case 1:
			if err := sendHelloAck(stream); err != nil {
				return err
			}
			if _, err := stream.Recv(); err != nil {
				return err
			}
			return status.Error(codes.Internal, "commit failed")
		case 2:
			_, _ = stream.Recv()
			return grpcutil.ResendStatus("busy", 10*time.Millisecond)
		case 3:
			_, _ = stream.Recv()
			return status.Error(codes.Unavailable, "server shutting down")
		default:
			return bufferTest.Server.Append(stream)
		}
	})

	stream := openTestStream(t, uuid.New(), dialOptions, WithClientID("retry-client"))
	appendAndWaitWitness(t, stream, "survives-retries")
	if got := sessionNumber.Load(); got != 4 {
		t.Fatalf("server saw %d sessions, want 4", got)
	}
}
