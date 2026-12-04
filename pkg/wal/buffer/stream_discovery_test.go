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

package buffer

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/wal/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/grpcutil"
	"github.com/gke-labs/in-cluster-storage/pkg/objectstore"
	"github.com/gke-labs/in-cluster-storage/pkg/objectstore/inmemorystorage"
	"github.com/gke-labs/in-cluster-storage/pkg/wal"
	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// streamListingFaultBackend wraps a Backend to inject per-stream ListObjects
// and GetObject failures without affecting aggregated segment prefixes.
type streamListingFaultBackend struct {
	objectstore.Backend
	failStreamList atomic.Bool
	failStreamGet  atomic.Bool
}

// isPerStreamKey reports whether keyOrPrefix belongs to a per-stream path
// rather than the aggregated WAL segment prefix.
func isPerStreamKey(keyOrPrefix string) bool {
	return strings.HasPrefix(keyOrPrefix, "streams/") && !strings.HasPrefix(keyOrPrefix, "streams/wal/")
}

// ListObjects returns ErrUnavailable for per-stream prefixes while failStreamList is enabled.
func (b *streamListingFaultBackend) ListObjects(ctx context.Context, volumeID, prefix string) ([]objectstore.ObjectEntry, error) {
	if b.failStreamList.Load() && isPerStreamKey(prefix) {
		return nil, fmt.Errorf("list: %w", objectstore.ErrUnavailable)
	}
	return b.Backend.ListObjects(ctx, volumeID, prefix)
}

// GetObject returns ErrUnavailable for per-stream objects while failStreamGet is enabled.
func (b *streamListingFaultBackend) GetObject(ctx context.Context, volumeID, key string, offset, length int64, writer io.Writer) error {
	if b.failStreamGet.Load() && isPerStreamKey(key) {
		return fmt.Errorf("get: %w", objectstore.ErrUnavailable)
	}
	return b.Backend.GetObject(ctx, volumeID, key, offset, length, writer)
}

// seedRemoteSealedStream writes 1..recordCount for streamID, flushes, seals,
// and uploads the sealed object, returning the seed server's local dataDir.
func seedRemoteSealedStream(t *testing.T, ctx context.Context, backend objectstore.Backend, streamID uuid.UUID, recordCount uint64) string {
	t.Helper()
	dataDir := t.TempDir()
	seedServer, err := NewServer(ctx, ServerConfig{
		Backend:       backend,
		DataDir:       dataDir,
		FlushInterval: 10 * time.Second,
		BatchMaxDelay: 2 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewServer (seed) failed: %v", err)
	}
	for sequence := uint64(1); sequence <= recordCount; sequence++ {
		appendDirectRecord(t, seedServer, streamID, sequence, fmt.Appendf(nil, "record-%d", sequence))
	}
	if _, err := seedServer.Flush(ctx, &pb.FlushRequest{}); err != nil {
		t.Fatalf("Flush failed: %v", err)
	}
	if err := seedServer.SealStream(ctx, streamID); err != nil {
		t.Fatalf("SealStream failed: %v", err)
	}
	if err := seedServer.Close(); err != nil {
		t.Fatalf("seedServer.Close failed: %v", err)
	}
	return dataDir
}

// dialTestServer starts a WAL buffer gRPC server on dataDir and returns the server, its address, and a client.
func dialTestServer(t *testing.T, backend objectstore.Backend, dataDir string) (*Server, string, pb.WalBufferClient) {
	t.Helper()
	server, address, cleanup := startTestServer(t, backend, dataDir)
	t.Cleanup(cleanup)

	connection, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient failed: %v", err)
	}
	t.Cleanup(func() {
		if closeErr := connection.Close(); closeErr != nil {
			t.Errorf("connection.Close failed: %v", closeErr)
		}
	})
	return server, address, pb.NewWalBufferClient(connection)
}

// closeSessionCleanly half-closes the Append stream and drains until the server
// finishes the RPC (io.EOF) so detachSession has completed before returning.
func closeSessionCleanly(t *testing.T, clientSession *session) {
	t.Helper()
	if err := clientSession.stream.CloseSend(); err != nil {
		t.Fatalf("CloseSend failed: %v", err)
	}
	for {
		_, err := clientSession.stream.Recv()
		if errors.Is(err, io.EOF) {
			return
		}
		if err != nil {
			t.Fatalf("Recv until EOF failed: %v", err)
		}
	}
}

// waitForStreamIdle waits until streamID has no attached Append handlers,
// forwarder waiters, or in-flight commits so idle eviction can remove its streamState.
func waitForStreamIdle(t *testing.T, server *Server, streamID uuid.UUID) {
	t.Helper()
	server.mu.RLock()
	state := server.streams[streamID.String()]
	server.mu.RUnlock()
	if state == nil {
		return
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		state.mu.Lock()
		attachments, waiters, inFlight := state.attachments, state.waiters, state.inFlight
		state.mu.Unlock()
		if attachments == 0 && waiters == 0 && inFlight == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for stream %s to become idle (attachments=%d, waiters=%d, inFlight=%d)",
				streamID, attachments, waiters, inFlight)
		}
		runtime.Gosched()
	}
}

// sendHello performs a short-lived Hello handshake via openSession and closes the session.
func sendHello(t *testing.T, ctx context.Context, address string, streamID uuid.UUID) (*pb.HelloAck, error) {
	t.Helper()
	sessionCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	sess, helloAck, err := openSession(sessionCtx, t, address, streamID, 0)
	if sess != nil {
		if err == nil {
			closeSessionCleanly(t, sess)
		}
		sess.close(t)
	}
	return helloAck, err
}

// appendSequences opens a session for streamID, verifies HelloAck matches wantWitness/wantS3,
// appends each sequence until witnessed, and closes the session.
func appendSequences(t *testing.T, ctx context.Context, address string, streamID uuid.UUID, wantWitness, wantS3 uint64, sequences ...uint64) {
	t.Helper()
	sessionCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	sess, helloAck, err := openSession(sessionCtx, t, address, streamID, 0)
	if sess != nil {
		defer sess.close(t)
	}
	assertHelloAck(t, helloAck, err, wantWitness, wantS3)
	for _, sequence := range sequences {
		ack, err := sess.appendRecord(sequence, fmt.Appendf(nil, "rec-%d", sequence))
		if err != nil {
			t.Fatalf("appendRecord %d failed: %v", sequence, err)
		}
		for ack == nil || ack.WitnessAckedStreamSeq < sequence {
			message, err := sess.stream.Recv()
			if err != nil {
				t.Fatalf("Recv ack for %d failed: %v", sequence, err)
			}
			ack = message.GetAck()
		}
	}
	closeSessionCleanly(t, sess)
}

// assertHelloAck verifies that err is nil and helloAck carries the expected watermarks.
func assertHelloAck(t *testing.T, helloAck *pb.HelloAck, err error, wantWitness, wantS3 uint64) {
	t.Helper()
	if err != nil {
		t.Fatalf("Hello failed: %v", err)
	}
	if helloAck.WitnessAckedStreamSeq != wantWitness || helloAck.S3AckedStreamSeq != wantS3 {
		t.Fatalf("HelloAck = (witness=%d, s3=%d), want (%d, %d)",
			helloAck.WitnessAckedStreamSeq, helloAck.S3AckedStreamSeq, wantWitness, wantS3)
	}
}

// assertResendUnavailable asserts that err is the resend Unavailable status for an object store outage.
func assertResendUnavailable(t *testing.T, err error) {
	t.Helper()
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("code = %v, want Unavailable (err=%v)", status.Code(err), err)
	}
	if delay, resend := grpcutil.ResendDelay(err); !resend || delay != time.Second {
		t.Fatalf("ResendDelay(%v) = (%v, %v), want (%v, true)", err, delay, resend, time.Second)
	}
}

// assertHelloRefused verifies that Hello for streamID fails with the resend Unavailable status.
func assertHelloRefused(t *testing.T, ctx context.Context, address string, streamID uuid.UUID) {
	t.Helper()
	helloAck, err := sendHello(t, ctx, address, streamID)
	if err == nil {
		t.Fatalf("expected resend error, got HelloAck (%d, %d)",
			helloAck.WitnessAckedStreamSeq, helloAck.S3AckedStreamSeq)
	}
	assertResendUnavailable(t, err)
}

// assertTailSequences reads one record per expected sequence from tailStream and checks its StreamSeq.
func assertTailSequences(t *testing.T, tailStream pb.WalBuffer_TailClient, sequences ...uint64) {
	t.Helper()
	for _, expected := range sequences {
		tailMessage, err := tailStream.Recv()
		if err != nil {
			t.Fatalf("Tail Recv %d failed: %v", expected, err)
		}
		if tailMessage.GetRecord().GetStreamSeq() != expected {
			t.Fatalf("Tail record seq = %d, want %d", tailMessage.GetRecord().GetStreamSeq(), expected)
		}
	}
}

// blockStreamDir replaces the stream directory under dataDir with a regular file
// so os.ReadDir fails with ENOTDIR (including when running as root).
func blockStreamDir(t *testing.T, dataDir string, streamID uuid.UUID) string {
	t.Helper()
	streamsDir := filepath.Join(dataDir, "streams")
	if err := os.MkdirAll(streamsDir, 0o755); err != nil {
		t.Fatalf("MkdirAll failed: %v", err)
	}
	streamDir := filepath.Join(streamsDir, streamID.String())
	if err := os.RemoveAll(streamDir); err != nil {
		t.Fatalf("RemoveAll streamDir failed: %v", err)
	}
	if err := os.WriteFile(streamDir, []byte("not-a-dir"), 0o644); err != nil {
		t.Fatalf("WriteFile blocking streamDir failed: %v", err)
	}
	return streamDir
}

// TestStreamListing_NeverListedUnavailableRefusesHelloAndTail verifies that a
// never-listed stream whose remote listing fails during an outage is refused
// with the resend status on both Hello and Tail (including with local sealed
// files whose start-up listing failed, across repeated calls and a periodic
// pass), and reports its real watermark once the store returns.
func TestStreamListing_NeverListedUnavailableRefusesHelloAndTail(t *testing.T) {
	cases := []struct {
		name         string
		reuseSeedDir bool
	}{
		{name: "empty local disk"},
		{name: "local sealed files with failed startup listing", reuseSeedDir: true},
	}

	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			ctx := t.Context()
			backend := &streamListingFaultBackend{Backend: inmemorystorage.New()}
			streamID := uuid.New()
			seedDir := seedRemoteSealedStream(t, ctx, backend, streamID, 3)

			dataDir := t.TempDir()
			if testCase.reuseSeedDir {
				dataDir = seedDir
				backend.failStreamList.Store(true)
			}
			server, address, client := dialTestServer(t, backend, dataDir)
			backend.failStreamList.Store(true)

			assertHelloRefused(t, ctx, address, streamID)
			assertHelloRefused(t, ctx, address, streamID)

			tailStream, err := client.Tail(ctx, &pb.TailRequest{StreamId: streamID[:]})
			if err != nil {
				t.Fatalf("Tail setup failed: %v", err)
			}
			if _, err := tailStream.Recv(); err == nil {
				t.Fatal("expected Tail resend error during outage, got nil")
			} else {
				assertResendUnavailable(t, err)
			}

			server.mu.RLock()
			_, streamCached := server.streams[streamID.String()]
			server.mu.RUnlock()
			if !testCase.reuseSeedDir && streamCached {
				t.Fatal("expected server.streams not to cache streamID after failed listing")
			}

			if testCase.reuseSeedDir {
				server.streamStore.checkSealsAndGC(ctx)
				assertHelloRefused(t, ctx, address, streamID)
			}

			backend.failStreamList.Store(false)
			helloAck, err := sendHello(t, ctx, address, streamID)
			assertHelloAck(t, helloAck, err, 3, 3)
		})
	}
}

// TestStreamListing_ListedStreamSurvivesEvictionAndOutage verifies that once a
// stream is listed in this process, idle writer eviction followed by an object
// store outage does not prevent reconnecting with the true watermark or break a
// long-lived Tail when another stream commits.
func TestStreamListing_ListedStreamSurvivesEvictionAndOutage(t *testing.T) {
	ctx := t.Context()
	backend := &streamListingFaultBackend{Backend: inmemorystorage.New()}
	server, address, client := dialTestServer(t, backend, t.TempDir())

	streamID := uuid.New()
	otherStreamID := uuid.New()

	helloAck, err := sendHello(t, ctx, address, otherStreamID)
	assertHelloAck(t, helloAck, err, 0, 0)

	appendSequences(t, ctx, address, streamID, 0, 0, 1, 2)
	if err := server.SealStream(ctx, streamID); err != nil {
		t.Fatalf("SealStream failed: %v", err)
	}

	// Open a long-lived Tail on streamID and consume 1..2 so it is in its live wait loop.
	tailCtx, cancelTail := context.WithCancel(ctx)
	t.Cleanup(cancelTail)
	tailStream, err := client.Tail(tailCtx, &pb.TailRequest{StreamId: streamID[:]})
	if err != nil {
		t.Fatalf("Tail setup failed: %v", err)
	}
	assertTailSequences(t, tailStream, 1, 2)

	// Two passes clear sealedSinceLastPass and evict both idle writers.
	waitForStreamIdle(t, server, streamID)
	server.streamStore.checkSealsAndGC(ctx)
	server.streamStore.checkSealsAndGC(ctx)
	if server.streamStore.getStream(streamID) != nil || server.streamStore.getStream(otherStreamID) != nil {
		t.Fatal("expected idle writers to be evicted")
	}

	backend.failStreamList.Store(true)

	// Commit on otherStreamID to wake streamID's long-lived Tail while streamID has no writer.
	appendSequences(t, ctx, address, otherStreamID, 0, 0, 1)

	// Reconnect to streamID during the outage, verify watermark (2, 2), and confirm live Tail delivers 3.
	appendSequences(t, ctx, address, streamID, 2, 2, 3)
	assertTailSequences(t, tailStream, 3)
}

// TestStreamListing_TailReadsRemoteObjectsAndFailsOnReadError verifies that a
// Tail from the start on an already-listed stream while listing fails delivers
// remote-only records first, and fails without skipping if reading the remote
// object itself fails.
func TestStreamListing_TailReadsRemoteObjectsAndFailsOnReadError(t *testing.T) {
	ctx := t.Context()
	backend := &streamListingFaultBackend{Backend: inmemorystorage.New()}
	streamID := uuid.New()
	seedRemoteSealedStream(t, ctx, backend, streamID, 3)

	server, address, client := dialTestServer(t, backend, t.TempDir())

	helloAck, err := sendHello(t, ctx, address, streamID)
	assertHelloAck(t, helloAck, err, 3, 3)
	server.streamStore.checkSealsAndGC(ctx)
	if server.streamStore.getStream(streamID) != nil {
		t.Fatal("expected streamID writer to be evicted")
	}

	backend.failStreamList.Store(true)
	appendSequences(t, ctx, address, streamID, 3, 3, 4)

	tailCtx, cancelTail := context.WithCancel(ctx)
	tailStream, err := client.Tail(tailCtx, &pb.TailRequest{StreamId: streamID[:]})
	if err != nil {
		t.Fatalf("Tail setup failed: %v", err)
	}
	assertTailSequences(t, tailStream, 1, 2, 3, 4)
	cancelTail()

	backend.failStreamGet.Store(true)
	failingTail, err := client.Tail(ctx, &pb.TailRequest{StreamId: streamID[:]})
	if err != nil {
		t.Fatalf("failing Tail setup failed: %v", err)
	}
	if tailMessage, err := failingTail.Recv(); err == nil {
		t.Fatalf("expected Tail to fail when remote object read fails, got record seq %d",
			tailMessage.GetRecord().GetStreamSeq())
	} else if status.Code(err) != codes.Unknown {
		t.Fatalf("Tail read-failure code = %v, want Unknown (err=%v)", status.Code(err), err)
	}
}

// TestStreamListing_FailedLoadDoesNotUploadWithoutRecording verifies that when
// a writer's loadSealedLocked fails, checkSealsAndGC, SealStream, and SealAll
// do not seal or upload objects that would be omitted from remoteListing.
func TestStreamListing_FailedLoadDoesNotUploadWithoutRecording(t *testing.T) {
	ctx := t.Context()
	backend := &streamListingFaultBackend{Backend: inmemorystorage.New()}
	dataDir := t.TempDir()
	server, address, _ := dialTestServer(t, backend, dataDir)

	streamID := uuid.New()
	appendSequences(t, ctx, address, streamID, 0, 0, 1, 2)
	if err := server.SealStream(ctx, streamID); err != nil {
		t.Fatalf("SealStream failed: %v", err)
	}

	waitForStreamIdle(t, server, streamID)
	server.streamStore.checkSealsAndGC(ctx)
	server.streamStore.checkSealsAndGC(ctx)
	if server.streamStore.getStream(streamID) != nil || server.StreamCount() != 0 {
		t.Fatal("expected writer and streamState to be evicted")
	}

	stagedPath := filepath.Join(t.TempDir(), wal.FormatStreamFileName(3, 3, true))
	if err := os.WriteFile(stagedPath, []byte("sealed-3"), 0o644); err != nil {
		t.Fatalf("WriteFile stagedPath failed: %v", err)
	}
	streamDir := blockStreamDir(t, dataDir, streamID)

	writer := server.streamStore.getOrCreateStream(streamID)
	writer.mu.Lock()
	writer.sealed = append(writer.sealed, &StreamMeta{FromSeq: 3, ToSeq: 3, Path: stagedPath})
	writer.mu.Unlock()

	object3Key := wal.FormatStreamObjectKey(streamID, 3, 3)
	server.streamStore.checkSealsAndGC(ctx)
	if err := backend.GetObject(ctx, "", object3Key, 0, 0, io.Discard); err == nil {
		t.Fatal("checkSealsAndGC uploaded sealed object 3 while loadSealedLocked failed")
	}
	if _, err := server.streamStore.SealStream(ctx, streamID); err == nil {
		t.Fatal("expected SealStream to fail when loadSealedLocked fails")
	}
	if _, err := server.streamStore.SealAll(ctx); err == nil {
		t.Fatal("expected SealAll to fail when loadSealedLocked fails")
	}
	if err := backend.GetObject(ctx, "", object3Key, 0, 0, io.Discard); err == nil {
		t.Fatal("sealed object 3 was uploaded while loadSealedLocked failed")
	}

	if err := os.Remove(streamDir); err != nil {
		t.Fatalf("Remove blocking streamDir failed: %v", err)
	}
	server.streamStore.checkSealsAndGC(ctx)
	server.streamStore.checkSealsAndGC(ctx)
	if server.streamStore.getStream(streamID) != nil {
		t.Fatal("expected writer to be evicted after upload")
	}

	helloAck, err := sendHello(t, ctx, address, streamID)
	assertHelloAck(t, helloAck, err, 3, 3)
}

// TestStreamListing_UnreadableLocalDirectoryReturnsInternal verifies that a
// failed read of the stream's local directory during loading returns Internal
// without leaking local filesystem paths in the gRPC status message.
func TestStreamListing_UnreadableLocalDirectoryReturnsInternal(t *testing.T) {
	ctx := t.Context()
	backend := &streamListingFaultBackend{Backend: inmemorystorage.New()}
	dataDir := t.TempDir()
	_, address, _ := dialTestServer(t, backend, dataDir)

	streamID := uuid.New()
	blockStreamDir(t, dataDir, streamID)

	_, err := sendHello(t, ctx, address, streamID)
	if status.Code(err) != codes.Internal {
		t.Fatalf("code = %v, want Internal (err=%v)", status.Code(err), err)
	}
	if strings.Contains(err.Error(), dataDir) {
		t.Fatalf("Internal status message must not leak local path: %v", err)
	}
}
