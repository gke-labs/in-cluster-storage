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
	"bytes"
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/wal/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/blob"
	"github.com/gke-labs/in-cluster-storage/pkg/objectstore/filesystemstorage"
	"github.com/gke-labs/in-cluster-storage/pkg/objectstore/inmemorystorage"
	"github.com/gke-labs/in-cluster-storage/pkg/wal"
	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func TestListSegmentsFromBackend(t *testing.T) {
	ctx := t.Context()
	backend := inmemorystorage.New()

	// 1. Initial list on empty backend
	segs, lastPos, err := listSegmentsFromBackend(ctx, backend)
	if err != nil {
		t.Fatalf("listSegmentsFromBackend on empty backend failed: %v", err)
	}
	if len(segs) != 0 {
		t.Errorf("expected 0 segments, got %d", len(segs))
	}
	if lastPos != 0 {
		t.Errorf("expected lastPos 0, got %d", lastPos)
	}

	// 2. Put segments out of order along with non-segment / invalid files
	seg2 := "streams/wal/segments/000000000501-000000001000.wal"
	seg1 := "streams/wal/segments/000000000001-000000000500.wal"
	seg3 := "streams/wal/segments/000000001001-000000001500.wal"
	invalid1 := "streams/wal/segments/not-a-segment.txt"
	invalid2 := "streams/wal/other/000000000001-000000000500.wal"

	dummyData := []byte("dummy")
	for _, k := range []string{seg2, invalid1, seg1, invalid2, seg3} {
		if _, err := backend.PutObject(ctx, "", k, blob.NewByteStreamFromBytes(dummyData)); err != nil {
			t.Fatalf("PutObject %s failed: %v", k, err)
		}
	}

	segs, lastPos, err = listSegmentsFromBackend(ctx, backend)
	if err != nil {
		t.Fatalf("listSegmentsFromBackend failed: %v", err)
	}
	if len(segs) != 3 {
		t.Fatalf("expected 3 segments, got %d: %+v", len(segs), segs)
	}
	if segs[0].key != seg1 || segs[1].key != seg2 || segs[2].key != seg3 {
		t.Errorf("unexpected segment ordering: %+v", segs)
	}
	if lastPos != 1500 {
		t.Errorf("expected lastPos 1500, got %d", lastPos)
	}
}

func TestReadSegmentFromBackend(t *testing.T) {
	ctx := t.Context()
	backend := inmemorystorage.New()

	streamID := uuid.New()
	recs := []*wal.LogRecord{
		{
			Position:  1,
			StreamID:  streamID,
			StreamSeq: 1,
			Payload:   []byte("payload-1"),
		},
		{
			Position:  2,
			StreamID:  streamID,
			StreamSeq: 2,
			Payload:   []byte("payload-2"),
		},
	}
	for _, r := range recs {
		r.CRC32C = r.ComputeCRC32C()
	}

	var segBuf bytes.Buffer
	segBuf.Write(wal.DefaultSegmentHeader().Encode())
	for _, r := range recs {
		segBuf.Write(r.Encode())
	}

	segPath := "streams/wal/segments/000000000001-000000000002.wal"
	if _, err := backend.PutObject(ctx, "", segPath, blob.NewByteStreamFromBytes(segBuf.Bytes())); err != nil {
		t.Fatalf("PutObject failed: %v", err)
	}

	loadedRecs, err := ReadSegmentFromBackend(ctx, backend, segPath)
	if err != nil {
		t.Fatalf("ReadSegmentFromBackend failed: %v", err)
	}
	if len(loadedRecs) != 2 {
		t.Fatalf("expected 2 records, got %d", len(loadedRecs))
	}
	for i, r := range loadedRecs {
		if r.Position != recs[i].Position {
			t.Errorf("record %d position mismatch: got %d, want %d", i, r.Position, recs[i].Position)
		}
		if r.StreamID != recs[i].StreamID {
			t.Errorf("record %d streamID mismatch", i)
		}
		if r.StreamSeq != recs[i].StreamSeq {
			t.Errorf("record %d streamSeq mismatch: got %d, want %d", i, r.StreamSeq, recs[i].StreamSeq)
		}
		if !bytes.Equal(r.Payload, recs[i].Payload) {
			t.Errorf("record %d payload mismatch: got %q, want %q", i, string(r.Payload), string(recs[i].Payload))
		}
	}
}

func TestArchivingToFilesystemStorage(t *testing.T) {
	ctx := t.Context()
	storeDir := t.TempDir()
	dataDir := t.TempDir()

	backend, err := filesystemstorage.New(storeDir)
	if err != nil {
		t.Fatalf("failed to create filesystem backend: %v", err)
	}

	srv, err := NewServer(ctx, ServerConfig{
		Backend:       backend,
		DataDir:       dataDir,
		FlushInterval: 10 * time.Second,
		BatchMaxDelay: 1 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("failed to create server: %v", err)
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
	defer func() {
		grpcServer.Stop()
		_ = srv.Close()
		_ = listener.Close()
	}()

	conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	defer conn.Close()

	client := pb.NewWalBufferClient(conn)
	appendStream, err := client.Append(ctx)
	if err != nil {
		t.Fatalf("append failed: %v", err)
	}

	streamID := uuid.New()
	_ = appendStream.Send(&pb.AppendRequest{Msg: &pb.AppendRequest_Hello{Hello: &pb.Hello{StreamId: streamID[:]}}})
	_, _ = appendStream.Recv()

	for i := uint64(1); i <= 5; i++ {
		_ = appendStream.Send(&pb.AppendRequest{
			Msg: &pb.AppendRequest_Record{
				Record: &pb.AppendRecord{
					StreamSeq: i,
					Payload:   []byte(fmt.Sprintf("data-%d", i)),
				},
			},
		})
		_, err := appendStream.Recv()
		if err != nil {
			t.Fatalf("recv ack failed: %v", err)
		}
	}

	// Flush to filesystem object storage
	flushResp, err := client.Flush(ctx, &pb.FlushRequest{})
	if err != nil {
		t.Fatalf("flush failed: %v", err)
	}
	if flushResp.LastPosition != 5 {
		t.Errorf("expected LastPosition 5, got %d", flushResp.LastPosition)
	}

	// Verify no manifest file is created
	manifestPath := filepath.Join(storeDir, "streams", "wal", "manifest.json")
	if _, err := os.Stat(manifestPath); !os.IsNotExist(err) {
		t.Fatalf("expected manifest file to NOT exist at %s, but stat returned: %v", manifestPath, err)
	}

	// Verify segment file exists in storeDir
	segPath := filepath.Join(storeDir, "streams", "wal", "segments", "000000000001-000000000005.wal")
	if _, err := os.Stat(segPath); err != nil {
		t.Fatalf("segment file does not exist at %s: %v", segPath, err)
	}

	// Tail from position 1 to verify reading archived segment from backend
	tailStream, err := client.Tail(ctx, &pb.TailRequest{FromPosition: 1})
	if err != nil {
		t.Fatalf("tail failed: %v", err)
	}

	for i := uint64(1); i <= 5; i++ {
		resp, err := tailStream.Recv()
		if err != nil {
			t.Fatalf("tail recv %d failed: %v", i, err)
		}
		if resp.GetRecord().Position != i {
			t.Errorf("expected record position %d, got %d", i, resp.GetRecord().Position)
		}
		if string(resp.GetRecord().Payload) != fmt.Sprintf("data-%d", i) {
			t.Errorf("expected payload data-%d, got %s", i, string(resp.GetRecord().Payload))
		}
	}
}

// TestTail_ShortRemoteSealedObjectFails verifies that Tail from the start of a
// stream fails with the expected error when a remote sealed object is zero
// bytes, header-only, or truncated before its named end sequence, while a
// legitimate sparse sealed object whose endpoints match its name (1, 2, 5 in
// from1-to5) still delivers all its records.
func TestTail_ShortRemoteSealedObjectFails(t *testing.T) {
	cases := []struct {
		name           string
		corrupt        func(records []*wal.LogRecord) []byte
		wantErrorParts []string
	}{
		{
			name: "zero bytes",
			corrupt: func([]*wal.LogRecord) []byte {
				return nil
			},
			wantErrorParts: []string{"failed to read segment header", "EOF"},
		},
		{
			name: "header only",
			corrupt: func([]*wal.LogRecord) []byte {
				return wal.DefaultSegmentHeader().Encode()
			},
			wantErrorParts: []string{"yielded no records for range 1..3"},
		},
		{
			name: "fewer records than named",
			corrupt: func(records []*wal.LogRecord) []byte {
				var encoded bytes.Buffer
				encoded.Write(wal.DefaultSegmentHeader().Encode())
				for _, record := range records[:len(records)-1] {
					encoded.Write(record.Encode())
				}
				return encoded.Bytes()
			},
			wantErrorParts: []string{"yielded sequence range 1..2, expected 1..3"},
		},
	}

	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			ctx := t.Context()
			backend := inmemorystorage.New()
			streamID := uuid.New()
			seedRemoteSealedStream(t, ctx, backend, streamID, 3)

			objectKey := wal.FormatStreamObjectKey(streamID, 1, 3)
			records, err := ReadSegmentFromBackend(ctx, backend, objectKey)
			if err != nil {
				t.Fatalf("ReadSegmentFromBackend(%s) failed: %v", objectKey, err)
			}

			replacement := blob.NewByteStreamFromBytes(testCase.corrupt(records))
			t.Cleanup(func() {
				if closeError := replacement.Close(); closeError != nil {
					t.Errorf("replacement.Close failed: %v", closeError)
				}
			})
			if _, err := backend.PutObject(ctx, "", objectKey, replacement); err != nil {
				t.Fatalf("PutObject(%s) failed: %v", objectKey, err)
			}

			_, address, client := dialTestServer(t, backend, t.TempDir())
			appendSequences(t, ctx, address, streamID, 3, 3, 4)

			tailStream, err := client.Tail(ctx, &pb.TailRequest{StreamId: streamID[:]})
			if err != nil {
				t.Fatalf("Tail setup failed: %v", err)
			}
			tailMessage, err := tailStream.Recv()
			if err == nil {
				t.Fatalf("expected Tail to fail on short remote sealed object, got record seq %d",
					tailMessage.GetRecord().GetStreamSeq())
			}
			for _, wantPart := range testCase.wantErrorParts {
				if !strings.Contains(err.Error(), wantPart) {
					t.Fatalf("Tail error = %q, want substring %q", err.Error(), wantPart)
				}
			}
		})
	}

	t.Run("sparse sealed object succeeds", func(t *testing.T) {
		ctx := t.Context()
		backend := inmemorystorage.New()
		streamID := uuid.New()

		var encoded bytes.Buffer
		encoded.Write(wal.DefaultSegmentHeader().Encode())
		for index, sequence := range []uint64{1, 2, 5} {
			record := &wal.LogRecord{
				Position:  uint64(index + 1),
				StreamID:  streamID,
				StreamSeq: sequence,
				Payload:   fmt.Appendf(nil, "record-%d", sequence),
			}
			record.CRC32C = record.ComputeCRC32C()
			encoded.Write(record.Encode())
		}

		sparseKey := wal.FormatStreamObjectKey(streamID, 1, 5)
		sparseStream := blob.NewByteStreamFromBytes(encoded.Bytes())
		t.Cleanup(func() {
			if closeError := sparseStream.Close(); closeError != nil {
				t.Errorf("sparseStream.Close failed: %v", closeError)
			}
		})
		if _, err := backend.PutObject(ctx, "", sparseKey, sparseStream); err != nil {
			t.Fatalf("PutObject(%s) failed: %v", sparseKey, err)
		}

		_, _, client := dialTestServer(t, backend, t.TempDir())
		tailCtx, cancelTail := context.WithCancel(ctx)
		t.Cleanup(cancelTail)
		tailStream, err := client.Tail(tailCtx, &pb.TailRequest{StreamId: streamID[:]})
		if err != nil {
			t.Fatalf("Tail setup failed: %v", err)
		}
		assertTailSequences(t, tailStream, 1, 2, 5)
	})
}

func TestDeriveSegmentRecords(t *testing.T) {
	payload := []byte("rec")
	recordSize := int64(wal.LogHeaderSize + len(payload))
	segmentSize := func(count int) int64 { return int64(wal.SegmentHeaderSize) + int64(count)*recordSize }
	makeRecords := func(positions ...uint64) []*wal.LogRecord {
		records := make([]*wal.LogRecord, len(positions))
		for i, position := range positions {
			records[i] = &wal.LogRecord{Position: position, StreamSeq: position, Payload: payload}
		}
		return records
	}

	local := makeRecords(4, 5, 6, 8, 9, 10)
	cases := []struct {
		name        string
		records     []*wal.LogRecord
		segment     discoveredSegment
		wantDerived []uint64
	}{
		{"empty local", nil, discoveredSegment{firstPosition: 4, lastPosition: 6, size: segmentSize(3)}, nil},
		{"exact range", local, discoveredSegment{firstPosition: 4, lastPosition: 6, size: segmentSize(3)}, []uint64{4, 5, 6}},
		{"single record", local, discoveredSegment{firstPosition: 5, lastPosition: 5, size: segmentSize(1)}, []uint64{5}},
		{"fewer records in object (fsync hole)", local, discoveredSegment{firstPosition: 4, lastPosition: 6, size: segmentSize(2)}, nil},
		{"empty object", local, discoveredSegment{firstPosition: 4, lastPosition: 6, size: 0}, nil},
		{"truncated object", local, discoveredSegment{firstPosition: 4, lastPosition: 6, size: segmentSize(3) - 1}, nil},
		{"straddles head", local, discoveredSegment{firstPosition: 3, lastPosition: 5, size: segmentSize(3)}, nil},
		{"straddles tail", local, discoveredSegment{firstPosition: 9, lastPosition: 11, size: segmentSize(3)}, nil},
		{"spans local gap", local, discoveredSegment{firstPosition: 5, lastPosition: 8, size: segmentSize(4)}, nil},
		{"after gap", local, discoveredSegment{firstPosition: 8, lastPosition: 10, size: segmentSize(3)}, []uint64{8, 9, 10}},
		{"invalid range", local, discoveredSegment{firstPosition: 6, lastPosition: 4, size: segmentSize(1)}, nil},
		{"overflow range", local, discoveredSegment{firstPosition: 4, lastPosition: ^uint64(0), size: segmentSize(1)}, nil},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			derived, ok := deriveSegmentRecords(testCase.records, testCase.segment)
			if len(testCase.wantDerived) == 0 {
				if ok {
					t.Fatalf("expected fetch, got derived %d records", len(derived))
				}
				return
			}
			if !ok {
				t.Fatalf("expected derive %v, got fetch", testCase.wantDerived)
			}
			got := make([]uint64, len(derived))
			for i, record := range derived {
				got[i] = record.Position
			}
			if !reflect.DeepEqual(got, testCase.wantDerived) {
				t.Errorf("derived positions = %v, want %v", got, testCase.wantDerived)
			}
		})
	}

	for _, orderCase := range []struct {
		name       string
		records    []*wal.LogRecord
		wantReason string
	}{
		{"ordered", local, ""},
		{"duplicate", makeRecords(1, 2, 2, 3), "duplicate_position"},
		{"out_of_order", makeRecords(1, 3, 2), "out_of_order"},
		{"zero", makeRecords(0, 1), "zero_position"},
	} {
		if ok, reason := localRecordsOrdered(orderCase.records); ok != (orderCase.wantReason == "") || reason != orderCase.wantReason {
			t.Errorf("localRecordsOrdered(%s) = (%v, %q), want (%v, %q)", orderCase.name, ok, reason, orderCase.wantReason == "", orderCase.wantReason)
		}
	}
}
