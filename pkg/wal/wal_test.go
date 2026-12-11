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

package wal

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/google/uuid"
)

func TestClientRecordEncodeDecode(t *testing.T) {
	streamID := uuid.New()
	rec := &ClientRecord{
		StreamID:  streamID,
		StreamSeq: 42,
		Payload:   []byte("test-client-payload-1234"),
	}

	encoded := rec.Encode()
	if len(encoded) != ClientHeaderSize+len(rec.Payload) {
		t.Fatalf("expected encoded length %d, got %d", ClientHeaderSize+len(rec.Payload), len(encoded))
	}

	decoded, err := DecodeClientRecord(bytes.NewReader(encoded))
	if err != nil {
		t.Fatalf("failed to decode client record: %v", err)
	}

	if decoded.StreamID != rec.StreamID {
		t.Errorf("expected StreamID %s, got %s", rec.StreamID, decoded.StreamID)
	}
	if decoded.StreamSeq != rec.StreamSeq {
		t.Errorf("expected StreamSeq %d, got %d", rec.StreamSeq, decoded.StreamSeq)
	}
	if !bytes.Equal(decoded.Payload, rec.Payload) {
		t.Errorf("expected payload %q, got %q", string(rec.Payload), string(decoded.Payload))
	}
	if decoded.CRC32C != rec.CRC32C {
		t.Errorf("expected CRC32C %d, got %d", rec.CRC32C, decoded.CRC32C)
	}
}

func TestLogRecordEncodeDecode(t *testing.T) {
	streamID := uuid.New()
	rec := &LogRecord{
		Position:  100,
		StreamID:  streamID,
		StreamSeq: 42,
		Payload:   []byte("test-log-payload-1234"),
	}

	encoded := rec.Encode()
	if len(encoded) != LogHeaderSize+len(rec.Payload) {
		t.Fatalf("expected encoded length %d, got %d", LogHeaderSize+len(rec.Payload), len(encoded))
	}

	decoded, err := DecodeLogRecord(bytes.NewReader(encoded))
	if err != nil {
		t.Fatalf("failed to decode log record: %v", err)
	}

	if decoded.Position != rec.Position {
		t.Errorf("expected Position %d, got %d", rec.Position, decoded.Position)
	}
	if decoded.StreamID != rec.StreamID {
		t.Errorf("expected StreamID %s, got %s", rec.StreamID, decoded.StreamID)
	}
	if decoded.StreamSeq != rec.StreamSeq {
		t.Errorf("expected StreamSeq %d, got %d", rec.StreamSeq, decoded.StreamSeq)
	}
	if !bytes.Equal(decoded.Payload, rec.Payload) {
		t.Errorf("expected payload %q, got %q", string(rec.Payload), string(decoded.Payload))
	}
}

func TestRecordChecksumMismatch(t *testing.T) {
	streamID := uuid.New()
	rec := &ClientRecord{
		StreamID:  streamID,
		StreamSeq: 1,
		Payload:   []byte("hello world"),
	}

	encoded := rec.Encode()
	encoded[len(encoded)-1] ^= 0xFF

	_, err := DecodeClientRecord(bytes.NewReader(encoded))
	if err != ErrChecksumMismatch {
		t.Fatalf("expected ErrChecksumMismatch, got %v", err)
	}
}

func TestTornTrailingRecordDropAndRecoverFile(t *testing.T) {
	tmpDir := t.TempDir()
	store, _, err := NewClientSegmentStore(tmpDir, "client", 1024*1024)
	if err != nil {
		t.Fatalf("failed to create store: %v", err)
	}

	streamID := uuid.New()
	for i := uint64(1); i <= 5; i++ {
		rec := &ClientRecord{
			StreamID:  streamID,
			StreamSeq: i,
			Payload:   []byte("record payload"),
		}
		if err := store.Append(rec); err != nil {
			t.Fatalf("failed to append record %d: %v", i, err)
		}
	}
	if err := store.Close(); err != nil {
		t.Fatalf("failed to close store: %v", err)
	}

	// Corrupt file by appending partial header
	files, err := os.ReadDir(tmpDir)
	if err != nil {
		t.Fatalf("failed to read dir: %v", err)
	}
	if len(files) == 0 {
		t.Fatalf("expected at least one segment file")
	}

	targetFile := filepath.Join(tmpDir, files[0].Name())
	f, err := os.OpenFile(targetFile, os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		t.Fatalf("failed to open file: %v", err)
	}
	_, _ = f.Write([]byte("WALC\x00\x01\x02\x03\x04\x05"))
	_ = f.Close()

	// Reopen store: torn trailing record dropped and .recover backup created
	reopenedStore, records, err := NewClientSegmentStore(tmpDir, "client", 1024*1024)
	if err != nil {
		t.Fatalf("failed to reopen store: %v", err)
	}
	defer reopenedStore.Close()

	if len(records) != 5 {
		t.Fatalf("expected 5 recovered records, got %d", len(records))
	}

	// Verify .recover file was created
	entries, _ := os.ReadDir(tmpDir)
	var foundRecover bool
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".recover") {
			foundRecover = true
			break
		}
	}
	if !foundRecover {
		t.Errorf("expected .recover backup file to be created upon truncation")
	}
}

func TestLogSegmentStoreReadFrom(t *testing.T) {
	tmpDir := t.TempDir()
	// Small maxSegmentSize so files rotate frequently (~100 bytes each)
	store, _, err := NewLogSegmentStore(tmpDir, "log", 120)
	if err != nil {
		t.Fatalf("failed to create log segment store: %v", err)
	}
	defer store.Close()

	streamID := uuid.New()
	var records []*LogRecord
	for i := uint64(1); i <= 10; i++ {
		rec := &LogRecord{
			Position:  i,
			StreamID:  streamID,
			StreamSeq: i,
			Payload:   []byte("payload-data"),
		}
		records = append(records, rec)
	}

	if err := store.AppendBatch(records); err != nil {
		t.Fatalf("failed to append batch: %v", err)
	}

	// 1. Read from position 1 (all records)
	var readFrom1 []uint64
	err = store.ReadFrom(1, func(r *LogRecord) error {
		readFrom1 = append(readFrom1, r.Position)
		return nil
	})
	if err != nil {
		t.Fatalf("ReadFrom(1) failed: %v", err)
	}
	if len(readFrom1) != 10 {
		t.Fatalf("expected 10 records, got %d: %v", len(readFrom1), readFrom1)
	}
	for i, pos := range readFrom1 {
		if pos != uint64(i+1) {
			t.Errorf("expected position %d at index %d, got %d", i+1, i, pos)
		}
	}

	// 2. Read from position 5 (records 5..10)
	var readFrom5 []uint64
	err = store.ReadFrom(5, func(r *LogRecord) error {
		readFrom5 = append(readFrom5, r.Position)
		return nil
	})
	if err != nil {
		t.Fatalf("ReadFrom(5) failed: %v", err)
	}
	if len(readFrom5) != 6 {
		t.Fatalf("expected 6 records, got %d: %v", len(readFrom5), readFrom5)
	}
	for i, pos := range readFrom5 {
		if pos != uint64(i+5) {
			t.Errorf("expected position %d at index %d, got %d", i+5, i, pos)
		}
	}

	// 3. Read from position 10
	var readFrom10 []uint64
	err = store.ReadFrom(10, func(r *LogRecord) error {
		readFrom10 = append(readFrom10, r.Position)
		return nil
	})
	if err != nil {
		t.Fatalf("ReadFrom(10) failed: %v", err)
	}
	if len(readFrom10) != 1 || readFrom10[0] != 10 {
		t.Fatalf("expected [10], got %v", readFrom10)
	}

	// 4. Read from beyond last position
	var readFrom11 []uint64
	err = store.ReadFrom(11, func(r *LogRecord) error {
		readFrom11 = append(readFrom11, r.Position)
		return nil
	})
	if err != nil {
		t.Fatalf("ReadFrom(11) failed: %v", err)
	}
	if len(readFrom11) != 0 {
		t.Fatalf("expected 0 records, got %v", readFrom11)
	}

	// 5. Test tolerant trailing partial record
	store.mu.RLock()
	activePath := store.activeMeta.Path
	store.mu.RUnlock()

	f, err := os.OpenFile(activePath, os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		t.Fatalf("failed to open active file: %v", err)
	}
	// Append incomplete record bytes
	_, _ = f.Write([]byte("WALL\x00\x00\x00\x00\x00\x00\x00\x0b"))
	_ = f.Close()

	var readAfterPartial []uint64
	err = store.ReadFrom(1, func(r *LogRecord) error {
		readAfterPartial = append(readAfterPartial, r.Position)
		return nil
	})
	if err != nil {
		t.Fatalf("expected ReadFrom to tolerate trailing partial record, got error: %v", err)
	}
	if len(readAfterPartial) != 10 {
		t.Fatalf("expected 10 records after partial trailing write, got %d", len(readAfterPartial))
	}
}

func TestLogSegmentStoreDeleteSegmentsThrough(t *testing.T) {
	tmpDir := t.TempDir()
	store, _, err := NewLogSegmentStore(tmpDir, "log", 100)
	if err != nil {
		t.Fatalf("failed to create store: %v", err)
	}
	defer store.Close()

	streamID := uuid.New()
	for i := uint64(1); i <= 8; i++ {
		rec := &LogRecord{
			Position:  i,
			StreamID:  streamID,
			StreamSeq: i,
			Payload:   []byte("test-payload-123"),
		}
		if err := store.AppendBatch([]*LogRecord{rec}); err != nil {
			t.Fatalf("append batch %d failed: %v", i, err)
		}
	}

	store.mu.RLock()
	initialSegCount := len(store.segments)
	store.mu.RUnlock()

	if initialSegCount < 3 {
		t.Fatalf("expected multiple segments rotated, got %d", initialSegCount)
	}

	// 1. Delete flushed through position 2 with maxRetainedBytes = 0
	if err := store.DeleteSegmentsThrough(2, 0); err != nil {
		t.Fatalf("DeleteSegmentsThrough failed: %v", err)
	}

	store.mu.RLock()
	for _, seg := range store.segments {
		if seg.LastSeq <= 2 && seg != store.activeMeta {
			t.Errorf("expected segment with LastSeq <= 2 to be deleted, but still present: %+v", seg)
		}
	}
	store.mu.RUnlock()

	// 2. Try to delete through position 100 with maxRetainedBytes = 0.
	// Active segment must NEVER be deleted even though position 100 > all records.
	if err := store.DeleteSegmentsThrough(100, 0); err != nil {
		t.Fatalf("DeleteSegmentsThrough failed: %v", err)
	}

	store.mu.RLock()
	if len(store.segments) == 0 {
		t.Fatalf("expected active segment to be retained, got 0 segments")
	}
	if store.activeMeta == nil {
		t.Fatalf("expected activeMeta not nil")
	}
	store.mu.RUnlock()
}

func TestParseAndFormatStreamPath(t *testing.T) {
	streamID := uuid.MustParse("12345678-1234-1234-1234-123456789abc")

	// Open file format
	openName := FormatStreamFileName(1, 0, false)
	if openName != "from00000000000000000001.wal" {
		t.Fatalf("unexpected openName: %s", openName)
	}
	from, to, sealed, err := ParseStreamPath(openName)
	if err != nil || from != 1 || to != 0 || sealed {
		t.Fatalf("unexpected ParseStreamPath result: from=%d, to=%d, sealed=%v, err=%v", from, to, sealed, err)
	}

	// Sealed file format
	sealedName := FormatStreamFileName(1, 100, true)
	if sealedName != "from00000000000000000001-to00000000000000000100.wal" {
		t.Fatalf("unexpected sealedName: %s", sealedName)
	}
	from, to, sealed, err = ParseStreamPath(sealedName)
	if err != nil || from != 1 || to != 100 || !sealed {
		t.Fatalf("unexpected ParseStreamPath result: from=%d, to=%d, sealed=%v, err=%v", from, to, sealed, err)
	}

	// Object storage key format
	key := FormatStreamObjectKey(streamID, 1, 100)
	expectedKey := "streams/12345678-1234-1234-1234-123456789abc/from00000000000000000001-to00000000000000000100.wal"
	if key != expectedKey {
		t.Fatalf("unexpected key: got %s, want %s", key, expectedKey)
	}
	from, to, sealed, err = ParseStreamPath(key)
	if err != nil || from != 1 || to != 100 || !sealed {
		t.Fatalf("unexpected ParseStreamPath result on key: from=%d, to=%d, sealed=%v, err=%v", from, to, sealed, err)
	}

	// Prefixed format
	from, to, sealed, err = ParseStreamPath("stream1234-from00000000000000000005-to00000000000000000020.wal")
	if err != nil || from != 5 || to != 20 || !sealed {
		t.Fatalf("unexpected ParseStreamPath result on prefixed: from=%d, to=%d, sealed=%v, err=%v", from, to, sealed, err)
	}

	// Invalid format
	if _, _, _, err := ParseStreamPath("invalid.wal"); err == nil {
		t.Fatalf("expected error on invalid.wal")
	}

	// Reserved streams/wal prefix
	if _, _, _, err := ParseStreamPath("streams/wal/segments/000000000001-000000000010.wal"); err == nil {
		t.Fatalf("expected error on streams/wal segment path")
	}
	if _, _, _, err := ParseStreamPath("streams/wal/from00000000000000000001.wal"); err == nil {
		t.Fatalf("expected error on streams/wal open stream path")
	}
	if _, _, _, err := ParseStreamPath("streams/wal/from00000000000000000001-to00000000000000000100.wal"); err == nil {
		t.Fatalf("expected error on streams/wal sealed stream path")
	}
}

func TestLogSegmentStoreAppendBatchRollbackOnSyncFailure(t *testing.T) {
	directory := t.TempDir()
	store, _, err := NewLogSegmentStore(directory, "log", 120)
	if err != nil {
		t.Fatalf("NewLogSegmentStore failed: %v", err)
	}
	defer func() {
		if closeErr := store.Close(); closeErr != nil {
			t.Errorf("store.Close failed: %v", closeErr)
		}
	}()

	streamID := uuid.New()
	if err := store.AppendBatch([]*LogRecord{{Position: 1, StreamID: streamID, StreamSeq: 1, Payload: []byte("A1")}}); err != nil {
		t.Fatalf("initial AppendBatch failed: %v", err)
	}
	preBatchSize := store.segments[0].Size

	// Fail final fsync on the newly rotated segment after writing position 2 into segment 1
	// and position 3 into segment 3.
	syncFailure := errors.New("injected fsync failure")
	failedRotationSync := false
	rollbackTruncateSynced := false
	store.syncFile = func(file *os.File) error {
		if strings.HasSuffix(file.Name(), "log-0000000000000000003.wal") {
			failedRotationSync = true
			return syncFailure
		}
		if failedRotationSync && strings.HasSuffix(file.Name(), "log-0000000000000000001.wal") {
			info, statErr := file.Stat()
			if statErr != nil {
				return statErr
			}
			if info.Size() != preBatchSize {
				t.Errorf("rollback sync saw size %d, want %d", info.Size(), preBatchSize)
			}
			rollbackTruncateSynced = true
		}
		return file.Sync()
	}

	err = store.AppendBatch([]*LogRecord{
		{Position: 2, StreamID: streamID, StreamSeq: 2, Payload: []byte("B1")},
		{Position: 3, StreamID: streamID, StreamSeq: 3, Payload: []byte("B2")},
	})
	if !errors.Is(err, syncFailure) {
		t.Fatalf("expected injected fsync error, got %v", err)
	}
	if !rollbackTruncateSynced {
		t.Fatalf("expected fsync on truncated segment during rollback")
	}
	if len(store.segments) != 1 || store.segments[0].LastSeq != 1 || store.segments[0].Size != preBatchSize || store.segments[0].RecordCount != 1 {
		t.Fatalf("segment metadata after rollback = %+v, want LastSeq=1 Size=%d RecordCount=1", store.segments[0], preBatchSize)
	}

	var livePositions []uint64
	if err := store.ReadFrom(1, func(record *LogRecord) error {
		livePositions = append(livePositions, record.Position)
		return nil
	}); err != nil {
		t.Fatalf("ReadFrom failed: %v", err)
	}
	if len(livePositions) != 1 || livePositions[0] != 1 {
		t.Fatalf("live ReadFrom positions = %v, want [1]", livePositions)
	}

	reopened, recovered, err := NewLogSegmentStore(directory, "log", 120)
	if err != nil {
		t.Fatalf("reopen NewLogSegmentStore failed: %v", err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatalf("reopened.Close failed: %v", err)
	}
	if len(recovered) != 1 || recovered[0].Position != 1 {
		t.Fatalf("recovered records = %v, want only position 1", recovered)
	}
}

func TestLogSegmentStoreRollbackRestoresMetadataAndClearsActiveMeta(t *testing.T) {
	directory := t.TempDir()
	store, _, err := NewLogSegmentStore(directory, "log", 1024)
	if err != nil {
		t.Fatalf("NewLogSegmentStore failed: %v", err)
	}
	defer func() {
		if closeErr := store.Close(); closeErr != nil {
			t.Errorf("store.Close failed: %v", closeErr)
		}
	}()

	streamID := uuid.New()
	if err := store.AppendBatch([]*LogRecord{{Position: 1, StreamID: streamID, StreamSeq: 1, Payload: []byte("A1")}}); err != nil {
		t.Fatalf("initial AppendBatch failed: %v", err)
	}
	segmentPath := store.segments[0].Path
	preBatchSize := store.segments[0].Size

	// Fail final fsync on segment 1 without rotating so activeMeta pointed to segment 1.
	syncFailure := errors.New("injected fsync failure")
	syncCalls := 0
	store.syncFile = func(file *os.File) error {
		syncCalls++
		if syncCalls == 1 {
			return syncFailure
		}
		return file.Sync()
	}

	err = store.AppendBatch([]*LogRecord{{Position: 2, StreamID: streamID, StreamSeq: 2, Payload: []byte("B1")}})
	if !errors.Is(err, syncFailure) {
		t.Fatalf("expected injected fsync error, got %v", err)
	}
	if syncCalls != 2 {
		t.Fatalf("expected 2 sync calls (failed batch + rollback truncate), got %d", syncCalls)
	}
	if store.segments[0].LastSeq != 1 || store.segments[0].Size != preBatchSize || store.segments[0].RecordCount != 1 {
		t.Fatalf("segment metadata = %+v, want LastSeq=1 Size=%d RecordCount=1", store.segments[0], preBatchSize)
	}

	// Both LastSeq restoration and activeMeta == nil are required for flushed segment 1 to be GC'd.
	if err := store.DeleteSegmentsThrough(1, 0); err != nil {
		t.Fatalf("DeleteSegmentsThrough failed: %v", err)
	}
	if len(store.segments) != 0 {
		t.Fatalf("expected flushed segment to be deleted after rollback, remaining=%d", len(store.segments))
	}
	if _, err := os.Stat(segmentPath); !os.IsNotExist(err) {
		t.Fatalf("expected %s to be removed, stat err=%v", segmentPath, err)
	}
}

func TestLogSegmentStoreFailedRollbackHaltsAppends(t *testing.T) {
	syncFailure := errors.New("injected batch sync failure")
	rollbackSyncFailure := errors.New("injected rollback sync failure")

	cases := []struct {
		name              string
		setupHook         func(t *testing.T, store *LogSegmentStore, segmentPath string, preBatchSize int64)
		wantRollbackError string
	}{
		{
			name: "rollback_sync_failure",
			setupHook: func(t *testing.T, store *LogSegmentStore, _ string, _ int64) {
				calls := 0
				store.syncFile = func(*os.File) error {
					calls++
					if calls == 1 {
						return syncFailure
					}
					return rollbackSyncFailure
				}
			},
			wantRollbackError: rollbackSyncFailure.Error(),
		},
		{
			name: "missing_segment",
			setupHook: func(t *testing.T, store *LogSegmentStore, segmentPath string, _ int64) {
				store.syncFile = func(*os.File) error {
					if err := os.Remove(segmentPath); err != nil {
						t.Errorf("remove segment failed: %v", err)
					}
					return syncFailure
				}
			},
			wantRollbackError: "failed to open segment",
		},
		{
			name: "short_segment",
			setupHook: func(t *testing.T, store *LogSegmentStore, segmentPath string, preBatchSize int64) {
				store.syncFile = func(*os.File) error {
					if err := os.Truncate(segmentPath, preBatchSize-1); err != nil {
						t.Errorf("truncate segment failed: %v", err)
					}
					return syncFailure
				}
			},
			wantRollbackError: "shorter than rollback size",
		},
	}

	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			store, _, err := NewLogSegmentStore(t.TempDir(), "log", 1024)
			if err != nil {
				t.Fatalf("NewLogSegmentStore failed: %v", err)
			}
			defer func() {
				if closeErr := store.Close(); closeErr != nil {
					t.Errorf("store.Close failed: %v", closeErr)
				}
			}()

			streamID := uuid.New()
			if err := store.AppendBatch([]*LogRecord{{Position: 1, StreamID: streamID, StreamSeq: 1, Payload: []byte("A1")}}); err != nil {
				t.Fatalf("initial AppendBatch failed: %v", err)
			}
			testCase.setupHook(t, store, store.segments[0].Path, store.segments[0].Size)

			err = store.AppendBatch([]*LogRecord{{Position: 2, StreamID: streamID, StreamSeq: 2, Payload: []byte("B1")}})
			if !errors.Is(err, syncFailure) || !strings.Contains(err.Error(), testCase.wantRollbackError) {
				t.Fatalf("AppendBatch err = %v, want both %v and %q", err, syncFailure, testCase.wantRollbackError)
			}

			store.syncFile = nil
			for _, position := range []uint64{3, 4} {
				laterErr := store.AppendBatch([]*LogRecord{{Position: position, StreamID: streamID, StreamSeq: position, Payload: []byte("C")}})
				if laterErr == nil || !strings.Contains(laterErr.Error(), "failed rollback") || !strings.Contains(laterErr.Error(), testCase.wantRollbackError) {
					t.Fatalf("later AppendBatch(%d) err = %v, want failed rollback naming %q", position, laterErr, testCase.wantRollbackError)
				}
			}
		})
	}
}

func TestLogSegmentStorePartialWritePreservesLaterAcknowledgedBatch(t *testing.T) {
	directory := t.TempDir()
	store, _, err := NewLogSegmentStore(directory, "log", 1024)
	if err != nil {
		t.Fatalf("NewLogSegmentStore failed: %v", err)
	}
	defer func() {
		if closeErr := store.Close(); closeErr != nil {
			t.Errorf("store.Close failed: %v", closeErr)
		}
	}()

	streamID := uuid.New()
	if err := store.AppendBatch([]*LogRecord{{Position: 1, StreamID: streamID, StreamSeq: 1, Payload: []byte("A1")}}); err != nil {
		t.Fatalf("initial AppendBatch failed: %v", err)
	}

	writeFailure := errors.New("injected partial write failure")
	store.writeFile = func(file *os.File, data []byte) (int, error) {
		written, partialErr := file.Write(data[:10])
		if partialErr != nil {
			return written, partialErr
		}
		return written, writeFailure
	}
	if err := store.AppendBatch([]*LogRecord{{Position: 2, StreamID: streamID, StreamSeq: 2, Payload: []byte("B1")}}); !errors.Is(err, writeFailure) {
		t.Fatalf("expected injected write failure, got %v", err)
	}

	store.writeFile = nil
	if err := store.AppendBatch([]*LogRecord{{Position: 3, StreamID: streamID, StreamSeq: 3, Payload: []byte("C1")}}); err != nil {
		t.Fatalf("subsequent AppendBatch failed: %v", err)
	}

	var livePositions []uint64
	if err := store.ReadFrom(1, func(record *LogRecord) error {
		livePositions = append(livePositions, record.Position)
		return nil
	}); err != nil {
		t.Fatalf("ReadFrom failed: %v", err)
	}
	if len(livePositions) != 2 || livePositions[0] != 1 || livePositions[1] != 3 {
		t.Fatalf("live ReadFrom positions = %v, want [1 3]", livePositions)
	}

	reopened, recovered, err := NewLogSegmentStore(directory, "log", 1024)
	if err != nil {
		t.Fatalf("reopen NewLogSegmentStore failed: %v", err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatalf("reopened.Close failed: %v", err)
	}
	if len(recovered) != 2 || recovered[0].Position != 1 || recovered[1].Position != 3 {
		t.Fatalf("recovered records = %v, want positions [1 3]", recovered)
	}
	matches, err := filepath.Glob(filepath.Join(directory, "*.recover"))
	if err != nil || len(matches) != 0 {
		t.Fatalf("unexpected recovery backup files = %v, err=%v", matches, err)
	}
}
