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
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"

	"github.com/gke-labs/in-cluster-storage/pkg/objectstore"
	"github.com/gke-labs/in-cluster-storage/pkg/scoped"
	"github.com/gke-labs/in-cluster-storage/pkg/wal"
	"go.opentelemetry.io/otel/attribute"
)

const (
	// SegmentsPrefix is the object storage key prefix where segment files are stored.
	SegmentsPrefix = "streams/wal/segments/"

	attributeStartupListObjectsListed = "wal.startup.list_segments.objects_listed"
	attributeStartupListSegments      = "wal.startup.list_segments.segments"
)

type discoveredSegment struct {
	key           string
	firstPosition uint64
	lastPosition  uint64
	size          int64
}

// listSegmentsFromBackend lists all segment objects in permanent storage under
// streams/wal/segments/, sorted in ascending order by start position. It
// returns the discovered segments (with parsed position range and byte size)
// and the highest last position across all discovered segments (0 if none).
func listSegmentsFromBackend(ctx context.Context, backend objectstore.Backend) (segments []discoveredSegment, lastPos uint64, err error) {
	ctx, span := scoped.StartSpan(ctx, spanStartupListSegments)
	var objectsListed int64
	defer func() {
		span.SetAttributes(
			attribute.Int64(attributeStartupListObjectsListed, objectsListed),
			attribute.Int64(attributeStartupListSegments, int64(len(segments))),
		)
		scoped.EndSpan(span, &err)
	}()

	entries, err := backend.ListObjects(ctx, "", SegmentsPrefix)
	if err != nil {
		return nil, 0, fmt.Errorf("failed to list segments under %s: %w", SegmentsPrefix, err)
	}
	objectsListed = int64(len(entries))

	var maxLastPosition uint64
	for _, entry := range entries {
		if !strings.HasPrefix(entry.Key, SegmentsPrefix) || !strings.HasSuffix(entry.Key, ".wal") {
			continue
		}
		firstPosition, lastPosition, err := wal.ParseSegmentPath(entry.Key)
		if err != nil {
			continue
		}
		segments = append(segments, discoveredSegment{
			key:           entry.Key,
			firstPosition: firstPosition,
			lastPosition:  lastPosition,
			size:          entry.Size,
		})
		if lastPosition > maxLastPosition {
			maxLastPosition = lastPosition
		}
	}

	sort.Slice(segments, func(i, j int) bool {
		if segments[i].firstPosition != segments[j].firstPosition {
			return segments[i].firstPosition < segments[j].firstPosition
		}
		return segments[i].lastPosition < segments[j].lastPosition
	})

	return segments, maxLastPosition, nil
}

// localRecordsOrdered reports whether localRecords have positive positions in
// strictly ascending order. When false, it returns a short reason for telemetry
// and callers must fetch from the store.
func localRecordsOrdered(localRecords []*wal.LogRecord) (bool, string) {
	for i, record := range localRecords {
		if record.Position == 0 {
			return false, "zero_position"
		}
		if i > 0 {
			if record.Position == localRecords[i-1].Position {
				return false, "duplicate_position"
			}
			if record.Position < localRecords[i-1].Position {
				return false, "out_of_order"
			}
		}
	}
	return true, ""
}

// deriveSegmentRecords returns the contiguous slice of localRecords covering
// segment's [firstPosition, lastPosition] range when localRecords (assumed
// strictly ascending and positive) holds every position in the range and
// encodes to segment.size bytes. Anything else returns (nil, false).
//
// Derivation compares positions and encoded byte sizes, not record contents, so
// it relies on single ownership: at most one WAL buffer writer owns the data
// directory and object store prefix.
func deriveSegmentRecords(localRecords []*wal.LogRecord, segment discoveredSegment) ([]*wal.LogRecord, bool) {
	if len(localRecords) == 0 || segment.firstPosition == 0 || segment.lastPosition < segment.firstPosition {
		return nil, false
	}

	startIndex := sort.Search(len(localRecords), func(i int) bool {
		return localRecords[i].Position >= segment.firstPosition
	})
	if startIndex >= len(localRecords) || localRecords[startIndex].Position != segment.firstPosition {
		return nil, false
	}

	distance := segment.lastPosition - segment.firstPosition
	if distance > uint64(len(localRecords)-startIndex-1) {
		return nil, false
	}
	endIndex := startIndex + int(distance)
	if localRecords[endIndex].Position != segment.lastPosition {
		return nil, false
	}

	matched := localRecords[startIndex : endIndex+1]
	expectedSize := int64(wal.SegmentHeaderSize)
	for _, record := range matched {
		expectedSize += int64(wal.LogHeaderSize + len(record.Payload))
	}
	if segment.size != expectedSize {
		return nil, false
	}
	return matched, true
}

// ReadSegmentFromBackend reads and decodes all LogRecords from a segment path in object storage.
// It fails if the segment header cannot be read (including io.EOF on a zero-byte object, which
// also fails server start-up for zero-byte aggregated segments). For sealed per-stream objects
// (paths outside SegmentsPrefix), it also fails unless the object contains at least one record
// whose first and last StreamSeq values match the inclusive [from, to] range encoded in its name.
func ReadSegmentFromBackend(ctx context.Context, backend objectstore.Backend, segPath string, opts ...wal.ScanOption) ([]*wal.LogRecord, error) {
	records, _, err := readSegmentFromBackend(ctx, backend, segPath, opts...)
	return records, err
}

func readSegmentFromBackend(ctx context.Context, backend objectstore.Backend, segPath string, opts ...wal.ScanOption) ([]*wal.LogRecord, int64, error) {
	var buf bytes.Buffer
	if err := backend.GetObject(ctx, "", segPath, 0, 0, &buf); err != nil {
		return nil, 0, fmt.Errorf("failed to fetch segment %s: %w", segPath, err)
	}
	bytesRead := int64(buf.Len())

	var opt wal.ScanOptions
	for _, o := range opts {
		o(&opt)
	}

	var records []*wal.LogRecord
	r := bytes.NewReader(buf.Bytes())
	if _, _, err := wal.ReadSegmentHeader(r, opt.AcceptUnversioned); err != nil {
		return nil, bytesRead, fmt.Errorf("failed to read segment header in %s: %w", segPath, err)
	}

	for {
		rec, err := wal.DecodeLogRecord(r)
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return nil, bytesRead, fmt.Errorf("failed to decode record in segment %s: %w", segPath, err)
		}
		records = append(records, rec)
	}
	if !strings.HasPrefix(segPath, SegmentsPrefix) {
		if err := validateSealedStreamRecords(segPath, records); err != nil {
			return nil, bytesRead, err
		}
	}
	return records, bytesRead, nil
}

// validateSealedStreamRecords checks that a sealed per-stream object yielded at
// least one record and that its first and last StreamSeq match the [from, to]
// range encoded in its name.
func validateSealedStreamRecords(segmentPath string, records []*wal.LogRecord) error {
	firstSequence, lastSequence, sealed, err := wal.ParseStreamPath(segmentPath)
	if err != nil {
		return fmt.Errorf("failed to parse stream segment path %s: %w", segmentPath, err)
	}
	if !sealed {
		return fmt.Errorf("segment %s is not a sealed stream object", segmentPath)
	}
	if lastSequence < firstSequence {
		return fmt.Errorf("invalid range %d..%d in segment %s", firstSequence, lastSequence, segmentPath)
	}
	if len(records) == 0 {
		return fmt.Errorf("sealed stream segment %s yielded no records for range %d..%d", segmentPath, firstSequence, lastSequence)
	}
	actualFirst := records[0].StreamSeq
	actualLast := records[len(records)-1].StreamSeq
	if actualFirst != firstSequence || actualLast != lastSequence {
		return fmt.Errorf("sealed stream segment %s yielded sequence range %d..%d, expected %d..%d",
			segmentPath, actualFirst, actualLast, firstSequence, lastSequence)
	}
	return nil
}
