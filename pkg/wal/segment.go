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
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gke-labs/in-cluster-storage/pkg/errutil"
	"github.com/gke-labs/in-cluster-storage/pkg/scoped"
	"github.com/gke-labs/in-cluster-storage/pkg/wal/internal/segmentio"
	"github.com/go-logr/logr"
	"github.com/google/uuid"
)

// rootLogger returns a root-derived logger for low-level segment file operations
// and format readers whose callers live in packages migrated separately (buffer
// package, cmd/sds, or store scan paths).
func rootLogger() logr.Logger {
	return scoped.Log(context.Background())
}

const (
	// DefaultMaxSegmentSize is 64 MB.
	DefaultMaxSegmentSize int64 = 64 * 1024 * 1024

	// DefaultMaxRetainedBytes is 256 MB.
	DefaultMaxRetainedBytes int64 = 256 * 1024 * 1024
)

// SegmentMeta tracks metadata of a single local WAL segment file.
type SegmentMeta struct {
	Path        string
	FirstSeq    uint64
	LastSeq     uint64
	Size        int64
	RecordCount int
	Closed      bool
}

// backupCorruptedSegment copies the file to <name>.<timestamp>.recover before truncation.
func backupCorruptedSegment(path string) {
	recoverPath := fmt.Sprintf("%s.%d.recover", path, time.Now().UnixNano())
	data, err := os.ReadFile(path)
	if err != nil {
		rootLogger().Info("failed to read corrupted segment file for backup", "err", err, "path", path)
		return
	}
	if writeErr := os.WriteFile(recoverPath, data, 0644); writeErr != nil {
		rootLogger().Info("failed to write corrupted segment backup", "err", writeErr, "path", recoverPath)
		return
	}
	rootLogger().Info("saved copy of corrupted segment file", "path", recoverPath)
}

// ScanClientSegmentFile reads a client segment file from disk, validating all records.
// If a torn trailing record is detected at the end of the file, it backs up the file,
// truncates to the last valid record boundary, and returns only the valid records.
func ScanClientSegmentFile(path string, opts ...ScanOption) (records []*ClientRecord, meta *SegmentMeta, err error) {
	var opt ScanOptions
	for _, o := range opts {
		o(&opt)
	}

	f, err := os.OpenFile(path, os.O_RDWR, 0644)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to open segment file %s: %w", path, err)
	}
	defer errutil.CloseWithErr(f, &err)

	_, hdrOffset, err := ReadSegmentHeader(f, opt.AcceptUnversioned)
	if err != nil {
		if errors.Is(err, io.EOF) {
			return nil, &SegmentMeta{Path: path, Size: 0, RecordCount: 0}, nil
		}
		return nil, nil, fmt.Errorf("failed to read segment header %s: %w", path, err)
	}

	var validRecords []*ClientRecord
	validOffset := hdrOffset

	for {
		rec, decErr := DecodeClientRecord(f)
		if decErr != nil {
			if errors.Is(decErr, io.EOF) {
				break
			}
			if errors.Is(decErr, ErrTruncatedRecord) || errors.Is(decErr, ErrChecksumMismatch) || errors.Is(decErr, ErrCorruptedRecord) {
				rootLogger().Info("torn trailing record detected in client segment, creating recover backup and truncating file", "err", decErr, "path", path, "offset", validOffset)
				backupCorruptedSegment(path)
				if err := f.Truncate(validOffset); err != nil {
					return nil, nil, fmt.Errorf("failed to truncate segment file %s at %d: %w", path, validOffset, err)
				}
				if err := f.Sync(); err != nil {
					return nil, nil, fmt.Errorf("failed to sync truncated segment file %s: %w", path, err)
				}
				break
			}
			return nil, nil, fmt.Errorf("read error while scanning segment file %s: %w", path, decErr)
		}

		validRecords = append(validRecords, rec)
		validOffset += int64(ClientHeaderSize + len(rec.Payload))
	}

	meta = &SegmentMeta{
		Path:        path,
		Size:        validOffset,
		RecordCount: len(validRecords),
	}
	if len(validRecords) > 0 {
		meta.FirstSeq = validRecords[0].StreamSeq
		meta.LastSeq = validRecords[len(validRecords)-1].StreamSeq
	}

	return validRecords, meta, nil
}

// ScanLogSegmentFile reads a witness log segment file from disk, validating all records.
// If a torn trailing record is detected, it backs up the file, truncates, and returns valid records.
func ScanLogSegmentFile(path string, opts ...ScanOption) ([]*LogRecord, *SegmentMeta, error) {
	return scanLogSegmentFile(path, true, opts...)
}

func scanLogSegmentFile(path string, repairTail bool, opts ...ScanOption) (records []*LogRecord, meta *SegmentMeta, err error) {
	var opt ScanOptions
	for _, o := range opts {
		o(&opt)
	}

	flags := os.O_RDONLY
	if repairTail {
		flags = os.O_RDWR
	}
	f, err := os.OpenFile(path, flags, 0644)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to open segment file %s: %w", path, err)
	}
	if repairTail {
		defer errutil.CloseWithErr(f, &err)
	} else {
		defer errutil.CloseAndLog(f, fmt.Sprintf("segment file %s", path))
	}

	_, hdrOffset, err := ReadSegmentHeader(f, opt.AcceptUnversioned)
	if err != nil {
		if errors.Is(err, io.EOF) {
			if !repairTail {
				return nil, nil, fmt.Errorf("empty log segment file %s: %w", path, io.EOF)
			}
			return nil, &SegmentMeta{Path: path, Size: 0, RecordCount: 0}, nil
		}
		return nil, nil, fmt.Errorf("failed to read segment header %s: %w", path, err)
	}

	var validRecords []*LogRecord
	validOffset := hdrOffset

	for {
		rec, decErr := DecodeLogRecord(f)
		if decErr != nil {
			if errors.Is(decErr, io.EOF) {
				break
			}
			if errors.Is(decErr, ErrTruncatedRecord) || errors.Is(decErr, ErrChecksumMismatch) || errors.Is(decErr, ErrCorruptedRecord) {
				if !repairTail {
					return nil, nil, fmt.Errorf("corrupted log segment file %s at offset %d: %w", path, validOffset, decErr)
				}
				rootLogger().Info("torn trailing record detected in log segment, creating recover backup and truncating file", "err", decErr, "path", path, "offset", validOffset)
				backupCorruptedSegment(path)
				if err := f.Truncate(validOffset); err != nil {
					return nil, nil, fmt.Errorf("failed to truncate segment file %s at %d: %w", path, validOffset, err)
				}
				if err := f.Sync(); err != nil {
					return nil, nil, fmt.Errorf("failed to sync truncated segment file %s: %w", path, err)
				}
				break
			}
			return nil, nil, fmt.Errorf("read error while scanning segment file %s: %w", path, decErr)
		}

		validRecords = append(validRecords, rec)
		validOffset += int64(LogHeaderSize + len(rec.Payload))
	}

	if !repairTail && len(validRecords) == 0 {
		return nil, nil, fmt.Errorf("log segment file %s contains no records", path)
	}

	meta = &SegmentMeta{
		Path:        path,
		Size:        validOffset,
		RecordCount: len(validRecords),
	}
	if len(validRecords) > 0 {
		meta.FirstSeq = validRecords[0].Position
		meta.LastSeq = validRecords[len(validRecords)-1].Position
	}

	return validRecords, meta, nil
}

// ClientSegmentStore manages local segment files for a client.
type ClientSegmentStore struct {
	mu                sync.RWMutex
	dir               string
	maxSegmentSize    int64
	filePrefix        string
	acceptUnversioned bool
	noFsync           bool

	activeFile *os.File
	activeMeta *SegmentMeta
	segments   []*SegmentMeta
}

// NewClientSegmentStore initializes or reopens a client segment store.
func NewClientSegmentStore(dir string, filePrefix string, maxSegmentSize int64, opts ...ScanOption) (*ClientSegmentStore, []*ClientRecord, error) {
	var opt ScanOptions
	for _, o := range opts {
		o(&opt)
	}

	if maxSegmentSize <= 0 {
		maxSegmentSize = DefaultMaxSegmentSize
	}
	if filePrefix == "" {
		filePrefix = "stream"
	}
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, nil, fmt.Errorf("failed to create directory %s: %w", dir, err)
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to read directory %s: %w", dir, err)
	}

	var walFiles []string
	for _, entry := range entries {
		if !entry.IsDir() && strings.HasPrefix(entry.Name(), filePrefix+"-") && strings.HasSuffix(entry.Name(), ".wal") {
			walFiles = append(walFiles, filepath.Join(dir, entry.Name()))
		}
	}
	sort.Strings(walFiles)

	store := &ClientSegmentStore{
		dir:               dir,
		maxSegmentSize:    maxSegmentSize,
		filePrefix:        filePrefix,
		acceptUnversioned: opt.AcceptUnversioned,
		noFsync:           opt.NoFsync,
	}

	var allRecords []*ClientRecord
	var removeErrs []error
	for _, file := range walFiles {
		records, meta, err := ScanClientSegmentFile(file, opts...)
		if err != nil {
			return nil, nil, err
		}
		if meta.RecordCount > 0 {
			store.segments = append(store.segments, meta)
			allRecords = append(allRecords, records...)
		} else {
			if err := os.Remove(file); err != nil && !os.IsNotExist(err) {
				removeErrs = append(removeErrs, fmt.Errorf("failed to remove empty segment file %s: %w", file, err))
			}
		}
	}
	if len(removeErrs) > 0 {
		return nil, nil, errors.Join(removeErrs...)
	}

	return store, allRecords, nil
}

func (s *ClientSegmentStore) segmentFilename(firstSeq uint64) string {
	return filepath.Join(s.dir, fmt.Sprintf("%s-%019d.wal", s.filePrefix, firstSeq))
}

// Append writes a single ClientRecord to the active segment file without fsync.
// Fsync is deferred to Sync() when a durability wait is executed at commit time.
func (s *ClientSegmentStore) Append(rec *ClientRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	encoded := rec.Encode()
	recordLen := int64(len(encoded))

	if s.activeFile == nil || (s.activeMeta.Size+recordLen > s.maxSegmentSize && s.activeMeta.RecordCount > 0) {
		if err := s.rotateLocked(rec.StreamSeq); err != nil {
			return err
		}
	}

	if _, err := s.activeFile.Write(encoded); err != nil {
		return fmt.Errorf("failed writing to segment file %s: %w", s.activeMeta.Path, err)
	}

	if s.activeMeta.RecordCount == 0 {
		s.activeMeta.FirstSeq = rec.StreamSeq
	}
	s.activeMeta.LastSeq = rec.StreamSeq
	s.activeMeta.Size += recordLen
	s.activeMeta.RecordCount++

	return nil
}

// Sync flushes buffered writes in the active segment file to disk.
func (s *ClientSegmentStore) Sync() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.activeFile != nil && !s.noFsync {
		if err := s.activeFile.Sync(); err != nil {
			return fmt.Errorf("failed syncing segment file %s: %w", s.activeMeta.Path, err)
		}
	}
	return nil
}

func (s *ClientSegmentStore) rotateLocked(firstSeq uint64) error {
	if s.activeFile != nil {
		syncErr := s.activeFile.Sync()
		closeErr := s.activeFile.Close()
		s.activeFile = nil
		if err := errors.Join(syncErr, closeErr); err != nil {
			return fmt.Errorf("failed to sync/close previous segment file: %w", err)
		}
	}

	path := s.segmentFilename(firstSeq)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return fmt.Errorf("failed to create new segment file %s: %w", path, err)
	}

	hdr := DefaultSegmentHeader().Encode()
	if _, err := f.Write(hdr); err != nil {
		errutil.CloseAndLog(f, fmt.Sprintf("segment file %s", path))
		return fmt.Errorf("failed to write header to segment file %s: %w", path, err)
	}

	meta := &SegmentMeta{
		Path:     path,
		FirstSeq: firstSeq,
		LastSeq:  firstSeq,
		Size:     int64(len(hdr)),
	}

	s.activeFile = f
	s.activeMeta = meta
	s.segments = append(s.segments, meta)
	return nil
}

// TruncateAfter removes all records with StreamSeq > maxSeq from the segment store and disk.
func (s *ClientSegmentStore) TruncateAfter(ctx context.Context, maxSeq uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	var errs []error
	if s.activeFile != nil {
		syncErr := s.activeFile.Sync()
		closeErr := s.activeFile.Close()
		s.activeFile = nil
		s.activeMeta = nil
		if err := errors.Join(syncErr, closeErr); err != nil {
			errs = append(errs, fmt.Errorf("failed to sync/close active segment file: %w", err))
		}
	}

	var remaining []*SegmentMeta
	for _, seg := range s.segments {
		if seg.FirstSeq > maxSeq {
			// Entire segment is after maxSeq -> delete file
			if err := os.Remove(seg.Path); err != nil && !os.IsNotExist(err) {
				errs = append(errs, fmt.Errorf("failed to remove segment file %s: %w", seg.Path, err))
				remaining = append(remaining, seg)
			}
			continue
		}

		if seg.LastSeq <= maxSeq {
			// Entire segment is within maxSeq -> keep as is
			remaining = append(remaining, seg)
			continue
		}

		// Partial segment: scan records, find offset where StreamSeq <= maxSeq, truncate file
		f, err := os.OpenFile(seg.Path, os.O_RDWR, 0644)
		if err != nil {
			if os.IsNotExist(err) {
				scoped.Log(ctx).Info("client segment store segment file not found during truncate",
					"prefix", s.filePrefix, "path", seg.Path, "firstSeq", seg.FirstSeq, "lastSeq", seg.LastSeq)
				continue
			}
			errs = append(errs, fmt.Errorf("failed to open segment file %s for truncate: %w", seg.Path, err))
			remaining = append(remaining, seg)
			continue
		}

		_, hdrOffset, err := ReadSegmentHeader(f, s.acceptUnversioned)
		if err != nil {
			errutil.CloseAndLog(f, fmt.Sprintf("segment file %s", seg.Path))
			errs = append(errs, fmt.Errorf("failed to read segment header %s: %w", seg.Path, err))
			remaining = append(remaining, seg)
			continue
		}

		validOffset := hdrOffset
		var validCount int
		var firstSeq, lastSeq uint64

		for {
			rec, err := DecodeClientRecord(f)
			if err != nil || rec.StreamSeq > maxSeq {
				break
			}
			if validCount == 0 {
				firstSeq = rec.StreamSeq
			}
			lastSeq = rec.StreamSeq
			validCount++
			validOffset += int64(ClientHeaderSize + len(rec.Payload))
		}

		if validCount == 0 {
			if closeErr := f.Close(); closeErr != nil {
				errs = append(errs, fmt.Errorf("failed to close segment file %s: %w", seg.Path, closeErr))
			}
			if remErr := os.Remove(seg.Path); remErr != nil && !os.IsNotExist(remErr) {
				errs = append(errs, fmt.Errorf("failed to remove segment file %s: %w", seg.Path, remErr))
				remaining = append(remaining, seg)
			}
			continue
		}

		if err := f.Truncate(validOffset); err != nil {
			errutil.CloseAndLog(f, fmt.Sprintf("segment file %s", seg.Path))
			errs = append(errs, fmt.Errorf("failed to truncate segment file %s to %d: %w", seg.Path, validOffset, err))
			remaining = append(remaining, seg)
			continue
		}
		syncErr := f.Sync()
		closeErr := f.Close()
		if err := errors.Join(syncErr, closeErr); err != nil {
			errs = append(errs, fmt.Errorf("failed to sync/close segment file %s after truncate: %w", seg.Path, err))
			remaining = append(remaining, seg)
			continue
		}

		seg.Size = validOffset
		seg.RecordCount = validCount
		seg.FirstSeq = firstSeq
		seg.LastSeq = lastSeq
		remaining = append(remaining, seg)
	}

	s.segments = remaining
	return errors.Join(errs...)
}

// DeleteSegmentsBeforeS3Ack deletes completed segment files whose records are all <= s3AckedSeq.
func (s *ClientSegmentStore) DeleteSegmentsBeforeS3Ack(ctx context.Context, s3AckedSeq uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	var remaining []*SegmentMeta
	for _, seg := range s.segments {
		if seg == s.activeMeta {
			remaining = append(remaining, seg)
			continue
		}

		if seg.LastSeq <= s3AckedSeq && seg.RecordCount > 0 {
			if err := os.Remove(seg.Path); err != nil && !os.IsNotExist(err) {
				scoped.Log(ctx).Info("failed to remove old segment file", "err", err, "path", seg.Path)
				remaining = append(remaining, seg)
				continue
			}
		} else {
			remaining = append(remaining, seg)
		}
	}
	s.segments = remaining
	return nil
}

// Close syncs and closes the active file.
func (s *ClientSegmentStore) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.activeFile != nil {
		var syncErr error
		if !s.noFsync {
			syncErr = s.activeFile.Sync()
		}
		closeErr := s.activeFile.Close()
		s.activeFile = nil
		return errors.Join(syncErr, closeErr)
	}
	return nil
}

// LogSegmentStore manages local segment files for the buffer service.
// The store directory contains closed immutable <first>-<last>.wal files
// (byte-identical to their uploaded object storage segments) and at most one
// active append file named log-<first>.wal.
type LogSegmentStore struct {
	mu                sync.RWMutex
	dir               string
	acceptUnversioned bool
	noFsync           bool

	activeFile *os.File
	activeMeta *SegmentMeta
	segments   []*SegmentMeta

	initialFilesScanned int
	initialBytesRead    int64
}

const (
	activeSegmentPrefix    = "log"
	appendBatchMaxAttempts = 4
	appendBatchRetryDelay  = 10 * time.Millisecond
)

// ScanStats returns the number of local segment files and bytes scanned when the store was opened.
func (s *LogSegmentStore) ScanStats() (files int, bytes int64) {
	return s.initialFilesScanned, s.initialBytesRead
}

type discoveredLogFile struct {
	path     string
	name     string
	firstPos uint64
	lastPos  uint64
	closed   bool
}

func parseOpenLogFilename(name string) (uint64, bool) {
	prefix := activeSegmentPrefix + "-"
	if !strings.HasPrefix(name, prefix) || !strings.HasSuffix(name, ".wal") {
		return 0, false
	}
	raw := strings.TrimSuffix(strings.TrimPrefix(name, prefix), ".wal")
	firstPos, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		return 0, false
	}
	return firstPos, true
}

// ScannedLogSegment pairs a scanned local segment's metadata with its decoded records.
type ScannedLogSegment struct {
	Meta    SegmentMeta
	Records []*LogRecord
}

// NewLogSegmentStore initializes or reopens a log segment store in dir.
// Closed <first>-<last>.wal files are validated strictly without repair.
// Un-rolled log-<first>.wal files are scanned (with torn-tail repair on the
// newest file overall), empty newest open files are removed, and non-empty
// open files are renamed to closed <first>-<last>.wal files.
func NewLogSegmentStore(dir string, opts ...ScanOption) (*LogSegmentStore, []*LogRecord, error) {
	store, scannedSegments, err := OpenLogSegmentStore(dir, nil, opts...)
	if err != nil {
		return nil, nil, err
	}
	var allRecords []*LogRecord
	for _, scanned := range scannedSegments {
		allRecords = append(allRecords, scanned.Records...)
	}
	return store, allRecords, nil
}

// OpenLogSegmentStore initializes or reopens a log segment store in dir and
// returns each scanned segment alongside its decoded records.
// If repairClosed is non-nil and a closed <first>-<last>.wal file fails strict
// validation, repairClosed is called once with the file's base name and full
// path; when it returns (true, nil), the file is strictly re-validated once.
func OpenLogSegmentStore(
	dir string,
	repairClosed func(name, path string) (bool, error),
	opts ...ScanOption,
) (*LogSegmentStore, []ScannedLogSegment, error) {
	var opt ScanOptions
	for _, o := range opts {
		o(&opt)
	}

	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, nil, fmt.Errorf("failed to create directory %s: %w", dir, err)
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to read directory %s: %w", dir, err)
	}

	var files []discoveredLogFile
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if !strings.HasSuffix(name, ".wal") {
			continue
		}
		if firstPos, ok := parseOpenLogFilename(name); ok {
			files = append(files, discoveredLogFile{
				path:     filepath.Join(dir, name),
				name:     name,
				firstPos: firstPos,
				closed:   false,
			})
			continue
		}
		firstPos, lastPos, parseErr := ParseSegmentPath(name)
		if parseErr != nil {
			rootLogger().Info("ignoring unrecognized .wal file in log segment directory", "name", name, "err", parseErr)
			continue
		}
		files = append(files, discoveredLogFile{
			path:     filepath.Join(dir, name),
			name:     name,
			firstPos: firstPos,
			lastPos:  lastPos,
			closed:   true,
		})
	}

	sort.Slice(files, func(i, j int) bool {
		if files[i].firstPos != files[j].firstPos {
			return files[i].firstPos < files[j].firstPos
		}
		if files[i].closed != files[j].closed {
			return files[i].closed
		}
		if files[i].lastPos != files[j].lastPos {
			return files[i].lastPos < files[j].lastPos
		}
		return files[i].name < files[j].name
	})

	store := &LogSegmentStore{
		dir:               dir,
		acceptUnversioned: opt.AcceptUnversioned,
		noFsync:           opt.NoFsync,
	}

	validateClosed := func(file discoveredLogFile) ([]*LogRecord, *SegmentMeta, error) {
		records, meta, err := scanLogSegmentFile(file.path, false, opts...)
		if err != nil {
			return nil, nil, err
		}
		if meta.FirstSeq != file.firstPos || meta.LastSeq != file.lastPos {
			return nil, nil, fmt.Errorf("closed log segment file %s has position range %d..%d, expected %d..%d",
				file.path, meta.FirstSeq, meta.LastSeq, file.firstPos, file.lastPos)
		}
		meta.Closed = true
		return records, meta, nil
	}

	var scannedSegments []ScannedLogSegment
	for i, file := range files {
		if file.closed {
			records, meta, err := validateClosed(file)
			if err != nil && repairClosed != nil {
				repaired, repairErr := repairClosed(file.name, file.path)
				if repairErr != nil {
					return nil, nil, repairErr
				}
				if repaired {
					records, meta, err = validateClosed(file)
				}
			}
			if err != nil {
				return nil, nil, err
			}
			store.initialFilesScanned++
			store.initialBytesRead += meta.Size
			store.segments = append(store.segments, meta)
			scannedSegments = append(scannedSegments, ScannedLogSegment{
				Meta:    *meta,
				Records: records,
			})
			continue
		}

		repairTail := i == len(files)-1
		records, meta, err := scanLogSegmentFile(file.path, repairTail, opts...)
		if err != nil {
			if repairTail && errors.Is(err, ErrTruncatedSegmentHeader) {
				rootLogger().Info("torn segment header detected in newest log segment, creating recover backup and removing file", "err", err, "path", file.path)
				backupCorruptedSegment(file.path)
				store.initialFilesScanned++
				if removeError := os.Remove(file.path); removeError != nil && !os.IsNotExist(removeError) {
					return nil, nil, fmt.Errorf("failed to remove truncated segment file %s: %w", file.path, removeError)
				}
				continue
			}
			return nil, nil, err
		}
		store.initialFilesScanned++
		store.initialBytesRead += meta.Size
		if meta.RecordCount == 0 {
			if removeError := os.Remove(file.path); removeError != nil && !os.IsNotExist(removeError) {
				return nil, nil, fmt.Errorf("failed to remove empty segment file %s: %w", file.path, removeError)
			}
			continue
		}

		closedPath := filepath.Join(dir, FormatSegmentFileName(meta.FirstSeq, meta.LastSeq))
		if _, statErr := os.Stat(closedPath); statErr == nil {
			return nil, nil, fmt.Errorf("cannot rename un-rolled segment %s to %s: target already exists", file.path, closedPath)
		} else if !os.IsNotExist(statErr) {
			return nil, nil, fmt.Errorf("failed to stat target closed segment %s: %w", closedPath, statErr)
		}
		if renameErr := os.Rename(file.path, closedPath); renameErr != nil {
			return nil, nil, fmt.Errorf("failed to rename un-rolled segment %s to %s: %w", file.path, closedPath, renameErr)
		}
		meta.Path = closedPath
		meta.Closed = true

		store.segments = append(store.segments, meta)
		scannedSegments = append(scannedSegments, ScannedLogSegment{
			Meta:    *meta,
			Records: records,
		})
	}

	return store, scannedSegments, nil
}

func (s *LogSegmentStore) activeSegmentFilename(firstPos uint64) string {
	return filepath.Join(s.dir, fmt.Sprintf("%s-%019d.wal", activeSegmentPrefix, firstPos))
}

// ActiveSize returns the current byte size of the active un-rolled append file,
// or 0 if no active file is open.
func (s *LogSegmentStore) ActiveSize() int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.activeMeta == nil {
		return 0
	}
	return s.activeMeta.Size
}

// Segments returns a snapshot copy of all segments currently tracked by the store.
func (s *LogSegmentStore) Segments() []SegmentMeta {
	s.mu.RLock()
	defer s.mu.RUnlock()
	res := make([]SegmentMeta, len(s.segments))
	for i, seg := range s.segments {
		res[i] = *seg
	}
	return res
}

// AppendBatch writes a slice of LogRecords to the active append file with a single fsync.
// Retries re-write the batch at the same offset before fsyncing again.
func (s *LogSegmentStore) AppendBatch(records []*LogRecord) error {
	if len(records) == 0 {
		return nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.activeFile == nil {
		if err := s.openActiveLocked(records[0].Position); err != nil {
			return err
		}
	}

	offset := s.activeMeta.Size
	var buffer []byte
	if s.activeMeta.RecordCount == 0 {
		buffer = append(buffer, DefaultSegmentHeader().Encode()...)
	}
	for _, record := range records {
		buffer = append(buffer, record.Encode()...)
	}

	if err := s.writeAndSyncChunkLocked(buffer, offset); err != nil {
		return err
	}

	if s.activeMeta.RecordCount == 0 {
		s.activeMeta.FirstSeq = records[0].Position
	}
	s.activeMeta.LastSeq = records[len(records)-1].Position
	s.activeMeta.Size = offset + int64(len(buffer))
	s.activeMeta.RecordCount += len(records)
	return nil
}

func (s *LogSegmentStore) writeAndSyncChunkLocked(data []byte, offset int64) error {
	var lastError error
	for attempt := 0; attempt < appendBatchMaxAttempts; attempt++ {
		if attempt > 0 {
			time.Sleep(appendBatchRetryDelay)
		}
		if _, err := segmentio.FileWriteAt(s.activeFile, data, offset); err != nil {
			lastError = fmt.Errorf("failed writing to segment file %s: %w", s.activeMeta.Path, err)
			continue
		}
		if !s.noFsync {
			if err := segmentio.FileSync(s.activeFile); err != nil {
				lastError = fmt.Errorf("failed syncing segment file %s: %w", s.activeMeta.Path, err)
				continue
			}
		}
		return nil
	}
	return lastError
}

func (s *LogSegmentStore) openActiveLocked(firstPos uint64) error {
	path := s.activeSegmentFilename(firstPos)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		return fmt.Errorf("failed to create new segment file %s: %w", path, err)
	}

	meta := &SegmentMeta{
		Path:     path,
		FirstSeq: firstPos,
		LastSeq:  firstPos,
	}

	s.activeFile = f
	s.activeMeta = meta
	s.segments = append(s.segments, meta)
	return nil
}

// Roll closes the active append file at a batch boundary and renames it to its
// closed segment filename (<first>-<last>.wal). Returns (nil, nil) if there is
// no non-empty active file to roll.
func (s *LogSegmentStore) Roll() (*SegmentMeta, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.activeMeta == nil || s.activeMeta.RecordCount == 0 {
		return nil, nil
	}

	if s.activeFile != nil {
		activeFile := s.activeFile
		s.activeFile = nil
		if err := activeFile.Close(); err != nil {
			return nil, fmt.Errorf("failed to close active segment file %s: %w", s.activeMeta.Path, err)
		}
	}

	oldPath := s.activeMeta.Path
	closedPath := filepath.Join(s.dir, FormatSegmentFileName(s.activeMeta.FirstSeq, s.activeMeta.LastSeq))
	if err := os.Rename(oldPath, closedPath); err != nil {
		return nil, fmt.Errorf("failed to rename segment file %s to %s: %w", oldPath, closedPath, err)
	}

	closedMeta := &SegmentMeta{
		Path:        closedPath,
		FirstSeq:    s.activeMeta.FirstSeq,
		LastSeq:     s.activeMeta.LastSeq,
		Size:        s.activeMeta.Size,
		RecordCount: s.activeMeta.RecordCount,
		Closed:      true,
	}

	for i := len(s.segments) - 1; i >= 0; i-- {
		if s.segments[i] == s.activeMeta {
			s.segments[i] = closedMeta
			break
		}
	}
	s.activeMeta = nil

	result := *closedMeta
	return &result, nil
}

// DeleteSegment removes a closed segment file by filename (or path) from local
// disk and from the store's in-memory segment list. It never deletes the active file.
func (s *LogSegmentStore) DeleteSegment(name string) error {
	base := filepath.Base(name)
	targetPath := filepath.Join(s.dir, base)

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.activeMeta != nil && s.activeMeta.Path == targetPath {
		return fmt.Errorf("cannot delete active segment %s", targetPath)
	}

	if err := os.Remove(targetPath); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("failed to remove segment file %s: %w", targetPath, err)
	}

	remaining := make([]*SegmentMeta, 0, len(s.segments))
	for _, seg := range s.segments {
		if seg.Path != targetPath {
			remaining = append(remaining, seg)
		}
	}
	s.segments = remaining
	return nil
}

func (s *LogSegmentStore) pathForFirstSeq(firstSeq uint64) string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, seg := range s.segments {
		if seg.FirstSeq == firstSeq {
			return seg.Path
		}
	}
	return ""
}

// ReadFrom scans log segment files starting from the segment containing or preceding position,
// decodes LogRecords, and invokes fn for every record where Position >= position.
// It tolerates the active file growing or rolling while being read by stopping at the last fully-written record.
func (s *LogSegmentStore) ReadFrom(position uint64, fn func(*LogRecord) error) error {
	s.mu.RLock()
	if len(s.segments) == 0 {
		s.mu.RUnlock()
		return nil
	}

	segs := make([]SegmentMeta, len(s.segments))
	for i, seg := range s.segments {
		segs[i] = *seg
	}
	s.mu.RUnlock()

	// Binary search for the first segment that could contain position
	idx := sort.Search(len(segs), func(i int) bool {
		return segs[i].FirstSeq > position
	})
	startIdx := 0
	if idx > 0 {
		startIdx = idx - 1
	}

	for _, seg := range segs[startIdx:] {
		if err := func() error {
			path := seg.Path
			f, err := os.Open(path)
			if err != nil && os.IsNotExist(err) && !seg.Closed {
				if renamedPath := s.pathForFirstSeq(seg.FirstSeq); renamedPath != "" && renamedPath != path {
					path = renamedPath
					f, err = os.Open(path)
				}
			}
			if err != nil {
				if os.IsNotExist(err) {
					return nil
				}
				return fmt.Errorf("failed to open segment %s: %w", path, err)
			}
			defer errutil.CloseAndLog(f, fmt.Sprintf("segment %s", path))

			if _, _, err := ReadSegmentHeader(f, s.acceptUnversioned); err != nil && !errors.Is(err, io.EOF) {
				return fmt.Errorf("failed to read segment header %s: %w", path, err)
			}

			for {
				rec, err := DecodeLogRecord(f)
				if err != nil {
					if errors.Is(err, io.EOF) || errors.Is(err, ErrTruncatedRecord) || errors.Is(err, io.ErrUnexpectedEOF) {
						break
					}
					return fmt.Errorf("failed decoding log record in %s: %w", path, err)
				}
				if rec.Position >= position {
					if err := fn(rec); err != nil {
						return err
					}
				}
			}
			return nil
		}(); err != nil {
			return err
		}
	}

	return nil
}

// Close syncs and closes the active file.
func (s *LogSegmentStore) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.activeFile != nil {
		syncErr := s.activeFile.Sync()
		closeErr := s.activeFile.Close()
		s.activeFile = nil
		s.activeMeta = nil
		return errors.Join(syncErr, closeErr)
	}
	return nil
}

// FormatSegmentFileName formats the filename for a closed aggregated log segment.
func FormatSegmentFileName(firstPos, lastPos uint64) string {
	return fmt.Sprintf("%012d-%012d.wal", firstPos, lastPos)
}

// ParseSegmentPath parses a segment object path into (firstPosition, lastPosition).
// Format: streams/wal/segments/<first_position>-<last_position>.wal
func ParseSegmentPath(p string) (firstPos, lastPos uint64, err error) {
	base := filepath.Base(p)
	base = strings.TrimSuffix(base, ".wal")
	parts := strings.Split(base, "-")
	if len(parts) != 2 {
		return 0, 0, fmt.Errorf("invalid segment filename %s", p)
	}

	firstPos, err = strconv.ParseUint(parts[0], 10, 64)
	if err != nil {
		return 0, 0, fmt.Errorf("invalid first position in segment filename %s: %w", p, err)
	}
	lastPos, err = strconv.ParseUint(parts[1], 10, 64)
	if err != nil {
		return 0, 0, fmt.Errorf("invalid last position in segment filename %s: %w", p, err)
	}
	return firstPos, lastPos, nil
}

// ParseStreamPath parses a per-stream file path or filename into (fromSeq, toSeq, isSealed, err).
// Sealed format: streams/<stream-id>/from<from>-to<to>.wal
// Open format: streams/<stream-id>/from<from>.wal
func ParseStreamPath(p string) (fromSeq, toSeq uint64, isSealed bool, err error) {
	clean := strings.TrimPrefix(filepath.ToSlash(p), "./")
	clean = strings.TrimPrefix(clean, "/")
	if strings.HasPrefix(clean, "streams/wal/") || clean == "streams/wal" {
		return 0, 0, false, fmt.Errorf("reserved prefix streams/wal: %s", p)
	}
	base := filepath.Base(p)
	if !strings.HasSuffix(base, ".wal") {
		return 0, 0, false, fmt.Errorf("invalid stream file extension %s", p)
	}
	stem := strings.TrimSuffix(base, ".wal")
	if idx := strings.Index(stem, "from"); idx != -1 {
		stem = stem[idx:]
	}
	if !strings.HasPrefix(stem, "from") {
		return 0, 0, false, fmt.Errorf("invalid stream file format %s", p)
	}
	stem = strings.TrimPrefix(stem, "from")
	if strings.Contains(stem, "-to") {
		parts := strings.Split(stem, "-to")
		if len(parts) != 2 {
			return 0, 0, false, fmt.Errorf("invalid sealed stream file format %s", p)
		}
		from, err := strconv.ParseUint(parts[0], 10, 64)
		if err != nil {
			return 0, 0, false, fmt.Errorf("invalid from sequence in %s: %w", p, err)
		}
		to, err := strconv.ParseUint(parts[1], 10, 64)
		if err != nil {
			return 0, 0, false, fmt.Errorf("invalid to sequence in %s: %w", p, err)
		}
		return from, to, true, nil
	}
	from, err := strconv.ParseUint(stem, 10, 64)
	if err != nil {
		return 0, 0, false, fmt.Errorf("invalid from sequence in %s: %w", p, err)
	}
	return from, 0, false, nil
}

// FormatStreamFileName formats a per-stream filename.
func FormatStreamFileName(fromSeq, toSeq uint64, isSealed bool) string {
	if isSealed {
		return fmt.Sprintf("from%020d-to%020d.wal", fromSeq, toSeq)
	}
	return fmt.Sprintf("from%020d.wal", fromSeq)
}

// FormatStreamObjectKey formats the object storage key for a sealed per-stream file.
func FormatStreamObjectKey(streamID uuid.UUID, fromSeq, toSeq uint64) string {
	return fmt.Sprintf("streams/%s/from%020d-to%020d.wal", streamID.String(), fromSeq, toSeq)
}
