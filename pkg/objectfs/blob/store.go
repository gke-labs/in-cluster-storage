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

package blob

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gke-labs/in-cluster-storage/pkg/errutil"
	"github.com/gke-labs/in-cluster-storage/pkg/scoped"
	"github.com/gke-labs/in-cluster-storage/pkg/tempfile"
	"go.opentelemetry.io/otel/attribute"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/singleflight"
)

const (
	// defaultPackTableReadSize covers a v2 pack header and a default-size slot
	// table in a single ranged read (32 + 1024*48 = 49,184 bytes).
	defaultPackTableReadSize int64 = PackV2HeaderSize + int64(DefaultPackSlots)*PackV2SlotSize

	// refreshIndexConcurrency bounds how many pack tables RefreshIndexes reads
	// in parallel. 16 matches Volume.ReadFile's backend fan-out, keeps peak
	// in-flight table buffers under 1 MiB (16 * 48 KiB), and stays well within
	// object-store connection and rate limits.
	refreshIndexConcurrency = 16

	spanRefreshIndexes = "blob.RefreshIndexes"

	attributeRefreshObjectsListed       = "blob.refresh.objects_listed"
	attributeRefreshPacksListed         = "blob.refresh.packs_listed"
	attributeRefreshPackTablesFromCache = "blob.refresh.pack_tables_from_cache"
	attributeRefreshPackTablesFromStore = "blob.refresh.pack_tables_from_store"
	attributeRefreshPacksIndexed        = "blob.refresh.packs_indexed"
	attributeRefreshBlobsIndexed        = "blob.refresh.blobs_indexed"
)

// ErrNotFound is returned when a requested blob does not exist in the store.
var ErrNotFound = errors.New("blob not found")

// ErrObjectNotFound is returned by an ObjectStorageBackend when a requested
// object key does not exist. It is distinct from ErrNotFound so that a missing
// backing object for an indexed pack or blob is never mistaken for an absent blob.
var ErrObjectNotFound = errors.New("object not found")

// ObjectEntry represents an object entry returned by ListObjects.
type ObjectEntry struct {
	Key          string
	Size         int64
	LastModified time.Time
}

// ObjectStorageBackend is the interface required for blob persistence.
type ObjectStorageBackend interface {
	PutObject(ctx context.Context, volumeID, key string, stream ByteStream) (etag string, err error)
	GetObject(ctx context.Context, volumeID, key string, offset, length int64, w io.Writer) error
	DeleteObject(ctx context.Context, volumeID, key string) error
	GetRedirectURL(ctx context.Context, volumeID, key string) (string, error)
	ListObjects(ctx context.Context, volumeID, prefix string) ([]ObjectEntry, error)
}

// BlobLocation describes where a blob can be fetched from.
type BlobLocation struct {
	IsStandalone bool
	PackKey      string
	PackVersion  uint8
	Entry        BlobEntry
}

// Clock supplies the current time.
type Clock interface {
	Now() time.Time
}

type systemClock struct{}

func (systemClock) Now() time.Time {
	return time.Now()
}

// Store manages reading and writing blobs and packfiles.
type Store struct {
	backend        ObjectStorageBackend
	largeThreshold int64

	// clock supplies time for pack read and upload timestamps; set once before use.
	clock Clock

	mu            sync.RWMutex
	packIndexes   map[string][]BlobEntry      // packKey -> sorted entries
	shaToLocation map[string]BlobLocation     // sha256Hex -> location
	localPacks    map[string]*IncrementalPack // packKey -> local open or sealed pack
	tableCache    *packTableCache

	refreshGroup singleflight.Group
}

// NewStore creates a new Blob Store with the given backend and threshold.
func NewStore(backend ObjectStorageBackend, largeThreshold int64) *Store {
	if largeThreshold <= 0 {
		largeThreshold = DefaultLargeBlobThreshold
	}
	return &Store{
		backend:        backend,
		largeThreshold: largeThreshold,
		clock:          systemClock{},
		packIndexes:    make(map[string][]BlobEntry),
		shaToLocation:  make(map[string]BlobLocation),
		localPacks:     make(map[string]*IncrementalPack),
	}
}

// SetPackTableCacheDirectory configures a local directory for caching pack
// tables across restarts. An empty directory disables the disk cache.
func (s *Store) SetPackTableCacheDirectory(directory string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if directory == "" {
		s.tableCache = nil
		return
	}
	s.tableCache = &packTableCache{directory: directory}
}

func (s *Store) indexPackLocked(packKey string, packVersion uint8, entries []BlobEntry) {
	s.packIndexes[packKey] = entries
	for _, entry := range entries {
		s.shaToLocation[entry.SHA256Hex()] = BlobLocation{
			IsStandalone: false,
			PackKey:      packKey,
			PackVersion:  packVersion,
			Entry:        entry,
		}
	}
}

// SetClock sets the clock used for pack read and upload timestamps.
func (s *Store) SetClock(clock Clock) {
	if clock != nil {
		s.clock = clock
	}
}

func (s *Store) now() time.Time {
	if s.clock != nil {
		return s.clock.Now()
	}
	return time.Now()
}

func (s *Store) blobKey(sha256Hex string) string {
	return path.Join("blobs", sha256Hex)
}

func (s *Store) packKey(packID string, count int) string {
	return path.Join("blobs", fmt.Sprintf("%s-%d.pack", packID, count))
}

// PackKey returns the object storage key for a packfile with the given ID and item count.
func (s *Store) PackKey(packID string, count int) string {
	return s.packKey(packID, count)
}

// UnregisterLocalPack removes local pack retention for the given key.
func (s *Store) UnregisterLocalPack(key string) {
	s.mu.Lock()
	delete(s.localPacks, key)
	s.mu.Unlock()
}

// PutPackFile uploads an already-constructed packfile stream to object storage at packKey and indexes its entries.
// If localPack is non-nil, it is retained for local reads to avoid round-tripping through object storage.
func (s *Store) PutPackFile(ctx context.Context, packKey string, stream ByteStream, entries []BlobEntry, localPack *IncrementalPack) error {
	if _, err := s.backend.PutObject(ctx, "", packKey, stream); err != nil {
		return fmt.Errorf("failed to write packfile %s to backend: %w", packKey, err)
	}
	s.mu.Lock()
	s.packIndexes[packKey] = entries
	if localPack != nil {
		localPack.RecordRead(s.now())
		s.localPacks[packKey] = localPack
	}
	for _, entry := range entries {
		s.shaToLocation[entry.SHA256Hex()] = BlobLocation{
			IsStandalone: false,
			PackKey:      packKey,
			PackVersion:  VersionV2,
			Entry:        entry,
		}
	}
	s.mu.Unlock()
	return nil
}

// PutBlobs writes a batch of blobs: large blobs are written standalone loose blobs and smaller blobs are grouped into a packfile.
func (s *Store) PutBlobs(ctx context.Context, blobs map[string]ByteStream) error {
	if len(blobs) == 0 {
		return nil
	}

	var smallInputs []*EncodedBlob
	for _, stream := range blobs {
		prep, err := EncodeBlob(ctx, stream, true)
		if err != nil {
			return fmt.Errorf("failed to encode blob: %w", err)
		}

		if stream.Length() > s.largeThreshold {
			shaHex := prep.SHA256Hex()
			looseStream, err := EncodeLooseBlob(prep)
			if err != nil {
				errutil.CloseAndLog(prep, "encoded blob")
				return fmt.Errorf("failed to encode loose blob %s: %w", shaHex, err)
			}

			key := s.blobKey(shaHex)
			if _, err := s.backend.PutObject(ctx, "", key, looseStream); err != nil {
				errutil.CloseAndLog(looseStream, "loose blob stream")
				return fmt.Errorf("failed to write standalone loose blob %s: %w", key, err)
			}
			if err := looseStream.Close(); err != nil {
				return fmt.Errorf("failed to close loose blob stream %s: %w", key, err)
			}

			s.mu.Lock()
			s.shaToLocation[shaHex] = BlobLocation{
				IsStandalone: true,
			}
			s.mu.Unlock()
		} else {
			smallInputs = append(smallInputs, prep)
		}
	}

	if len(smallInputs) == 0 {
		return nil
	}

	packID := fmt.Sprintf("%x", sha256.Sum256([]byte(fmt.Sprintf("pack-%d-%d", len(smallInputs), time.Now().UnixNano()))))
	tempPackFile, err := tempfile.Create("", "objectfs-pack-write-*")
	if err != nil {
		return fmt.Errorf("failed to create temp file for packfile: %w", err)
	}
	defer tempPackFile.CloseAndLog(ctx)

	packFile, err := WritePackfile(ctx, tempPackFile.File, smallInputs)
	if err != nil {
		return fmt.Errorf("failed to write packfile: %w", err)
	}

	fileInfo, err := tempPackFile.Stat()
	if err != nil {
		return fmt.Errorf("failed to stat temp packfile: %w", err)
	}
	if _, err := tempPackFile.Seek(0, io.SeekStart); err != nil {
		return fmt.Errorf("failed to seek temp packfile: %w", err)
	}

	packStream := NewByteStreamFromReadSeekCloser(tempPackFile, fileInfo.Size())
	packFileKey := s.packKey(packID, len(smallInputs))
	if _, err := s.backend.PutObject(ctx, "", packFileKey, packStream); err != nil {
		return fmt.Errorf("failed to write packfile %s to backend: %w", packFileKey, err)
	}
	if err := packStream.Close(); err != nil {
		return fmt.Errorf("failed to close packfile stream %s: %w", packFileKey, err)
	}

	s.mu.Lock()
	s.packIndexes[packFileKey] = packFile.Entries
	for _, entry := range packFile.Entries {
		s.shaToLocation[entry.SHA256Hex()] = BlobLocation{
			IsStandalone: false,
			PackKey:      packFileKey,
			PackVersion:  packFile.Version,
			Entry:        entry,
		}
	}
	s.mu.Unlock()

	return nil
}

// RefreshIndexes discovers all packfiles in the backend and loads their packed headers and tables.
// At most one refresh runs at a time; concurrent callers share the in-flight refresh while
// honoring their own context cancellation.
func (s *Store) RefreshIndexes(ctx context.Context) error {
	refreshCtx := context.WithoutCancel(ctx)
	results := s.refreshGroup.DoChan("refresh", func() (any, error) {
		return nil, s.refreshIndexes(refreshCtx)
	})
	select {
	case result := <-results:
		return result.Err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *Store) refreshIndexes(ctx context.Context) (err error) {
	ctx, span := scoped.StartSpan(ctx, spanRefreshIndexes)
	var objectsListed int64
	var packsListed int64
	var packTablesFromCache int64
	var packTablesFromStore atomic.Int64
	defer func() {
		s.mu.RLock()
		packsIndexed := int64(len(s.packIndexes))
		blobsIndexed := int64(len(s.shaToLocation))
		s.mu.RUnlock()
		span.SetAttributes(
			attribute.Int64(attributeRefreshObjectsListed, objectsListed),
			attribute.Int64(attributeRefreshPacksListed, packsListed),
			attribute.Int64(attributeRefreshPackTablesFromCache, packTablesFromCache),
			attribute.Int64(attributeRefreshPackTablesFromStore, packTablesFromStore.Load()),
			attribute.Int64(attributeRefreshPacksIndexed, packsIndexed),
			attribute.Int64(attributeRefreshBlobsIndexed, blobsIndexed),
		)
		scoped.EndSpan(span, &err)
	}()

	objects, err := s.backend.ListObjects(ctx, "", "blobs/")
	if err != nil {
		scoped.Log(ctx).Error(err, "failed to list blobs during RefreshIndexes")
		return fmt.Errorf("failed to list blobs: %w", err)
	}
	objectsListed = int64(len(objects))

	s.mu.Lock()
	cache := s.tableCache
	var activeCacheKeys map[string]struct{}
	if cache != nil {
		activeCacheKeys = make(map[string]struct{}, len(objects))
	}
	var pendingPacks []string
	for _, objectEntry := range objects {
		objectKey := objectEntry.Key
		if strings.HasSuffix(objectKey, ".pack") {
			packsListed++
			if cache != nil {
				activeCacheKeys[path.Base(objectKey)] = struct{}{}
			}
			if _, exists := s.packIndexes[objectKey]; !exists {
				pendingPacks = append(pendingPacks, objectKey)
			}
			continue
		}
		baseName := strings.TrimPrefix(objectKey, "blobs/")
		baseName = strings.TrimPrefix(baseName, "/")
		if len(baseName) == 64 && !strings.Contains(baseName, ".") {
			if _, exists := s.shaToLocation[baseName]; !exists {
				s.shaToLocation[baseName] = BlobLocation{
					IsStandalone: true,
				}
			}
		}
	}
	s.mu.Unlock()

	if cache != nil {
		defer cache.prune(ctx, activeCacheKeys)

		uncached := pendingPacks[:0]
		for _, packKey := range pendingPacks {
			cacheKey := path.Base(packKey)
			cachedPack, cacheErr := cache.load(cacheKey)
			if cacheErr == nil {
				s.installPackTable(packKey, cachedPack)
				packTablesFromCache++
				continue
			}
			if !errors.Is(cacheErr, os.ErrNotExist) {
				scoped.Log(ctx).Info("cached pack table unreadable or corrupt; refetching from backend", "path", packKey, "cacheKey", cacheKey, "err", cacheErr)
			}
			uncached = append(uncached, packKey)
		}
		pendingPacks = uncached
	}

	if len(pendingPacks) == 0 {
		return nil
	}

	var group errgroup.Group
	group.SetLimit(refreshIndexConcurrency)
	packErrors := make([]error, len(pendingPacks))
	var cancelErr error

	for index, packKey := range pendingPacks {
		if err := ctx.Err(); err != nil {
			cancelErr = err
			break
		}
		group.Go(func() error {
			if err := ctx.Err(); err != nil {
				return err
			}
			packFile, rawTable, loadErr := s.loadPackTable(ctx, packKey)
			if loadErr != nil {
				packErrors[index] = loadErr
				return nil
			}
			if cache != nil {
				cache.store(ctx, path.Base(packKey), rawTable)
			}
			s.installPackTable(packKey, packFile)
			packTablesFromStore.Add(1)
			return nil
		})
	}
	waitErr := group.Wait()

	joined := errors.Join(packErrors...)
	for _, extraErr := range []error{waitErr, cancelErr} {
		if extraErr != nil && !errors.Is(joined, extraErr) {
			joined = errors.Join(joined, extraErr)
		}
	}
	return joined
}

func (s *Store) loadPackTable(ctx context.Context, packKey string) (*PackFile, []byte, error) {
	var tableBuffer bytes.Buffer
	if err := s.backend.GetObject(ctx, "", packKey, 0, defaultPackTableReadSize, &tableBuffer); err != nil {
		scoped.Log(ctx).Error(err, "failed reading table for packfile", "path", packKey)
		return nil, nil, fmt.Errorf("read table for packfile %s: %w", packKey, err)
	}
	if tableBuffer.Len() < PackV1HeaderSize {
		shortErr := fmt.Errorf("short header for packfile %s: got %d bytes, want %d", packKey, tableBuffer.Len(), PackV1HeaderSize)
		scoped.Log(ctx).Error(shortErr, "failed reading header for packfile", "path", packKey)
		return nil, nil, shortErr
	}

	rawHeader := tableBuffer.Bytes()
	baseHeader, err := ParseFileHeader(rawHeader[0:FileHeaderSize])
	if err != nil {
		scoped.Log(ctx).Error(err, "invalid packfile header", "path", packKey)
		return nil, nil, fmt.Errorf("invalid header for packfile %s: %w", packKey, err)
	}
	if baseHeader.FileType != FileTypePack {
		typeErr := fmt.Errorf("invalid file type %d for packfile %s", baseHeader.FileType, packKey)
		scoped.Log(ctx).Error(typeErr, "invalid packfile header", "path", packKey)
		return nil, nil, typeErr
	}

	var totalTableSize int64
	switch baseHeader.Version {
	case VersionV1:
		entriesCount := int64(binary.BigEndian.Uint32(rawHeader[8:12]))
		totalTableSize = int64(PackV1HeaderSize) + entriesCount*32 + (entriesCount+1)*4
	case VersionV2:
		slotsCount := int64(binary.BigEndian.Uint32(rawHeader[8:12]))
		totalTableSize = int64(PackV2HeaderSize) + slotsCount*int64(PackV2SlotSize)
	default:
		versionErr := fmt.Errorf("unsupported packfile version %d for %s", baseHeader.Version, packKey)
		scoped.Log(ctx).Error(versionErr, "unsupported packfile version", "version", baseHeader.Version, "path", packKey)
		return nil, nil, versionErr
	}

	if readBytes := int64(tableBuffer.Len()); totalTableSize > readBytes && readBytes >= defaultPackTableReadSize {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		if err := s.backend.GetObject(ctx, "", packKey, readBytes, totalTableSize-readBytes, &tableBuffer); err != nil {
			scoped.Log(ctx).Error(err, "failed reading tables for packfile", "path", packKey)
			return nil, nil, fmt.Errorf("read table for packfile %s: %w", packKey, err)
		}
	}
	if int64(tableBuffer.Len()) < totalTableSize {
		shortErr := fmt.Errorf("short table for packfile %s: got %d bytes, want %d", packKey, tableBuffer.Len(), totalTableSize)
		scoped.Log(ctx).Error(shortErr, "failed reading tables for packfile", "path", packKey)
		return nil, nil, shortErr
	}

	rawTable := tableBuffer.Bytes()[:totalTableSize]
	packFile, err := DecodePackTable(bytes.NewReader(rawTable))
	if err != nil {
		scoped.Log(ctx).Error(err, "failed to decode table for packfile", "path", packKey)
		return nil, nil, fmt.Errorf("decode table for packfile %s: %w", packKey, err)
	}
	return packFile, rawTable, nil
}

func (s *Store) installPackTable(packKey string, packFile *PackFile) {
	s.mu.Lock()
	s.indexPackLocked(packKey, packFile.Version, packFile.Entries)
	s.mu.Unlock()
}

// ListBlobsOptions specifies filtering and pagination options for ListBlobs.
type ListBlobsOptions struct {
	FromSHA   string
	Limit     int
	SHAPrefix string
}

// ListBlobs returns the list of blob SHA256 hashes available in the store matching the given options.
func (s *Store) ListBlobs(ctx context.Context, opts ListBlobsOptions) ([]string, bool, error) {
	if err := s.RefreshIndexes(ctx); err != nil {
		return nil, false, err
	}

	s.mu.RLock()
	defer s.mu.RUnlock()

	var matching []string
	for sha := range s.shaToLocation {
		if opts.SHAPrefix != "" && !strings.HasPrefix(sha, opts.SHAPrefix) {
			continue
		}
		if opts.FromSHA != "" && sha <= opts.FromSHA {
			continue
		}
		matching = append(matching, sha)
	}
	sort.Strings(matching)

	if opts.Limit <= 0 || len(matching) <= opts.Limit {
		return matching, true, nil
	}

	return matching[:opts.Limit], false, nil
}

// readLocatedBlob reads and verifies a blob whose location is already known.
func (s *Store) readLocatedBlob(ctx context.Context, sha256Hex string, loc BlobLocation, localPack *IncrementalPack) (ByteStream, error) {
	if localPack != nil {
		localPack.RecordRead(s.now())
		stream, err := localPack.ReadBlob(ctx, loc.Entry)
		if err != nil {
			if errors.Is(err, ErrPackClosed) {
				scoped.Log(ctx).V(2).Info("local pack closed during read of blob, falling back to backend", "pack", loc.PackKey, "blob", sha256Hex, "err", err)
			} else {
				scoped.Log(ctx).Info("failed to read blob from local pack, falling back to backend", "blob", sha256Hex, "pack", loc.PackKey, "err", err)
			}
		} else {
			return stream, nil
		}
	}

	if loc.IsStandalone {
		var buf bytes.Buffer
		if err := s.backend.GetObject(ctx, "", s.blobKey(sha256Hex), 0, 0, &buf); err != nil {
			return nil, fmt.Errorf("failed to read standalone blob %s: %w", sha256Hex, err)
		}
		stream, _, err := DecodeLooseBlob(ctx, &buf)
		return stream, err
	}

	// Read range from packfile
	var buf bytes.Buffer
	if err := s.backend.GetObject(ctx, "", loc.PackKey, int64(loc.Entry.DataOffset), int64(loc.Entry.StoredLength), &buf); err != nil {
		return nil, fmt.Errorf("failed to read blob slice from pack %s: %w", loc.PackKey, err)
	}
	if loc.PackVersion == VersionV1 {
		return DecodeBlobFromPayload(ctx, &buf, loc.Entry)
	}
	if int64(buf.Len()) != int64(loc.Entry.StoredLength) {
		return nil, fmt.Errorf("corrupt packfile entry in %s for sha256 %s at offset %d: expected stored length %d, got %d",
			loc.PackKey, loc.Entry.SHA256Hex(), loc.Entry.DataOffset, loc.Entry.StoredLength, buf.Len())
	}
	stream, err := decodePayloadToByteStream(ctx, &buf, loc.Entry.Encoding, int64(loc.Entry.FinalLength))
	if err != nil {
		return nil, fmt.Errorf("corrupt packfile entry in %s for sha256 %s at offset %d: %w",
			loc.PackKey, loc.Entry.SHA256Hex(), loc.Entry.DataOffset, err)
	}
	if loc.Entry.SHA256 != [32]byte{} {
		actualSHA, err := computeStreamSHA256(stream)
		if err != nil {
			errutil.CloseAndLog(stream, "decoded stream")
			return nil, fmt.Errorf("corrupt packfile entry in %s for sha256 %s at offset %d: %w",
				loc.PackKey, loc.Entry.SHA256Hex(), loc.Entry.DataOffset, err)
		}
		if actualSHA != loc.Entry.SHA256 {
			errutil.CloseAndLog(stream, "decoded stream")
			return nil, fmt.Errorf("corrupt packfile entry in %s for sha256 %s at offset %d: checksum mismatch: got %x, expected %x",
				loc.PackKey, loc.Entry.SHA256Hex(), loc.Entry.DataOffset, actualSHA, loc.Entry.SHA256)
		}
	}
	return stream, nil
}

// GetBlob retrieves a blob as a ByteStream directly.
func (s *Store) GetBlob(ctx context.Context, sha256Hex string) (ByteStream, error) {
	s.mu.RLock()
	loc, found := s.shaToLocation[sha256Hex]
	var localPack *IncrementalPack
	if found && loc.PackKey != "" {
		localPack = s.localPacks[loc.PackKey]
	}
	s.mu.RUnlock()

	if found {
		return s.readLocatedBlob(ctx, sha256Hex, loc, localPack)
	}

	// 1. Try standalone loose blob directly
	standaloneKey := s.blobKey(sha256Hex)
	var looseBuf bytes.Buffer
	var looseDecodeErr error
	if err := s.backend.GetObject(ctx, "", standaloneKey, 0, 0, &looseBuf); err != nil {
		if !errors.Is(err, ErrObjectNotFound) {
			return nil, fmt.Errorf("failed to probe loose blob %s: %w", sha256Hex, err)
		}
	} else {
		stream, _, err := DecodeLooseBlob(ctx, &looseBuf)
		if err != nil {
			scoped.Log(ctx).Error(err, "failed to decode standalone loose blob", "path", standaloneKey)
			looseDecodeErr = fmt.Errorf("failed to decode standalone loose blob %s: %w", sha256Hex, err)
		} else {
			s.mu.Lock()
			s.shaToLocation[sha256Hex] = BlobLocation{IsStandalone: true}
			s.mu.Unlock()
			return stream, nil
		}
	}

	// 2. Try refreshing pack indexes
	// TODO: cache miss rate limiting to avoid refreshing on every unknown blob
	refreshErr := s.RefreshIndexes(ctx)

	s.mu.RLock()
	loc, found = s.shaToLocation[sha256Hex]
	if found && loc.PackKey != "" {
		localPack = s.localPacks[loc.PackKey]
	}
	s.mu.RUnlock()

	if found {
		if loc.IsStandalone && looseDecodeErr != nil {
			return nil, looseDecodeErr
		}
		return s.readLocatedBlob(ctx, sha256Hex, loc, localPack)
	}

	if refreshErr != nil {
		return nil, fmt.Errorf("failed to refresh blob indexes for %s: %w", sha256Hex, refreshErr)
	}
	if looseDecodeErr != nil {
		return nil, looseDecodeErr
	}

	return nil, fmt.Errorf("blob %s: %w", sha256Hex, ErrNotFound)
}

const packTableCacheChecksumSize = 4

type packTableCache struct {
	directory string
}

func (c *packTableCache) load(cacheKey string) (*PackFile, error) {
	data, err := os.ReadFile(filepath.Join(c.directory, cacheKey))
	if err != nil {
		return nil, err
	}
	if len(data) < packTableCacheChecksumSize {
		return nil, fmt.Errorf("short cache entry: %d bytes", len(data))
	}
	tableBytes := data[:len(data)-packTableCacheChecksumSize]
	if got, want := crc32.ChecksumIEEE(tableBytes), binary.BigEndian.Uint32(data[len(tableBytes):]); got != want {
		return nil, fmt.Errorf("cache checksum mismatch: got %08x, want %08x", got, want)
	}
	reader := bytes.NewReader(tableBytes)
	packFile, err := DecodePackTable(reader)
	if err != nil {
		return nil, err
	}
	if reader.Len() != 0 {
		return nil, fmt.Errorf("unexpected %d trailing bytes in cache entry", reader.Len())
	}
	return packFile, nil
}

func (c *packTableCache) store(ctx context.Context, cacheKey string, tableBytes []byte) {
	if err := c.writeEntry(ctx, cacheKey, tableBytes); err != nil {
		scoped.Log(ctx).Error(err, "failed to cache pack table", "directory", c.directory, "cacheKey", cacheKey)
	}
}

func (c *packTableCache) writeEntry(ctx context.Context, cacheKey string, tableBytes []byte) error {
	if err := os.MkdirAll(c.directory, 0755); err != nil {
		return err
	}
	temporaryFile, err := tempfile.Create(c.directory, ".tmp-*")
	if err != nil {
		return err
	}
	defer temporaryFile.CloseAndLog(ctx)

	var checksum [packTableCacheChecksumSize]byte
	binary.BigEndian.PutUint32(checksum[:], crc32.ChecksumIEEE(tableBytes))
	if _, err := temporaryFile.Write(tableBytes); err != nil {
		return err
	}
	if _, err := temporaryFile.Write(checksum[:]); err != nil {
		return err
	}
	if err := temporaryFile.RenameTo(filepath.Join(c.directory, cacheKey)); err != nil {
		return err
	}
	return temporaryFile.Close()
}

func (c *packTableCache) prune(ctx context.Context, activeKeys map[string]struct{}) {
	directoryEntries, err := os.ReadDir(c.directory)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			scoped.Log(ctx).Error(err, "failed to list pack table cache directory", "directory", c.directory)
		}
		return
	}
	for _, directoryEntry := range directoryEntries {
		name := directoryEntry.Name()
		if directoryEntry.IsDir() || !strings.HasSuffix(name, ".pack") {
			continue
		}
		if _, keep := activeKeys[name]; keep {
			continue
		}
		stalePath := filepath.Join(c.directory, name)
		if err := os.Remove(stalePath); err != nil && !errors.Is(err, os.ErrNotExist) {
			scoped.Log(ctx).Error(err, "failed to remove stale pack table cache entry", "path", stalePath)
		}
	}
}
