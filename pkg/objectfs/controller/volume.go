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

package controller

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	sdsv1 "github.com/gke-labs/in-cluster-storage/pkg/api/sds/v1"
	"github.com/gke-labs/in-cluster-storage/pkg/erofs"
	"github.com/gke-labs/in-cluster-storage/pkg/errutil"
	"github.com/gke-labs/in-cluster-storage/pkg/grpcutil"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/blob"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/waldurability"
	"github.com/gke-labs/in-cluster-storage/pkg/objectstore"
	"github.com/gke-labs/in-cluster-storage/pkg/scoped"
	"github.com/gke-labs/in-cluster-storage/pkg/sds"
	"github.com/gke-labs/in-cluster-storage/pkg/sds/memtable"
	"github.com/gke-labs/in-cluster-storage/pkg/sds/projection/sqlite"
	"github.com/gke-labs/in-cluster-storage/pkg/sds/projection/table"
	"github.com/gke-labs/in-cluster-storage/pkg/sds/record"
	"github.com/gke-labs/in-cluster-storage/pkg/sds/view"
	"github.com/gke-labs/in-cluster-storage/pkg/tempfile"
	walclient "github.com/gke-labs/in-cluster-storage/pkg/wal/client"
	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
	"k8s.io/klog/v2"
)

var (
	// ErrNewestSnapshot indicates that a snapshot cannot be deleted because recovery requires the newest snapshot.
	ErrNewestSnapshot = errors.New("cannot delete newest snapshot")
	// ErrSnapshotInUse indicates that a snapshot cannot be deleted because the live stream still depends on it.
	ErrSnapshotInUse = errors.New("cannot delete snapshot: live stream depends on it")
	// ErrSnapshotAlreadyExists indicates that a snapshot with the requested name already exists on the volume.
	ErrSnapshotAlreadyExists = errors.New("snapshot already exists")
	// ErrInvalidSnapshotName indicates that a snapshot name cannot be used as a catalogue key.
	ErrInvalidSnapshotName = errors.New("invalid snapshot name")
	// ErrSnapshotObjectMissing indicates that a snapshot exists in the catalogue but its snapshot object is missing.
	ErrSnapshotObjectMissing = errors.New("snapshot object missing")
	// ErrSnapshotUnsupported indicates that snapshots are not supported on a volume.
	ErrSnapshotUnsupported = fmt.Errorf("snapshots are not supported: %w", syscall.ENOTSUP)
)

const (
	spanVolumeOpenSnapshot     = "objectfs.volume.open.snapshot"
	spanVolumeOpenReplay       = "objectfs.volume.open.replay"
	spanVolumeOpenCleanOrphans = "objectfs.volume.open.clean_orphans"

	attributeOpenSnapshotSource       = "objectfs.open.snapshot.source"
	attributeOpenSnapshotPosition     = "objectfs.open.snapshot.position"
	attributeOpenReplayStartPosition  = "objectfs.open.replay.start_position"
	attributeOpenReplayTargetPosition = "objectfs.open.replay.target_position"
	attributeOpenReplayRecords        = "objectfs.open.replay.records"
	attributeOpenCleanOrphansCleaned  = "objectfs.open.clean_orphans.cleaned"

	defaultApplierBatchSize = 100

	// MaxNameLength is the maximum allowed byte length for a path component name
	// (matching the POSIX NAME_MAX limit of 255 bytes advertised by statfs).
	MaxNameLength = 255

	// MaxXAttrNameLength is the maximum allowed byte length for an extended attribute name (Linux XATTR_NAME_MAX)
	MaxXAttrNameLength = 255

	// MaxXAttrValueLength is the maximum allowed byte length for an extended attribute value (Linux XATTR_SIZE_MAX)
	MaxXAttrValueLength = 64 * 1024
)

// packState represents the upload lifecycle of a local packfile.
type packState int

const (
	packNotStarted packState = iota
	packUploading
	packUploaded
	packFailed
	// packLocalOnly marks a sealed pack registered locally on a BLOB_DURABILITY_NONE
	// volume; it is not evicted by the pack cache evictor and stays local unless an
	// explicit CreateSnapshot uploads it to object storage (transitioning it to packUploaded).
	packLocalOnly
)

const (
	// localUploadInitialBackoff is the initial retry delay after a failed
	// background upload of a BLOB_DURABILITY_LOCAL pack.
	localUploadInitialBackoff = 50 * time.Millisecond
	// localUploadMaxBackoff caps exponential retry backoff for failed
	// background uploads of BLOB_DURABILITY_LOCAL packs.
	localUploadMaxBackoff = 30 * time.Second
)

type packInfo struct {
	pack             *blob.IncrementalPack
	openPayloadBytes int64
	unuploadedBytes  int64
	state            packState
	key              string
	openKey          string
	openedAt         time.Time
	lastAppendAt     time.Time
	sealedAt         time.Time
	directorySynced  bool
	localDurable     bool
	localPersisting  bool
	requiresUpload   bool
	retryWake        chan struct{}
	uploadError      error
}

// volumeSettings groups per-volume configuration options and policies.
type volumeSettings struct {
	// consistencyMode controls the consistency model (e.g. STANDARD or CLOSE_TO_OPEN) for this volume.
	consistencyMode pb.ConsistencyMode

	// metadataDurability controls whether metadata operations wait for durability per operation or at barriers.
	metadataDurability pb.MetadataDurability

	// walDurability controls the sync durability level for volume WAL streams.
	walDurability pb.WalDurability

	// blobDurability controls where blobs must be stored before metadata rows reference them.
	blobDurability pb.BlobDurability

	// snapshotPolicy controls automatic snapshot scheduling and tiered retention.
	snapshotPolicy *pb.SnapshotPolicy
}

// volumeLimits groups construction-time timeouts and byte bounds.
// Immutable after construction; safe to read without holding Volume.mu.
type volumeLimits struct {
	// syncTimeout sets the timeout duration for background sync operations.
	// Defaults to 10 minutes.
	syncTimeout time.Duration

	// openPackSealWindow sets the idle window before sealing an open local pack
	// on BLOB_DURABILITY_LOCAL volumes. Defaults to 1 second.
	openPackSealWindow time.Duration

	// maxStagingBytes sets the maximum bytes of unuploaded local pack data on this volume; defaults to 64 MiB.
	maxStagingBytes int64

	// maxPackBytes sets the byte cap at which an open local pack seals eagerly; defaults to 64 MiB.
	maxPackBytes int64
}

// resolveEffectiveSettings produces the active volumeSettings by resolving
// any unspecified fields in configured against controller defaults.
func resolveEffectiveSettings(configured, defaults volumeSettings) volumeSettings {
	effective := configured
	if effective.consistencyMode == pb.ConsistencyMode_CONSISTENCY_MODE_UNSPECIFIED {
		effective.consistencyMode = defaults.consistencyMode
	}
	if effective.metadataDurability == pb.MetadataDurability_METADATA_DURABILITY_UNSPECIFIED {
		effective.metadataDurability = defaults.metadataDurability
	}
	if effective.walDurability == pb.WalDurability_WAL_DURABILITY_UNSPECIFIED {
		effective.walDurability = defaults.walDurability
	}
	if effective.blobDurability == pb.BlobDurability_BLOB_DURABILITY_UNSPECIFIED {
		effective.blobDurability = defaults.blobDurability
	}
	if effective.snapshotPolicy == nil {
		effective.snapshotPolicy = defaults.snapshotPolicy
	}
	return effective
}

// recomputeEffectiveLocked updates effective settings from configured and controller defaults.
// Requires v.mu held (or called during construction before concurrency).
func (v *Volume) recomputeEffectiveLocked() {
	v.effective = resolveEffectiveSettings(v.configured, v.defaults)
}

type Volume struct {
	server *Server

	// configured holds settings explicitly persisted in volumes/<id>/volumeinfo.json.
	// A zero or UNSPECIFIED field means nothing was stored; use controller defaults.
	// Guarded by mu.
	configured volumeSettings

	// effective holds the active settings resolved from configured and controller defaults.
	// Every field is fully resolved; none is UNSPECIFIED.
	// Guarded by mu.
	effective volumeSettings

	// defaults holds the controller's default settings passed at construction.
	// Every field is fully resolved. Immutable after construction.
	defaults volumeSettings

	// limits holds construction-time timeouts and staging bounds.
	// Immutable after construction; safe to read without holding mu.
	limits volumeLimits

	// settingsMu serializes volumeinfo.json writes and their in-memory apply (lock order: settingsMu -> mu / volumeInfoMu).
	settingsMu sync.Mutex
	// Lock order: mu must be acquired before stagingMu. Nothing may acquire mu (for reading or writing) while holding stagingMu.
	mu           sync.RWMutex
	volumeID     string
	rootInodeID  uint64
	nextInode    uint64
	backend      ObjectStorageBackend
	blobStore    *blob.Store
	broadcaster  *EventBroadcaster
	maxInlineLen int64
	chunkSize    uint32

	stagingDir      string
	activePack      *blob.IncrementalPack
	activePackID    uint64
	nextPackID      uint64
	packs           map[uint64]*packInfo
	slotSeals       int64
	uploadSemaphore chan struct{}
	uploadWaitGroup sync.WaitGroup
	uploadContext   context.Context
	cancelUpload    context.CancelFunc

	// Lock order: mu must be acquired before stagingMu. Nothing may acquire mu (for reading or writing) while holding stagingMu.
	stagingMu           sync.Mutex
	unuploadedPackBytes int64
	openPackSealTimer   *time.Timer
	// uploadTriggerHook is an optional callback invoked when a local pack upload is triggered under disk ceiling backpressure (testing only).
	uploadTriggerHook func()
	// localUploadInitialBackoff overrides localUploadInitialBackoff for BLOB_DURABILITY_LOCAL
	// retry backoff when > 0 (testing only).
	localUploadInitialBackoff time.Duration
	syncCond                  *sync.Cond
	stagingClosed             bool
	stopping                  bool

	// inodeWriteMu guards inodeWriteLocks for per-inode direct WriteFile serialization.
	// Lock order: acquired outside Volume.mu and Volume.stagingMu.
	inodeWriteMu    sync.Mutex
	inodeWriteLocks map[uint64]*inodeWriteLock

	// inodeContentGen and contentGenEpoch track per-inode content/size mutations
	// under Volume.mu so direct chunked WriteFile detects concurrent TruncateFile,
	// GrowFile, PunchHole, CreateFile(O_TRUNC), or RestoreSnapshot in O(1).
	inodeContentGen map[uint64]uint64
	contentGenEpoch uint64

	stream   walclient.Stream
	streamID uuid.UUID
	keyRing  *volumeKeyRing

	metadataStream *sds.Writer
	walGate        atomic.Pointer[gatedWALAppender]
	// lastCommitSeq holds the highest committed stream sequence number for this volume.
	// Written only under mu; readable lock-free via atomic load (for example Position).
	lastCommitSeq atomic.Uint64
	// lastAccessUnixNano records the last time this volume was resolved by a controller RPC.
	// Updated and read lock-free via atomic operations.
	lastAccessUnixNano atomic.Int64
	// activeUses counts in-flight borrows acquired under Server.mu; non-zero
	// pins the volume against idle eviction until every active caller finishes.
	activeUses             atomic.Int64
	snapshotPointers       []*sdsv1.SnapshotPointer
	openedAt               time.Time
	latestSnapshotPosition uint64
	lastSnapshotAttempt    time.Time
	replayStartPos         uint64
	replaySnapshotLocation string
	liveStats              *pb.VolumeStats
	debugStatsCheck        *bool

	localStorageDir string
	indexFactory    sds.IndexFactory
	metadataView    *view.View
	viewOpts        []view.Option

	closed   bool
	closedCh chan struct{}

	snapshotMu       sync.Mutex
	batchCheckMu     sync.Mutex
	batchCheckCond   *sync.Cond
	batchCheckActive int

	nextFh     atomic.Uint64
	handlesMu  sync.Mutex
	handles    map[uint64]uint64
	openInodes map[uint64]int

	acceptUnversioned bool
	trimWALHistory    bool
}

// VolumeOption configures a Volume instance.
type VolumeOption func(*Volume)

// WithServer associates the volume with its owning controller server for shared staged-bytes accounting.
func WithServer(server *Server) VolumeOption {
	return func(v *Volume) {
		v.server = server
	}
}

// WithAcceptUnversioned configures whether unversioned segments, streams, and snapshots are accepted.
func WithAcceptUnversioned(accept bool) VolumeOption {
	return func(v *Volume) {
		v.acceptUnversioned = accept
	}
}

// WithSyncCoalesceWindow sets the idle window before sealing an open local pack
// on BLOB_DURABILITY_LOCAL volumes.
func WithSyncCoalesceWindow(d time.Duration) VolumeOption {
	return func(v *Volume) {
		if d > 0 {
			v.limits.openPackSealWindow = d
		}
	}
}

// WithMaxStagingBytes sets the maximum byte bound for unuploaded local pack data on this volume.
func WithMaxStagingBytes(b int64) VolumeOption {
	return func(v *Volume) {
		if b > 0 {
			v.limits.maxStagingBytes = b
		}
	}
}

// WithMaxPackBytes sets the byte cap at which an open local pack seals eagerly.
func WithMaxPackBytes(b int64) VolumeOption {
	return func(v *Volume) {
		if b > 0 {
			v.limits.maxPackBytes = b
		}
	}
}

// WithBlobStore sets the blob store used by the volume.
func WithBlobStore(store *blob.Store) VolumeOption {
	return func(v *Volume) {
		if store != nil {
			v.blobStore = store
		}
	}
}

// WithSyncTimeout sets the timeout duration for sync operations on the controller.
func WithSyncTimeout(d time.Duration) VolumeOption {
	return func(v *Volume) {
		if d > 0 {
			v.limits.syncTimeout = d
		}
	}
}

// WithConsistencyMode sets the default consistency mode for the volume.
func WithConsistencyMode(mode pb.ConsistencyMode) VolumeOption {
	return func(v *Volume) {
		if mode != pb.ConsistencyMode_CONSISTENCY_MODE_UNSPECIFIED {
			v.defaults.consistencyMode = mode
		}
	}
}

// WithMetadataDurability sets the default metadata durability mode for the volume.
// Takes no locks.
func WithMetadataDurability(mode pb.MetadataDurability) VolumeOption {
	return func(v *Volume) {
		if mode != pb.MetadataDurability_METADATA_DURABILITY_UNSPECIFIED {
			v.defaults.metadataDurability = mode
		}
	}
}

// WithMetadataIndex sets the metadata local index type (e.g. "sqlite" or "memory").
func WithMetadataIndex(indexType string) VolumeOption {
	return func(v *Volume) {
		f, err := sds.GetIndexFactory(indexType)
		if err != nil {
			panic(err)
		}
		v.indexFactory = f
	}
}

// WithIndexFactory sets the local index factory for the volume.
func WithIndexFactory(f sds.IndexFactory) VolumeOption {
	return func(v *Volume) {
		if f != nil {
			v.indexFactory = f
		}
	}
}

// WithViewOptions configures options for the underlying sds/view layer.
func WithViewOptions(opts ...view.Option) VolumeOption {
	return func(v *Volume) {
		v.viewOpts = append(v.viewOpts, opts...)
	}
}

// WithStream sets the WAL stream for metadata change-logging.
func WithStream(stream walclient.Stream) VolumeOption {
	return func(v *Volume) {
		v.stream = stream
		if err := v.initMetadataStreamLocked(); err != nil {
			panic(fmt.Sprintf("failed to init metadata stream: %v", err))
		}
	}
}

// WithWalDurability sets the default WAL durability level for the volume.
func WithWalDurability(durability pb.WalDurability) VolumeOption {
	return func(v *Volume) {
		if durability != pb.WalDurability_WAL_DURABILITY_UNSPECIFIED {
			v.defaults.walDurability = durability
		}
	}
}

// WithBlobDurability sets the default blob durability level for the volume.
func WithBlobDurability(durability pb.BlobDurability) VolumeOption {
	return func(v *Volume) {
		if durability != pb.BlobDurability_BLOB_DURABILITY_UNSPECIFIED {
			v.defaults.blobDurability = durability
		}
	}
}

// WithSnapshotPolicy sets the default snapshot retention policy for the volume.
func WithSnapshotPolicy(policy *pb.SnapshotPolicy) VolumeOption {
	return func(v *Volume) {
		if policy != nil {
			v.defaults.snapshotPolicy = proto.CloneOf(policy)
		}
	}
}

func withConfiguredVolumeInfo(info *pb.VolumeInfo) VolumeOption {
	return func(v *Volume) {
		v.configured = volumeSettings{
			consistencyMode:    info.GetConsistencyMode(),
			metadataDurability: info.GetMetadataDurability(),
			walDurability:      info.GetWalDurability(),
			blobDurability:     info.GetBlobDurability(),
			snapshotPolicy:     proto.CloneOf(info.GetSnapshotPolicy()),
		}
	}
}

// WithStreamID sets an explicit Stream UUID for this volume.
func WithStreamID(id uuid.UUID) VolumeOption {
	return func(v *Volume) {
		v.streamID = id
	}
}

// WithChunkSize sets the fixed chunk size for large files on this volume.
func WithChunkSize(chunkSize uint32) VolumeOption {
	return func(v *Volume) {
		if chunkSize > 0 {
			v.chunkSize = chunkSize
		}
	}
}

// WithMaxRAMEntries sets the maximum number of entries in the metadata read cache.
func WithMaxRAMEntries(maxInodes, maxDirs int) VolumeOption {
	return func(v *Volume) {
		entries := maxInodes + maxDirs
		if entries <= 0 {
			entries = 65536
		}
		v.viewOpts = append(v.viewOpts, view.WithCacheLimits(entries, 0))
	}
}

// WithMetadataCacheLimits sets the maximum entry count and byte capacity for the metadata read cache.
func WithMetadataCacheLimits(maxEntries int, maxBytes int64) VolumeOption {
	return func(v *Volume) {
		v.viewOpts = append(v.viewOpts, view.WithCacheLimits(maxEntries, maxBytes))
	}
}

// WithMetadataCacheDisabled enables or disables the metadata read cache.
func WithMetadataCacheDisabled(disabled bool) VolumeOption {
	return func(v *Volume) {
		v.viewOpts = append(v.viewOpts, view.WithCacheDisabled(disabled))
	}
}

// WithMaxUnappliedBytes sets the maximum byte bound for unapplied overlay rows before applying backpressure.
func WithMaxUnappliedBytes(maxBytes int64) VolumeOption {
	return func(v *Volume) {
		v.viewOpts = append(v.viewOpts, view.WithOverlayMaxBytes(maxBytes))
	}
}

// WithApplierBatchSize sets the maximum batch size for the background applier.
func WithApplierBatchSize(batchSize int) VolumeOption {
	return func(v *Volume) {
		v.viewOpts = append(v.viewOpts, view.WithBatchSize(batchSize))
	}
}

// WithApplierFaultHook configures a fault injection callback for the background applier (testing only).
func WithApplierFaultHook(hook func() error) VolumeOption {
	return func(v *Volume) {
		v.viewOpts = append(v.viewOpts, view.WithFaultHook(hook))
	}
}

// WithVolumeMutationCheck enables debug mutation checking on the metadata view.
func WithVolumeMutationCheck() VolumeOption {
	return func(v *Volume) {
		v.viewOpts = append(v.viewOpts, view.WithMutationCheck())
		if v.debugStatsCheck == nil {
			t := true
			v.debugStatsCheck = &t
		}
	}
}

// WithoutVolumeMutationCheck disables debug mutation checking on the metadata view (e.g. for benchmarks).
func WithoutVolumeMutationCheck() VolumeOption {
	return func(v *Volume) {
		v.viewOpts = append(v.viewOpts, view.WithoutMutationCheck())
	}
}

// WithVolumeStatsCheck enables debug stats assertions comparing live to durable stats.
func WithVolumeStatsCheck() VolumeOption {
	return func(v *Volume) {
		t := true
		v.debugStatsCheck = &t
	}
}

// WithoutVolumeStatsCheck disables debug stats assertions.
func WithoutVolumeStatsCheck() VolumeOption {
	return func(v *Volume) {
		f := false
		v.debugStatsCheck = &f
	}
}

// WithVolumeViewOptions appends custom view options to the volume's metadata view.
func WithVolumeViewOptions(opts ...view.Option) VolumeOption {
	return func(v *Volume) {
		v.viewOpts = append(v.viewOpts, opts...)
	}
}

// WithLocalStorageDir sets the local directory for metadata storage.
func WithLocalStorageDir(dir string) VolumeOption {
	return func(v *Volume) {
		v.localStorageDir = dir
	}
}

// WithTrimWALHistory configures whether covered sealed WAL stream files are
// trimmed after durable volume snapshots. Defaults to true.
func WithTrimWALHistory(enabled bool) VolumeOption {
	return func(v *Volume) {
		v.trimWALHistory = enabled
	}
}

// WithMaxBufferFiles is deprecated and kept for backwards compatibility.
func WithMaxBufferFiles(count int) VolumeOption {
	return func(v *Volume) {}
}

// WithSnapshotThreshold is deprecated and kept for backwards compatibility.
func WithSnapshotThreshold(maxDirtyRecords int, maxFileSize int64) VolumeOption {
	return func(v *Volume) {}
}

// StreamIDForVolume generates a deterministic UUID for an SDS structured stream for the volume.
func StreamIDForVolume(volumeID string) uuid.UUID {
	return uuid.NewSHA1(uuid.NameSpaceURL, []byte("objectfs-sds:"+volumeID))
}

func (v *Volume) initMetadataViewLocked(ctx context.Context, customIndex sds.LocalIndex) error {
	var index sds.LocalIndex = customIndex
	if index == nil {
		if v.localStorageDir == "" {
			v.localStorageDir = path.Join(os.TempDir(), fmt.Sprintf("objectfs-local-%s-%d", v.volumeID, time.Now().UnixNano()))
		}
		localIdx, found, openErr := v.indexFactory.OpenLocal(ctx, v.streamID.String(), v.localStorageDir)
		if openErr != nil {
			klog.Errorf("Volume %s: corrupt or unreadable local index at %s: %v; moving aside and initializing empty index", v.volumeID, v.localStorageDir, openErr)
			corruptDir := fmt.Sprintf("%s.corrupt-%d", v.localStorageDir, time.Now().UnixNano())
			if renErr := os.Rename(v.localStorageDir, corruptDir); renErr != nil {
				klog.Warningf("Volume %s: failed to rename corrupt directory %s to %s: %v", v.volumeID, v.localStorageDir, corruptDir, renErr)
			}
		} else if found && localIdx != nil {
			index = localIdx
		}
		if index == nil {
			var err error
			index, err = v.indexFactory.NewEmpty(ctx, v.streamID.String(), v.localStorageDir)
			if err != nil {
				return fmt.Errorf("failed to create local index: %w", err)
			}
		}
	}

	if v.metadataView != nil {
		if err := v.metadataView.Close(); err != nil {
			return fmt.Errorf("failed to close existing metadata view: %w", err)
		}
	}

	viewOpts := append([]view.Option{}, v.viewOpts...)
	initialStats := &pb.VolumeStats{Name: VolumeStatsRowName}
	viewOpts = append(viewOpts, view.WithStats(initialStats, UpdateVolumeStats))
	viewOpts = append(viewOpts, view.WithRebuildFunc(v.rebuildIndex))
	viewOpts = append(viewOpts, view.WithBatchAppliedHook(v.checkStatsOnBatchApplied))
	if v.metadataStream != nil {
		viewOpts = append(viewOpts, view.WithRegistry(v.metadataStream.Registry()))
	}

	v.metadataView = view.New(index, viewOpts...)

	if v.metadataStream != nil {
		if err := v.metadataView.SyncRegistry(ctx, v.metadataStream.Registry()); err != nil {
			return fmt.Errorf("failed to sync registry with metadata view: %w", err)
		}
	}
	if err := v.metadataView.LoadStats(ctx); err != nil {
		return fmt.Errorf("failed to load metadata view stats: %w", err)
	}
	v.initLiveStatsLocked()

	return nil
}

func NewVolume(volumeID string, backend ObjectStorageBackend, broadcaster *EventBroadcaster, opts ...VolumeOption) (*Volume, error) {
	if backend == nil {
		return nil, errors.New("volume requires an object storage backend")
	}
	blobStore := blob.NewStore(backend, 0)

	f, err := sds.GetIndexFactory("sqlite")
	if err != nil {
		return nil, fmt.Errorf("failed to get default index factory: %w", err)
	}

	v := &Volume{
		defaults: volumeSettings{
			consistencyMode:    pb.ConsistencyMode_STANDARD,
			metadataDurability: pb.MetadataDurability_OPERATION,
			walDurability:      pb.WalDurability_LOCAL,
			blobDurability:     pb.BlobDurability_BLOB_DURABILITY_OBJECT_STORE,
		},
		limits: volumeLimits{
			syncTimeout:        10 * time.Minute,
			openPackSealWindow: 1 * time.Second,
			maxStagingBytes:    64 * 1024 * 1024,
			maxPackBytes:       defaultMaxLocalPackBytes,
		},
		volumeID:        volumeID,
		rootInodeID:     1,
		nextInode:       erofs.DefaultInodeStride,
		backend:         backend,
		blobStore:       blobStore,
		broadcaster:     broadcaster,
		maxInlineLen:    4096,      // 4KB default inline threshold for tiny files
		chunkSize:       64 * 1024, // 64KB default chunk size
		indexFactory:    f,
		streamID:        StreamIDForVolume(volumeID),
		closedCh:        make(chan struct{}),
		handles:         make(map[uint64]uint64),
		openInodes:      make(map[uint64]int),
		packs:           make(map[uint64]*packInfo),
		uploadSemaphore: make(chan struct{}, 2),
		trimWALHistory:  true,
	}
	uploadContext, cancelUpload := context.WithCancel(context.Background())
	v.uploadContext = uploadContext
	v.cancelUpload = cancelUpload
	v.syncCond = sync.NewCond(&v.stagingMu)
	v.batchCheckCond = sync.NewCond(&v.batchCheckMu)

	for _, opt := range opts {
		opt(v)
	}
	v.recomputeEffectiveLocked()
	if err := validateBlobDurability(v.effective.blobDurability); err != nil {
		return nil, err
	}

	if v.localStorageDir == "" {
		return nil, errors.New("volume requires local storage directory for metadata and write staging (use WithLocalStorageDir)")
	}
	v.stagingDir = filepath.Join(v.localStorageDir, "staging")

	if v.stream == nil {
		return nil, errors.New("volume requires a WAL stream (use WithStream)")
	}

	if err := v.initMetadataStreamLocked(); err != nil {
		return nil, fmt.Errorf("failed to init metadata stream: %w", err)
	}

	if err := v.initMetadataViewLocked(context.Background(), nil); err != nil {
		return nil, fmt.Errorf("failed to init metadata view: %w", err)
	}

	v.stagingMu.Lock()
	if err := v.recoverStagingDirLocked(context.Background()); err != nil {
		v.stagingMu.Unlock()
		errutil.CloseAndLog(v.metadataView, "metadata view")
		return nil, err
	}
	v.stagingMu.Unlock()

	now := v.now()
	v.openedAt = now
	v.lastAccessUnixNano.Store(now.UnixNano())
	return v, nil
}

func (v *Volume) deletePackLocked(ctx context.Context, packID uint64) {
	info, ok := v.packs[packID]
	if !ok {
		return
	}
	if info.unuploadedBytes > 0 {
		v.subtractUnuploadedPackBytesLocked(info.unuploadedBytes)
		info.unuploadedBytes = 0
	}
	if info.state == packUploaded && info.pack != nil && v.server != nil {
		v.server.subLocalPackCacheBytes(ctx, info.pack.ByteSize())
	}
	packPath := v.packPathLocked(packID)
	var survivingDuplicate *packInfo
	if info.key != "" {
		for otherID, otherInfo := range v.packs {
			if otherID != packID && otherInfo != nil && otherInfo.key == info.key {
				survivingDuplicate = otherInfo
				break
			}
		}
	}
	if info.openKey != "" {
		v.blobStore.RemoveLocalOnlyPack(info.openKey)
		info.openKey = ""
	}
	if info.key != "" {
		if survivingDuplicate != nil {
			if survivingDuplicate.pack != nil {
				v.blobStore.RegisterLocalPack(info.key, survivingDuplicate.pack.Entries(), survivingDuplicate.pack)
			}
		} else if info.state == packUploaded {
			v.blobStore.UnregisterLocalPack(info.key)
		} else {
			v.blobStore.RemoveLocalOnlyPack(info.key)
		}
	}
	if info.pack != nil {
		errutil.CloseAndLog(info.pack, "uploaded pack")
	}
	if survivingDuplicate == nil {
		if removeErr := os.Remove(packPath); removeErr != nil && !os.IsNotExist(removeErr) {
			scoped.Log(ctx).Error(removeErr, "failed removing pack file", "volume", v.volumeID, "path", packPath)
		}
	}
	delete(v.packs, packID)
}

func (v *Volume) Fsync(ctx context.Context, inodeID uint64) error {
	_, err := v.FsyncWithTrigger(ctx, inodeID, true, pb.FsyncRequest_SYNC_TRIGGER_CLIENT_REQUEST)
	return err
}

func (v *Volume) FsyncWithTrigger(ctx context.Context, inodeID uint64, blocking bool, trigger pb.FsyncRequest_SyncTrigger) (uint64, error) {
	v.mu.RLock()
	if inodeID == 0 {
		inodeID = v.rootInodeID
	}
	inodeID = v.normalizeInodeID(inodeID)
	_, err := v.getOrLoadInodeLocked(ctx, nil, inodeID)
	blobDurability := v.effective.blobDurability
	v.mu.RUnlock()
	if err != nil {
		return 0, err
	}

	v.stagingMu.Lock()
	if err := v.rejectMutationLocked(); err != nil {
		pos := v.Position()
		v.stagingMu.Unlock()
		return pos, err
	}

	if !blocking {
		if blobDurability == pb.BlobDurability_BLOB_DURABILITY_LOCAL && v.activePack != nil && v.activePack.Count() > 0 {
			v.armOpenPackSealTimerLocked()
		}
		pos := v.Position()
		v.stagingMu.Unlock()
		return pos, nil
	}
	if trigger == pb.FsyncRequest_SYNC_TRIGGER_BEFORE_OPERATION {
		pos := v.Position()
		v.stagingMu.Unlock()
		return pos, nil
	}
	v.stagingMu.Unlock()

	if usesOpenLocalPack(blobDurability) {
		if err := v.sealOpenLocalPack(ctx, blobDurability); err != nil {
			return 0, err
		}
	}

	pos := v.Position()
	if err := v.waitForSequence(ctx, pos); err != nil {
		return 0, err
	}
	if v.stream.ReplicationLevel() >= walclient.Permanent {
		if err := v.stream.Flush(ctx); err != nil {
			return 0, err
		}
	}
	if trigger == pb.FsyncRequest_SYNC_TRIGGER_CLIENT_REQUEST && blobDurability == pb.BlobDurability_BLOB_DURABILITY_LOCAL {
		v.stagingMu.Lock()
		if v.stagingClosed {
			v.stagingMu.Unlock()
			return 0, ErrVolumeStopping
		}
		pendingPackIDs := v.pendingLocalPackIDsLocked()
		v.stagingMu.Unlock()
		if err := v.waitForLocalPackUploads(ctx, pendingPackIDs); err != nil {
			return 0, err
		}
	}
	return pos, nil
}

func (v *Volume) now() time.Time {
	return v.blobStore.Now()
}

func (v *Volume) touchLastAccess() {
	v.lastAccessUnixNano.Store(v.now().UnixNano())
}

func (v *Volume) releaseUse(touchAccess bool) {
	if touchAccess {
		v.touchLastAccess()
	}
	v.activeUses.Add(-1)
}

func (v *Volume) lastAccessTime() time.Time {
	return time.Unix(0, v.lastAccessUnixNano.Load())
}

// hasUnsyncedStagedWrites reports whether the volume holds local pack data not
// yet persisted to object storage (open packs, pending LOCAL uploads, or
// local-only NONE packs that Close would discard).
func (v *Volume) hasUnsyncedStagedWrites() bool {
	v.stagingMu.Lock()
	defer v.stagingMu.Unlock()
	if v.unuploadedPackBytes > 0 {
		return true
	}
	if v.activePack != nil && v.activePack.Count() > 0 {
		return true
	}
	for _, info := range v.packs {
		if info != nil && info.pack != nil && info.state != packUploaded {
			return true
		}
	}
	return false
}

// resumeAfterAbortedStop clears stopping when a non-terminal Stop fails and
// the volume remains active in Server.volumes.
func (v *Volume) resumeAfterAbortedStop() {
	blobDurability := v.BlobDurability()
	v.stagingMu.Lock()
	if !v.stagingClosed {
		v.stopping = false
		if blobDurability == pb.BlobDurability_BLOB_DURABILITY_LOCAL && v.activePack != nil && v.activePack.Count() > 0 {
			v.armOpenPackSealTimerLocked()
		}
	}
	v.stagingMu.Unlock()
}

// putBlobs stores blobs with a single pack seal time and returns that time in
// Unix nanoseconds (or 0 when blobs is empty).
// On BLOB_DURABILITY_NONE volumes, blobs are written to a local sealed pack
// and registered without uploading to object storage. On BLOB_DURABILITY_LOCAL
// volumes, blobs are fsynced to a local sealed pack, registered immediately,
// and queued for background upload to object storage. On
// BLOB_DURABILITY_OBJECT_STORE volumes, blobs are written to a sealed pack,
// uploaded to object storage, and retained in the local pack cache.
// Requires v.mu held.
func (v *Volume) putBlobs(ctx context.Context, blobs map[[32]byte]blob.ByteStream) (int64, error) {
	if len(blobs) == 0 {
		return 0, nil
	}
	packTime := v.now()
	blobDurability := v.effective.blobDurability
	if blobDurability == pb.BlobDurability_BLOB_DURABILITY_NONE || blobDurability == pb.BlobDurability_BLOB_DURABILITY_LOCAL {
		packID, err := v.putBlobsLocalLocked(ctx, packTime, blobs, blobDurability)
		if err != nil {
			return 0, err
		}
		if packID != 0 {
			if gate := v.walGate.Load(); gate != nil {
				gate.AddPendingPacks(packID)
			}
		}
		return packTime.UnixNano(), nil
	}
	if err := v.putBlobsObjectStore(ctx, packTime, blobs); err != nil {
		return 0, err
	}
	return packTime.UnixNano(), nil
}

// putBlobsObjectStore builds a sealed packfile on local disk, uploads it to
// object storage, and on success renames it to its canonical pack-key path,
// registers it in v.blobStore for local reads, and accounts its bytes in
// Server's local pack cache for LRU eviction.
// Safe to call with or without v.mu held; must be called without v.stagingMu held.
func (v *Volume) putBlobsObjectStore(ctx context.Context, packTime time.Time, blobs map[[32]byte]blob.ByteStream) error {
	if len(blobs) == 0 {
		return nil
	}
	if packTime.UnixNano() < 0 {
		return fmt.Errorf("pack time %v must not precede the Unix epoch", packTime)
	}
	v.stagingMu.Lock()
	if err := v.rejectMutationLocked(); err != nil {
		v.stagingMu.Unlock()
		return err
	}
	if err := v.uploadContext.Err(); err != nil {
		v.stagingMu.Unlock()
		return err
	}
	v.nextPackID++
	packID := v.nextPackID
	closeContext := v.uploadContext
	v.uploadWaitGroup.Add(1)
	v.stagingMu.Unlock()
	defer v.uploadWaitGroup.Done()

	pack, hashFile, packKey, scratchPath, err := v.buildSealedScratchPackFile(ctx, packID, packTime, blobs)
	if err != nil {
		return err
	}
	cleanupScratch := func() {
		errutil.CloseAndLog(pack, "aborted object-store pack")
		v.removeStagingFileAndLog(ctx, scratchPath, "failed removing aborted object-store pack")
	}

	putContext, cancel := context.WithCancel(ctx)
	defer cancel()
	stopCancel := context.AfterFunc(closeContext, cancel)
	defer stopCancel()

	packStream := blob.NewByteStreamFromFile(hashFile, pack.ByteSize(), false)
	uploadStartTime := time.Now()
	if err := v.blobStore.UploadPackFile(putContext, packKey, packStream); err != nil {
		errutil.CloseAndLog(packStream, "failed object-store pack stream")
		cleanupScratch()
		return fmt.Errorf("failed to upload sealed pack %s: %w", packKey, err)
	}
	uploadDuration := time.Since(uploadStartTime)
	if err := packStream.Close(); err != nil {
		scoped.Log(ctx).Error(err, "failed to close uploaded pack stream", "volume", v.volumeID, "pack", packKey)
	}

	v.stagingMu.Lock()
	if v.stagingClosed {
		v.stagingMu.Unlock()
		cleanupScratch()
		return ErrVolumeStopping
	}
	if err := closeContext.Err(); err != nil {
		v.stagingMu.Unlock()
		cleanupScratch()
		return err
	}
	for _, existing := range v.packs {
		if existing != nil && existing.key == packKey && existing.state == packUploaded && existing.pack != nil {
			existing.pack.RecordRead(v.now())
			v.stagingMu.Unlock()
			cleanupScratch()
			return nil
		}
	}
	sealedPath := v.sealedPackPath(packKey)
	if err := os.Rename(scratchPath, sealedPath); err != nil {
		v.stagingMu.Unlock()
		cleanupScratch()
		return fmt.Errorf("failed renaming uploaded pack %s to %s: %w", scratchPath, sealedPath, err)
	}
	info := &packInfo{
		pack:     pack,
		state:    packUploaded,
		key:      packKey,
		sealedAt: packTime,
	}
	v.packs[packID] = info
	v.blobStore.RegisterLocalPack(packKey, pack.Entries(), pack)
	packBytes := pack.ByteSize()
	packEntries := pack.Count()
	if v.server != nil {
		v.server.addLocalPackCacheBytes(packBytes)
	}
	v.stagingMu.Unlock()

	scoped.Log(ctx).Info("uploaded sealed pack", "volume", v.volumeID, "pack", packKey, "bytes", packBytes, "entries", packEntries, "duration", uploadDuration)
	return nil
}

func openAndHashPackFile(packPath string) (*os.File, string, error) {
	file, err := os.Open(packPath)
	if err != nil {
		return nil, "", fmt.Errorf("failed to open sealed pack %s: %w", packPath, err)
	}
	hasher := sha256.New()
	if _, err := io.Copy(hasher, file); err != nil {
		errutil.CloseAndLog(file, "pack file")
		return nil, "", fmt.Errorf("failed hashing sealed pack %s: %w", packPath, err)
	}
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		errutil.CloseAndLog(file, "pack file")
		return nil, "", fmt.Errorf("failed seeking sealed pack %s: %w", packPath, err)
	}
	return file, hex.EncodeToString(hasher.Sum(nil)), nil
}

func (v *Volume) putBlobsLocalLocked(ctx context.Context, packTime time.Time, blobs map[[32]byte]blob.ByteStream, blobDurability pb.BlobDurability) (uint64, error) {
	if packTime.UnixNano() < 0 {
		return 0, fmt.Errorf("pack time %v must not precede the Unix epoch", packTime)
	}
	v.stagingMu.Lock()
	if err := v.rejectMutationLocked(); err != nil {
		v.stagingMu.Unlock()
		return 0, err
	}
	v.nextPackID++
	packID := v.nextPackID
	v.stagingMu.Unlock()

	isLocalDurability := blobDurability == pb.BlobDurability_BLOB_DURABILITY_LOCAL
	pack, packKey, sealedPath, err := v.buildSealedLocalPackFile(ctx, packID, packTime, blobs, isLocalDurability)
	if err != nil {
		return 0, err
	}

	v.stagingMu.Lock()
	if v.stagingClosed {
		v.stagingMu.Unlock()
		errutil.CloseAndLog(pack, "aborted local pack")
		if removeErr := os.Remove(sealedPath); removeErr != nil && !os.IsNotExist(removeErr) {
			scoped.Log(ctx).Error(removeErr, "failed removing aborted local pack", "path", sealedPath)
		}
		return 0, ErrVolumeStopping
	}
	state := packLocalOnly
	if isLocalDurability {
		state = packNotStarted
	}
	info := &packInfo{
		pack:            pack,
		state:           state,
		key:             packKey,
		sealedAt:        packTime,
		directorySynced: isLocalDurability,
		localDurable:    isLocalDurability,
	}
	v.packs[packID] = info
	v.blobStore.RegisterLocalPack(packKey, pack.Entries(), pack)
	if isLocalDurability {
		v.reconcilePackUnuploadedBytesLocked(info)
		v.startPackUploadLocked(packID, blobDurability)
	}
	v.stagingMu.Unlock()
	if isLocalDurability {
		return packID, nil
	}
	return 0, nil
}

// buildSealedScratchPackFile writes blobs into a sealed v2 packfile at
// v.scratchPackPath(packID), hashes the sealed file to derive its PackKey,
// and returns the open IncrementalPack, a read handle rewound to offset 0,
// the deterministic packKey, and the scratch path.
func (v *Volume) buildSealedScratchPackFile(ctx context.Context, packID uint64, packTime time.Time, blobs map[[32]byte]blob.ByteStream) (*blob.IncrementalPack, *os.File, string, string, error) {
	packPath := v.scratchPackPath(packID)
	pack, err := blob.NewIncrementalPack(ctx, packPath, uint32(len(blobs)))
	if err != nil {
		return nil, nil, "", "", fmt.Errorf("failed creating local pack %s: %w", packPath, err)
	}
	cleanup := func() {
		errutil.CloseAndLog(pack, "aborted local pack")
		v.removeStagingFileAndLog(ctx, packPath, "failed removing aborted local pack")
	}
	for _, stream := range blobs {
		if err := stream.Rewind(); err != nil {
			cleanup()
			return nil, nil, "", "", fmt.Errorf("failed rewinding blob stream: %w", err)
		}
		data, err := io.ReadAll(stream)
		if err != nil {
			cleanup()
			return nil, nil, "", "", fmt.Errorf("failed reading blob stream: %w", err)
		}
		if _, err := pack.Append(ctx, data); err != nil {
			cleanup()
			return nil, nil, "", "", fmt.Errorf("failed appending blob to local pack: %w", err)
		}
	}
	if err := pack.Seal(ctx); err != nil {
		cleanup()
		return nil, nil, "", "", fmt.Errorf("failed sealing local pack: %w", err)
	}
	hashFile, packHash, err := openAndHashPackFile(packPath)
	if err != nil {
		cleanup()
		return nil, nil, "", "", err
	}
	packKey := blob.PackKey(v.volumeID, packTime, packTime, packHash)
	return pack, hashFile, packKey, packPath, nil
}

func (v *Volume) buildSealedLocalPackFile(ctx context.Context, packID uint64, packTime time.Time, blobs map[[32]byte]blob.ByteStream, syncToDisk bool) (*blob.IncrementalPack, string, string, error) {
	pack, hashFile, packKey, packPath, err := v.buildSealedScratchPackFile(ctx, packID, packTime, blobs)
	if err != nil {
		return nil, "", "", err
	}
	errutil.CloseAndLog(hashFile, "pack file")

	cleanupPath := packPath
	cleanup := func() {
		errutil.CloseAndLog(pack, "aborted local pack")
		v.removeStagingFileAndLog(ctx, cleanupPath, "failed removing aborted local pack")
	}
	sealedPath := v.sealedPackPath(packKey)
	if syncToDisk {
		if err := pack.Sync(); err != nil {
			cleanup()
			return nil, "", "", fmt.Errorf("failed syncing local pack %s: %w", packPath, err)
		}
	}
	if err := os.Rename(packPath, sealedPath); err != nil {
		cleanup()
		return nil, "", "", fmt.Errorf("failed renaming local pack %s to %s: %w", packPath, sealedPath, err)
	}
	cleanupPath = sealedPath
	if syncToDisk {
		if err := syncDirectory(v.stagingDir); err != nil {
			cleanup()
			return nil, "", "", fmt.Errorf("failed syncing staging directory %s: %w", v.stagingDir, err)
		}
	}
	return pack, packKey, sealedPath, nil
}

type preparedSealedPack struct {
	pack         *blob.IncrementalPack
	packKey      string
	file         *os.File
	closeContext context.Context
}

// prepareSealedPack validates the sealed pack, hashes it to derive its PackKey,
// and opens it rewound to offset 0. For BLOB_DURABILITY_LOCAL (and NONE), it
// renames the scratch file to its deterministic pack-key basename before upload
// or registration (fsyncing the pack file and staging directory for LOCAL). For
// BLOB_DURABILITY_OBJECT_STORE, the file remains at its scratch path until
// uploadPackFile succeeds so an un-uploaded pack is never recovered as uploaded.
// The caller is responsible for closing prepared.file.
func (v *Volume) prepareSealedPack(packID uint64, blobDurability pb.BlobDurability) (preparedSealedPack, error) {
	renameBeforeUpload := blobDurability != pb.BlobDurability_BLOB_DURABILITY_OBJECT_STORE
	syncToDisk := blobDurability == pb.BlobDurability_BLOB_DURABILITY_LOCAL

	v.stagingMu.Lock()
	if v.stagingClosed {
		v.stagingMu.Unlock()
		return preparedSealedPack{}, ErrVolumeStopping
	}
	info, ok := v.packs[packID]
	closeContext := v.uploadContext
	var pack *blob.IncrementalPack
	var openedAt time.Time
	var sealedAt time.Time
	var existingKey string
	var directorySynced bool
	if ok && info != nil {
		pack = info.pack
		openedAt = info.openedAt
		sealedAt = info.sealedAt
		existingKey = info.key
		directorySynced = info.directorySynced
	}
	v.stagingMu.Unlock()
	if !ok || pack == nil {
		return preparedSealedPack{}, fmt.Errorf("pack %d not found", packID)
	}
	if existingKey != "" {
		if syncToDisk && !directorySynced {
			if err := syncDirectory(v.stagingDir); err != nil {
				return preparedSealedPack{}, fmt.Errorf("failed syncing staging directory %s: %w", v.stagingDir, err)
			}
			v.stagingMu.Lock()
			if currentInfo, exists := v.packs[packID]; exists && currentInfo != nil {
				currentInfo.directorySynced = true
			}
			v.stagingMu.Unlock()
		}
		sealedPath := v.sealedPackPath(existingKey)
		file, err := os.Open(sealedPath)
		if err != nil {
			return preparedSealedPack{}, fmt.Errorf("failed to open sealed pack %s: %w", sealedPath, err)
		}
		return preparedSealedPack{
			pack:         pack,
			packKey:      existingKey,
			file:         file,
			closeContext: closeContext,
		}, nil
	}
	if sealedAt.IsZero() {
		return preparedSealedPack{}, fmt.Errorf("pack %d has unset seal time", packID)
	}
	if sealedAt.UnixNano() < 0 {
		return preparedSealedPack{}, fmt.Errorf("pack %d seal time %v must not precede the Unix epoch", packID, sealedAt)
	}
	if !openedAt.IsZero() && openedAt.UnixNano() < 0 {
		return preparedSealedPack{}, fmt.Errorf("pack %d open time %v must not precede the Unix epoch", packID, openedAt)
	}
	firstTime, lastTime := sealedAt, sealedAt
	if !openedAt.IsZero() {
		if openedAt.Before(firstTime) {
			firstTime = openedAt
		}
		if openedAt.After(lastTime) {
			lastTime = openedAt
		}
	}

	scratchPath := v.scratchPackPath(packID)
	file, packHash, err := openAndHashPackFile(scratchPath)
	if err != nil {
		return preparedSealedPack{}, err
	}
	packKey := blob.PackKey(v.volumeID, firstTime, lastTime, packHash)

	if renameBeforeUpload {
		if syncToDisk {
			if err := pack.Sync(); err != nil {
				errutil.CloseAndLog(file, "pack file")
				return preparedSealedPack{}, fmt.Errorf("failed syncing sealed pack %s: %w", scratchPath, err)
			}
		}
		sealedPath := v.sealedPackPath(packKey)

		v.stagingMu.Lock()
		if v.stagingClosed {
			v.stagingMu.Unlock()
			errutil.CloseAndLog(file, "pack file")
			return preparedSealedPack{}, ErrVolumeStopping
		}
		info, ok = v.packs[packID]
		if !ok || info == nil || info.pack == nil {
			v.stagingMu.Unlock()
			errutil.CloseAndLog(file, "pack file")
			return preparedSealedPack{}, fmt.Errorf("pack %d not found", packID)
		}
		if info.key == "" {
			if err := os.Rename(scratchPath, sealedPath); err != nil {
				v.stagingMu.Unlock()
				errutil.CloseAndLog(file, "pack file")
				return preparedSealedPack{}, fmt.Errorf("failed renaming sealed pack %s to %s: %w", scratchPath, sealedPath, err)
			}
			info.key = packKey
		} else {
			packKey = info.key
		}
		v.stagingMu.Unlock()

		if syncToDisk {
			if err := syncDirectory(v.stagingDir); err != nil {
				errutil.CloseAndLog(file, "pack file")
				return preparedSealedPack{}, fmt.Errorf("failed syncing staging directory %s: %w", v.stagingDir, err)
			}
			v.stagingMu.Lock()
			if currentInfo, exists := v.packs[packID]; exists && currentInfo != nil {
				currentInfo.directorySynced = true
			}
			v.stagingMu.Unlock()
		}
	}

	return preparedSealedPack{
		pack:         pack,
		packKey:      packKey,
		file:         file,
		closeContext: closeContext,
	}, nil
}

func syncDirectory(directoryPath string) error {
	directoryFile, err := os.Open(directoryPath)
	if err != nil {
		return err
	}
	defer errutil.CloseAndLog(directoryFile, "staging directory")
	return directoryFile.Sync()
}

func (v *Volume) watchSyncCancel(ctx context.Context) func() {
	broadcast := func() {
		v.stagingMu.Lock()
		v.syncCond.Broadcast()
		v.stagingMu.Unlock()
	}
	stopContext := context.AfterFunc(ctx, broadcast)
	stopUploadContext := context.AfterFunc(v.uploadContext, broadcast)
	return func() {
		stopContext()
		stopUploadContext()
	}
}

// registerSealedPackInBlobStoreLocked registers a sealed pack in v.blobStore,
// atomically promoting info.openKey when the pack was previously registered
// while open. Requires v.stagingMu held.
func (v *Volume) registerSealedPackInBlobStoreLocked(info *packInfo, sealedPackKey string) {
	if info == nil || info.pack == nil {
		return
	}
	if info.openKey != "" {
		v.blobStore.PromoteOpenLocalPack(info.openKey, sealedPackKey, info.pack.Entries(), info.pack)
		info.openKey = ""
		return
	}
	v.blobStore.RegisterLocalPack(sealedPackKey, info.pack.Entries(), info.pack)
}

func (v *Volume) acquireLocalRegister(ctx context.Context, packID uint64) (*blob.IncrementalPack, bool, error) {
	v.stagingMu.Lock()
	defer v.stagingMu.Unlock()
	for {
		if v.stagingClosed {
			return nil, false, ErrVolumeStopping
		}
		info, ok := v.packs[packID]
		if !ok || info == nil || info.pack == nil || info.state == packLocalOnly || info.state == packUploaded {
			return nil, false, nil
		}
		if !info.localPersisting {
			info.localPersisting = true
			return info.pack, true, nil
		}
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		if err := v.uploadContext.Err(); err != nil {
			return nil, false, err
		}
		v.syncCond.Wait()
	}
}

func (v *Volume) registerLocalPackFile(ctx context.Context, packID uint64) error {
	defer v.watchSyncCancel(ctx)()

	pack, acquired, err := v.acquireLocalRegister(ctx, packID)
	if err != nil || !acquired {
		return err
	}

	releaseLocalPersisting := func() {
		v.stagingMu.Lock()
		if info, ok := v.packs[packID]; ok && info != nil {
			info.localPersisting = false
		}
		v.syncCond.Broadcast()
		v.stagingMu.Unlock()
	}

	if err := pack.Seal(ctx); err != nil {
		releaseLocalPersisting()
		return fmt.Errorf("failed sealing local pack %d: %w", packID, err)
	}
	prepared, err := v.prepareSealedPack(packID, pb.BlobDurability_BLOB_DURABILITY_NONE)
	if err != nil {
		releaseLocalPersisting()
		return err
	}
	errutil.CloseAndLog(prepared.file, "pack file")

	v.stagingMu.Lock()
	if v.stagingClosed {
		if info, ok := v.packs[packID]; ok && info != nil {
			info.localPersisting = false
		}
		v.syncCond.Broadcast()
		v.stagingMu.Unlock()
		return ErrVolumeStopping
	}
	info, ok := v.packs[packID]
	if !ok || info == nil || info.pack == nil {
		v.syncCond.Broadcast()
		v.stagingMu.Unlock()
		return nil
	}
	v.registerSealedPackInBlobStoreLocked(info, prepared.packKey)
	if info.state != packUploaded {
		info.state = packLocalOnly
	}
	info.key = prepared.packKey
	info.uploadError = nil
	info.localPersisting = false
	packBytes := info.pack.ByteSize()
	packEntries := info.pack.Count()
	v.syncCond.Broadcast()
	v.stagingMu.Unlock()

	scoped.Log(ctx).Info("registered local pack", "volume", v.volumeID, "pack", prepared.packKey, "bytes", packBytes, "entries", packEntries)
	return nil
}

// persistLocalPack ensures a pack for a BLOB_DURABILITY_LOCAL volume is sealed,
// fsynced, atomically renamed to its pack-key filename, its staging directory
// fsynced, registered locally in blobStore, and accounted in unuploaded pack
// bytes. Per-pack serialization avoids races between eager slot-cap uploads and
// syncs without ever waiting on object storage or uploadSemaphore.
func (v *Volume) persistLocalPack(ctx context.Context, packID uint64) error {
	defer v.watchSyncCancel(ctx)()

	pack, acquired, err := v.acquireLocalPersist(ctx, packID)
	if err != nil || !acquired {
		return err
	}

	if err := pack.Seal(v.uploadContext); err != nil {
		v.stagingMu.Lock()
		if info, ok := v.packs[packID]; ok && info != nil {
			info.localPersisting = false
		}
		v.syncCond.Broadcast()
		v.stagingMu.Unlock()
		return fmt.Errorf("failed sealing local pack %d: %w", packID, err)
	}

	prepared, err := v.prepareSealedPack(packID, pb.BlobDurability_BLOB_DURABILITY_LOCAL)
	if err != nil {
		v.stagingMu.Lock()
		if info, ok := v.packs[packID]; ok && info != nil {
			info.localPersisting = false
		}
		v.syncCond.Broadcast()
		v.stagingMu.Unlock()
		return err
	}
	errutil.CloseAndLog(prepared.file, "pack file")

	v.stagingMu.Lock()
	if v.stagingClosed {
		if info, ok := v.packs[packID]; ok && info != nil {
			info.localPersisting = false
		}
		v.syncCond.Broadcast()
		v.stagingMu.Unlock()
		return ErrVolumeStopping
	}
	info, ok := v.packs[packID]
	if !ok || info == nil || info.pack == nil {
		v.syncCond.Broadcast()
		v.stagingMu.Unlock()
		return nil
	}
	v.registerSealedPackInBlobStoreLocked(info, prepared.packKey)
	info.key = prepared.packKey
	info.directorySynced = true
	info.localDurable = true
	info.localPersisting = false
	v.reconcilePackUnuploadedBytesLocked(info)
	packBytes := info.pack.ByteSize()
	packEntries := info.pack.Count()
	v.syncCond.Broadcast()
	v.stagingMu.Unlock()

	scoped.Log(ctx).Info("persisted local pack", "volume", v.volumeID, "pack", prepared.packKey, "bytes", packBytes, "entries", packEntries)
	return nil
}

func (v *Volume) acquireLocalPersist(ctx context.Context, packID uint64) (*blob.IncrementalPack, bool, error) {
	v.stagingMu.Lock()
	defer v.stagingMu.Unlock()
	for {
		if v.stagingClosed {
			return nil, false, ErrVolumeStopping
		}
		info, ok := v.packs[packID]
		if !ok || info == nil || info.pack == nil || info.localDurable {
			return nil, false, nil
		}
		if !info.localPersisting {
			info.localPersisting = true
			return info.pack, true, nil
		}
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		if err := v.uploadContext.Err(); err != nil {
			return nil, false, err
		}
		v.syncCond.Wait()
	}
}

type metadataStreamType struct {
	message   proto.Message
	keyFields []int32
}

var metadataStreamTypes = []metadataStreamType{
	{message: &pb.Inode{}, keyFields: pb.InodePrimaryKey.FieldNumbers()},
	{message: &pb.DirEntry{}, keyFields: pb.DirEntryPrimaryKey.FieldNumbers()},
	{message: &pb.FileChunk{}, keyFields: pb.FileChunkPrimaryKey.FieldNumbers()},
	{message: &pb.VolumeStats{}, keyFields: []int32{1}},
	{message: &pb.XAttr{}, keyFields: pb.XAttrPrimaryKey.FieldNumbers()},
	{message: &pb.EncryptionKey{}, keyFields: pb.EncryptionKeyPrimaryKey.FieldNumbers()},
}

func registerMetadataTypes(writer *sds.Writer) error {
	for _, entry := range metadataStreamTypes {
		if _, err := writer.RegisterType(entry.message, entry.keyFields...); err != nil {
			return fmt.Errorf("failed to register metadata type %s: %w", entry.message.ProtoReflect().Descriptor().FullName(), err)
		}
	}
	return nil
}

type registrySyncer interface {
	SyncRegistry(context.Context, *record.Registry) error
}

func (v *Volume) registerMetadataTypesLocked(ctx context.Context, syncer registrySyncer) error {
	if err := registerMetadataTypes(v.metadataStream); err != nil {
		return err
	}
	if syncer != nil && v.metadataStream != nil {
		if err := syncer.SyncRegistry(ctx, v.metadataStream.Registry()); err != nil {
			return fmt.Errorf("failed to sync registry: %w", err)
		}
	}
	return nil
}

func (v *Volume) importIndexRegistryLocked(index sds.LocalIndex) error {
	if v.metadataStream == nil {
		return nil
	}
	if err := v.metadataStream.Registry().Import(index.Registry().Export()); err != nil {
		return fmt.Errorf("failed to import restored snapshot registry: %w", err)
	}
	return nil
}

func (v *Volume) initMetadataStreamLocked() error {
	if oldGate := v.walGate.Swap(nil); oldGate != nil {
		oldGate.Close()
	}
	var writerOpts []record.WriterOption
	var appender record.Appender
	if v.stream != nil {
		gate := newGatedWALAppender(
			v.stream,
			v.waitForPackUploaded,
			v.triggerBackpressurePackSeal,
			defaultMaxGatedWALBytes,
		)
		v.walGate.Store(gate)
		appender = gate
	} else {
		appender = sds.NewWALAppender(v.stream, walclient.Local)
	}
	// If the stream already contains local records, mark the header as emitted to avoid
	// appending a duplicate stream header mid-stream upon controller restart.
	// Accepted edge: if all local segments were pruned after S3 ack and the buffer
	// reports witness 0, a header will be re-emitted at seq N; readers tolerate this.
	if v.stream != nil {
		if local, _, _ := v.stream.Watermarks(); local > 0 {
			writerOpts = append(writerOpts, record.WithStreamHeaderEmitted(true))
		}
	}
	v.metadataStream = sds.NewWriter(appender, writerOpts...)
	return nil
}

func (v *Volume) ensureInodeChunksLoadedLocked(ctx context.Context, tx *sds.Tx, node *CachedInode) error {
	v.checkReadAllowedLocked(tx, "objectfs.v1alpha1.FileChunk")
	ino := node.Row.GetIno()
	chunkPrefix, pErr := sds.EncodeKeyPrefix(&pb.FileChunk{Ino: proto.Uint64(ino)}, 1)
	if pErr != nil {
		panic(fmt.Sprintf("objectfs: failed to encode chunk prefix for inode %d: %v", ino, pErr))
	}
	alreadyRecorded := tx != nil && tx.HasReadPrefix("objectfs.v1alpha1.FileChunk", chunkPrefix)
	v.recordReadPrefixLocked(tx, "objectfs.v1alpha1.FileChunk", chunkPrefix)

	// Invariant: directories and 0-byte regular files never have chunk rows or inline data
	// in the database. Recording the prefix as read establishes that any FileChunk key for
	// this inode is known absent without requiring a physical index scan.
	if node.Row.GetIsDir() || node.Row.GetSize() == 0 {
		return nil
	}
	if node.Row.GetChunkSize() > 0 && len(node.Chunks) > 0 {
		if tx != nil && !alreadyRecorded {
			for idx, cachedChunk := range node.Chunks {
				chunk := &pb.FileChunk{
					Ino:              proto.Uint64(ino),
					Index:            proto.Uint32(idx),
					Sha256:           sha256Bytes(cachedChunk.Sha256),
					PackTimeUnixNano: cachedChunk.PackTimeUnixNano,
				}
				v.recordReadLocked(tx, "objectfs.v1alpha1.FileChunk", pb.FileChunkKey(ino, idx), chunk)
			}
			if len(node.InlineData) > 0 {
				chunk := &pb.FileChunk{
					Ino:        proto.Uint64(ino),
					Index:      proto.Uint32(0),
					InlineData: append([]byte(nil), node.InlineData...),
				}
				v.recordReadLocked(tx, "objectfs.v1alpha1.FileChunk", pb.FileChunkKey(ino, 0), chunk)
			}
		}
		return nil
	}
	if v.metadataView != nil {
		prefixBytes, pErr := sds.EncodeKeyPrefix(&pb.FileChunk{Ino: proto.Uint64(node.Row.GetIno())}, 1)
		if pErr != nil {
			return fmt.Errorf("encode chunk prefix: %w", pErr)
		}
		// Rows returned by scanSQLiteRowsLocked are shared/immutable; only read fields here.
		chunkMsgs, sErr := v.scanSQLiteRowsLocked(ctx, tx, "objectfs.v1alpha1.FileChunk", prefixBytes)
		if sErr != nil {
			return fmt.Errorf("scan chunk rows: %w", sErr)
		}
		var inlineData []byte
		var loadedChunks map[uint32]CachedChunk
		for _, cMsg := range chunkMsgs {
			chunk := cMsg.(*pb.FileChunk)
			if chunk.GetIndex() == 0 && len(chunk.GetInlineData()) > 0 {
				inlineData = append([]byte(nil), chunk.GetInlineData()...)
			} else {
				digest, ok, err := sha256FromBytes(chunk.GetSha256())
				if err != nil {
					return fmt.Errorf("inode %d chunk %d: %w", node.Row.GetIno(), chunk.GetIndex(), err)
				}
				if ok {
					if loadedChunks == nil {
						loadedChunks = make(map[uint32]CachedChunk)
					}
					loadedChunks[chunk.GetIndex()] = CachedChunk{Sha256: digest, PackTimeUnixNano: chunk.GetPackTimeUnixNano()}
				}
			}
		}
		if len(inlineData) > 0 {
			node.InlineData = inlineData
		}
		if len(loadedChunks) > 0 {
			node.Chunks = loadedChunks
		}
		return nil
	}
	return nil
}

// resolveChunkSourceLocked: called with v.mu held; never does backend I/O.
// Returns in-memory bytes (inline/dirty/node.Data) OR a chunk reference to fetch, OR neither (hole).
func (v *Volume) resolveChunkSourceLocked(ctx context.Context, tx *sds.Tx, node *CachedInode, chunkIdx int) ([]byte, CachedChunk, error) {
	if chunkIdx == 0 && len(node.InlineData) > 0 {
		res := make([]byte, len(node.InlineData))
		copy(res, node.InlineData)
		return res, CachedChunk{}, nil
	}

	if node.DirtyChunks != nil {
		if data, ok := node.DirtyChunks[chunkIdx]; ok {
			res := make([]byte, len(data))
			copy(res, data)
			return res, CachedChunk{}, nil
		}
	}

	if err := v.ensureInodeChunksLoadedLocked(ctx, tx, node); err != nil {
		return nil, CachedChunk{}, fmt.Errorf("read chunk: inode %d chunks load: %w", node.Row.GetIno(), err)
	}

	if chunk, ok := node.Chunks[uint32(chunkIdx)]; ok && chunk.hasSha256() {
		return nil, chunk, nil
	}

	if chunkIdx == 0 && len(node.Chunks) == 0 {
		digest, ok, err := sha256FromBytes(node.Row.GetContentSha256())
		if err != nil {
			return nil, CachedChunk{}, fmt.Errorf("read chunk: inode %d content_sha256: %w", node.Row.GetIno(), err)
		}
		if ok {
			return nil, CachedChunk{Sha256: digest}, nil
		}
	}

	if node.Data != nil && node.Row.GetChunkSize() > 0 {
		off := int64(chunkIdx) * int64(node.Row.GetChunkSize())
		if off < node.Row.GetSize() {
			readLen := int64(node.Row.GetChunkSize())
			if off+readLen > node.Row.GetSize() {
				readLen = node.Row.GetSize() - off
			}
			buf := make([]byte, readLen)
			if err := node.Data.Rewind(); err != nil {
				return nil, CachedChunk{}, fmt.Errorf("read chunk: inode %d chunk %d rewind: %w", node.Row.GetIno(), chunkIdx, err)
			}
			if _, err := node.Data.Seek(off, io.SeekStart); err != nil {
				return nil, CachedChunk{}, fmt.Errorf("read chunk: inode %d chunk %d seek: %w", node.Row.GetIno(), chunkIdx, err)
			}
			n, err := io.ReadFull(node.Data, buf)
			if err != nil && err != io.EOF && err != io.ErrUnexpectedEOF {
				return nil, CachedChunk{}, fmt.Errorf("read chunk: inode %d chunk %d read: %w", node.Row.GetIno(), chunkIdx, err)
			}
			return buf[:n], CachedChunk{}, nil
		}
	}

	return nil, CachedChunk{}, nil
}

// maxChunkBlobFetches bounds the number of blob fetch rounds performed by
// retryWithChunkBlobs (the first fetch is the normal case for a partial write
// or boundary read over a committed chunk; subsequent fetches retry after
// concurrent changes) before returning a resend status to the caller.
const maxChunkBlobFetches = 5

// chunkBlobRequest identifies a chunk blob to fetch outside v.mu and v.stagingMu.
type chunkBlobRequest struct {
	inodeID          uint64
	chunkIndex       int
	sha256           [32]byte
	packTimeUnixNano int64
}

// retryWithChunkBlobs runs attempt with blobs fetched so far, fetching any
// missing chunks outside v.mu and v.stagingMu and retrying up to
// maxChunkBlobFetches fetches before returning a resend status.
func (v *Volume) retryWithChunkBlobs(ctx context.Context, attempt func(prefetchedBlobs map[[32]byte][]byte) ([]chunkBlobRequest, error)) error {
	prefetchedBlobs := make(map[[32]byte][]byte)
	for fetches := 0; ; fetches++ {
		if err := v.rejectMutation(); err != nil {
			return err
		}
		missing, err := attempt(prefetchedBlobs)
		if err != nil || len(missing) == 0 {
			return err
		}
		if fetches >= maxChunkBlobFetches {
			return grpcutil.ResendStatus("file changed concurrently", 20*time.Millisecond)
		}
		if err := v.fetchChunkBlobs(ctx, missing, prefetchedBlobs); err != nil {
			return err
		}
	}
}

// fetchChunkBlobs fetches deduplicated chunk blobs without holding v.mu or v.stagingMu.
func (v *Volume) fetchChunkBlobs(ctx context.Context, requests []chunkBlobRequest, prefetchedBlobs map[[32]byte][]byte) error {
	for _, request := range requests {
		if _, ok := prefetchedBlobs[request.sha256]; ok {
			continue
		}
		stream, err := v.blobStore.GetBlobByPackTime(ctx, v.volumeID, request.sha256, request.packTimeUnixNano)
		if err != nil {
			return fmt.Errorf("read chunk: inode %d chunk %d sha %x: %w", request.inodeID, request.chunkIndex, request.sha256, err)
		}
		data, readErr := io.ReadAll(stream)
		errutil.CloseAndLog(stream, "blob stream")
		if readErr != nil {
			return fmt.Errorf("read chunk: inode %d chunk %d sha %x read: %w", request.inodeID, request.chunkIndex, request.sha256, readErr)
		}
		prefetchedBlobs[request.sha256] = data
	}
	return nil
}

// resolveChunkRowLocked resolves a single committed chunk for inodeRow using
// point lookups instead of scanning every FileChunk row of the file.
// Callers hold v.mu for reading or writing; never performs backend I/O.
// Returns in-memory inline bytes OR a chunk reference to fetch, OR neither (hole).
func (v *Volume) resolveChunkRowLocked(ctx context.Context, tx *sds.Tx, inodeRow *pb.Inode, chunkIndex int) ([]byte, CachedChunk, error) {
	if inodeRow.GetSize() > 0 {
		chunk, ok, err := v.getFileChunkLocked(ctx, tx, inodeRow.GetIno(), uint32(chunkIndex))
		if err != nil {
			return nil, CachedChunk{}, fmt.Errorf("read chunk: inode %d chunk %d: %w", inodeRow.GetIno(), chunkIndex, err)
		}
		if ok {
			if chunkIndex == 0 && len(chunk.GetInlineData()) > 0 {
				result := make([]byte, len(chunk.GetInlineData()))
				copy(result, chunk.GetInlineData())
				return result, CachedChunk{}, nil
			}
			digest, hasDigest, err := sha256FromBytes(chunk.GetSha256())
			if err != nil {
				return nil, CachedChunk{}, fmt.Errorf("read chunk: inode %d chunk %d: %w", inodeRow.GetIno(), chunkIndex, err)
			}
			if hasDigest {
				return nil, CachedChunk{Sha256: digest, PackTimeUnixNano: chunk.GetPackTimeUnixNano()}, nil
			}
		}
	}

	if chunkIndex == 0 {
		digest, ok, err := sha256FromBytes(inodeRow.GetContentSha256())
		if err != nil {
			return nil, CachedChunk{}, fmt.Errorf("read chunk: inode %d content_sha256: %w", inodeRow.GetIno(), err)
		}
		if ok {
			return nil, CachedChunk{Sha256: digest}, nil
		}
	}

	return nil, CachedChunk{}, nil
}

func lookupPrefetchedBlob(inodeID uint64, chunkIndex int, data []byte, chunk CachedChunk, prefetchedBlobs map[[32]byte][]byte) ([]byte, chunkBlobRequest) {
	if len(data) > 0 || !chunk.hasSha256() {
		return data, chunkBlobRequest{}
	}
	cached, ok := prefetchedBlobs[chunk.Sha256]
	if !ok {
		return nil, chunkBlobRequest{
			inodeID:          inodeID,
			chunkIndex:       chunkIndex,
			sha256:           chunk.Sha256,
			packTimeUnixNano: chunk.PackTimeUnixNano,
		}
	}
	return append([]byte(nil), cached...), chunkBlobRequest{}
}

// readPrefetchedChunkLocked resolves chunkIndex under v.mu without blob I/O,
// returning a chunkBlobRequest if its blob digest is not yet in prefetchedBlobs.
// Cached slices are cloned so callers can mutate them without aliasing shared digests.
func (v *Volume) readPrefetchedChunkLocked(ctx context.Context, tx *sds.Tx, node *CachedInode, chunkIndex int, prefetchedBlobs map[[32]byte][]byte) ([]byte, chunkBlobRequest, error) {
	data, chunk, err := v.resolveChunkSourceLocked(ctx, tx, node, chunkIndex)
	if err != nil {
		return nil, chunkBlobRequest{}, err
	}
	resolved, request := lookupPrefetchedBlob(node.Row.GetIno(), chunkIndex, data, chunk, prefetchedBlobs)
	return resolved, request, nil
}

// readPrefetchedChunkRowLocked resolves chunkIndex via point lookup under v.mu
// without blob I/O, returning a chunkBlobRequest if its blob digest is not yet
// in prefetchedBlobs. Cached slices are cloned so callers can mutate them.
func (v *Volume) readPrefetchedChunkRowLocked(ctx context.Context, tx *sds.Tx, inodeRow *pb.Inode, chunkIndex int, prefetchedBlobs map[[32]byte][]byte) ([]byte, chunkBlobRequest, error) {
	data, chunk, err := v.resolveChunkRowLocked(ctx, tx, inodeRow, chunkIndex)
	if err != nil {
		return nil, chunkBlobRequest{}, err
	}
	resolved, request := lookupPrefetchedBlob(inodeRow.GetIno(), chunkIndex, data, chunk, prefetchedBlobs)
	return resolved, request, nil
}

// VolumeID returns the volume identifier.
func (v *Volume) VolumeID() string {
	return v.volumeID
}

// Stream returns the configured WAL stream, or nil.
func (v *Volume) Stream() walclient.Stream {
	v.mu.RLock()
	defer v.mu.RUnlock()
	return v.stream
}

// StreamID returns the stream UUID associated with this volume.
func (v *Volume) StreamID() uuid.UUID {
	return v.streamID
}

// WalDurability returns the effective WAL durability level for this volume.
// Reads effective.walDurability; takes v.mu for reading.
func (v *Volume) WalDurability() pb.WalDurability {
	v.mu.RLock()
	defer v.mu.RUnlock()
	return v.effective.walDurability
}

// StoredWalDurability returns the WAL durability level stored in the volume's info row,
// or WAL_DURABILITY_UNSPECIFIED if no level has been stored.
// Reads configured.walDurability; takes v.mu for reading.
func (v *Volume) StoredWalDurability() pb.WalDurability {
	v.mu.RLock()
	defer v.mu.RUnlock()
	return v.configured.walDurability
}

// Degraded returns the DegradedError if the underlying WAL stream is degraded, or nil if healthy.
func (v *Volume) Degraded() *walclient.DegradedError {
	v.mu.RLock()
	stream := v.stream
	v.mu.RUnlock()
	return stream.Degraded()
}

// LostLeadership returns the NotLeaderError if this controller is no longer the leader for this volume's WAL stream, or nil otherwise.
func (v *Volume) LostLeadership() *walclient.NotLeaderError {
	v.mu.RLock()
	stream := v.stream
	v.mu.RUnlock()
	if stream == nil {
		return nil
	}
	return stream.LostLeadership()
}

// ResetStream updates the volume's underlying WAL stream after repair or reconfiguration.
func (v *Volume) ResetStream(stream walclient.Stream) error {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.stream = stream
	if err := v.initMetadataStreamLocked(); err != nil {
		return err
	}
	return v.registerMetadataTypesLocked(context.Background(), nil)
}

// ConsistencyMode returns the effective consistency mode for this volume.
// Reads effective.consistencyMode; takes v.mu for reading.
func (v *Volume) ConsistencyMode() pb.ConsistencyMode {
	v.mu.RLock()
	defer v.mu.RUnlock()
	return v.effective.consistencyMode
}

// StoredConsistencyMode returns the consistency mode stored in the volume's info row,
// or CONSISTENCY_MODE_UNSPECIFIED if no mode has been stored.
// Reads configured.consistencyMode; takes v.mu for reading.
func (v *Volume) StoredConsistencyMode() pb.ConsistencyMode {
	v.mu.RLock()
	defer v.mu.RUnlock()
	return v.configured.consistencyMode
}

// SetConsistencyMode updates the consistency mode for this volume.
// Takes v.mu for writing.
func (v *Volume) SetConsistencyMode(mode pb.ConsistencyMode) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.configured.consistencyMode = mode
	v.recomputeEffectiveLocked()
}

// MetadataDurability returns the effective metadata durability mode for this volume.
// Reads effective.metadataDurability; takes v.mu for reading.
func (v *Volume) MetadataDurability() pb.MetadataDurability {
	v.mu.RLock()
	defer v.mu.RUnlock()
	return v.effective.metadataDurability
}

// StoredMetadataDurability returns the metadata durability mode stored in the volume's info row,
// or METADATA_DURABILITY_UNSPECIFIED if no mode has been stored.
// Reads configured.metadataDurability; takes v.mu for reading.
func (v *Volume) StoredMetadataDurability() pb.MetadataDurability {
	v.mu.RLock()
	defer v.mu.RUnlock()
	return v.configured.metadataDurability
}

// PersistConsistencyMode updates the volume's consistency mode in volumeinfo.json and in memory.
func (v *Volume) PersistConsistencyMode(ctx context.Context, mode pb.ConsistencyMode) error {
	return v.updateVolumeInfoSetting(ctx, func(info *pb.VolumeInfo) bool {
		changed := info.ConsistencyMode != mode
		info.ConsistencyMode = mode
		return changed
	}, func() { v.configured.consistencyMode = mode })
}

// PersistMetadataDurability updates the volume's metadata durability mode in volumeinfo.json and in memory.
func (v *Volume) PersistMetadataDurability(ctx context.Context, mode pb.MetadataDurability) error {
	return v.updateVolumeInfoSetting(ctx, func(info *pb.VolumeInfo) bool {
		changed := info.MetadataDurability != mode
		info.MetadataDurability = mode
		return changed
	}, func() { v.configured.metadataDurability = mode })
}

// PersistWalDurability validates and updates the volume's WAL durability level in volumeinfo.json and in memory.
func (v *Volume) PersistWalDurability(ctx context.Context, durability pb.WalDurability) error {
	if _, err := waldurability.ToLevel(durability); err != nil {
		return err
	}
	return v.updateVolumeInfoSetting(ctx, func(info *pb.VolumeInfo) bool {
		changed := info.WalDurability != durability
		info.WalDurability = durability
		return changed
	}, func() { v.configured.walDurability = durability })
}

// BlobDurability returns the effective blob durability level for this volume.
// Reads effective.blobDurability; takes v.mu for reading.
func (v *Volume) BlobDurability() pb.BlobDurability {
	v.mu.RLock()
	defer v.mu.RUnlock()
	return v.effective.blobDurability
}

// StoredBlobDurability returns the blob durability level stored in the volume's info row,
// or BLOB_DURABILITY_UNSPECIFIED if no level has been stored.
// Reads configured.blobDurability; takes v.mu for reading.
func (v *Volume) StoredBlobDurability() pb.BlobDurability {
	v.mu.RLock()
	defer v.mu.RUnlock()
	return v.configured.blobDurability
}

// PersistBlobDurability validates and updates the volume's blob durability level in volumeinfo.json and in memory.
func (v *Volume) PersistBlobDurability(ctx context.Context, durability pb.BlobDurability) error {
	if err := validateBlobDurability(durability); err != nil {
		return err
	}
	return v.updateVolumeInfoSetting(ctx, func(info *pb.VolumeInfo) bool {
		changed := info.BlobDurability != durability
		info.BlobDurability = durability
		return changed
	}, func() { v.configured.blobDurability = durability })
}

func (v *Volume) commitTxLocked(ctx context.Context, tx *sds.Tx) (uint64, error) {
	commitSeq, err := tx.Commit(ctx)
	if err != nil {
		return 0, err
	}
	v.applyTxChangesLocked(ctx, tx)
	// Advance lastCommitSeq under v.mu when a transaction commits (recovery, replay,
	// and snapshot restore paths also update it under v.mu). It lives here (not in
	// makeWaitFn, where it used to be a side effect of building a waiter) because
	// sync barriers read it whether or not anyone built a waiter.
	if commitSeq > v.lastCommitSeq.Load() {
		v.lastCommitSeq.Store(commitSeq)
	}
	return commitSeq, nil
}

// ErrVolumeStopping indicates that the volume is stopping and no new mutations or syncs can be accepted.
var ErrVolumeStopping = errors.New("volume is stopping")

func (v *Volume) rejectMutation() error {
	v.stagingMu.Lock()
	defer v.stagingMu.Unlock()
	return v.rejectMutationLocked()
}

func (v *Volume) rejectMutationLocked() error {
	if v.stopping || v.stagingClosed {
		return ErrVolumeStopping
	}
	return nil
}

// Stop drains pending writes before shutdown by rejecting new mutations,
// sealing any open local pack, draining pending LOCAL pack uploads, and waiting
// for the volume's newest commit sequence to reach its durability level,
// bounded by ctx.
// If ctx is already done, Stop returns immediately without marking the volume
// stopping, preserving crash semantics when followed by Close.
// Stop may be retried after a failure (for example, after a previous Stop timed
// out waiting for a slow local pack upload).
// No volume locks are held across the durability wait.
func (v *Volume) Stop(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("volume %s stop: %w", v.volumeID, err)
	}

	v.stagingMu.Lock()
	if v.stagingClosed {
		v.stagingMu.Unlock()
		return nil
	}
	v.stopping = true
	v.stopOpenPackSealTimerLocked()
	v.syncCond.Broadcast()
	v.stagingMu.Unlock()

	blobDurability := v.BlobDurability()
	if usesOpenLocalPack(blobDurability) {
		if err := v.sealOpenLocalPack(ctx, blobDurability); err != nil && !errors.Is(err, ErrVolumeStopping) {
			return fmt.Errorf("volume %s stop failed sealing open local pack: %w", v.volumeID, err)
		}
	}

	if err := v.drainLocalPackUploads(ctx); err != nil {
		return err
	}

	// Guarantee: every transaction committed before Stop read the sequence has reached
	// the configured durability level when Stop returns nil, because WAL stream durability
	// waits track watermarks (witnessSeq/s3Seq >= sequence).
	//
	// Operations that were already past rejectMutation() before stopping was marked, or
	// committers that do not check stopping (such as Release or
	// cleanOrphanInodesLocked), may commit later with a higher sequence and are not
	// covered by this wait. In per-operation mode, the operation's own wait covers it.
	// In barrier mode, operations do not wait on WAL durability, so an operation that was
	// past rejectMutation() when Stop read the sequence is not covered by Stop's wait;
	// callers must stop sending operations before initiating graceful drain (in
	// cmd/objectfs-controller/main.go, on the signal shutdown path Server.Shutdown
	// relies on grpcServer.GracefulStop() completing before shutdown begins).
	//
	// Wait for metadata durability with no volume lock held, allowing concurrent reads
	// to proceed while waiting.
	sequence := v.Position()
	if gate := v.walGate.Load(); gate != nil {
		if assigned := gate.AssignedSeq(); assigned > sequence {
			sequence = assigned
		}
	}
	if err := v.waitForSequence(ctx, sequence); err != nil {
		return fmt.Errorf("volume %s stop failed to wait for metadata durability: %w", v.volumeID, err)
	}
	if v.stream.ReplicationLevel() >= walclient.Permanent {
		if err := v.stream.Flush(ctx); err != nil {
			return fmt.Errorf("volume %s stop failed to flush WAL stream: %w", v.volumeID, err)
		}
	}
	return nil
}

func (v *Volume) closeStagingLocked() {
	v.stagingMu.Lock()
	defer v.stagingMu.Unlock()
	v.stopping = true
	v.stagingClosed = true
	v.stopOpenPackSealTimerLocked()
	if v.cancelUpload != nil {
		v.cancelUpload()
	}
	v.syncCond.Broadcast()
}

// Close closes the volume, local storage, and any underlying WAL streams.
//
// Close cancels background local pack uploads, removes non-durable local pack
// files (and deletes the staging directory for BLOB_DURABILITY_NONE volumes),
// and preserves durable local pack files on disk for recovery on next open.
// A caller who wants pending LOCAL uploads and WAL records drained before close
// must call Stop(ctx) first and check its error. Close does not call Stop itself
// so it can still complete when the object store or stream server is unreachable,
// though closing an established WAL stream may wait up to the client's 2 s release
// timeout against a silent stream server. Any unapplied metadata view backlog is
// also discarded without waiting for the applier to drain.
func (v *Volume) Close() error {
	v.mu.Lock()
	if v.closed {
		v.mu.Unlock()
		return nil
	}
	v.closed = true
	if v.closedCh != nil {
		select {
		case <-v.closedCh:
		default:
			close(v.closedCh)
		}
	}
	mView := v.metadataView
	blobDurability := v.effective.blobDurability
	v.mu.Unlock()

	v.closeStagingLocked()
	if gate := v.walGate.Load(); gate != nil {
		gate.Close()
	}
	v.uploadWaitGroup.Wait()

	v.stagingMu.Lock()
	if blobDurability == pb.BlobDurability_BLOB_DURABILITY_NONE {
		if removeErr := v.removeStagingDirLocked(context.Background()); removeErr != nil {
			scoped.Log(context.Background()).Error(removeErr, "failed removing staging directory", "volume", v.volumeID)
		}
	} else {
		v.closeStagingPacksLocked(context.Background(), blobDurability)
	}
	v.syncCond.Broadcast()
	v.stagingMu.Unlock()

	var firstErr error
	if mView != nil {
		if err := mView.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}

	v.waitBatchChecks()

	v.mu.Lock()
	defer v.mu.Unlock()

	v.assertStatsMatchLocked("at Close")

	if v.keyRing != nil {
		v.keyRing.close()
	}

	if err := v.stream.Close(); err != nil && firstErr == nil {
		firstErr = err
	}
	return firstErr
}

// waitForLocalGate enforces blob-before-metadata durability ordering for targetSeq:
//  1. Seal any open local pack blocking <= targetSeq and wait for all blocking
//     local pack uploads to reach packUploaded in object storage.
//  2. Wait for the ordered drainer to append all queued WAL records <= targetSeq
//     into v.stream.
//
// Requires no locks held.
func (v *Volume) waitForLocalGate(ctx context.Context, targetSeq uint64) error {
	if targetSeq == 0 {
		return nil
	}
	gate := v.walGate.Load()
	if gate == nil || gate.IsAppended(targetSeq) {
		return nil
	}

	blockingPacks, err := gate.BlockingPacksUpTo(targetSeq)
	if err != nil {
		return err
	}
	if len(blockingPacks) > 0 {
		if err := v.sealOpenLocalPackIfInSet(ctx, blockingPacks); err != nil {
			return err
		}
		if err := v.waitForLocalPackUploads(ctx, blockingPacks); err != nil {
			return err
		}
	}
	return gate.WaitAppended(ctx, targetSeq)
}

// sealOpenLocalPackIfInSet detaches and persists v.activePack if and only if it is
// non-empty and its pack ID is in packIDs. Requires no locks held.
func (v *Volume) sealOpenLocalPackIfInSet(ctx context.Context, packIDs []uint64) error {
	v.stagingMu.Lock()
	if v.stagingClosed {
		v.stagingMu.Unlock()
		return ErrVolumeStopping
	}
	shouldSeal := false
	if v.activePack != nil && v.activePack.Count() > 0 {
		for _, id := range packIDs {
			if id == v.activePackID {
				shouldSeal = true
				break
			}
		}
	}
	if !shouldSeal {
		v.stagingMu.Unlock()
		return nil
	}
	detachedID, detached := v.detachOpenLocalPackLocked()
	if detached {
		v.startPackUploadLocked(detachedID, pb.BlobDurability_BLOB_DURABILITY_LOCAL)
	}
	v.stagingMu.Unlock()
	if !detached {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return v.persistLocalPack(ctx, detachedID)
}

// waitForPackUploaded blocks until packID reaches packUploaded (or is evicted
// after upload) without prematurely sealing an open activePack.
// Used by gatedWALAppender's background drainer. Requires no locks held.
func (v *Volume) waitForPackUploaded(ctx context.Context, packID uint64) error {
	v.stagingMu.Lock()
	if v.stagingClosed {
		v.stagingMu.Unlock()
		return ErrVolumeStopping
	}
	uploadContext := v.uploadContext
	v.stagingMu.Unlock()

	broadcast := func() {
		v.stagingMu.Lock()
		v.syncCond.Broadcast()
		v.stagingMu.Unlock()
	}
	stopCtx := context.AfterFunc(ctx, broadcast)
	defer stopCtx()
	stopUploadCtx := context.AfterFunc(uploadContext, broadcast)
	defer stopUploadCtx()

	v.stagingMu.Lock()
	defer v.stagingMu.Unlock()
	for {
		if v.stagingClosed {
			return ErrVolumeStopping
		}
		if err := uploadContext.Err(); err != nil {
			return err
		}
		info, ok := v.packs[packID]
		if !ok || info == nil || info.pack == nil {
			return nil
		}
		switch info.state {
		case packUploaded, packLocalOnly:
			return nil
		case packFailed:
			if info.uploadError != nil {
				return fmt.Errorf("local pack %d upload failed: %w", packID, info.uploadError)
			}
			return fmt.Errorf("local pack %d upload failed", packID)
		case packNotStarted:
			// Only kick upload once the pack is no longer the open activePack.
			if v.activePack == nil || packID != v.activePackID {
				v.startPackUploadLocked(packID, pb.BlobDurability_BLOB_DURABILITY_LOCAL)
			}
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		v.syncCond.Wait()
	}
}

// triggerBackpressurePackSeal detaches any non-empty open local pack and wakes
// backing-off uploaders so queued WAL backpressure can drain.
// Safe to call with v.mu held (acquires only v.stagingMu, never blocks on I/O).
func (v *Volume) triggerBackpressurePackSeal() {
	v.stagingMu.Lock()
	if !v.stagingClosed && v.activePack != nil && v.activePack.Count() > 0 {
		if packID, ok := v.detachOpenLocalPackLocked(); ok {
			v.startPackUploadLocked(packID, pb.BlobDurability_BLOB_DURABILITY_LOCAL)
		}
	}
	for _, info := range v.packs {
		if info != nil && info.state == packUploading && info.retryWake != nil {
			select {
			case info.retryWake <- struct{}{}:
			default:
			}
		}
	}
	v.stagingMu.Unlock()
}

// makeWaitFn returns a durability wait function for commitSeq using the specified WAL durability.
// Where code needs a walclient.Level, it is computed from the effective proto value at the point of use.
// An unspecified or unknown value produces an error from the wait, not a silent "local".
func (v *Volume) makeWaitFn(commitSeq uint64, durability pb.WalDurability) func(context.Context) error {
	if commitSeq == 0 {
		return nil
	}
	return func(waitCtx context.Context) error {
		level, err := waldurability.ToLevel(durability)
		if err != nil {
			return err
		}
		if err := v.waitForLocalGate(waitCtx, commitSeq); err != nil {
			return err
		}
		return v.stream.Wait(waitCtx, commitSeq, level, level == walclient.Permanent)
	}
}

// makeMetadataWaitFn returns a durability wait function for a metadata operation.
// In barrier mode it returns nil without waiting. In per-operation mode it delegates
// to makeWaitFn using the effective WAL durability.
//
// In barrier mode, operations past rejectMutation() that commit after Volume.Stop reads
// the newest sequence do not wait, leaving them uncovered by Stop's durability wait;
// callers must quiesce mutations before initiating graceful shutdown.
// Requires v.mu held.
func (v *Volume) makeMetadataWaitFn(commitSeq uint64) func(context.Context) error {
	if v.effective.metadataDurability == pb.MetadataDurability_BARRIER {
		return nil
	}
	return v.makeWaitFn(commitSeq, v.effective.walDurability)
}

// waitForSequence waits until sequence reaches the volume's effective WAL durability level.
func (v *Volume) waitForSequence(ctx context.Context, sequence uint64) error {
	if waitFn := v.makeWaitFn(sequence, v.WalDurability()); waitFn != nil {
		return waitFn(ctx)
	}
	return nil
}

// Position returns the latest committed stream sequence number for this volume.
// Lock-free; safe to call with any or no locks held.
func (v *Volume) Position() uint64 {
	return v.lastCommitSeq.Load()
}

// SafeSnapshotPosition returns the highest stream sequence number that is safe to snapshot
// (no pending transaction, never beyond the highest sequence actually appended to v.stream,
// and never beyond the Permanent / s3Seq watermark).
func (v *Volume) SafeSnapshotPosition() uint64 {
	v.mu.RLock()
	defer v.mu.RUnlock()
	return v.safeSnapshotPositionLocked()
}

func (v *Volume) safeSnapshotPositionLocked() uint64 {
	snapPos := v.lastCommitSeq.Load()
	hasUnappended := false
	if gate := v.walGate.Load(); gate != nil && gate.HasUnappended() {
		hasUnappended = true
		if appended := gate.AppendedSeq(); snapPos > appended {
			snapPos = appended
		}
	}
	_, _, s3Seq := v.stream.Watermarks()
	if s3Seq > 0 && snapPos > s3Seq {
		snapPos = s3Seq
	} else if s3Seq > 0 && snapPos == 0 && !hasUnappended {
		snapPos = s3Seq
	}
	return snapPos
}

func (v *Volume) allocInode(tx *sds.Tx) uint64 {
	ino := atomic.AddUint64(&v.nextInode, erofs.DefaultInodeStride) - erofs.DefaultInodeStride
	if tx != nil {
		// Soundness: the allocator assigns strictly monotonic inode numbers and never reuses numbers
		// (initialized from max(max_ino, replayed) + stride). Therefore, the new inode row and all its
		// potential FileChunk keys are guaranteed to be absent without needing view/index lookups.
		v.recordReadLocked(tx, "objectfs.v1alpha1.Inode", pb.InodeKey(ino), nil)
		chunkPrefix, pErr := sds.EncodeKeyPrefix(&pb.FileChunk{Ino: proto.Uint64(ino)}, 1)
		if pErr != nil {
			panic(fmt.Sprintf("objectfs: failed to encode chunk prefix for inode %d: %v", ino, pErr))
		}
		v.recordReadPrefixLocked(tx, "objectfs.v1alpha1.FileChunk", chunkPrefix)
	}
	return ino
}

func cleanPath(p string) string {
	cleaned := path.Clean("/" + p)
	if !strings.HasPrefix(cleaned, "/") {
		cleaned = "/" + cleaned
	}
	return cleaned
}

// VolumeStats contains aggregated operational and cache metrics for a Volume.
type VolumeStats struct {
	Lag            uint64
	UnappliedBytes int64
	Failures       uint64
	IsDegraded     bool
	Cache          view.LRUCacheStats

	StagingSlotSeals int64

	Stats *pb.VolumeStats
}

// Stats returns a snapshot of volume operational and cache metrics.
func (v *Volume) Stats() VolumeStats {
	v.mu.RLock()
	defer v.mu.RUnlock()
	if v.metadataView == nil {
		return VolumeStats{}
	}
	var st *pb.VolumeStats
	if v.liveStats != nil {
		st = proto.CloneOf(v.liveStats)
	} else if m := v.metadataView.Stats(); m != nil {
		if vs, ok := m.(*pb.VolumeStats); ok && vs != nil {
			st = proto.CloneOf(vs)
		}
	}
	if st == nil {
		st = &pb.VolumeStats{Name: VolumeStatsRowName}
	}

	v.stagingMu.Lock()
	slotSeals := v.slotSeals
	v.stagingMu.Unlock()

	return VolumeStats{
		Lag:              v.metadataView.Lag(v.lastCommitSeq.Load()),
		UnappliedBytes:   v.metadataView.UnappliedBytes(),
		Failures:         v.metadataView.ApplierFailures(),
		IsDegraded:       v.metadataView.IsDegraded(),
		Cache:            v.metadataView.CacheStats(),
		StagingSlotSeals: slotSeals,
		Stats:            st,
	}
}

// MetadataCacheStats returns cache hit/miss and memory usage statistics.
func (v *Volume) MetadataCacheStats() view.LRUCacheStats {
	return v.Stats().Cache
}

// MetadataCacheResetStats resets the cache hits and misses counters.
func (v *Volume) MetadataCacheResetStats() {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.metadataView != nil {
		v.metadataView.CacheResetStats()
	}
}

// SetMetadataCacheLimits updates the entry count and byte capacity of the metadata read cache.
func (v *Volume) SetMetadataCacheLimits(maxEntries int, maxBytes int64) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.metadataView != nil {
		v.metadataView.SetCacheLimits(maxEntries, maxBytes)
	}
}

// ApplyLag returns the difference between the stream sequence of the last committed transaction
// and the position applied to the metadata index.
func (v *Volume) ApplyLag() uint64 {
	return v.Stats().Lag
}

// ApplyFailures returns the total number of batch apply failures encountered by the background applier.
func (v *Volume) ApplyFailures() uint64 {
	return v.Stats().Failures
}

// IsDegraded returns whether the metadata index is currently in a degraded state due to persistent errors.
func (v *Volume) IsDegraded() bool {
	return v.Stats().IsDegraded
}

// UnappliedBytes returns the current memory footprint in bytes of unapplied overlay rows.
func (v *Volume) UnappliedBytes() int64 {
	return v.Stats().UnappliedBytes
}

// SetApplierFaultHook configures a fault injection callback for the background applier (testing only).
func (v *Volume) SetApplierFaultHook(hook func() error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.metadataView != nil {
		v.metadataView.SetFaultHook(hook)
	}
}

// MetadataAppliedPosition returns the highest stream sequence position applied to the metadata index.
func (v *Volume) MetadataAppliedPosition() uint64 {
	v.mu.RLock()
	defer v.mu.RUnlock()
	if v.metadataView != nil {
		return v.metadataView.AppliedPosition()
	}
	return 0
}

// View returns the underlying view layer for the volume.
func (v *Volume) View() *view.View {
	v.mu.RLock()
	defer v.mu.RUnlock()
	return v.metadataView
}

// Index returns the underlying local index for the volume.
func (v *Volume) Index() sds.LocalIndex {
	v.mu.RLock()
	defer v.mu.RUnlock()
	if v.metadataView == nil {
		return nil
	}
	return v.metadataView.Index()
}

// FlushOverlay blocks until all currently committed stream transactions have been applied to the metadata index.
func (v *Volume) FlushOverlay(ctx context.Context) error {
	v.mu.Lock()
	mView := v.metadataView
	targetSeq := v.lastCommitSeq.Load()
	v.mu.Unlock()

	if mView == nil {
		return nil
	}
	if err := mView.FlushTo(ctx, targetSeq); err != nil {
		return err
	}
	v.waitBatchChecks()
	func() {
		v.mu.Lock()
		defer v.mu.Unlock()
		v.assertStatsMatchLocked("after FlushOverlay")
	}()
	return nil
}

func (v *Volume) flushOverlayLocked(ctx context.Context) error {
	if v.metadataView == nil {
		return nil
	}
	if err := v.metadataView.FlushTo(ctx, v.lastCommitSeq.Load()); err != nil {
		return err
	}
	v.assertStatsMatchLocked("after flushOverlayLocked")
	return nil
}

func (v *Volume) checkBackpressureLocked(ctx context.Context) error {
	if gate := v.walGate.Load(); gate != nil {
		if err := gate.WaitBackpressure(ctx); err != nil {
			return err
		}
	}
	if v.metadataView == nil {
		return nil
	}
	return v.metadataView.WaitBackpressure(ctx)
}

func (v *Volume) recordOverlayTxChangesLocked(tx *sds.Tx) {
	if tx == nil || v.metadataView == nil {
		return
	}
	changes := tx.Changes()
	if len(changes) == 0 {
		return
	}
	v.metadataView.ApplyChanges(changes)
}

func (v *Volume) beginTxLocked(opName string) *sds.Tx {
	if gate := v.walGate.Load(); gate != nil {
		gate.ClearPendingPacks()
	}
	if v.metadataStream == nil {
		return nil
	}
	tx := v.metadataStream.Begin()
	tx.SetOpName(opName)
	return tx
}

func (v *Volume) checkReadAllowedLocked(tx *sds.Tx, typeName string) {
	if tx == nil {
		return
	}
	if tx.HasWrites() {
		op := tx.OpName()
		if op == "" {
			op = "unknown"
		}
		panic(fmt.Sprintf("objectfs: operation %q read %q after transaction buffered write %q", op, typeName, tx.FirstWrite()))
	}
}

func (v *Volume) recordReadLocked(tx *sds.Tx, typeName string, key sds.Key, msg proto.Message) {
	if tx != nil {
		tx.RecordRead(typeName, key, msg)
	}
}

func (v *Volume) recordReadPrefixLocked(tx *sds.Tx, typeName string, prefix []byte) {
	if tx != nil {
		tx.RecordReadPrefix(typeName, prefix)
	}
}

// scanLimitSQLiteRowsLocked queries the view for proto rows matching prefixBytes up to limit (0 for unlimited).
// It enforces the reads-before-writes assertion, records all returned rows into the read set, and records
// the prefix as completely read only if the scan was not truncated by the limit.
func (v *Volume) scanLimitSQLiteRowsLocked(ctx context.Context, tx *sds.Tx, typeName string, prefixBytes []byte, limit int) ([]proto.Message, error) {
	v.checkReadAllowedLocked(tx, typeName)
	if v.metadataView == nil {
		return nil, nil
	}
	allMsgs, err := v.metadataView.ScanSlice(ctx, typeName, prefixBytes)
	if err != nil {
		return nil, err
	}
	truncated := false
	msgs := allMsgs
	if limit > 0 && len(msgs) > limit {
		msgs = msgs[:limit]
		truncated = true
	}
	if len(prefixBytes) > 0 && !truncated {
		v.recordReadPrefixLocked(tx, typeName, prefixBytes)
	}
	if tx != nil {
		for _, msg := range msgs {
			var pk *sds.PrimaryKey
			switch typeName {
			case "objectfs.v1alpha1.Inode":
				pk = pb.InodePrimaryKey
			case "objectfs.v1alpha1.DirEntry":
				pk = pb.DirEntryPrimaryKey
			case "objectfs.v1alpha1.FileChunk":
				pk = pb.FileChunkPrimaryKey
			case "objectfs.v1alpha1.XAttr":
				pk = pb.XAttrPrimaryKey
			case EncryptionKeyTypeName:
				pk = pb.EncryptionKeyPrimaryKey
			}
			if pk != nil {
				k, err := pk.Extract(msg)
				if err != nil {
					panic(fmt.Sprintf("objectfs: failed to extract primary key for %s: %v", typeName, err))
				}
				v.recordReadLocked(tx, typeName, k, msg)
			}
		}
	}
	return msgs, nil
}

// scanSQLiteRowsLocked queries the view for all proto rows matching prefixBytes.
// The returned messages are shared and immutable; callers must not modify them in place.
func (v *Volume) scanSQLiteRowsLocked(ctx context.Context, tx *sds.Tx, typeName string, prefixBytes []byte) ([]proto.Message, error) {
	return v.scanLimitSQLiteRowsLocked(ctx, tx, typeName, prefixBytes, 0)
}

// getSQLiteRowLocked retrieves a single proto row from the view.
// The returned message is shared and immutable; callers must not modify it in place.
func (v *Volume) getSQLiteRowLocked(ctx context.Context, tx *sds.Tx, typeName string, key sds.Key) (proto.Message, bool, error) {
	v.checkReadAllowedLocked(tx, typeName)
	if v.metadataView == nil {
		v.recordReadLocked(tx, typeName, key, nil)
		return nil, false, nil
	}
	msg, ok, err := v.metadataView.Get(ctx, typeName, key)
	if err != nil {
		return nil, false, err
	}
	if ok {
		v.recordReadLocked(tx, typeName, key, msg)
	} else {
		v.recordReadLocked(tx, typeName, key, nil)
	}
	return msg, ok, nil
}

func (v *Volume) normalizeInodeID(id uint64) uint64 {
	if id == 0 {
		if v.rootInodeID != 0 {
			return v.rootInodeID
		}
		return 1
	}
	return id
}

// cleanOrphanInodesLocked scans and deletes orphan inodes during volume open,
// always waiting for the deletion transaction to achieve durability.
// Requires v.mu held.
func (v *Volume) cleanOrphanInodesLocked(ctx context.Context) (cleanedCount int, err error) {
	ctx, span := scoped.StartSpan(ctx, spanVolumeOpenCleanOrphans)
	defer func() {
		span.SetAttributes(attribute.Int64(attributeOpenCleanOrphansCleaned, int64(cleanedCount)))
		scoped.EndSpan(span, &err)
	}()
	tx := v.beginTxLocked("cleanOrphanInodes")

	prefix, err := sds.EncodeKeyPrefix(&pb.Inode{}, 0)
	if err != nil {
		return 0, fmt.Errorf("failed to encode inode key prefix: %w", err)
	}
	msgs, err := v.scanSQLiteRowsLocked(ctx, tx, "objectfs.v1alpha1.Inode", prefix)
	if err != nil {
		return 0, fmt.Errorf("failed to scan orphan inodes: %w", err)
	}
	var orphanInos []uint64
	for _, msg := range msgs {
		node := msg.(*pb.Inode)
		if !node.GetIsDir() && node.GetNlink() == 0 {
			orphanInos = append(orphanInos, node.GetIno())
		}
	}
	if len(orphanInos) == 0 {
		return 0, nil
	}

	// Reads before writes: scan all orphan chunk rows before buffering any deletions into tx.
	orphanChunks := make(map[uint64][]proto.Message, len(orphanInos))
	for _, ino := range orphanInos {
		chunkPrefix, err := sds.EncodeKeyPrefix(&pb.FileChunk{Ino: proto.Uint64(ino)}, 1)
		if err != nil {
			return 0, fmt.Errorf("failed to encode chunk key prefix for inode %d: %w", ino, err)
		}
		chunkMsgs, err := v.scanSQLiteRowsLocked(ctx, tx, "objectfs.v1alpha1.FileChunk", chunkPrefix)
		if err != nil {
			return 0, fmt.Errorf("failed to scan chunk rows for orphan inode %d: %w", ino, err)
		}
		orphanChunks[ino] = chunkMsgs
	}

	for _, ino := range orphanInos {
		if _, err := tx.Delete(ctx, &pb.Inode{Ino: proto.Uint64(ino)}); err != nil {
			return 0, fmt.Errorf("failed to log orphan inode %d deletion: %w", ino, err)
		}
		for _, cMsg := range orphanChunks[ino] {
			c := cMsg.(*pb.FileChunk)
			if _, err := tx.Delete(ctx, &pb.FileChunk{Ino: proto.Uint64(ino), Index: proto.Uint32(c.GetIndex())}); err != nil {
				return 0, fmt.Errorf("failed to log chunk deletion for orphan inode %d: %w", ino, err)
			}
		}
	}
	commitSeq, err := v.commitTxLocked(ctx, tx)
	if err != nil {
		return 0, fmt.Errorf("failed to commit orphan deletion transaction: %w", err)
	}
	waitFn := v.makeWaitFn(commitSeq, v.effective.walDurability)
	if waitFn != nil {
		if err := waitFn(ctx); err != nil {
			return 0, fmt.Errorf("failed to wait for orphan deletion sync: %w", err)
		}
	}
	return len(orphanInos), nil
}

// deleteInodeRowsLocked deletes the Inode row, all FileChunk rows, and all XAttr rows
// associated with ino. Reads (scans) are performed before any deletion is buffered in tx
// to preserve the transactional reads-before-writes assertion.
func (v *Volume) deleteInodeRowsLocked(ctx context.Context, tx *sds.Tx, ino uint64) error {
	chunkPrefix, err := sds.EncodeKeyPrefix(&pb.FileChunk{Ino: proto.Uint64(ino)}, 1)
	if err != nil {
		return fmt.Errorf("failed to encode chunk key prefix for inode %d: %w", ino, err)
	}
	chunkMsgs, err := v.scanSQLiteRowsLocked(ctx, tx, "objectfs.v1alpha1.FileChunk", chunkPrefix)
	if err != nil {
		return fmt.Errorf("failed to scan chunk rows for inode %d: %w", ino, err)
	}

	xattrPrefix, err := sds.EncodeKeyPrefix(&pb.XAttr{Ino: proto.Uint64(ino)}, 1)
	if err != nil {
		return fmt.Errorf("failed to encode xattr key prefix for inode %d: %w", ino, err)
	}
	xattrMsgs, err := v.scanSQLiteRowsLocked(ctx, tx, "objectfs.v1alpha1.XAttr", xattrPrefix)
	if err != nil {
		return fmt.Errorf("failed to scan xattr rows for inode %d: %w", ino, err)
	}

	if _, err := tx.Delete(ctx, &pb.Inode{Ino: proto.Uint64(ino)}); err != nil {
		return fmt.Errorf("failed to log inode %d deletion: %w", ino, err)
	}
	for _, cMsg := range chunkMsgs {
		c := cMsg.(*pb.FileChunk)
		if _, err := tx.Delete(ctx, &pb.FileChunk{Ino: proto.Uint64(ino), Index: proto.Uint32(c.GetIndex())}); err != nil {
			return fmt.Errorf("failed to log chunk deletion for inode %d: %w", ino, err)
		}
	}
	for _, xMsg := range xattrMsgs {
		x := xMsg.(*pb.XAttr)
		if _, err := tx.Delete(ctx, &pb.XAttr{Ino: proto.Uint64(ino), Name: proto.String(x.GetName())}); err != nil {
			return fmt.Errorf("failed to log xattr deletion for inode %d: %w", ino, err)
		}
	}
	delete(v.inodeContentGen, ino)
	return nil
}

// getInodeRowLocked loads the inode row for inodeID without scanning its chunk rows.
// Contract: the caller holds v.mu for reading or writing, and because read
// paths hold it shared, the function must not write any Volume state.
func (v *Volume) getInodeRowLocked(ctx context.Context, tx *sds.Tx, inodeID uint64) (*pb.Inode, error) {
	inodeID = v.normalizeInodeID(inodeID)

	key := pb.InodeKey(inodeID)
	// Loaded Inode message is shared/immutable; CachedInode.mutate must be used for any writes.
	msg, ok, err := v.getSQLiteRowLocked(ctx, tx, "objectfs.v1alpha1.Inode", key)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, fmt.Errorf("inode %d: %w", inodeID, syscall.ENOENT)
	}
	return msg.(*pb.Inode), nil
}

// getFileChunkLocked retrieves a single committed FileChunk row for (inodeID, chunkIndex).
// Contract: the caller holds v.mu for reading or writing, and because read
// paths hold it shared, the function must not write any Volume state.
func (v *Volume) getFileChunkLocked(ctx context.Context, tx *sds.Tx, inodeID uint64, chunkIndex uint32) (*pb.FileChunk, bool, error) {
	key := pb.FileChunkKey(inodeID, chunkIndex)
	// Loaded FileChunk message is shared/immutable.
	msg, ok, err := v.getSQLiteRowLocked(ctx, tx, "objectfs.v1alpha1.FileChunk", key)
	if err != nil {
		return nil, false, err
	}
	if !ok {
		return nil, false, nil
	}
	return msg.(*pb.FileChunk), true, nil
}

// getOrLoadInodeLocked loads or retrieves the cached inode row for inodeID.
// Contract: the caller holds v.mu for reading or writing, and because read
// paths hold it shared, the function must not write any Volume state.
func (v *Volume) getOrLoadInodeLocked(ctx context.Context, tx *sds.Tx, inodeID uint64) (*CachedInode, error) {
	inode, err := v.getInodeRowLocked(ctx, tx, inodeID)
	if err != nil {
		return nil, err
	}
	node := &CachedInode{
		Row: inode,
	}

	if err := v.ensureInodeChunksLoadedLocked(ctx, tx, node); err != nil {
		return nil, fmt.Errorf("ensure inode chunks loaded: %w", err)
	}

	return node, nil
}

func (v *Volume) getDirEntrySQLiteLocked(ctx context.Context, tx *sds.Tx, parentInodeID uint64, name string) (*pb.DirEntry, bool, error) {
	if v.metadataView == nil {
		return nil, false, nil
	}
	key := pb.DirEntryKey(parentInodeID, name)
	// Loaded DirEntry message is shared/immutable.
	msg, ok, err := v.getSQLiteRowLocked(ctx, tx, "objectfs.v1alpha1.DirEntry", key)
	if err != nil {
		return nil, false, err
	}
	if !ok {
		return nil, false, nil
	}
	return msg.(*pb.DirEntry), true, nil
}

func (v *Volume) resolvePathLocked(ctx context.Context, p string) (uint64, uint64, string, error) {
	p = cleanPath(p)
	if p == "/" {
		return v.rootInodeID, 0, "", nil
	}
	parts := strings.Split(strings.Trim(p, "/"), "/")
	currInodeID := v.rootInodeID
	var parentInodeID uint64
	var baseName string
	for i, part := range parts {
		if len(part) > MaxNameLength {
			return 0, 0, "", fmt.Errorf("path component %q exceeds maximum length: %w", part, syscall.ENAMETOOLONG)
		}
		de, ok, err := v.getDirEntrySQLiteLocked(ctx, nil, currInodeID, part)
		if err != nil {
			return 0, 0, "", fmt.Errorf("directory for inode %d not found: %w", currInodeID, err)
		}
		if !ok {
			return 0, 0, "", fmt.Errorf("path component %s not found: %w", part, syscall.ENOENT)
		}
		entryInodeID := de.GetIno()
		isDir := de.GetIsDir()

		if i == len(parts)-1 {
			return entryInodeID, currInodeID, part, nil
		}
		if !isDir {
			return 0, 0, "", fmt.Errorf("path component %s is not a directory: %w", part, syscall.ENOTDIR)
		}
		parentInodeID = currInodeID
		baseName = part
		currInodeID = entryInodeID
	}
	return currInodeID, parentInodeID, baseName, nil
}

func (v *Volume) toEntryAttr(row *pb.Inode, name, redirectURL string) *pb.EntryAttr {
	if row == nil {
		return nil
	}
	ino := row.GetIno()
	if name == "" && (ino == v.rootInodeID || ino == 1) {
		name = "/"
	}
	if v.rootInodeID != 0 && ino == v.rootInodeID && v.rootInodeID != 1 {
		rowCopy := proto.CloneOf(row)
		rowCopy.Ino = proto.Uint64(1)
		row = rowCopy
	}
	return &pb.EntryAttr{
		Inode:          row,
		Name:           name,
		RedirectUrl:    redirectURL,
		StreamPosition: v.lastCommitSeq.Load(),
	}
}

func (v *Volume) toEntryAttrLocked(ctx context.Context, tx *sds.Tx, inodeID uint64, name string) (*pb.EntryAttr, error) {
	node, err := v.getOrLoadInodeLocked(ctx, tx, inodeID)
	if err != nil {
		return nil, err
	}
	return v.toEntryAttr(node.Row, name, node.RedirectURL), nil
}

func (v *Volume) GetAttr(ctx context.Context, inodeID uint64) (*pb.EntryAttr, error) {
	v.mu.RLock()
	defer v.mu.RUnlock()

	inodeID = v.normalizeInodeID(inodeID)
	return v.toEntryAttrLocked(ctx, nil, inodeID, "")
}

func (v *Volume) SetAttr(ctx context.Context, inodeID uint64, mode *uint32, uid *uint32, gid *uint32, atime *time.Time, atimeNow bool, mtime *time.Time, mtimeNow bool, ctime *time.Time, ctimeNow bool) (*pb.EntryAttr, error) {
	v.mu.RLock()
	inodeID = v.normalizeInodeID(inodeID)
	v.mu.RUnlock()

	modified := (mode != nil) || (uid != nil) || (gid != nil) || atimeNow || (atime != nil) || mtimeNow || (mtime != nil) || ctimeNow || (ctime != nil)

	attr, waitFn, err := v.setAttrAttempt(ctx, inodeID, mode, uid, gid, atime, atimeNow, mtime, mtimeNow, ctime, ctimeNow, modified)
	if err != nil {
		return nil, err
	}
	if waitFn != nil {
		if err := waitFn(ctx); err != nil {
			return nil, err
		}
	}
	if v.broadcaster != nil {
		v.broadcaster.Broadcast(v.volumeID, &pb.WatchVolumeResponse{
			EventType:      pb.WatchEventType_EVENT_MODIFIED,
			Attr:           attr,
			Inode:          attr.GetInode().GetIno(),
			StreamPosition: attr.GetStreamPosition(),
		})
	}
	return attr, nil
}

func (v *Volume) setAttrAttempt(ctx context.Context, inodeID uint64, mode *uint32, uid *uint32, gid *uint32, atime *time.Time, atimeNow bool, mtime *time.Time, mtimeNow bool, ctime *time.Time, ctimeNow bool, modified bool) (*pb.EntryAttr, func(context.Context) error, error) {
	if err := v.rejectMutation(); err != nil {
		return nil, nil, err
	}
	v.mu.Lock()
	defer v.mu.Unlock()

	tx := v.beginTxLocked("SetAttr")

	if err := v.checkBackpressureLocked(ctx); err != nil {
		return nil, nil, err
	}

	node, err := v.getOrLoadInodeLocked(ctx, tx, inodeID)
	if err != nil {
		return nil, nil, err
	}

	if !modified {
		attr, err := v.toEntryAttrLocked(ctx, tx, inodeID, "")
		return attr, nil, err
	}

	now := time.Now()
	node.mutate(func(row *pb.Inode) {
		if mode != nil {
			// keep setuid, setgid and sticky (07777), and the file-type bits untouched by chmod
			row.Mode = (row.GetMode() & ^uint32(07777)) | (*mode & 07777)
		}
		if uid != nil {
			row.Uid = *uid
		}
		if gid != nil {
			row.Gid = *gid
		}
		if atimeNow {
			row.Atime = timestamppb.New(now)
		} else if atime != nil {
			row.Atime = timestamppb.New(*atime)
		}
		if mtimeNow {
			row.Mtime = timestamppb.New(now)
		} else if mtime != nil {
			row.Mtime = timestamppb.New(*mtime)
		}

		if ctimeNow {
			row.Ctime = timestamppb.New(now)
		} else if ctime != nil {
			row.Ctime = timestamppb.New(*ctime)
		} else {
			row.Ctime = timestamppb.New(now)
		}
	})

	if _, err := tx.Update(ctx, node.Row); err != nil {
		return nil, nil, fmt.Errorf("failed to log inode update: %w", err)
	}

	commitSeq, err := v.commitTxLocked(ctx, tx)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to commit setattr transaction: %w", err)
	}

	waitFn := v.makeMetadataWaitFn(commitSeq)

	attr := v.toEntryAttr(node.Row, "", node.RedirectURL)
	return attr, waitFn, nil
}

// GetXAttr reads the value of the named extended attribute on inodeID.
func (v *Volume) GetXAttr(ctx context.Context, inodeID uint64, name string) ([]byte, error) {
	if len(name) > MaxXAttrNameLength {
		return nil, fmt.Errorf("xattr name %q exceeds maximum length: %w", name, syscall.ENAMETOOLONG)
	}
	if strings.HasPrefix(name, "system.") {
		return nil, fmt.Errorf("system xattrs not supported: %w", syscall.ENOTSUP)
	}

	v.mu.RLock()
	defer v.mu.RUnlock()

	inodeID = v.normalizeInodeID(inodeID)
	if _, err := v.getOrLoadInodeLocked(ctx, nil, inodeID); err != nil {
		return nil, err
	}

	key := pb.XAttrKey(inodeID, name)

	msg, ok, err := v.getSQLiteRowLocked(ctx, nil, "objectfs.v1alpha1.XAttr", key)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, fmt.Errorf("xattr %q not found on inode %d: %w", name, inodeID, syscall.ENODATA)
	}

	xattr := msg.(*pb.XAttr)
	return append([]byte(nil), xattr.GetValue()...), nil
}

// SetXAttr sets the value of the named extended attribute on the target inode.
func (v *Volume) SetXAttr(ctx context.Context, request *pb.SetXAttrRequest) error {
	inodeID := request.GetInode()
	name := request.GetName()
	value := request.GetValue()
	flags := request.GetFlags()
	requestID := request.GetRequestId()

	if len(name) > MaxXAttrNameLength {
		return fmt.Errorf("xattr name %q exceeds maximum length: %w", name, syscall.ENAMETOOLONG)
	}
	if strings.HasPrefix(name, "system.") {
		return fmt.Errorf("system xattrs not supported: %w", syscall.ENOTSUP)
	}
	if len(value) > MaxXAttrValueLength {
		return fmt.Errorf("xattr value length %d exceeds maximum length %d: %w", len(value), MaxXAttrValueLength, syscall.E2BIG)
	}

	waitFn, attr, err := func() (func(context.Context) error, *pb.EntryAttr, error) {
		if err := v.rejectMutation(); err != nil {
			return nil, nil, err
		}
		v.mu.Lock()
		defer v.mu.Unlock()

		tx := v.beginTxLocked("SetXAttr")
		if err := v.checkBackpressureLocked(ctx); err != nil {
			return nil, nil, err
		}

		inodeID = v.normalizeInodeID(inodeID)
		node, err := v.getOrLoadInodeLocked(ctx, tx, inodeID)
		if err != nil {
			return nil, nil, err
		}

		key := pb.XAttrKey(inodeID, name)

		_, exists, err := v.getSQLiteRowLocked(ctx, tx, "objectfs.v1alpha1.XAttr", key)
		if err != nil {
			return nil, nil, err
		}

		if flags == pb.SetXAttrRequest_FLAGS_CREATE && exists {
			if inodeXAttrChangedByRequest(node.Row, requestID) {
				// Return success without modifying the attribute or inode when
				// this is a repeat of the create-only SetXAttr that already
				// committed on this inode. Safe because the matching
				// last_xattr_request_id proves this caller's request already
				// succeeded and its reply was lost; we write nothing and still
				// wait for durability of the prior commit.
				scoped.Log(ctx).V(2).Info("returning success for repeat create-only SetXAttr",
					"volume", v.volumeID, "inode", inodeID, "name", name)
				return v.makeMetadataWaitFn(v.lastCommitSeq.Load()), nil, nil
			}
			return nil, nil, fmt.Errorf("xattr %q already exists: %w", name, syscall.EEXIST)
		}
		if flags == pb.SetXAttrRequest_FLAGS_REPLACE && !exists {
			return nil, nil, fmt.Errorf("xattr %q does not exist: %w", name, syscall.ENODATA)
		}

		now := time.Now()
		node.mutate(func(row *pb.Inode) {
			row.Ctime = timestamppb.New(now)
			if !exists {
				count := row.GetXattrCount() + 1
				row.XattrCount = &count
			}
			if len(requestID) > 0 {
				row.LastXattrRequestId = requestID
			}
		})

		xattrMsg := &pb.XAttr{
			Ino:   proto.Uint64(inodeID),
			Name:  proto.String(name),
			Value: append([]byte(nil), value...),
		}
		if exists {
			if _, err := tx.Update(ctx, xattrMsg); err != nil {
				return nil, nil, fmt.Errorf("failed to log xattr update: %w", err)
			}
		} else {
			if _, err := tx.Insert(ctx, xattrMsg); err != nil {
				return nil, nil, fmt.Errorf("failed to log xattr insert: %w", err)
			}
		}

		if _, err := tx.Update(ctx, node.Row); err != nil {
			return nil, nil, fmt.Errorf("failed to log inode ctime update: %w", err)
		}

		commitSeq, err := v.commitTxLocked(ctx, tx)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to commit setxattr transaction: %w", err)
		}

		waitFn := v.makeMetadataWaitFn(commitSeq)
		attr := v.toEntryAttr(node.Row, "", node.RedirectURL)
		return waitFn, attr, nil
	}()
	if err != nil {
		return err
	}
	if waitFn != nil {
		if err := waitFn(ctx); err != nil {
			return err
		}
	}
	if attr != nil && v.broadcaster != nil {
		v.broadcaster.Broadcast(v.volumeID, &pb.WatchVolumeResponse{
			EventType:      pb.WatchEventType_EVENT_MODIFIED,
			Attr:           attr,
			Inode:          attr.GetInode().GetIno(),
			StreamPosition: attr.GetStreamPosition(),
		})
	}
	return nil
}

// ListXAttr returns all extended attributes set on inodeID as name and value pairs.
func (v *Volume) ListXAttr(ctx context.Context, inodeID uint64) ([]*pb.XAttr, error) {
	v.mu.RLock()
	defer v.mu.RUnlock()

	inodeID = v.normalizeInodeID(inodeID)
	if _, err := v.getOrLoadInodeLocked(ctx, nil, inodeID); err != nil {
		return nil, err
	}

	prefixBytes, err := sds.EncodeKeyPrefix(&pb.XAttr{Ino: proto.Uint64(inodeID)}, 1)
	if err != nil {
		return nil, fmt.Errorf("failed to encode xattr key prefix for inode %d: %w", inodeID, err)
	}

	msgs, err := v.scanSQLiteRowsLocked(ctx, nil, "objectfs.v1alpha1.XAttr", prefixBytes)
	if err != nil {
		return nil, fmt.Errorf("failed to scan xattr rows for inode %d: %w", inodeID, err)
	}

	xattrs := make([]*pb.XAttr, 0, len(msgs))
	for _, msg := range msgs {
		xattrs = append(xattrs, msg.(*pb.XAttr))
	}
	return xattrs, nil
}

// RemoveXAttr removes the named extended attribute from the target inode.
func (v *Volume) RemoveXAttr(ctx context.Context, request *pb.RemoveXAttrRequest) error {
	inodeID := request.GetInode()
	name := request.GetName()
	requestID := request.GetRequestId()

	if len(name) > MaxXAttrNameLength {
		return fmt.Errorf("xattr name %q exceeds maximum length: %w", name, syscall.ENAMETOOLONG)
	}
	if strings.HasPrefix(name, "system.") {
		return fmt.Errorf("system xattrs not supported: %w", syscall.ENOTSUP)
	}

	waitFn, attr, err := func() (func(context.Context) error, *pb.EntryAttr, error) {
		if err := v.rejectMutation(); err != nil {
			return nil, nil, err
		}
		v.mu.Lock()
		defer v.mu.Unlock()

		tx := v.beginTxLocked("RemoveXAttr")
		if err := v.checkBackpressureLocked(ctx); err != nil {
			return nil, nil, err
		}

		inodeID = v.normalizeInodeID(inodeID)
		node, err := v.getOrLoadInodeLocked(ctx, tx, inodeID)
		if err != nil {
			return nil, nil, err
		}

		key := pb.XAttrKey(inodeID, name)

		_, exists, err := v.getSQLiteRowLocked(ctx, tx, "objectfs.v1alpha1.XAttr", key)
		if err != nil {
			return nil, nil, err
		}
		if !exists {
			if inodeXAttrChangedByRequest(node.Row, requestID) {
				// Return success without modifying the inode when this is a
				// repeat of the RemoveXAttr that already removed the attribute
				// on this inode. Safe because the matching
				// last_xattr_request_id proves this caller's request already
				// succeeded and its reply was lost; we write nothing and still
				// wait for durability of the prior commit.
				scoped.Log(ctx).V(2).Info("returning success for repeat RemoveXAttr",
					"volume", v.volumeID, "inode", inodeID, "name", name)
				return v.makeMetadataWaitFn(v.lastCommitSeq.Load()), nil, nil
			}
			return nil, nil, fmt.Errorf("xattr %q not found on inode %d: %w", name, inodeID, syscall.ENODATA)
		}

		now := time.Now()
		node.mutate(func(row *pb.Inode) {
			row.Ctime = timestamppb.New(now)
			if row.GetXattrCount() > 0 {
				count := row.GetXattrCount() - 1
				row.XattrCount = &count
			} else {
				row.XattrCount = proto.Uint32(0)
			}
			if len(requestID) > 0 {
				row.LastXattrRequestId = requestID
			}
		})

		if _, err := tx.Delete(ctx, &pb.XAttr{Ino: proto.Uint64(inodeID), Name: proto.String(name)}); err != nil {
			return nil, nil, fmt.Errorf("failed to log xattr deletion: %w", err)
		}

		if _, err := tx.Update(ctx, node.Row); err != nil {
			return nil, nil, fmt.Errorf("failed to log inode ctime update: %w", err)
		}

		commitSeq, err := v.commitTxLocked(ctx, tx)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to commit removexattr transaction: %w", err)
		}

		waitFn := v.makeMetadataWaitFn(commitSeq)
		attr := v.toEntryAttr(node.Row, "", node.RedirectURL)
		return waitFn, attr, nil
	}()
	if err != nil {
		return err
	}
	if waitFn != nil {
		if err := waitFn(ctx); err != nil {
			return err
		}
	}
	if attr != nil && v.broadcaster != nil {
		v.broadcaster.Broadcast(v.volumeID, &pb.WatchVolumeResponse{
			EventType:      pb.WatchEventType_EVENT_MODIFIED,
			Attr:           attr,
			Inode:          attr.GetInode().GetIno(),
			StreamPosition: attr.GetStreamPosition(),
		})
	}
	return nil
}

func (v *Volume) Lookup(ctx context.Context, parentInodeID uint64, name string) (*pb.EntryAttr, error) {
	if len(name) > MaxNameLength {
		return nil, fmt.Errorf("name %q exceeds maximum length: %w", name, syscall.ENAMETOOLONG)
	}

	v.mu.RLock()
	defer v.mu.RUnlock()

	parentInodeID = v.normalizeInodeID(parentInodeID)

	if name == "." {
		return v.toEntryAttrLocked(ctx, nil, parentInodeID, ".")
	}
	if name == ".." {
		if parentInodeID == v.rootInodeID || parentInodeID == 1 {
			return v.toEntryAttrLocked(ctx, nil, v.rootInodeID, "..")
		}
		parentNode, err := v.getOrLoadInodeLocked(ctx, nil, parentInodeID)
		if err != nil {
			return nil, err
		}
		if !parentNode.Row.GetIsDir() {
			return nil, syscall.ENOTDIR
		}
		pIno := parentNode.Row.GetParentIno()
		if pIno == 0 {
			pIno = v.rootInodeID
		}
		return v.toEntryAttrLocked(ctx, nil, pIno, "..")
	}

	de, ok, err := v.getDirEntrySQLiteLocked(ctx, nil, parentInodeID, name)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, fmt.Errorf("child %s not found in inode %d: %w", name, parentInodeID, syscall.ENOENT)
	}
	return v.toEntryAttrLocked(ctx, nil, de.GetIno(), name)
}

func (v *Volume) ReadDir(ctx context.Context, dirInodeID uint64) ([]*pb.EntryAttr, error) {
	v.mu.RLock()
	defer v.mu.RUnlock()

	dirInodeID = v.normalizeInodeID(dirInodeID)

	dirNode, err := v.getOrLoadInodeLocked(ctx, nil, dirInodeID)
	if err != nil {
		return nil, fmt.Errorf("readdir %d: %w", dirInodeID, err)
	}
	if !dirNode.Row.GetIsDir() {
		return nil, fmt.Errorf("inode %d is not a directory: %w", dirInodeID, syscall.ENOTDIR)
	}

	prefixBytes, pErr := sds.EncodeKeyPrefix(&pb.DirEntry{ParentIno: proto.Uint64(dirInodeID)}, 1)
	if pErr != nil {
		return nil, pErr
	}
	entryMsgs, err := v.scanSQLiteRowsLocked(ctx, nil, "objectfs.v1alpha1.DirEntry", prefixBytes)
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(entryMsgs))
	entriesMap := make(map[string]*pb.DirEntry, len(entryMsgs))
	for _, msg := range entryMsgs {
		de := msg.(*pb.DirEntry)
		name := de.GetName()
		names = append(names, name)
		entriesMap[name] = de
	}
	sort.Strings(names)

	var entries []*pb.EntryAttr
	for _, name := range names {
		de := entriesMap[name]
		attr, err := v.toEntryAttrLocked(ctx, nil, de.GetIno(), name)
		if err != nil {
			return nil, fmt.Errorf("readdir %d: entry %q (ino %d): %w", dirInodeID, name, de.GetIno(), err)
		}
		entries = append(entries, attr)
	}
	return entries, nil
}

// applyTxChangesLocked updates live volume stats and records overlay changes for a committed transaction.
//
// The write-path consistency contract:
//  1. Every operation runs under v.mu, so the view it reads is the stream head: the lock is the snapshot.
//     Because all mutations acquire v.mu, no concurrent commits can interleave. Reading from the
//     metadata view under v.mu observes the exact stream head state without needing a separate MVCC snapshot.
//  2. An operation reads before it writes; writes are buffered in the Tx; reads never depend on the
//     operation's own buffered writes. Because all needed pre-state is read prior to buffering changes in Tx,
//     operations do not require read-your-writes semantics from the view during transaction construction.
//  3. At commit, before-images come from the operation's read set; the after-image is the buffered row;
//     stats deltas come from those pairs with the applier's arithmetic. Because operations read before they
//     write, the pre-state of every written key was already recorded in the transaction's read set.
//     Commit performs zero index/SQLite reads, making applyTxChangesLocked infallible. Invariant violations
//     panic in all modes.
func (v *Volume) applyTxChangesLocked(ctx context.Context, tx *sds.Tx) {
	if tx == nil {
		return
	}
	if v.liveStats != nil {
		var reg *record.Registry
		if v.metadataStream != nil {
			reg = v.metadataStream.Registry()
		}
		beforeLookup := func(typeName string, key sds.Key) (proto.Message, bool, error) {
			msg, ok := tx.LookupRead(typeName, key)
			if !ok {
				panic(fmt.Sprintf("objectfs: key written but never read: type=%s key=%s", typeName, key.String()))
			}
			if msg == nil {
				return nil, false, nil
			}
			return msg, true, nil
		}
		if err := view.UpdateStatsFromChanges(tx.Changes(), v.liveStats, UpdateVolumeStats, reg, beforeLookup); err != nil {
			panic(fmt.Sprintf("objectfs: volume stats update failed [%s]: %v", v.volumeID, err))
		}
	}
	v.recordOverlayTxChangesLocked(tx) // always: the tx is committed
}

// dirEntryMatchesRequest reports whether entry carries the non-empty
// idempotency key requestID. A request without a key never matches.
func dirEntryMatchesRequest(entry *pb.DirEntry, requestID []byte) bool {
	return entry != nil && len(requestID) > 0 && bytes.Equal(entry.GetRequestId(), requestID)
}

// dirEntryCreatedByRequest reports whether entry was created by the request
// carrying requestID with the given file type (syscall.S_IFMT bits).
// A request without a key never matches.
func dirEntryCreatedByRequest(entry *pb.DirEntry, requestID []byte, fileType uint32) bool {
	return dirEntryMatchesRequest(entry, requestID) && (entry.GetMode()&syscall.S_IFMT) == fileType
}

// parentRemovedByRequest reports whether parentInode records requestID as its
// most recent keyed entry removal. A request without a key never matches.
//
// The slot holds the key of the most recent keyed unlink or rmdir in this
// directory only, so it allows replay of one operation; it is never cleared,
// and a second keyed removal in the same directory overwrites it, after which
// a late repeat of the first gets the ordinary ENOENT error. One slot is
// usually enough from a single node because the kernel serialises directory
// removals per directory and the retry happens inside that one FUSE operation,
// but not when several nodes remove entries in the same directory concurrently.
func parentRemovedByRequest(parentInode *pb.Inode, requestID []byte) bool {
	return parentInode != nil && len(requestID) > 0 && bytes.Equal(parentInode.GetLastRemovalRequestId(), requestID)
}

// inodeXAttrChangedByRequest reports whether inode records requestID as its
// most recent keyed xattr change. A request without a key never matches.
//
// The slot holds the key of the most recent keyed xattr change on this inode
// only, so it allows replay of one operation; it is never cleared, and a
// second keyed xattr change on the same inode overwrites it, after which a
// late repeat of the first gets the ordinary EEXIST or ENODATA error. One slot
// is usually enough from a single node because the kernel serialises xattr
// operations per inode and the retry happens inside that one FUSE operation,
// but not when several nodes change xattrs on the same inode concurrently.
func inodeXAttrChangedByRequest(inode *pb.Inode, requestID []byte) bool {
	return inode != nil && len(requestID) > 0 && bytes.Equal(inode.GetLastXattrRequestId(), requestID)
}

func (v *Volume) Mkdir(ctx context.Context, request *pb.MkdirRequest) (*pb.EntryAttr, error) {
	parentInodeID := request.GetParentInode()
	name := request.GetName()
	mode := request.GetMode()
	uid := request.GetUid()
	gid := request.GetGid()
	requestID := request.GetRequestId()

	if len(name) > MaxNameLength {
		return nil, fmt.Errorf("directory name %q exceeds maximum length: %w", name, syscall.ENAMETOOLONG)
	}

	attr, waitFn, err := func() (*pb.EntryAttr, func(context.Context) error, error) {
		if err := v.rejectMutation(); err != nil {
			return nil, nil, err
		}
		v.mu.Lock()
		defer v.mu.Unlock()

		tx := v.beginTxLocked("Mkdir")

		if err := v.checkBackpressureLocked(ctx); err != nil {
			return nil, nil, err
		}

		parentInodeID = v.normalizeInodeID(parentInodeID)
		if name == "" || name == "." || name == ".." {
			return nil, nil, fmt.Errorf("invalid directory name %q: %w", name, syscall.EINVAL)
		}

		parentInode, err := v.getOrLoadInodeLocked(ctx, tx, parentInodeID)
		if err != nil {
			return nil, nil, err
		}
		if !parentInode.Row.GetIsDir() {
			return nil, nil, fmt.Errorf("parent inode %d is not a directory: %w", parentInodeID, syscall.ENOTDIR)
		}

		existingEntry, exists, err := v.getDirEntrySQLiteLocked(ctx, tx, parentInodeID, name)
		if err != nil {
			return nil, nil, err
		}
		if exists {
			if dirEntryCreatedByRequest(existingEntry, requestID, syscall.S_IFDIR) {
				attr, err := v.toEntryAttrLocked(ctx, tx, existingEntry.GetIno(), name)
				return attr, v.makeMetadataWaitFn(v.lastCommitSeq.Load()), err
			}
			return nil, nil, fmt.Errorf("directory %s already exists under inode %d: %w", name, parentInodeID, syscall.EEXIST)
		}

		if mode == 0 {
			mode = 0755
		}
		mode |= syscall.S_IFDIR

		if (parentInode.Row.GetMode() & 02000) != 0 {
			gid = parentInode.Row.GetGid()
			mode |= 02000
		}

		now := time.Now()
		childInodeID := v.allocInode(tx)

		parentInode.mutate(func(row *pb.Inode) {
			if row.GetNlink() < 2 {
				row.Nlink = 2
			}
			row.Nlink++
			row.Mtime = timestamppb.New(now)
			row.Ctime = timestamppb.New(now)
		})

		childInodeMsg := &pb.Inode{
			Ino:        proto.Uint64(childInodeID),
			Mode:       mode,
			Size:       0,
			Mtime:      timestamppb.New(now),
			Atime:      timestamppb.New(now),
			Ctime:      timestamppb.New(now),
			Uid:        uid,
			Gid:        gid,
			IsDir:      true,
			Nlink:      2,
			ParentIno:  proto.Uint64(parentInodeID),
			XattrCount: proto.Uint32(0),
		}
		if _, err := tx.Insert(ctx, childInodeMsg); err != nil {
			return nil, nil, fmt.Errorf("failed to log child inode creation: %w", err)
		}

		dirEntryMsg := &pb.DirEntry{
			ParentIno: proto.Uint64(parentInodeID),
			Name:      proto.String(name),
			Ino:       childInodeID,
			IsDir:     true,
			Mode:      mode,
			RequestId: requestID,
		}
		if _, err := tx.Insert(ctx, dirEntryMsg); err != nil {
			return nil, nil, fmt.Errorf("failed to log directory entry: %w", err)
		}

		if _, err := tx.Update(ctx, parentInode.Row); err != nil {
			return nil, nil, fmt.Errorf("failed to log parent inode update: %w", err)
		}

		commitSeq, err := v.commitTxLocked(ctx, tx)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to commit mkdir transaction: %w", err)
		}

		waitFn := v.makeMetadataWaitFn(commitSeq)

		attr := v.toEntryAttr(childInodeMsg, name, "")
		v.broadcaster.Broadcast(v.volumeID, &pb.WatchVolumeResponse{
			EventType:      pb.WatchEventType_EVENT_CREATED,
			Attr:           attr,
			Inode:          childInodeID,
			ParentInode:    parentInodeID,
			Name:           name,
			StreamPosition: commitSeq,
		})

		return attr, waitFn, nil
	}()
	if err != nil {
		return nil, err
	}
	if waitFn != nil {
		if err := waitFn(ctx); err != nil {
			return nil, err
		}
	}
	return attr, nil
}

func (v *Volume) CreateFile(ctx context.Context, request *pb.CreateFileRequest) (*pb.EntryAttr, error) {
	if len(request.GetName()) > MaxNameLength {
		return nil, fmt.Errorf("file name %q exceeds maximum length: %w", request.GetName(), syscall.ENAMETOOLONG)
	}

	attr, waitFn, err := v.createFileAttempt(ctx, request)
	if err != nil {
		return nil, err
	}
	if waitFn != nil {
		if err := waitFn(ctx); err != nil {
			return nil, err
		}
	}
	return attr, nil
}

func (v *Volume) createFileAttempt(ctx context.Context, request *pb.CreateFileRequest) (*pb.EntryAttr, func(context.Context) error, error) {
	parentInodeID := request.GetParentInode()
	name := request.GetName()
	mode := request.GetMode()
	initialContent := request.GetInitialContent()
	uid := request.GetUid()
	gid := request.GetGid()
	rdev := request.GetRdev()
	requestID := request.GetRequestId()
	exclusive := request.GetExclusive()
	truncate := request.GetTruncate()

	if err := v.rejectMutation(); err != nil {
		return nil, nil, err
	}
	if len(initialContent) > 0 {
		var releaseDEK func()
		var dekErr error
		ctx, releaseDEK, dekErr = v.preparePackDEK(ctx)
		if dekErr != nil {
			return nil, nil, dekErr
		}
		defer releaseDEK()
	}
	v.mu.Lock()
	defer v.mu.Unlock()

	tx := v.beginTxLocked("CreateFile")

	if err := v.checkBackpressureLocked(ctx); err != nil {
		return nil, nil, err
	}

	parentInodeID = v.normalizeInodeID(parentInodeID)
	if name == "" || name == "." || name == ".." {
		return nil, nil, fmt.Errorf("invalid file name %q: %w", name, syscall.EINVAL)
	}

	parentInode, err := v.getOrLoadInodeLocked(ctx, tx, parentInodeID)
	if err != nil {
		return nil, nil, err
	}
	if !parentInode.Row.GetIsDir() {
		return nil, nil, fmt.Errorf("parent inode %d is not a directory: %w", parentInodeID, syscall.ENOTDIR)
	}

	existingEntry, exists, err := v.getDirEntrySQLiteLocked(ctx, tx, parentInodeID, name)
	if err != nil {
		return nil, nil, err
	}

	fileType := mode & syscall.S_IFMT
	if fileType == 0 {
		if (mode & 0777) == 0 {
			mode |= 0644
		}
		mode |= syscall.S_IFREG
		fileType = syscall.S_IFREG
	}

	switch fileType {
	case syscall.S_IFREG, syscall.S_IFIFO, syscall.S_IFSOCK, syscall.S_IFCHR, syscall.S_IFBLK:
		// valid file types
	default:
		return nil, nil, fmt.Errorf("unsupported file type %o: %w", fileType, syscall.EINVAL)
	}

	if (parentInode.Row.GetMode() & 02000) != 0 {
		gid = parentInode.Row.GetGid()
	}

	now := time.Now()
	var contentSHA []byte
	var dataCopy []byte
	if fileType == syscall.S_IFREG {
		if len(initialContent) > 0 {
			h := sha256.Sum256(initialContent)
			contentSHA = sha256Bytes(h)
		}
		dataCopy = make([]byte, len(initialContent))
		copy(dataCopy, initialContent)
	}

	if exists {
		if fileType != syscall.S_IFREG && dirEntryCreatedByRequest(existingEntry, requestID, fileType) {
			attr, err := v.toEntryAttrLocked(ctx, tx, existingEntry.GetIno(), name)
			return attr, v.makeMetadataWaitFn(v.lastCommitSeq.Load()), err
		}
		childInode, err := v.getOrLoadInodeLocked(ctx, tx, existingEntry.GetIno())
		if err != nil {
			return nil, nil, err
		}
		if childInode.Row.GetIsDir() {
			return nil, nil, fmt.Errorf("cannot overwrite directory with file: %w", syscall.EISDIR)
		}
		if fileType != syscall.S_IFREG || (childInode.Row.GetMode()&syscall.S_IFMT) != syscall.S_IFREG {
			return nil, nil, fmt.Errorf("file %q already exists: %w", name, syscall.EEXIST)
		}
		if exclusive {
			if dirEntryCreatedByRequest(existingEntry, requestID, syscall.S_IFREG) {
				// Return the existing regular file untouched (same inode,
				// no truncation, no mode change) when this is a repeat of
				// the exclusive create that created the directory entry.
				// Safe because the matching request_id proves this caller
				// created the entry and missed the first reply; any writes
				// since are preserved and we still wait for durability.
				scoped.Log(ctx).V(2).Info("returning existing file for repeat exclusive CreateFile",
					"volume", v.volumeID, "parentInode", parentInodeID, "name", name, "inode", childInode.Row.GetIno())
				return v.toEntryAttr(childInode.Row, name, childInode.RedirectURL), v.makeMetadataWaitFn(v.lastCommitSeq.Load()), nil
			}
			return nil, nil, fmt.Errorf("file %q already exists: %w", name, syscall.EEXIST)
		}
		if !truncate {
			return v.toEntryAttr(childInode.Row, name, childInode.RedirectURL), nil, nil
		}
		if childInode.Data != nil {
			errutil.CloseAndLog(childInode.Data, "inode data")
			childInode.Data = nil
		}

		effectiveChunkSize := childInode.Row.GetChunkSize()
		if effectiveChunkSize == 0 {
			effectiveChunkSize = v.chunkSize
			if effectiveChunkSize == 0 {
				effectiveChunkSize = 64 * 1024
			}
		}

		childInode.mutate(func(row *pb.Inode) {
			row.Size = int64(len(dataCopy))
			row.Mtime = timestamppb.New(now)
			row.Ctime = timestamppb.New(now)
			row.ChunkSize = effectiveChunkSize
			row.ContentSha256 = contentSHA
		})

		parentInode.mutate(func(row *pb.Inode) {
			row.Mtime = timestamppb.New(now)
			row.Ctime = timestamppb.New(now)
		})

		prefixBytes, pErr := sds.EncodeKeyPrefix(&pb.FileChunk{Ino: proto.Uint64(childInode.Row.GetIno())}, 1)
		if pErr != nil {
			return nil, nil, fmt.Errorf("failed to encode chunk prefix for inode %d: %w", childInode.Row.GetIno(), pErr)
		}
		chunkMsgs, err := v.scanSQLiteRowsLocked(ctx, tx, "objectfs.v1alpha1.FileChunk", prefixBytes)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to scan chunk rows for inode %d: %w", childInode.Row.GetIno(), err)
		}

		if len(dataCopy) <= int(v.maxInlineLen) {
			childInode.InlineData = append([]byte(nil), dataCopy...)
			childInode.Chunks = nil
			childInode.DirtyChunks = nil

			for _, msg := range chunkMsgs {
				c := msg.(*pb.FileChunk)
				if _, err := tx.Delete(ctx, &pb.FileChunk{Ino: proto.Uint64(childInode.Row.GetIno()), Index: proto.Uint32(c.GetIndex())}); err != nil {
					return nil, nil, fmt.Errorf("failed to delete old FileChunk: %w", err)
				}
			}
			if len(dataCopy) > 0 {
				if _, err := tx.Insert(ctx, &pb.FileChunk{Ino: proto.Uint64(childInode.Row.GetIno()), Index: proto.Uint32(0), InlineData: append([]byte(nil), dataCopy...)}); err != nil {
					return nil, nil, fmt.Errorf("failed to log inline FileChunk: %w", err)
				}
			}
		} else {
			childInode.InlineData = nil
			childInode.Chunks = make(map[uint32]CachedChunk)
			childInode.DirtyChunks = nil

			blobsMap := make(map[[32]byte]blob.ByteStream)
			cs := int(effectiveChunkSize)
			numChunks := (len(dataCopy) + cs - 1) / cs
			for i := 0; i < numChunks; i++ {
				start := i * cs
				end := (i + 1) * cs
				if end > len(dataCopy) {
					end = len(dataCopy)
				}
				cBytes := make([]byte, end-start)
				copy(cBytes, dataCopy[start:end])
				digest := sha256.Sum256(cBytes)
				childInode.Chunks[uint32(i)] = CachedChunk{Sha256: digest}
				blobsMap[digest] = blob.NewByteStreamFromBytes(cBytes)
			}

			packTimeUnixNano, err := v.putBlobs(ctx, blobsMap)
			if err != nil {
				return nil, nil, fmt.Errorf("failed to upload blobs: %w", err)
			}

			for _, msg := range chunkMsgs {
				c := msg.(*pb.FileChunk)
				if _, stillPresent := childInode.Chunks[c.GetIndex()]; !stillPresent {
					if _, err := tx.Delete(ctx, &pb.FileChunk{Ino: proto.Uint64(childInode.Row.GetIno()), Index: proto.Uint32(c.GetIndex())}); err != nil {
						return nil, nil, fmt.Errorf("failed to delete old FileChunk: %w", err)
					}
				}
			}
			for i, chunk := range childInode.Chunks {
				if _, err := tx.Insert(ctx, &pb.FileChunk{
					Ino:              proto.Uint64(childInode.Row.GetIno()),
					Index:            proto.Uint32(i),
					Sha256:           sha256Bytes(chunk.Sha256),
					PackTimeUnixNano: packTimeUnixNano,
				}); err != nil {
					return nil, nil, fmt.Errorf("failed to log FileChunk: %w", err)
				}
			}
		}

		if _, err := tx.Update(ctx, childInode.Row); err != nil {
			return nil, nil, fmt.Errorf("failed to log child inode update: %w", err)
		}
		if _, err := tx.Update(ctx, parentInode.Row); err != nil {
			return nil, nil, fmt.Errorf("failed to log parent inode update: %w", err)
		}

		commitSeq, err := v.commitTxLocked(ctx, tx)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to commit overwrite file transaction: %w", err)
		}
		v.bumpInodeContentGenerationLocked(childInode.Row.GetIno())

		waitFn := v.makeMetadataWaitFn(commitSeq)

		attr := v.toEntryAttr(childInode.Row, name, childInode.RedirectURL)
		v.broadcaster.Broadcast(v.volumeID, &pb.WatchVolumeResponse{
			EventType:      pb.WatchEventType_EVENT_MODIFIED,
			Attr:           attr,
			Inode:          childInode.Row.GetIno(),
			ParentInode:    parentInodeID,
			Name:           name,
			StreamPosition: commitSeq,
		})
		return attr, waitFn, nil
	}

	childInodeID := v.allocInode(tx)

	parentInode.mutate(func(row *pb.Inode) {
		row.Mtime = timestamppb.New(now)
		row.Ctime = timestamppb.New(now)
	})

	effectiveChunkSize := v.chunkSize
	if effectiveChunkSize == 0 {
		effectiveChunkSize = 64 * 1024
	}

	childInode := &CachedInode{
		Row: &pb.Inode{
			Ino:           proto.Uint64(childInodeID),
			Mode:          mode,
			Size:          int64(len(dataCopy)),
			Mtime:         timestamppb.New(now),
			Atime:         timestamppb.New(now),
			Ctime:         timestamppb.New(now),
			Uid:           uid,
			Gid:           gid,
			IsDir:         false,
			Nlink:         1,
			ChunkSize:     effectiveChunkSize,
			Rdev:          rdev,
			ContentSha256: contentSHA,
			XattrCount:    proto.Uint32(0),
		},
	}

	if fileType == syscall.S_IFREG {
		if len(dataCopy) <= int(v.maxInlineLen) {
			childInode.InlineData = append([]byte(nil), dataCopy...)

			if len(dataCopy) > 0 {
				if _, err := tx.Insert(ctx, &pb.FileChunk{Ino: proto.Uint64(childInodeID), Index: proto.Uint32(0), InlineData: append([]byte(nil), dataCopy...)}); err != nil {
					return nil, nil, fmt.Errorf("failed to log inline FileChunk: %w", err)
				}
			}
		} else {
			childInode.Chunks = make(map[uint32]CachedChunk)

			blobsMap := make(map[[32]byte]blob.ByteStream)
			cs := int(effectiveChunkSize)
			numChunks := (len(dataCopy) + cs - 1) / cs
			for i := 0; i < numChunks; i++ {
				start := i * cs
				end := (i + 1) * cs
				if end > len(dataCopy) {
					end = len(dataCopy)
				}
				cBytes := make([]byte, end-start)
				copy(cBytes, dataCopy[start:end])
				digest := sha256.Sum256(cBytes)
				childInode.Chunks[uint32(i)] = CachedChunk{Sha256: digest}
				blobsMap[digest] = blob.NewByteStreamFromBytes(cBytes)
			}

			packTimeUnixNano, err := v.putBlobs(ctx, blobsMap)
			if err != nil {
				return nil, nil, fmt.Errorf("failed to upload blobs: %w", err)
			}

			for i, chunk := range childInode.Chunks {
				if _, err := tx.Insert(ctx, &pb.FileChunk{
					Ino:              proto.Uint64(childInodeID),
					Index:            proto.Uint32(i),
					Sha256:           sha256Bytes(chunk.Sha256),
					PackTimeUnixNano: packTimeUnixNano,
				}); err != nil {
					return nil, nil, fmt.Errorf("failed to log FileChunk: %w", err)
				}
			}
		}
	}

	if _, err := tx.Insert(ctx, childInode.Row); err != nil {
		return nil, nil, fmt.Errorf("failed to log child inode creation: %w", err)
	}

	dirEntryMsg := &pb.DirEntry{
		ParentIno: proto.Uint64(parentInodeID),
		Name:      proto.String(name),
		Ino:       childInodeID,
		IsDir:     false,
		Mode:      mode,
		RequestId: requestID,
	}
	if _, err := tx.Insert(ctx, dirEntryMsg); err != nil {
		return nil, nil, fmt.Errorf("failed to log directory entry: %w", err)
	}

	if _, err := tx.Update(ctx, parentInode.Row); err != nil {
		return nil, nil, fmt.Errorf("failed to log parent inode update: %w", err)
	}
	commitSeq, err := v.commitTxLocked(ctx, tx)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to commit create file transaction: %w", err)
	}

	waitFn := v.makeMetadataWaitFn(commitSeq)

	attr := v.toEntryAttr(childInode.Row, name, "")
	v.broadcaster.Broadcast(v.volumeID, &pb.WatchVolumeResponse{
		EventType:      pb.WatchEventType_EVENT_CREATED,
		Attr:           attr,
		Inode:          childInodeID,
		ParentInode:    parentInodeID,
		Name:           name,
		StreamPosition: commitSeq,
	})

	return attr, waitFn, nil
}

func (v *Volume) Symlink(ctx context.Context, request *pb.SymlinkRequest) (*pb.EntryAttr, error) {
	parentInodeID := request.GetParentInode()
	name := request.GetName()
	target := request.GetTarget()
	uid := request.GetUid()
	gid := request.GetGid()
	requestID := request.GetRequestId()

	if len(name) > MaxNameLength {
		return nil, fmt.Errorf("symlink name %q exceeds maximum length: %w", name, syscall.ENAMETOOLONG)
	}

	attr, waitFn, err := func() (*pb.EntryAttr, func(context.Context) error, error) {
		if err := v.rejectMutation(); err != nil {
			return nil, nil, err
		}
		v.mu.Lock()
		defer v.mu.Unlock()

		tx := v.beginTxLocked("Symlink")

		if err := v.checkBackpressureLocked(ctx); err != nil {
			return nil, nil, err
		}

		parentInodeID = v.normalizeInodeID(parentInodeID)
		if name == "" || name == "." || name == ".." {
			return nil, nil, fmt.Errorf("invalid symlink name %q: %w", name, syscall.EINVAL)
		}

		parentInode, err := v.getOrLoadInodeLocked(ctx, tx, parentInodeID)
		if err != nil {
			return nil, nil, err
		}
		if !parentInode.Row.GetIsDir() {
			return nil, nil, fmt.Errorf("parent inode %d is not a directory: %w", parentInodeID, syscall.ENOTDIR)
		}

		existingEntry, ok, err := v.getDirEntrySQLiteLocked(ctx, tx, parentInodeID, name)
		if err != nil {
			return nil, nil, err
		}
		if ok {
			if dirEntryCreatedByRequest(existingEntry, requestID, syscall.S_IFLNK) {
				attr, err := v.toEntryAttrLocked(ctx, tx, existingEntry.GetIno(), name)
				return attr, v.makeMetadataWaitFn(v.lastCommitSeq.Load()), err
			}
			return nil, nil, fmt.Errorf("entry %q already exists: %w", name, syscall.EEXIST)
		}

		mode := uint32(0777 | syscall.S_IFLNK)
		if (parentInode.Row.GetMode() & 02000) != 0 {
			gid = parentInode.Row.GetGid()
		}

		now := time.Now()
		childInodeID := v.allocInode(tx)
		parentInode.mutate(func(row *pb.Inode) {
			row.Mtime = timestamppb.New(now)
			row.Ctime = timestamppb.New(now)
		})

		childInode := &CachedInode{
			Row: &pb.Inode{
				Ino:           proto.Uint64(childInodeID),
				Mode:          mode,
				Size:          int64(len(target)),
				Mtime:         timestamppb.New(now),
				Atime:         timestamppb.New(now),
				Ctime:         timestamppb.New(now),
				Uid:           uid,
				Gid:           gid,
				IsDir:         false,
				Nlink:         1,
				SymlinkTarget: target,
				XattrCount:    proto.Uint32(0),
			},
		}

		if _, err := tx.Insert(ctx, childInode.Row); err != nil {
			return nil, nil, fmt.Errorf("failed to log symlink inode creation: %w", err)
		}

		dirEntryMsg := &pb.DirEntry{
			ParentIno: proto.Uint64(parentInodeID),
			Name:      proto.String(name),
			Ino:       childInodeID,
			IsDir:     false,
			Mode:      mode,
			RequestId: requestID,
		}
		if _, err := tx.Insert(ctx, dirEntryMsg); err != nil {
			return nil, nil, fmt.Errorf("failed to log directory entry: %w", err)
		}

		if _, err := tx.Update(ctx, parentInode.Row); err != nil {
			return nil, nil, fmt.Errorf("failed to log parent inode update: %w", err)
		}

		commitSeq, err := v.commitTxLocked(ctx, tx)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to commit symlink transaction: %w", err)
		}

		waitFn := v.makeMetadataWaitFn(commitSeq)

		attr := v.toEntryAttr(childInode.Row, name, "")
		v.broadcaster.Broadcast(v.volumeID, &pb.WatchVolumeResponse{
			EventType:      pb.WatchEventType_EVENT_CREATED,
			Attr:           attr,
			Inode:          childInodeID,
			ParentInode:    parentInodeID,
			Name:           name,
			StreamPosition: commitSeq,
		})
		return attr, waitFn, nil
	}()
	if err != nil {
		return nil, err
	}
	if waitFn != nil {
		if err := waitFn(ctx); err != nil {
			return nil, err
		}
	}
	return attr, nil
}

func (v *Volume) Readlink(ctx context.Context, inodeID uint64) (string, error) {
	v.mu.RLock()
	defer v.mu.RUnlock()

	inodeID = v.normalizeInodeID(inodeID)
	node, err := v.getOrLoadInodeLocked(ctx, nil, inodeID)
	if err != nil {
		return "", err
	}
	if (node.Row.GetMode()&syscall.S_IFMT) != syscall.S_IFLNK && node.Row.GetSymlinkTarget() == "" {
		return "", syscall.EINVAL
	}
	return node.Row.GetSymlinkTarget(), nil
}

func (v *Volume) Link(ctx context.Context, request *pb.LinkRequest) (*pb.EntryAttr, error) {
	oldInodeID := request.GetOldInode()
	newParentInodeID := request.GetNewParentInode()
	newName := request.GetNewName()
	requestID := request.GetRequestId()

	if len(newName) > MaxNameLength {
		return nil, fmt.Errorf("link name %q exceeds maximum length: %w", newName, syscall.ENAMETOOLONG)
	}

	attr, waitFn, err := func() (*pb.EntryAttr, func(context.Context) error, error) {
		if err := v.rejectMutation(); err != nil {
			return nil, nil, err
		}
		v.mu.Lock()
		defer v.mu.Unlock()

		tx := v.beginTxLocked("Link")

		if err := v.checkBackpressureLocked(ctx); err != nil {
			return nil, nil, err
		}

		oldInodeID = v.normalizeInodeID(oldInodeID)
		newParentInodeID = v.normalizeInodeID(newParentInodeID)

		if newName == "" || newName == "." || newName == ".." {
			return nil, nil, fmt.Errorf("invalid link name %q: %w", newName, syscall.EINVAL)
		}

		oldNode, err := v.getOrLoadInodeLocked(ctx, tx, oldInodeID)
		if err != nil {
			return nil, nil, err
		}
		if oldNode.Row.GetIsDir() || (oldNode.Row.GetMode()&syscall.S_IFMT) == syscall.S_IFDIR {
			return nil, nil, syscall.EPERM // POSIX: directories cannot be hard-linked
		}

		newParentInode, err := v.getOrLoadInodeLocked(ctx, tx, newParentInodeID)
		if err != nil {
			return nil, nil, err
		}
		if !newParentInode.Row.GetIsDir() {
			return nil, nil, fmt.Errorf("parent inode %d is not a directory: %w", newParentInodeID, syscall.ENOTDIR)
		}

		existingEntry, ok, err := v.getDirEntrySQLiteLocked(ctx, tx, newParentInodeID, newName)
		if err != nil {
			return nil, nil, err
		}
		if ok {
			if dirEntryCreatedByRequest(existingEntry, requestID, oldNode.Row.GetMode()&syscall.S_IFMT) && existingEntry.GetIno() == oldNode.Row.GetIno() {
				return v.toEntryAttr(oldNode.Row, newName, oldNode.RedirectURL), v.makeMetadataWaitFn(v.lastCommitSeq.Load()), nil
			}
			return nil, nil, fmt.Errorf("entry %q already exists: %w", newName, syscall.EEXIST)
		}

		now := time.Now()
		oldNode.mutate(func(row *pb.Inode) {
			if row.GetNlink() == 0 {
				row.Nlink = 1
			}
			row.Nlink++
			row.Ctime = timestamppb.New(now)
		})

		newParentInode.mutate(func(row *pb.Inode) {
			row.Mtime = timestamppb.New(now)
			row.Ctime = timestamppb.New(now)
		})

		if _, err := tx.Update(ctx, oldNode.Row); err != nil {
			return nil, nil, fmt.Errorf("failed to log linked inode update: %w", err)
		}

		dirEntryMsg := &pb.DirEntry{
			ParentIno: proto.Uint64(newParentInodeID),
			Name:      proto.String(newName),
			Ino:       oldNode.Row.GetIno(),
			IsDir:     false,
			Mode:      oldNode.Row.GetMode(),
			RequestId: requestID,
		}
		if _, err := tx.Insert(ctx, dirEntryMsg); err != nil {
			return nil, nil, fmt.Errorf("failed to log directory entry: %w", err)
		}

		if _, err := tx.Update(ctx, newParentInode.Row); err != nil {
			return nil, nil, fmt.Errorf("failed to log parent inode update: %w", err)
		}

		commitSeq, err := v.commitTxLocked(ctx, tx)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to commit link transaction: %w", err)
		}

		waitFn := v.makeMetadataWaitFn(commitSeq)

		attr := v.toEntryAttr(oldNode.Row, newName, "")
		v.broadcaster.Broadcast(v.volumeID, &pb.WatchVolumeResponse{
			EventType:      pb.WatchEventType_EVENT_CREATED,
			Attr:           attr,
			Inode:          oldNode.Row.GetIno(),
			ParentInode:    newParentInodeID,
			Name:           newName,
			StreamPosition: commitSeq,
		})
		return attr, waitFn, nil
	}()
	if err != nil {
		return nil, err
	}
	if waitFn != nil {
		if err := waitFn(ctx); err != nil {
			return nil, err
		}
	}
	return attr, nil
}

func (v *Volume) ReadFile(ctx context.Context, inodeID uint64, offset, length int64) ([]byte, int64, string, error) {
	if inodeID == 0 {
		v.mu.RLock()
		inodeID = v.rootInodeID
		v.mu.RUnlock()
	}

	v.mu.RLock()
	node, err := v.getOrLoadInodeLocked(ctx, nil, inodeID)
	v.mu.RUnlock()
	if err != nil {
		return nil, 0, "", err
	}

	if node.Row.GetIsDir() {
		return nil, 0, "", fmt.Errorf("cannot read directory as file: %w", syscall.EISDIR)
	}

	total := node.Row.GetSize()
	if node.RedirectURL != "" && length > v.maxInlineLen {
		return nil, total, node.RedirectURL, nil
	}

	if offset >= total || total == 0 {
		return []byte{}, total, "", nil
	}

	end := offset + length
	if length <= 0 || end > total {
		end = total
	}
	readLen := end - offset

	v.mu.Lock()

	if len(node.InlineData) > 0 {
		res := make([]byte, readLen)
		if offset < int64(len(node.InlineData)) {
			copyEnd := end
			if copyEnd > int64(len(node.InlineData)) {
				copyEnd = int64(len(node.InlineData))
			}
			copy(res, node.InlineData[offset:copyEnd])
		}
		v.mu.Unlock()
		return res, total, "", nil
	}

	if node.Row.GetChunkSize() > 0 || len(node.Chunks) > 0 {
		if err := v.ensureInodeChunksLoadedLocked(ctx, nil, node); err != nil {
			v.mu.Unlock()
			return nil, 0, "", fmt.Errorf("read inode %d chunks load: %w", node.Row.GetIno(), err)
		}
		cs := int64(node.Row.GetChunkSize())
		if cs == 0 {
			cs = int64(v.chunkSize)
			if cs == 0 {
				cs = 64 * 1024
			}
		}
		startChunk := int(offset / cs)
		endChunk := int((end - 1) / cs)
		numChunks := endChunk - startChunk + 1

		type chunkPlan struct {
			idx   int
			data  []byte
			chunk CachedChunk
		}
		plans := make([]chunkPlan, numChunks)

		for i := startChunk; i <= endChunk; i++ {
			pIdx := i - startChunk
			plans[pIdx].idx = i

			data, chunk, err := v.resolveChunkSourceLocked(ctx, nil, node, i)
			if err != nil {
				v.mu.Unlock()
				return nil, 0, "", err
			}
			plans[pIdx].data = data
			plans[pIdx].chunk = chunk
		}

		ino := node.Row.GetIno()
		blobStore := v.blobStore
		v.mu.Unlock()

		var missingCount int
		for _, p := range plans {
			if p.chunk.hasSha256() && p.data == nil {
				missingCount++
			}
		}

		if missingCount > 0 {
			var wg sync.WaitGroup
			sem := make(chan struct{}, 16)
			var firstErr error
			var errOnce sync.Once

			fetchCtx, fetchCancel := context.WithCancel(ctx)
			defer fetchCancel()

			// Goroutines write to disjoint indices (plan.data) and plans is read only after wg.Wait(); safe without a mutex.
			for pIdx := range plans {
				plan := &plans[pIdx]
				if !plan.chunk.hasSha256() || plan.data != nil {
					continue
				}

				if fetchCtx.Err() != nil {
					break
				}

				wg.Add(1)
				sem <- struct{}{}
				go func(p *chunkPlan) {
					defer func() {
						<-sem
						wg.Done()
					}()

					if fetchCtx.Err() != nil {
						return
					}

					stream, err := blobStore.GetBlobByPackTime(fetchCtx, v.volumeID, p.chunk.Sha256, p.chunk.PackTimeUnixNano)
					if err != nil {
						errOnce.Do(func() {
							firstErr = fmt.Errorf("read chunk: inode %d chunk %d sha %x: %w", ino, p.idx, p.chunk.Sha256, err)
							fetchCancel()
						})
						return
					}

					data, err := io.ReadAll(stream)
					if cErr := stream.Close(); cErr != nil && err == nil {
						err = cErr
					}
					if err != nil {
						errOnce.Do(func() {
							firstErr = fmt.Errorf("read chunk: inode %d chunk %d sha %x read: %w", ino, p.idx, p.chunk.Sha256, err)
							fetchCancel()
						})
						return
					}
					p.data = data
				}(plan)
			}
			wg.Wait()

			if firstErr != nil {
				return nil, 0, "", firstErr
			}
			if err := ctx.Err(); err != nil {
				return nil, 0, "", err
			}
		}

		res := make([]byte, readLen)
		for i := startChunk; i <= endChunk; i++ {
			chunkData := plans[i-startChunk].data
			chunkLen := cs
			if int64(i+1)*cs > total {
				chunkLen = total - int64(i)*cs
			}
			chunkStart := int64(i) * cs
			rStart := offset - chunkStart
			if rStart < 0 {
				rStart = 0
			}
			rEnd := end - chunkStart
			if rEnd > chunkLen {
				rEnd = chunkLen
			}
			if rEnd > rStart {
				outOffset := chunkStart + rStart - offset
				validEnd := rEnd
				if validEnd > int64(len(chunkData)) {
					validEnd = int64(len(chunkData))
				}
				if validEnd > rStart {
					copy(res[outOffset:outOffset+(validEnd-rStart)], chunkData[rStart:validEnd])
				}
			}
		}
		return res, total, "", nil
	}

	if node.Data == nil {
		v.mu.Unlock()
		return make([]byte, readLen), total, "", nil
	}

	if _, err := node.Data.Seek(offset, io.SeekStart); err != nil {
		v.mu.Unlock()
		return nil, 0, "", fmt.Errorf("seek inode %d data at %d: %w", node.Row.GetIno(), offset, err)
	}
	res := make([]byte, readLen)
	n, err := io.ReadFull(node.Data, res)
	v.mu.Unlock()
	if err != nil && err != io.EOF && err != io.ErrUnexpectedEOF {
		return nil, 0, "", fmt.Errorf("failed to read node data: %w", err)
	}
	return res[:n], total, "", nil
}

func (v *Volume) GetManifest(ctx context.Context, inodeID uint64) (*pb.GetManifestResponse, error) {
	if inodeID == 0 {
		v.mu.RLock()
		inodeID = v.rootInodeID
		v.mu.RUnlock()
	}

	v.mu.RLock()
	node, err := v.getOrLoadInodeLocked(ctx, nil, inodeID)
	v.mu.RUnlock()
	if err != nil {
		return nil, err
	}

	if node.Row.GetIsDir() {
		return nil, fmt.Errorf("cannot get manifest for directory: %w", syscall.EISDIR)
	}

	total := node.Row.GetSize()
	cs := uint32(node.Row.GetChunkSize())
	if cs == 0 {
		cs = uint32(v.chunkSize)
		if cs == 0 {
			cs = 64 * 1024
		}
	}

	v.mu.Lock()
	defer v.mu.Unlock()

	var inlineData []byte
	if len(node.InlineData) > 0 {
		inlineData = make([]byte, len(node.InlineData))
		copy(inlineData, node.InlineData)
	}

	if err := v.ensureInodeChunksLoadedLocked(ctx, nil, node); err != nil {
		return nil, fmt.Errorf("manifest inode %d chunks load: %w", node.Row.GetIno(), err)
	}

	var chunkSHAs [][]byte
	var chunkPackTimes []int64
	if total > 0 && len(inlineData) == 0 {
		numChunks := int((total + int64(cs) - 1) / int64(cs))
		chunkSHAs = make([][]byte, numChunks)
		chunkPackTimes = make([]int64, numChunks)
		for i := 0; i < numChunks; i++ {
			if chunk, ok := node.Chunks[uint32(i)]; ok && chunk.hasSha256() {
				chunkSHAs[i] = sha256Bytes(chunk.Sha256)
				chunkPackTimes[i] = chunk.PackTimeUnixNano
			} else if i == 0 && numChunks == 1 && len(node.Chunks) == 0 {
				digest, ok, err := sha256FromBytes(node.Row.GetContentSha256())
				if err != nil {
					return nil, fmt.Errorf("manifest inode %d content_sha256: %w", node.Row.GetIno(), err)
				}
				if ok {
					chunkSHAs[0] = sha256Bytes(digest)
				}
			}
		}
	}

	return &pb.GetManifestResponse{
		Inode:                 node.Row.GetIno(),
		ChunkSize:             cs,
		TotalSize:             total,
		ChunkSha256:           chunkSHAs,
		ChunkPackTimeUnixNano: chunkPackTimes,
		InlineData:            inlineData,
	}, nil
}

func (v *Volume) scratchPackPath(packID uint64) string {
	return filepath.Join(v.stagingDir, fmt.Sprintf("pack-%016x.pack", packID))
}

func (v *Volume) sealedPackPath(packKey string) string {
	return filepath.Join(v.stagingDir, path.Base(packKey))
}

func (v *Volume) packPathLocked(packID uint64) string {
	if info, ok := v.packs[packID]; ok && info != nil && info.key != "" {
		return v.sealedPackPath(info.key)
	}
	return v.scratchPackPath(packID)
}

// closeStagingPacksLocked closes open pack file descriptors, cleans up blobStore
// registrations, and removes pack files that are not durable for blobDurability
// while preserving durable sealed "<first>-<last>-<hash>.pack" files on disk for
// recovery on next open. Requires v.stagingMu held.
func (v *Volume) closeStagingPacksLocked(ctx context.Context, blobDurability pb.BlobDurability) {
	if v.activePack != nil {
		errutil.CloseAndLog(v.activePack, "active scratch pack")
		v.activePack = nil
	}
	uploadedKeys := make(map[string]bool)
	for _, info := range v.packs {
		if info != nil && info.key != "" && info.state == packUploaded {
			uploadedKeys[info.key] = true
		}
	}
	for packID, info := range v.packs {
		if info == nil {
			continue
		}
		if info.unuploadedBytes > 0 {
			v.subtractUnuploadedPackBytesLocked(info.unuploadedBytes)
			info.unuploadedBytes = 0
		}
		if info.state == packUploaded && info.pack != nil && v.server != nil {
			v.server.subLocalPackCacheBytes(ctx, info.pack.ByteSize())
		}
		wasOpen := info.openKey != ""
		if info.openKey != "" {
			v.blobStore.RemoveLocalOnlyPack(info.openKey)
			info.openKey = ""
		}
		if info.key != "" {
			if uploadedKeys[info.key] {
				v.blobStore.UnregisterLocalPack(info.key)
			} else {
				v.blobStore.RemoveLocalOnlyPack(info.key)
			}
		}
		if info.pack != nil {
			errutil.CloseAndLog(info.pack, "staged pack")
		}
		preserveFile := (blobDurability == pb.BlobDurability_BLOB_DURABILITY_LOCAL && (info.key != "" || wasOpen)) ||
			(info.key != "" && uploadedKeys[info.key])
		if !preserveFile {
			packPath := v.packPathLocked(packID)
			if removeErr := os.Remove(packPath); removeErr != nil && !os.IsNotExist(removeErr) {
				scoped.Log(ctx).Error(removeErr, "failed removing non-durable pack file", "volume", v.volumeID, "path", packPath)
			}
		}
	}
	v.packs = make(map[uint64]*packInfo)
}

func isScratchPackFileName(fileName string) bool {
	return strings.HasPrefix(fileName, "pack-") && strings.HasSuffix(fileName, ".pack")
}

func (v *Volume) removeStagingFileAndLog(ctx context.Context, path, message string) {
	if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
		scoped.Log(ctx).Error(err, message, "volume", v.volumeID, "path", path)
	}
}

// recoverUnsealedLocalPack seals a non-empty unsealed scratch pack on disk,
// fsyncs it, hashes it, renames it to its deterministic "<first>-<last>-<hash>.pack"
// name, and fsyncs the staging directory. Empty or header-corrupt scratch files
// are removed and return (nil, "", time.Time{}, false, nil).
func (v *Volume) recoverUnsealedLocalPack(ctx context.Context, entryPath string) (*blob.IncrementalPack, string, time.Time, bool, error) {
	pack, recoverErr := blob.RecoverUnsealedIncrementalPack(ctx, entryPath)
	if recoverErr != nil {
		scoped.Log(ctx).Error(recoverErr, "removing unreadable or corrupt unsealed local pack on volume open", "volume", v.volumeID, "path", entryPath)
		v.removeStagingFileAndLog(ctx, entryPath, "failed removing corrupt unsealed local pack")
		return nil, "", time.Time{}, false, nil
	}
	if pack == nil {
		v.removeStagingFileAndLog(ctx, entryPath, "failed removing empty unsealed local pack")
		return nil, "", time.Time{}, false, nil
	}
	keepOpen := false
	defer func() {
		if !keepOpen {
			errutil.CloseAndLog(pack, "recovered unsealed local pack")
		}
	}()

	recoveredAt := v.now()
	if recoveredAt.UnixNano() < 0 {
		return nil, "", time.Time{}, false, fmt.Errorf("recovery time %v must not precede the Unix epoch", recoveredAt)
	}
	if err := pack.Sync(); err != nil {
		return nil, "", time.Time{}, false, fmt.Errorf("failed syncing recovered unsealed pack %s: %w", entryPath, err)
	}
	hashFile, packHash, err := openAndHashPackFile(entryPath)
	if err != nil {
		return nil, "", time.Time{}, false, err
	}
	errutil.CloseAndLog(hashFile, "recovered pack file")

	packKey := blob.PackKey(v.volumeID, recoveredAt, recoveredAt, packHash)
	sealedPath := v.sealedPackPath(packKey)
	if err := os.Rename(entryPath, sealedPath); err != nil {
		return nil, "", time.Time{}, false, fmt.Errorf("failed renaming recovered unsealed pack %s to %s: %w", entryPath, sealedPath, err)
	}
	if err := syncDirectory(v.stagingDir); err != nil {
		return nil, "", time.Time{}, false, fmt.Errorf("failed syncing staging directory %s after unsealed pack recovery: %w", v.stagingDir, err)
	}
	keepOpen = true
	return pack, packKey, recoveredAt, true, nil
}

// registerRecoveredPackLocked indexes a recovered local pack under v.packs and
// v.blobStore, accounting for staging budgets or cache bytes. Returns the packID
// and true when the pack should be enqueued for LOCAL background upload.
// Requires v.stagingMu held.
func (v *Volume) registerRecoveredPackLocked(ctx context.Context, pack *blob.IncrementalPack, packKey string, sealedAt time.Time, isLocalDurability bool, recoveredKeys map[string]struct{}, logMessage string) (uint64, bool) {
	if _, duplicate := recoveredKeys[packKey]; duplicate {
		errutil.CloseAndLog(pack, "duplicate recovered local pack")
		return 0, false
	}
	recoveredKeys[packKey] = struct{}{}
	v.nextPackID++
	packID := v.nextPackID
	state := packUploaded
	if isLocalDurability {
		state = packNotStarted
	}
	info := &packInfo{
		pack:            pack,
		state:           state,
		key:             packKey,
		sealedAt:        sealedAt,
		directorySynced: true,
		localDurable:    isLocalDurability,
	}
	v.packs[packID] = info
	v.blobStore.RegisterLocalPack(packKey, pack.Entries(), pack)
	if isLocalDurability {
		v.reconcilePackUnuploadedBytesLocked(info)
	} else if v.server != nil {
		v.server.addLocalPackCacheBytes(pack.ByteSize())
	}
	scoped.Log(ctx).Info(logMessage, "volume", v.volumeID, "pack", packKey, "bytes", pack.ByteSize(), "entries", pack.Count())
	return packID, isLocalDurability
}

// recoverStagingDirLocked prepares v.stagingDir on volume open: ephemeral NONE
// volumes start with an empty directory; OBJECT_STORE volumes remove unsealed
// scratch/temp files and recover sealed "<first>-<last>-<hash>.pack" files for
// cached local reads; LOCAL volumes additionally recover non-empty unsealed
// "pack-*.pack" files (sealing, fsyncing, renaming, registering, and queuing
// them for background upload) while deleting empty/temp files.
// Requires v.stagingMu held.
func (v *Volume) recoverStagingDirLocked(ctx context.Context) error {
	if v.effective.blobDurability == pb.BlobDurability_BLOB_DURABILITY_NONE {
		return v.resetStagingDirLocked(ctx)
	}
	if err := os.MkdirAll(v.stagingDir, 0755); err != nil {
		return fmt.Errorf("failed creating staging directory %s: %w", v.stagingDir, err)
	}
	entries, err := os.ReadDir(v.stagingDir)
	if err != nil {
		return fmt.Errorf("failed reading staging directory %s: %w", v.stagingDir, err)
	}
	isLocalDurability := v.effective.blobDurability == pb.BlobDurability_BLOB_DURABILITY_LOCAL
	recoveredKeys := make(map[string]struct{})
	var recoveredLocalPackIDs []uint64
	for _, entry := range entries {
		name := entry.Name()
		entryPath := filepath.Join(v.stagingDir, name)
		if entry.IsDir() {
			if removeErr := os.RemoveAll(entryPath); removeErr != nil && !os.IsNotExist(removeErr) {
				scoped.Log(ctx).Error(removeErr, "failed removing unexpected staging subdirectory", "volume", v.volumeID, "path", entryPath)
			}
			continue
		}
		first, last, expectedHash, ok := blob.ParsePackFileName(name)
		if !ok || name != blob.PackFileName(time.Unix(0, first), time.Unix(0, last), expectedHash) {
			if isLocalDurability && isScratchPackFileName(name) {
				pack, packKey, recoveredAt, recovered, recoverErr := v.recoverUnsealedLocalPack(ctx, entryPath)
				if recoverErr != nil {
					return recoverErr
				}
				if recovered {
					if packID, enqueue := v.registerRecoveredPackLocked(ctx, pack, packKey, recoveredAt, isLocalDurability, recoveredKeys, "recovered unsealed local pack"); enqueue {
						recoveredLocalPackIDs = append(recoveredLocalPackIDs, packID)
					}
				}
				continue
			}
			v.removeStagingFileAndLog(ctx, entryPath, "failed removing unsealed staging file")
			continue
		}
		pack, openErr := blob.OpenSealedIncrementalPack(entryPath, expectedHash)
		if openErr != nil {
			scoped.Log(ctx).Error(openErr, "skipping corrupt or mismatched sealed pack on volume open", "volume", v.volumeID, "path", entryPath)
			continue
		}
		packKey := blob.PackKey(v.volumeID, time.Unix(0, first), time.Unix(0, last), expectedHash)
		if packID, enqueue := v.registerRecoveredPackLocked(ctx, pack, packKey, time.Unix(0, last), isLocalDurability, recoveredKeys, "recovered sealed local pack"); enqueue {
			recoveredLocalPackIDs = append(recoveredLocalPackIDs, packID)
		}
	}
	for _, packID := range recoveredLocalPackIDs {
		v.startPackUploadLocked(packID, pb.BlobDurability_BLOB_DURABILITY_LOCAL)
	}
	return nil
}

func (v *Volume) removeStagingDirLocked(ctx context.Context) error {
	if v.activePack != nil {
		errutil.CloseAndLog(v.activePack, "active scratch pack")
		v.activePack = nil
	}
	for packID := range v.packs {
		v.deletePackLocked(ctx, packID)
	}
	v.packs = make(map[uint64]*packInfo)
	if removeErr := os.RemoveAll(v.stagingDir); removeErr != nil && !os.IsNotExist(removeErr) {
		return fmt.Errorf("failed removing staging directory %s: %w", v.stagingDir, removeErr)
	}
	return nil
}

func (v *Volume) resetStagingDirLocked(ctx context.Context) error {
	v.stopOpenPackSealTimerLocked()
	if v.cancelUpload != nil {
		v.cancelUpload()
	}
	v.stagingMu.Unlock()
	v.uploadWaitGroup.Wait()
	v.stagingMu.Lock()

	v.uploadContext, v.cancelUpload = context.WithCancel(context.Background())
	if err := v.removeStagingDirLocked(ctx); err != nil {
		return err
	}
	if mkdirErr := os.MkdirAll(v.stagingDir, 0755); mkdirErr != nil {
		return fmt.Errorf("failed creating staging directory %s: %w", v.stagingDir, mkdirErr)
	}
	return nil
}

func (v *Volume) uploadPackFile(ctx context.Context, packID uint64, blobDurability pb.BlobDurability) (string, error) {
	prepared, err := v.prepareSealedPack(packID, blobDurability)
	if err != nil {
		return "", err
	}
	putContext, cancel := context.WithCancel(ctx)
	defer cancel()
	stopCancel := context.AfterFunc(prepared.closeContext, cancel)
	defer stopCancel()

	pack := prepared.pack
	packStream := blob.NewByteStreamFromFile(prepared.file, pack.ByteSize(), false)

	putContext, releaseDEK, dekErr := v.preparePackDEKForUpload(putContext)
	if dekErr != nil {
		errutil.CloseAndLog(packStream, "failed pack stream")
		return prepared.packKey, fmt.Errorf("failed to resolve encryption key for pack %s: %w", prepared.packKey, dekErr)
	}
	defer releaseDEK()

	uploadStartTime := time.Now()
	if err := v.blobStore.UploadPackFile(putContext, prepared.packKey, packStream); err != nil {
		errutil.CloseAndLog(packStream, "failed pack stream")
		return prepared.packKey, fmt.Errorf("failed to upload sealed pack %s: %w", prepared.packKey, err)
	}
	uploadDuration := time.Since(uploadStartTime)
	if err := packStream.Close(); err != nil {
		scoped.Log(ctx).Error(err, "failed to close pack stream", "volume", v.volumeID, "pack", prepared.packKey)
	}

	v.stagingMu.Lock()
	if v.stagingClosed {
		v.stagingMu.Unlock()
		return prepared.packKey, ErrVolumeStopping
	}
	info, ok := v.packs[packID]
	if !ok || info == nil || info.pack == nil {
		v.stagingMu.Unlock()
		return prepared.packKey, fmt.Errorf("pack %d not found after upload", packID)
	}
	if info.key == "" {
		scratchPath := v.scratchPackPath(packID)
		sealedPath := v.sealedPackPath(prepared.packKey)
		if err := os.Rename(scratchPath, sealedPath); err != nil {
			v.stagingMu.Unlock()
			return prepared.packKey, fmt.Errorf("failed renaming uploaded pack %s to %s: %w", scratchPath, sealedPath, err)
		}
		info.key = prepared.packKey
	}
	v.registerSealedPackInBlobStoreLocked(info, prepared.packKey)
	wasUploaded := info.state == packUploaded
	info.state = packUploaded
	info.uploadError = nil
	v.reconcilePackUnuploadedBytesLocked(info)
	if !wasUploaded && v.server != nil {
		v.server.addLocalPackCacheBytes(pack.ByteSize())
	}
	v.syncCond.Broadcast()
	v.stagingMu.Unlock()

	scoped.Log(ctx).Info("uploaded sealed pack", "volume", v.volumeID, "pack", prepared.packKey, "bytes", pack.ByteSize(), "entries", pack.Count(), "duration", uploadDuration)
	return prepared.packKey, nil
}

func (v *Volume) startPackUploadLocked(packID uint64, blobDurability pb.BlobDurability) {
	info, ok := v.packs[packID]
	if !ok {
		return
	}
	if info.state == packUploading || info.state == packUploaded || info.state == packLocalOnly {
		return
	}
	info.state = packUploading
	uploadContext := v.uploadContext
	var retryWake chan struct{}
	if blobDurability == pb.BlobDurability_BLOB_DURABILITY_LOCAL {
		if info.retryWake == nil {
			info.retryWake = make(chan struct{}, 1)
		}
		retryWake = info.retryWake
	}

	v.uploadWaitGroup.Add(1)
	go func() {
		defer v.uploadWaitGroup.Done()

		if blobDurability == pb.BlobDurability_BLOB_DURABILITY_LOCAL {
			v.runLocalPackUploadLoop(uploadContext, packID, retryWake)
			return
		}

		select {
		case v.uploadSemaphore <- struct{}{}:
		case <-uploadContext.Done():
			v.stagingMu.Lock()
			if info, ok := v.packs[packID]; ok {
				info.state = packNotStarted
			}
			v.syncCond.Broadcast()
			v.stagingMu.Unlock()
			return
		}
		defer func() { <-v.uploadSemaphore }()

		packKey, err := v.uploadPackFile(uploadContext, packID, blobDurability)
		if err == nil {
			return
		}

		v.stagingMu.Lock()
		defer v.stagingMu.Unlock()
		info, ok := v.packs[packID]
		if !ok {
			return
		}
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			info.state = packNotStarted
		} else {
			info.state = packFailed
			if info.uploadError == nil {
				info.uploadError = err
			}
			scoped.Log(uploadContext).Error(err, "background upload failed for pack", "volume", v.volumeID, "pack", packKey, "packID", packID)
		}
		v.syncCond.Broadcast()
	}()
}

func (v *Volume) resetUploadingPackState(packID uint64, newState packState, uploadError error) {
	v.stagingMu.Lock()
	if info, ok := v.packs[packID]; ok && info != nil && info.state == packUploading {
		info.state = newState
		if uploadError != nil {
			info.uploadError = uploadError
		}
	}
	v.syncCond.Broadcast()
	v.stagingMu.Unlock()
}

func (v *Volume) initialLocalUploadBackoff() time.Duration {
	v.stagingMu.Lock()
	backoff := v.localUploadInitialBackoff
	v.stagingMu.Unlock()
	if backoff > 0 {
		return backoff
	}
	return localUploadInitialBackoff
}

// runLocalPackUploadLoop ensures a BLOB_DURABILITY_LOCAL pack is locally durable
// and then uploads it to object storage in the background, retrying failed uploads
// with exponential backoff while keeping the pack locally registered and pinned
// against cache eviction until upload succeeds or uploadContext is cancelled.
func (v *Volume) runLocalPackUploadLoop(uploadContext context.Context, packID uint64, retryWake <-chan struct{}) {
	if err := v.persistLocalPack(uploadContext, packID); err != nil {
		if uploadContext.Err() != nil || errors.Is(err, ErrVolumeStopping) {
			v.resetUploadingPackState(packID, packNotStarted, nil)
		} else {
			v.resetUploadingPackState(packID, packFailed, err)
			scoped.Log(uploadContext).Error(err, "failed persisting local pack before background upload", "volume", v.volumeID, "packID", packID)
		}
		return
	}

	initialBackoff := v.initialLocalUploadBackoff()
	maxBackoff := max(initialBackoff, localUploadMaxBackoff)
	backoff := initialBackoff
	for {
		select {
		case v.uploadSemaphore <- struct{}{}:
		case <-uploadContext.Done():
			v.resetUploadingPackState(packID, packNotStarted, nil)
			return
		}

		packKey, err := v.uploadPackFile(uploadContext, packID, pb.BlobDurability_BLOB_DURABILITY_LOCAL)
		<-v.uploadSemaphore
		if err == nil {
			return
		}

		v.stagingMu.Lock()
		info, ok := v.packs[packID]
		stopLoop := !ok || info == nil || v.stagingClosed || uploadContext.Err() != nil
		if stopLoop {
			if ok && info != nil && info.state == packUploading {
				info.state = packNotStarted
			}
		} else {
			info.uploadError = err
		}
		v.syncCond.Broadcast()
		v.stagingMu.Unlock()
		if stopLoop {
			return
		}

		scoped.Log(uploadContext).Error(err, "background upload failed for local pack; retrying",
			"volume", v.volumeID, "pack", packKey, "packID", packID, "backoff", backoff)

		timer := time.NewTimer(backoff)
		select {
		case <-uploadContext.Done():
			timer.Stop()
			v.resetUploadingPackState(packID, packNotStarted, nil)
			return
		case <-retryWake:
			timer.Stop()
			backoff = initialBackoff
		case <-timer.C:
			backoff = min(backoff*2, maxBackoff)
		}
	}
}

// pendingLocalPackIDsLocked returns sorted pack IDs of all sealed (non-active)
// packs that have not yet reached packUploaded or packLocalOnly.
// Requires v.stagingMu held.
func (v *Volume) pendingLocalPackIDsLocked() []uint64 {
	var packIDs []uint64
	for packID, info := range v.packs {
		if info == nil || info.pack == nil {
			continue
		}
		if v.activePack != nil && packID == v.activePackID {
			continue
		}
		if info.state == packUploaded || info.state == packLocalOnly {
			continue
		}
		packIDs = append(packIDs, packID)
	}
	sort.Slice(packIDs, func(i, j int) bool {
		return packIDs[i] < packIDs[j]
	})
	return packIDs
}

// unuploadedNonePackIDsLocked returns sorted pack IDs of all non-active packs
// on a BLOB_DURABILITY_NONE volume that have not yet reached packUploaded.
// Requires v.stagingMu held.
func (v *Volume) unuploadedNonePackIDsLocked() []uint64 {
	var packIDs []uint64
	for packID, info := range v.packs {
		if info == nil || info.pack == nil {
			continue
		}
		if v.activePack != nil && packID == v.activePackID {
			continue
		}
		if info.state == packUploaded {
			continue
		}
		packIDs = append(packIDs, packID)
	}
	sort.Slice(packIDs, func(i, j int) bool {
		return packIDs[i] < packIDs[j]
	})
	return packIDs
}

// uploadNonePacksForSnapshot seals (if still registering asynchronously) and
// synchronously uploads the given BLOB_DURABILITY_NONE packs to object storage
// so that a published snapshot is self-contained in object storage. On failure
// or context cancellation, unuploaded packs remain packLocalOnly on disk and no
// background retry loop is started.
// Requires v.snapshotMu held and neither v.mu nor v.stagingMu held.
func (v *Volume) uploadNonePacksForSnapshot(ctx context.Context, packIDs []uint64) error {
	if len(packIDs) == 0 {
		return nil
	}

	v.stagingMu.Lock()
	if v.stagingClosed {
		v.stagingMu.Unlock()
		return ErrVolumeStopping
	}
	uploadContext := v.uploadContext
	v.uploadWaitGroup.Add(1)
	v.stagingMu.Unlock()
	defer v.uploadWaitGroup.Done()

	for _, packID := range packIDs {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := uploadContext.Err(); err != nil {
			return err
		}

		if err := v.registerLocalPackFile(ctx, packID); err != nil {
			return fmt.Errorf("failed sealing local pack %d before snapshot: %w", packID, err)
		}

		v.stagingMu.Lock()
		if v.stagingClosed {
			v.stagingMu.Unlock()
			return ErrVolumeStopping
		}
		info, ok := v.packs[packID]
		alreadyUploaded := !ok || info == nil || info.pack == nil || info.state == packUploaded
		v.stagingMu.Unlock()
		if alreadyUploaded {
			continue
		}

		select {
		case v.uploadSemaphore <- struct{}{}:
		case <-ctx.Done():
			return ctx.Err()
		case <-uploadContext.Done():
			return uploadContext.Err()
		}

		_, uploadErr := v.uploadPackFile(ctx, packID, pb.BlobDurability_BLOB_DURABILITY_NONE)
		<-v.uploadSemaphore
		if uploadErr != nil {
			return fmt.Errorf("failed uploading local pack %d before snapshot: %w", packID, uploadErr)
		}
	}
	return nil
}

// waitForLocalPackUploads waits until every pack in packIDs has reached
// packUploaded in object storage (or been evicted after upload), respecting
// ctx cancellation/deadline and volume close.
// Requires no locks held.
func (v *Volume) waitForLocalPackUploads(ctx context.Context, packIDs []uint64) error {
	if len(packIDs) == 0 {
		return nil
	}

	v.stagingMu.Lock()
	if v.stagingClosed {
		v.stagingMu.Unlock()
		return ErrVolumeStopping
	}
	uploadContext := v.uploadContext
	for _, packID := range packIDs {
		info, ok := v.packs[packID]
		if !ok || info == nil || info.pack == nil {
			continue
		}
		if info.state == packNotStarted {
			v.startPackUploadLocked(packID, pb.BlobDurability_BLOB_DURABILITY_LOCAL)
		} else if info.state == packUploading && info.retryWake != nil {
			select {
			case info.retryWake <- struct{}{}:
			default:
			}
		}
	}
	v.stagingMu.Unlock()

	broadcast := func() {
		v.stagingMu.Lock()
		v.syncCond.Broadcast()
		v.stagingMu.Unlock()
	}
	stopContext := context.AfterFunc(ctx, broadcast)
	defer stopContext()
	stopUploadContext := context.AfterFunc(uploadContext, broadcast)
	defer stopUploadContext()

	v.stagingMu.Lock()
	defer v.stagingMu.Unlock()
	for {
		if v.stagingClosed {
			return ErrVolumeStopping
		}
		if err := uploadContext.Err(); err != nil {
			return err
		}
		allUploaded := true
		var lastError error
		for _, packID := range packIDs {
			info, ok := v.packs[packID]
			if !ok || info == nil || info.pack == nil {
				// Evicted packs must have reached packUploaded before eviction.
				continue
			}
			switch info.state {
			case packUploaded, packLocalOnly:
				continue
			case packFailed:
				if info.uploadError != nil {
					return fmt.Errorf("local pack %d upload failed: %w", packID, info.uploadError)
				}
				return fmt.Errorf("local pack %d upload failed", packID)
			case packNotStarted:
				v.startPackUploadLocked(packID, pb.BlobDurability_BLOB_DURABILITY_LOCAL)
				allUploaded = false
			case packUploading:
				allUploaded = false
				if info.uploadError != nil && lastError == nil {
					lastError = info.uploadError
				}
			}
		}
		if allUploaded {
			return nil
		}
		if err := ctx.Err(); err != nil {
			if lastError != nil {
				return fmt.Errorf("waiting for local pack upload: %w (last upload error: %v)", err, lastError)
			}
			return err
		}
		v.syncCond.Wait()
	}
}

func (v *Volume) drainLocalPackUploads(ctx context.Context) error {
	if v.BlobDurability() != pb.BlobDurability_BLOB_DURABILITY_LOCAL {
		return nil
	}
	for {
		v.stagingMu.Lock()
		if v.stagingClosed {
			v.stagingMu.Unlock()
			return nil
		}
		pendingPackIDs := v.pendingLocalPackIDsLocked()
		v.stagingMu.Unlock()
		if len(pendingPackIDs) == 0 {
			return nil
		}
		if err := v.waitForLocalPackUploads(ctx, pendingPackIDs); err != nil {
			return fmt.Errorf("volume %s stop failed to drain local pack uploads: %w", v.volumeID, err)
		}
	}
}

func (v *Volume) addUnuploadedPackBytesLocked(delta int64) {
	v.unuploadedPackBytes += delta
	if v.server != nil {
		v.server.diskLimits.add(delta)
	}
}

func (v *Volume) subtractUnuploadedPackBytesLocked(delta int64) {
	v.unuploadedPackBytes -= delta
	if v.server != nil {
		v.server.diskLimits.subtract(delta)
	}
}

// UnuploadedPackBytes returns the bytes of locally durable packs on this
// volume still awaiting background upload to object storage.
func (v *Volume) UnuploadedPackBytes() int64 {
	v.stagingMu.Lock()
	defer v.stagingMu.Unlock()
	return v.unuploadedPackBytes
}

// reconcilePackUnuploadedBytesLocked keeps info.unuploadedBytes equal to a
// locally durable, not-yet-uploaded pack's accounted disk size.
// Requires v.stagingMu held.
func (v *Volume) reconcilePackUnuploadedBytesLocked(info *packInfo) {
	if info == nil {
		return
	}
	var desired int64
	if !v.stagingClosed && info.state != packUploaded && info.state != packLocalOnly && info.pack != nil {
		if info.localDurable {
			desired = info.pack.ByteSize()
		} else if info.requiresUpload {
			desired = info.openPayloadBytes
		}
		if desired < 0 {
			desired = 0
		}
	}
	delta := desired - info.unuploadedBytes
	if delta == 0 {
		return
	}
	info.unuploadedBytes = desired
	if delta > 0 {
		v.addUnuploadedPackBytesLocked(delta)
	} else {
		v.subtractUnuploadedPackBytesLocked(-delta)
	}
}

func (v *Volume) WriteFile(ctx context.Context, inodeID uint64, offset int64, data []byte) (int64, int64, time.Time, error) {
	bytesWritten, newSize, modifiedTime, _, err := v.writeFileWithPosition(ctx, inodeID, offset, data)
	return bytesWritten, newSize, modifiedTime, err
}

func (v *Volume) writeFileWithPosition(ctx context.Context, inodeID uint64, offset int64, data []byte) (int64, int64, time.Time, uint64, error) {
	v.mu.RLock()
	inodeID = v.normalizeInodeID(inodeID)
	blobDurability := v.effective.blobDurability
	v.mu.RUnlock()
	return v.writeFileDirect(ctx, inodeID, offset, data, blobDurability)
}

func (v *Volume) TruncateFile(ctx context.Context, inodeID uint64, size int64) (*pb.EntryAttr, error) {
	return v.truncateFile(ctx, inodeID, size, false)
}

func (v *Volume) GrowFile(ctx context.Context, inodeID uint64, size int64) (*pb.EntryAttr, error) {
	return v.truncateFile(ctx, inodeID, size, true)
}

func (v *Volume) truncateFile(ctx context.Context, inodeID uint64, size int64, growOnly bool) (*pb.EntryAttr, error) {
	v.mu.RLock()
	inodeID = v.normalizeInodeID(inodeID)
	v.mu.RUnlock()

	var attr *pb.EntryAttr
	err := v.retryWithChunkBlobs(ctx, func(prefetchedBlobs map[[32]byte][]byte) ([]chunkBlobRequest, error) {
		var missing []chunkBlobRequest
		var attemptError error
		attr, missing, attemptError = v.truncateFileAttempt(ctx, inodeID, size, growOnly, prefetchedBlobs)
		return missing, attemptError
	})
	return attr, err
}

func (v *Volume) effectiveChunkSizeLocked(row *pb.Inode) int64 {
	if chunkSize := int64(row.GetChunkSize()); chunkSize > 0 {
		return chunkSize
	}
	if v.chunkSize > 0 {
		return int64(v.chunkSize)
	}
	return 64 * 1024
}

// truncateFileAttempt performs one lock-protected attempt of TruncateFile using
// prefetchedBlobs, mutating nothing and returning missing boundary blob requests
// if a required chunk digest is not yet prefetched.
func (v *Volume) truncateFileAttempt(ctx context.Context, inodeID uint64, size int64, growOnly bool, prefetchedBlobs map[[32]byte][]byte) (*pb.EntryAttr, []chunkBlobRequest, error) {
	if err := v.rejectMutation(); err != nil {
		return nil, nil, err
	}
	ctx, releaseDEK, dekErr := v.preparePackDEK(ctx)
	if dekErr != nil {
		return nil, nil, dekErr
	}
	defer releaseDEK()
	var missing []chunkBlobRequest
	attr, waitFn, err := func() (*pb.EntryAttr, func(context.Context) error, error) {
		v.mu.Lock()
		defer v.mu.Unlock()

		tx := v.beginTxLocked("TruncateFile")

		if err := v.checkBackpressureLocked(ctx); err != nil {
			return nil, nil, err
		}

		inodeID = v.normalizeInodeID(inodeID)

		node, err := v.getOrLoadInodeLocked(ctx, tx, inodeID)
		if err != nil {
			return nil, nil, err
		}

		if node.Row.GetIsDir() {
			return nil, nil, fmt.Errorf("cannot truncate directory: %w", syscall.EISDIR)
		}

		if size < 0 {
			return nil, nil, fmt.Errorf("invalid size %d: %w", size, syscall.EINVAL)
		}

		if growOnly {
			if size <= node.Row.GetSize() {
				// No transaction committed and no EVENT_MODIFIED was broadcast,
				// so leave StreamPosition zeroed rather than stamping an
				// unrelated commit sequence that could suppress remote watch
				// invalidations. Still wait on lastCommitSeq so a retried
				// GrowFile in PER_OPERATION mode preserves WAL durability.
				attr := v.toEntryAttr(node.Row, "", node.RedirectURL)
				attr.StreamPosition = 0
				return attr, v.makeMetadataWaitFn(v.lastCommitSeq.Load()), nil
			}
		}

		now := time.Now()
		if err := v.ensureInodeChunksLoadedLocked(ctx, tx, node); err != nil {
			return nil, nil, fmt.Errorf("truncate file: ensure inode chunks loaded: %w", err)
		}
		oldChunks := node.Chunks
		chunkSize := v.effectiveChunkSizeLocked(node.Row)

		if size == 0 {
			node.IsDirty = true
			node.mutate(func(row *pb.Inode) {
				row.Mtime = timestamppb.New(now)
				row.Ctime = timestamppb.New(now)
				row.Size = 0
				row.ContentSha256 = nil
			})
			node.Chunks = nil
			node.DirtyChunks = nil
			node.InlineData = nil
			if node.Data != nil {
				errutil.CloseAndLog(node.Data, "inode data")
				node.Data = nil
			}

			for i := range oldChunks {
				if _, err := tx.Delete(ctx, &pb.FileChunk{Ino: proto.Uint64(node.Row.GetIno()), Index: proto.Uint32(i)}); err != nil {
					return nil, nil, fmt.Errorf("failed to delete FileChunk row: %w", err)
				}
			}
			if len(oldChunks) == 0 {
				if _, err := tx.Delete(ctx, &pb.FileChunk{Ino: proto.Uint64(node.Row.GetIno()), Index: proto.Uint32(0)}); err != nil {
					// delete chunk 0 inline if existed
				}
			}
		} else if size <= v.maxInlineLen && len(oldChunks) <= 1 {
			chunk0, request, err := v.readPrefetchedChunkLocked(ctx, tx, node, 0, prefetchedBlobs)
			if err != nil {
				return nil, nil, err
			}
			if request.sha256 != [32]byte{} {
				missing = []chunkBlobRequest{request}
				return nil, nil, nil
			}
			node.IsDirty = true
			newBuf := make([]byte, size)
			copy(newBuf, chunk0)
			node.InlineData = newBuf
			node.Chunks = nil
			node.DirtyChunks = nil

			node.mutate(func(row *pb.Inode) {
				row.Mtime = timestamppb.New(now)
				row.Ctime = timestamppb.New(now)
				row.Size = size
				row.ContentSha256 = nil
			})

			for i := range oldChunks {
				if i != 0 {
					if _, err := tx.Delete(ctx, &pb.FileChunk{Ino: proto.Uint64(node.Row.GetIno()), Index: proto.Uint32(i)}); err != nil {
						return nil, nil, fmt.Errorf("failed to delete FileChunk row: %w", err)
					}
				}
			}
			if _, err := tx.Insert(ctx, &pb.FileChunk{Ino: proto.Uint64(node.Row.GetIno()), Index: proto.Uint32(0), InlineData: append([]byte(nil), node.InlineData...)}); err != nil {
				return nil, nil, fmt.Errorf("failed to update inline FileChunk: %w", err)
			}
		} else {
			cs := chunkSize
			newNumChunks := int((size + cs - 1) / cs)

			// Reads before writes: read the boundary chunk if needed before buffering any deletions into tx.
			var lastChunkData []byte
			var hasLastChunkData bool
			if newNumChunks > 0 && size < node.Row.GetSize() {
				lastIdx := newNumChunks - 1
				if _, exists := node.Chunks[uint32(lastIdx)]; exists {
					chunkData, request, err := v.readPrefetchedChunkLocked(ctx, tx, node, lastIdx, prefetchedBlobs)
					if err != nil {
						return nil, nil, err
					}
					if request.sha256 != [32]byte{} {
						missing = []chunkBlobRequest{request}
						return nil, nil, nil
					}
					lastChunkData = chunkData
					hasLastChunkData = true
				}
			}
			if node.Chunks == nil {
				node.Chunks = make(map[uint32]CachedChunk)
			}

			var truncatedLastChunk struct {
				present          bool
				idx              uint32
				sha              [32]byte
				packTimeUnixNano int64
			}
			if hasLastChunkData {
				lastIdx := newNumChunks - 1
				lastChunkLen := size - int64(lastIdx)*cs
				if int64(len(lastChunkData)) > lastChunkLen {
					truncatedData := lastChunkData[:lastChunkLen]
					chunkSha := sha256.Sum256(truncatedData)
					packTimeUnixNano, err := v.putBlobs(ctx, map[[32]byte]blob.ByteStream{
						chunkSha: blob.NewByteStreamFromBytes(truncatedData),
					})
					if err != nil {
						return nil, nil, fmt.Errorf("failed to upload truncated chunk: %w", err)
					}
					truncatedLastChunk.present = true
					truncatedLastChunk.idx = uint32(lastIdx)
					truncatedLastChunk.sha = chunkSha
					truncatedLastChunk.packTimeUnixNano = packTimeUnixNano
				}
			}

			for i := range node.Chunks {
				if int(i) >= newNumChunks {
					delete(node.Chunks, i)
					if _, err := tx.Delete(ctx, &pb.FileChunk{Ino: proto.Uint64(node.Row.GetIno()), Index: proto.Uint32(i)}); err != nil {
						return nil, nil, fmt.Errorf("failed to delete FileChunk row: %w", err)
					}
				}
			}

			if truncatedLastChunk.present {
				node.Chunks[truncatedLastChunk.idx] = CachedChunk{
					Sha256:           truncatedLastChunk.sha,
					PackTimeUnixNano: truncatedLastChunk.packTimeUnixNano,
				}
				if _, err := tx.Insert(ctx, &pb.FileChunk{
					Ino:              proto.Uint64(node.Row.GetIno()),
					Index:            proto.Uint32(truncatedLastChunk.idx),
					Sha256:           sha256Bytes(truncatedLastChunk.sha),
					PackTimeUnixNano: truncatedLastChunk.packTimeUnixNano,
				}); err != nil {
					return nil, nil, fmt.Errorf("failed to log truncated chunk: %w", err)
				}
			}

			node.mutate(func(row *pb.Inode) {
				row.Mtime = timestamppb.New(now)
				row.Ctime = timestamppb.New(now)
				row.ChunkSize = uint32(cs)
				row.Size = size
				row.ContentSha256 = nil
			})
		}

		if _, err := tx.Update(ctx, node.Row); err != nil {
			return nil, nil, fmt.Errorf("failed to log node inode update: %w", err)
		}

		commitSeq, err := v.commitTxLocked(ctx, tx)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to commit truncate file transaction: %w", err)
		}
		v.bumpInodeContentGenerationLocked(node.Row.GetIno())

		waitFn := v.makeMetadataWaitFn(commitSeq)

		attr := v.toEntryAttr(node.Row, "", node.RedirectURL)
		v.broadcaster.Broadcast(v.volumeID, &pb.WatchVolumeResponse{
			EventType:      pb.WatchEventType_EVENT_MODIFIED,
			Attr:           attr,
			Inode:          node.Row.GetIno(),
			StreamPosition: commitSeq,
		})
		return attr, waitFn, nil
	}()
	if err != nil || len(missing) > 0 {
		return nil, missing, err
	}
	if waitFn != nil {
		if err := waitFn(ctx); err != nil {
			return nil, nil, err
		}
	}
	return attr, nil, nil
}

func (v *Volume) PunchHole(ctx context.Context, inodeID uint64, offset, length int64, keepSize bool) (*pb.EntryAttr, error) {
	if offset < 0 || length <= 0 || offset+length < 0 {
		return nil, fmt.Errorf("invalid offset %d or length %d: %w", offset, length, syscall.EINVAL)
	}

	v.mu.RLock()
	inodeID = v.normalizeInodeID(inodeID)
	v.mu.RUnlock()

	var attr *pb.EntryAttr
	err := v.retryWithChunkBlobs(ctx, func(prefetchedBlobs map[[32]byte][]byte) ([]chunkBlobRequest, error) {
		var missing []chunkBlobRequest
		var attemptError error
		attr, missing, attemptError = v.punchHoleAttempt(ctx, inodeID, offset, length, keepSize, prefetchedBlobs)
		return missing, attemptError
	})
	return attr, err
}

// punchHoleAttempt performs one lock-protected attempt of PunchHole using
// prefetchedBlobs, returning missing boundary blob requests when a digest is
// not yet prefetched.
func (v *Volume) punchHoleAttempt(ctx context.Context, inodeID uint64, offset, length int64, keepSize bool, prefetchedBlobs map[[32]byte][]byte) (*pb.EntryAttr, []chunkBlobRequest, error) {
	if err := v.rejectMutation(); err != nil {
		return nil, nil, err
	}
	ctx, releaseDEK, dekErr := v.preparePackDEK(ctx)
	if dekErr != nil {
		return nil, nil, dekErr
	}
	defer releaseDEK()
	var missing []chunkBlobRequest
	attr, waitFn, err := func() (*pb.EntryAttr, func(context.Context) error, error) {
		v.mu.Lock()
		defer v.mu.Unlock()

		tx := v.beginTxLocked("PunchHole")

		if err := v.checkBackpressureLocked(ctx); err != nil {
			return nil, nil, err
		}

		inodeID = v.normalizeInodeID(inodeID)

		node, err := v.getOrLoadInodeLocked(ctx, tx, inodeID)
		if err != nil {
			return nil, nil, err
		}

		if node.Row.GetIsDir() {
			return nil, nil, fmt.Errorf("cannot punch hole on directory: %w", syscall.EISDIR)
		}

		now := time.Now()
		if err := v.ensureInodeChunksLoadedLocked(ctx, tx, node); err != nil {
			return nil, nil, fmt.Errorf("punch hole: ensure inode chunks loaded: %w", err)
		}

		currSize := node.Row.GetSize()
		newSize := currSize
		if !keepSize && offset+length > currSize {
			newSize = offset + length
		}

		punchStart := offset
		punchEnd := offset + length
		if keepSize && punchEnd > currSize {
			punchEnd = currSize
		}

		if keepSize && punchStart >= currSize {
			attr := v.toEntryAttr(node.Row, "", node.RedirectURL)
			return attr, nil, nil
		}

		cs := v.effectiveChunkSizeLocked(node.Row)

		if len(node.InlineData) > 0 {
			node.IsDirty = true
			if newSize <= v.maxInlineLen {
				if newSize > int64(len(node.InlineData)) {
					newBuf := make([]byte, newSize)
					copy(newBuf, node.InlineData)
					node.InlineData = newBuf
				}
				zEnd := punchEnd
				if zEnd > int64(len(node.InlineData)) {
					zEnd = int64(len(node.InlineData))
				}
				if zEnd > punchStart {
					for b := punchStart; b < zEnd; b++ {
						node.InlineData[b] = 0
					}
				}
				contentSHA := sha256.Sum256(node.InlineData)
				node.mutate(func(row *pb.Inode) {
					row.Mtime = timestamppb.New(now)
					row.Ctime = timestamppb.New(now)
					row.Size = newSize
					row.ContentSha256 = sha256Bytes(contentSHA)
				})
				if _, err := tx.Insert(ctx, &pb.FileChunk{
					Ino:        proto.Uint64(node.Row.GetIno()),
					Index:      proto.Uint32(0),
					InlineData: append([]byte(nil), node.InlineData...),
				}); err != nil {
					return nil, nil, fmt.Errorf("failed to update inline FileChunk: %w", err)
				}
			} else {
				c0 := make([]byte, cs)
				copy(c0, node.InlineData)
				zEnd := punchEnd
				if zEnd > cs {
					zEnd = cs
				}
				if zEnd > punchStart {
					for b := punchStart; b < zEnd; b++ {
						c0[b] = 0
					}
				}
				c0Len := int64(len(node.InlineData))
				if cs < c0Len {
					c0Len = cs
				}
				truncatedC0 := c0[:c0Len]
				sha0 := sha256.Sum256(truncatedC0)
				packTimeUnixNano, err := v.putBlobs(ctx, map[[32]byte]blob.ByteStream{
					sha0: blob.NewByteStreamFromBytes(truncatedC0),
				})
				if err != nil {
					return nil, nil, fmt.Errorf("failed to upload chunk 0: %w", err)
				}
				node.InlineData = nil
				if node.Chunks == nil {
					node.Chunks = make(map[uint32]CachedChunk)
				}
				node.Chunks[0] = CachedChunk{Sha256: sha0, PackTimeUnixNano: packTimeUnixNano}
				node.mutate(func(row *pb.Inode) {
					row.Mtime = timestamppb.New(now)
					row.Ctime = timestamppb.New(now)
					row.ChunkSize = uint32(cs)
					row.Size = newSize
					row.ContentSha256 = nil
				})
				if _, err := tx.Insert(ctx, &pb.FileChunk{
					Ino:              proto.Uint64(node.Row.GetIno()),
					Index:            proto.Uint32(0),
					Sha256:           sha256Bytes(sha0),
					PackTimeUnixNano: packTimeUnixNano,
				}); err != nil {
					return nil, nil, fmt.Errorf("failed to update FileChunk 0: %w", err)
				}
			}
		} else if punchEnd > punchStart {
			firstChunk := punchStart / cs
			lastChunk := (punchEnd - 1) / cs

			// Reads before writes: read all partially covered chunks that exist before mutating tx.
			partialData := make(map[uint32][]byte)
			for i := firstChunk; i <= lastChunk; i++ {
				cStart := i * cs
				cEnd := cStart + cs
				fullyCovered := punchStart <= cStart && punchEnd >= cEnd
				if !fullyCovered {
					if _, exists := node.Chunks[uint32(i)]; exists {
						data, request, err := v.readPrefetchedChunkLocked(ctx, tx, node, int(i), prefetchedBlobs)
						if err != nil {
							return nil, nil, fmt.Errorf("failed to read chunk %d: %w", i, err)
						}
						if request.sha256 != [32]byte{} {
							missing = append(missing, request)
							continue
						}
						partialData[uint32(i)] = data
					}
				}
			}
			if len(missing) > 0 {
				return nil, nil, nil
			}

			if node.Chunks == nil {
				node.Chunks = make(map[uint32]CachedChunk)
			}

			type punchedBoundaryChunk struct {
				idx              uint32
				sha              [32]byte
				packTimeUnixNano int64
			}
			var modifiedChunks []punchedBoundaryChunk
			for i := firstChunk; i <= lastChunk; i++ {
				cStart := i * cs
				cEnd := cStart + cs
				fullyCovered := punchStart <= cStart && punchEnd >= cEnd
				if fullyCovered {
					continue
				}
				if chunkData, exists := partialData[uint32(i)]; exists && len(chunkData) > 0 {
					overlapStart := punchStart - cStart
					if overlapStart < 0 {
						overlapStart = 0
					}
					overlapEnd := punchEnd - cStart
					if overlapEnd > int64(len(chunkData)) {
						overlapEnd = int64(len(chunkData))
					}
					if overlapEnd > overlapStart {
						for b := overlapStart; b < overlapEnd; b++ {
							chunkData[b] = 0
						}
						chunkSha := sha256.Sum256(chunkData)
						packTimeUnixNano, err := v.putBlobs(ctx, map[[32]byte]blob.ByteStream{
							chunkSha: blob.NewByteStreamFromBytes(chunkData),
						})
						if err != nil {
							return nil, nil, fmt.Errorf("failed to upload modified chunk %d: %w", i, err)
						}
						modifiedChunks = append(modifiedChunks, punchedBoundaryChunk{
							idx:              uint32(i),
							sha:              chunkSha,
							packTimeUnixNano: packTimeUnixNano,
						})
					}
				}
			}

			// Writes: delete fully covered chunks; insert modified partially covered chunks.
			for i := firstChunk; i <= lastChunk; i++ {
				cStart := i * cs
				cEnd := cStart + cs
				fullyCovered := punchStart <= cStart && punchEnd >= cEnd
				if fullyCovered {
					if _, exists := node.Chunks[uint32(i)]; exists {
						delete(node.Chunks, uint32(i))
						if _, err := tx.Delete(ctx, &pb.FileChunk{
							Ino:   proto.Uint64(node.Row.GetIno()),
							Index: proto.Uint32(uint32(i)),
						}); err != nil {
							return nil, nil, fmt.Errorf("failed to delete FileChunk row %d: %w", i, err)
						}
					}
				}
			}
			for _, mc := range modifiedChunks {
				node.Chunks[mc.idx] = CachedChunk{Sha256: mc.sha, PackTimeUnixNano: mc.packTimeUnixNano}
				if _, err := tx.Insert(ctx, &pb.FileChunk{
					Ino:              proto.Uint64(node.Row.GetIno()),
					Index:            proto.Uint32(mc.idx),
					Sha256:           sha256Bytes(mc.sha),
					PackTimeUnixNano: mc.packTimeUnixNano,
				}); err != nil {
					return nil, nil, fmt.Errorf("failed to log modified chunk %d: %w", mc.idx, err)
				}
			}

			node.mutate(func(row *pb.Inode) {
				row.Mtime = timestamppb.New(now)
				row.Ctime = timestamppb.New(now)
				row.ChunkSize = uint32(cs)
				row.Size = newSize
				row.ContentSha256 = nil
			})
		} else {
			node.mutate(func(row *pb.Inode) {
				row.Mtime = timestamppb.New(now)
				row.Ctime = timestamppb.New(now)
				row.ChunkSize = uint32(cs)
				row.Size = newSize
				row.ContentSha256 = nil
			})
		}

		if _, err := tx.Update(ctx, node.Row); err != nil {
			return nil, nil, fmt.Errorf("failed to log node inode update: %w", err)
		}

		commitSeq, err := v.commitTxLocked(ctx, tx)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to commit punch hole transaction: %w", err)
		}
		v.bumpInodeContentGenerationLocked(node.Row.GetIno())

		waitFn := v.makeMetadataWaitFn(commitSeq)

		attr := v.toEntryAttr(node.Row, "", node.RedirectURL)
		v.broadcaster.Broadcast(v.volumeID, &pb.WatchVolumeResponse{
			EventType:      pb.WatchEventType_EVENT_MODIFIED,
			Attr:           attr,
			Inode:          node.Row.GetIno(),
			StreamPosition: commitSeq,
		})
		return attr, waitFn, nil
	}()
	if err != nil || len(missing) > 0 {
		return nil, missing, err
	}
	if waitFn != nil {
		if err := waitFn(ctx); err != nil {
			return nil, nil, err
		}
	}
	return attr, nil, nil
}

func (v *Volume) Unlink(ctx context.Context, request *pb.UnlinkRequest) (uint64, error) {
	parentInodeID := request.GetParentInode()
	name := request.GetName()
	requestID := request.GetRequestId()

	if len(name) > MaxNameLength {
		return 0, fmt.Errorf("file name %q exceeds maximum length: %w", name, syscall.ENAMETOOLONG)
	}

	waitFn, commitSeq, err := func() (func(context.Context) error, uint64, error) {
		if err := v.rejectMutation(); err != nil {
			return nil, 0, err
		}
		v.mu.Lock()
		defer v.mu.Unlock()

		tx := v.beginTxLocked("Unlink")

		if err := v.checkBackpressureLocked(ctx); err != nil {
			return nil, 0, err
		}

		parentInodeID = v.normalizeInodeID(parentInodeID)

		de, ok, err := v.getDirEntrySQLiteLocked(ctx, tx, parentInodeID, name)
		if err != nil {
			return nil, 0, err
		}
		if !ok {
			if len(requestID) > 0 {
				parentInode, err := v.getOrLoadInodeLocked(ctx, tx, parentInodeID)
				if err != nil {
					return nil, 0, err
				}
				if parentRemovedByRequest(parentInode.Row, requestID) {
					seq := v.lastCommitSeq.Load()
					return v.makeMetadataWaitFn(seq), seq, nil
				}
			}
			return nil, 0, fmt.Errorf("file %s not found under inode %d: %w", name, parentInodeID, syscall.ENOENT)
		}

		childInodeID := de.GetIno()
		childInode, err := v.getOrLoadInodeLocked(ctx, tx, childInodeID)
		if err != nil {
			return nil, 0, err
		}
		if childInode.Row.GetIsDir() {
			return nil, 0, fmt.Errorf("cannot unlink directory %s: %w", name, syscall.EISDIR)
		}

		if childInode.Data != nil {
			if err := childInode.Data.Close(); err != nil {
				klog.Warningf("Failed to close child inode %d data during unlink: %v", childInodeID, err)
			}
			childInode.Data = nil
		}

		now := time.Now()
		childInode.mutate(func(row *pb.Inode) {
			if row.GetNlink() > 1 {
				row.Nlink--
			} else {
				row.Nlink = 0
			}
			row.Ctime = timestamppb.New(now)
		})

		parentInode, err := v.getOrLoadInodeLocked(ctx, tx, parentInodeID)
		if err != nil {
			return nil, 0, err
		}
		parentInode.mutate(func(row *pb.Inode) {
			row.Mtime = timestamppb.New(now)
			row.Ctime = timestamppb.New(now)
			if len(requestID) > 0 {
				row.LastRemovalRequestId = requestID
			}
		})

		var commitSeq uint64
		deletingChild := childInode.Row.GetNlink() == 0 && !v.hasOpenHandlesLocked(childInodeID)
		if deletingChild {
			if err := v.deleteInodeRowsLocked(ctx, tx, childInodeID); err != nil {
				return nil, 0, err
			}
		} else {
			if _, err := tx.Update(ctx, childInode.Row); err != nil {
				return nil, 0, fmt.Errorf("failed to log child inode update: %w", err)
			}
		}

		if _, err := tx.Delete(ctx, &pb.DirEntry{ParentIno: proto.Uint64(parentInodeID), Name: proto.String(name)}); err != nil {
			return nil, 0, fmt.Errorf("failed to log dir entry deletion: %w", err)
		}

		if parentInode != nil {
			if _, err := tx.Update(ctx, parentInode.Row); err != nil {
				return nil, 0, fmt.Errorf("failed to log parent inode update: %w", err)
			}
		}
		commitSeq, err = v.commitTxLocked(ctx, tx)
		if err != nil {
			return nil, 0, fmt.Errorf("failed to commit transaction: %w", err)
		}

		waitFn := v.makeMetadataWaitFn(commitSeq)

		v.broadcaster.Broadcast(v.volumeID, &pb.WatchVolumeResponse{
			EventType:      pb.WatchEventType_EVENT_DELETED,
			Inode:          childInode.Row.GetIno(),
			ParentInode:    parentInodeID,
			Name:           name,
			StreamPosition: commitSeq,
		})

		return waitFn, commitSeq, nil
	}()
	if err != nil {
		return 0, err
	}
	if waitFn != nil {
		if err := waitFn(ctx); err != nil {
			return 0, err
		}
	}
	return commitSeq, nil
}

func (v *Volume) Rmdir(ctx context.Context, request *pb.RmdirRequest) (uint64, error) {
	parentInodeID := request.GetParentInode()
	name := request.GetName()
	requestID := request.GetRequestId()

	if len(name) > MaxNameLength {
		return 0, fmt.Errorf("directory name %q exceeds maximum length: %w", name, syscall.ENAMETOOLONG)
	}

	waitFn, commitSeq, err := func() (func(context.Context) error, uint64, error) {
		if err := v.rejectMutation(); err != nil {
			return nil, 0, err
		}
		v.mu.Lock()
		defer v.mu.Unlock()

		tx := v.beginTxLocked("Rmdir")

		if err := v.checkBackpressureLocked(ctx); err != nil {
			return nil, 0, err
		}

		parentInodeID = v.normalizeInodeID(parentInodeID)

		var childInodeID uint64
		de, ok, err := v.getDirEntrySQLiteLocked(ctx, tx, parentInodeID, name)
		if err != nil {
			return nil, 0, err
		}
		if !ok {
			if len(requestID) > 0 {
				parentInode, err := v.getOrLoadInodeLocked(ctx, tx, parentInodeID)
				if err != nil {
					return nil, 0, err
				}
				if parentRemovedByRequest(parentInode.Row, requestID) {
					seq := v.lastCommitSeq.Load()
					return v.makeMetadataWaitFn(seq), seq, nil
				}
			}
			return nil, 0, fmt.Errorf("directory %s not found under inode %d: %w", name, parentInodeID, syscall.ENOENT)
		}
		childInodeID = de.GetIno()
		childInode, err := v.getOrLoadInodeLocked(ctx, tx, childInodeID)
		if err != nil {
			return nil, 0, err
		}
		if !childInode.Row.GetIsDir() {
			return nil, 0, fmt.Errorf("cannot rmdir non-directory %s: %w", name, syscall.ENOTDIR)
		}

		// Emptiness check: scan child directory with limit 1
		prefixBytes, pErr := sds.EncodeKeyPrefix(&pb.DirEntry{ParentIno: proto.Uint64(childInodeID)}, 1)
		if pErr != nil {
			return nil, 0, pErr
		}
		subEntries, err := v.scanLimitSQLiteRowsLocked(ctx, tx, "objectfs.v1alpha1.DirEntry", prefixBytes, 1)
		if err != nil {
			return nil, 0, err
		}
		if len(subEntries) > 0 {
			return nil, 0, fmt.Errorf("directory %s not empty: %w", name, syscall.ENOTEMPTY)
		}

		now := time.Now()
		parentInode, err := v.getOrLoadInodeLocked(ctx, tx, parentInodeID)
		if err != nil {
			return nil, 0, err
		}
		parentInode.mutate(func(row *pb.Inode) {
			if row.GetNlink() > 2 {
				row.Nlink--
			}
			row.Mtime = timestamppb.New(now)
			row.Ctime = timestamppb.New(now)
			if len(requestID) > 0 {
				row.LastRemovalRequestId = requestID
			}
		})

		if err := v.deleteInodeRowsLocked(ctx, tx, childInodeID); err != nil {
			return nil, 0, err
		}
		var commitSeq uint64
		if _, err = tx.Delete(ctx, &pb.DirEntry{ParentIno: proto.Uint64(parentInodeID), Name: proto.String(name)}); err != nil {
			return nil, 0, fmt.Errorf("failed to log dir entry deletion: %w", err)
		}
		if parentInode != nil {
			if _, err = tx.Update(ctx, parentInode.Row); err != nil {
				return nil, 0, fmt.Errorf("failed to log parent inode update: %w", err)
			}
		}
		commitSeq, err = v.commitTxLocked(ctx, tx)
		if err != nil {
			return nil, 0, fmt.Errorf("failed to commit transaction: %w", err)
		}

		waitFn := v.makeMetadataWaitFn(commitSeq)

		v.broadcaster.Broadcast(v.volumeID, &pb.WatchVolumeResponse{
			EventType:      pb.WatchEventType_EVENT_DELETED,
			Inode:          childInodeID,
			ParentInode:    parentInodeID,
			Name:           name,
			StreamPosition: commitSeq,
		})

		return waitFn, commitSeq, nil
	}()
	if err != nil {
		return 0, err
	}
	if waitFn != nil {
		if err := waitFn(ctx); err != nil {
			return 0, err
		}
	}
	return commitSeq, nil
}

func (v *Volume) Rename(ctx context.Context, request *pb.RenameRequest) (*pb.EntryAttr, error) {
	oldParentInodeID := request.GetOldParentInode()
	oldName := request.GetOldName()
	newParentInodeID := request.GetNewParentInode()
	newName := request.GetNewName()
	requestID := request.GetRequestId()

	if len(oldName) > MaxNameLength || len(newName) > MaxNameLength {
		return nil, fmt.Errorf("name exceeds maximum length: %w", syscall.ENAMETOOLONG)
	}

	attr, waitFn, err := func() (*pb.EntryAttr, func(context.Context) error, error) {
		if err := v.rejectMutation(); err != nil {
			return nil, nil, err
		}
		v.mu.Lock()
		defer v.mu.Unlock()

		tx := v.beginTxLocked("Rename")

		if err := v.checkBackpressureLocked(ctx); err != nil {
			return nil, nil, err
		}

		oldParentInodeID = v.normalizeInodeID(oldParentInodeID)
		newParentInodeID = v.normalizeInodeID(newParentInodeID)

		if oldName == "" || oldName == "." || oldName == ".." || newName == "" || newName == "." || newName == ".." {
			return nil, nil, fmt.Errorf("invalid name for rename: %w", syscall.EINVAL)
		}

		var targetExists bool
		var targetInodeID uint64

		oldDe, ok, err := v.getDirEntrySQLiteLocked(ctx, tx, oldParentInodeID, oldName)
		if err != nil {
			return nil, nil, err
		}
		if !ok {
			if len(requestID) > 0 {
				destinationEntry, destinationExists, err := v.getDirEntrySQLiteLocked(ctx, tx, newParentInodeID, newName)
				if err != nil {
					return nil, nil, err
				}
				if destinationExists && dirEntryMatchesRequest(destinationEntry, requestID) {
					attr, err := v.toEntryAttrLocked(ctx, tx, destinationEntry.GetIno(), newName)
					return attr, v.makeMetadataWaitFn(v.lastCommitSeq.Load()), err
				}
			}
			return nil, nil, fmt.Errorf("source %s not found in parent %d: %w", oldName, oldParentInodeID, syscall.ENOENT)
		}

		newParentInode, err := v.getOrLoadInodeLocked(ctx, tx, newParentInodeID)
		if err != nil {
			return nil, nil, err
		}
		if !newParentInode.Row.GetIsDir() {
			return nil, nil, fmt.Errorf("target parent %d is not a directory: %w", newParentInodeID, syscall.ENOTDIR)
		}

		targetDe, ok, err := v.getDirEntrySQLiteLocked(ctx, tx, newParentInodeID, newName)
		if err != nil {
			return nil, nil, err
		}
		if ok {
			targetExists = true
			targetInodeID = targetDe.GetIno()
		}

		childInode, err := v.getOrLoadInodeLocked(ctx, tx, oldDe.GetIno())
		if err != nil {
			return nil, nil, err
		}

		oldParentInode, err := v.getOrLoadInodeLocked(ctx, tx, oldParentInodeID)
		if err != nil {
			return nil, nil, err
		}

		var targetInode *CachedInode
		var targetChunkMsgs []proto.Message
		if targetExists {
			targetInode, err = v.getOrLoadInodeLocked(ctx, tx, targetInodeID)
			if err != nil {
				return nil, nil, err
			}
			if !targetInode.Row.GetIsDir() && targetInode.Row.GetNlink() <= 1 && !v.hasOpenHandlesLocked(targetInodeID) {
				chunkPrefix, pErr := sds.EncodeKeyPrefix(&pb.FileChunk{Ino: proto.Uint64(targetInodeID)}, 1)
				if pErr != nil {
					return nil, nil, pErr
				}
				var sErr error
				targetChunkMsgs, sErr = v.scanSQLiteRowsLocked(ctx, tx, "objectfs.v1alpha1.FileChunk", chunkPrefix)
				if sErr != nil {
					return nil, nil, sErr
				}
			}
		}

		if childInode.Row.GetIsDir() {
			if targetExists {
				if !targetInode.Row.GetIsDir() {
					return nil, nil, syscall.ENOTDIR
				}
				// Emptiness check: scan target directory with limit 1
				prefixBytes, pErr := sds.EncodeKeyPrefix(&pb.DirEntry{ParentIno: proto.Uint64(targetInodeID)}, 1)
				if pErr != nil {
					return nil, nil, pErr
				}
				subEntries, sErr := v.scanLimitSQLiteRowsLocked(ctx, tx, "objectfs.v1alpha1.DirEntry", prefixBytes, 1)
				if sErr != nil {
					return nil, nil, sErr
				}
				if len(subEntries) > 0 {
					return nil, nil, syscall.ENOTEMPTY
				}
			}

			if newParentInodeID != oldParentInodeID {
				currentInodeID := newParentInodeID
				visitedInodes := make(map[uint64]struct{})
				for currentInodeID != 0 && currentInodeID != v.rootInodeID {
					if currentInodeID == childInode.Row.GetIno() {
						return nil, nil, fmt.Errorf("cannot move directory into its own subdirectory: %w", syscall.EINVAL)
					}
					if _, alreadyVisited := visitedInodes[currentInodeID]; alreadyVisited {
						return nil, nil, fmt.Errorf("directory ancestry forms a cycle at inode %d: %w", currentInodeID, syscall.ELOOP)
					}
					visitedInodes[currentInodeID] = struct{}{}
					ancestorInode, err := v.getOrLoadInodeLocked(ctx, tx, currentInodeID)
					if err != nil {
						return nil, nil, err
					}
					parentInodeID := ancestorInode.Row.GetParentIno()
					if parentInodeID == 0 {
						break
					}
					currentInodeID = parentInodeID
				}

				if oldParentInode != nil {
					oldParentInode.mutate(func(row *pb.Inode) {
						if row.GetNlink() > 2 {
							row.Nlink--
						}
					})
				}
				if !targetExists && newParentInode != nil {
					newParentInode.mutate(func(row *pb.Inode) {
						if row.GetNlink() < 2 {
							row.Nlink = 2
						}
						row.Nlink++
					})
				}
			} else if targetExists {
				// Replaced empty subdirectory within same parent: parent nlink decreases by 1
				if newParentInode != nil {
					newParentInode.mutate(func(row *pb.Inode) {
						if row.GetNlink() > 2 {
							row.Nlink--
						}
					})
				}
			}
			childInode.mutate(func(row *pb.Inode) {
				row.ParentIno = proto.Uint64(newParentInodeID)
			})
		} else {
			if targetExists {
				if targetInode.Row.GetIsDir() {
					return nil, nil, syscall.EISDIR
				}
			}
		}

		now := time.Now()
		if targetExists && targetInode != nil {
			if targetInode.Data != nil {
				if err := targetInode.Data.Close(); err != nil {
					klog.Warningf("Failed to close target inode %d data during rename: %v", targetInodeID, err)
				}
				targetInode.Data = nil
			}
			if !targetInode.Row.GetIsDir() {
				targetInode.mutate(func(row *pb.Inode) {
					if row.GetNlink() > 1 {
						row.Nlink--
					} else {
						row.Nlink = 0
					}
					row.Ctime = timestamppb.New(now)
				})
			}
		}

		childInode.mutate(func(row *pb.Inode) {
			row.Ctime = timestamppb.New(now)
		})

		if oldParentInode != nil {
			oldParentInode.mutate(func(row *pb.Inode) {
				row.Mtime = timestamppb.New(now)
				row.Ctime = timestamppb.New(now)
			})
		}
		if newParentInode != nil {
			newParentInode.mutate(func(row *pb.Inode) {
				row.Mtime = timestamppb.New(now)
				row.Ctime = timestamppb.New(now)
			})
		}

		var commitSeq uint64
		if _, err := tx.Delete(ctx, &pb.DirEntry{ParentIno: proto.Uint64(oldParentInodeID), Name: proto.String(oldName)}); err != nil {
			return nil, nil, fmt.Errorf("failed to log old dir entry deletion: %w", err)
		}
		if targetExists {
			if _, err := tx.Delete(ctx, &pb.DirEntry{ParentIno: proto.Uint64(newParentInodeID), Name: proto.String(newName)}); err != nil {
				return nil, nil, fmt.Errorf("failed to log target dir entry deletion: %w", err)
			}
			if targetInode != nil {
				if targetInode.Row.GetIsDir() {
					if _, err := tx.Delete(ctx, &pb.Inode{Ino: proto.Uint64(targetInode.Row.GetIno())}); err != nil {
						return nil, nil, fmt.Errorf("failed to log target inode deletion: %w", err)
					}
				} else if targetInode.Row.GetNlink() == 0 {
					if v.hasOpenHandlesLocked(targetInodeID) {
						if _, err := tx.Update(ctx, targetInode.Row); err != nil {
							return nil, nil, fmt.Errorf("failed to log target orphan inode update: %w", err)
						}
					} else {
						if _, err := tx.Delete(ctx, &pb.Inode{Ino: proto.Uint64(targetInode.Row.GetIno())}); err != nil {
							return nil, nil, fmt.Errorf("failed to log target inode deletion: %w", err)
						}
						for _, cMsg := range targetChunkMsgs {
							c := cMsg.(*pb.FileChunk)
							if _, err := tx.Delete(ctx, &pb.FileChunk{Ino: proto.Uint64(targetInodeID), Index: proto.Uint32(c.GetIndex())}); err != nil {
								return nil, nil, fmt.Errorf("failed to log chunk deletion for target inode %d: %w", targetInodeID, err)
							}
						}
					}
				} else {
					if _, err := tx.Update(ctx, targetInode.Row); err != nil {
						return nil, nil, fmt.Errorf("failed to log target inode update: %w", err)
					}
				}
			}
		}
		if _, err := tx.Insert(ctx, &pb.DirEntry{
			ParentIno: proto.Uint64(newParentInodeID),
			Name:      proto.String(newName),
			Ino:       childInode.Row.GetIno(),
			IsDir:     childInode.Row.GetIsDir(),
			Mode:      childInode.Row.GetMode(),
			RequestId: requestID,
		}); err != nil {
			return nil, nil, fmt.Errorf("failed to log new dir entry insertion: %w", err)
		}
		if childInode != nil {
			if _, err := tx.Update(ctx, childInode.Row); err != nil {
				return nil, nil, fmt.Errorf("failed to log child inode update: %w", err)
			}
		}
		if oldParentInode != nil {
			if _, err := tx.Update(ctx, oldParentInode.Row); err != nil {
				return nil, nil, fmt.Errorf("failed to log old parent inode update: %w", err)
			}
		}
		if newParentInode != nil && newParentInodeID != oldParentInodeID {
			if _, err := tx.Update(ctx, newParentInode.Row); err != nil {
				return nil, nil, fmt.Errorf("failed to log new parent inode update: %w", err)
			}
		}
		commitSeq, err = v.commitTxLocked(ctx, tx)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to commit rename transaction: %w", err)
		}

		waitFn := v.makeMetadataWaitFn(commitSeq)

		attr := v.toEntryAttr(childInode.Row, newName, childInode.RedirectURL)
		v.broadcaster.Broadcast(v.volumeID, &pb.WatchVolumeResponse{
			EventType:      pb.WatchEventType_EVENT_RENAMED,
			Attr:           attr,
			Inode:          childInode.Row.GetIno(),
			OldParentInode: oldParentInodeID,
			OldName:        oldName,
			ParentInode:    newParentInodeID,
			Name:           newName,
			StreamPosition: commitSeq,
		})

		return attr, waitFn, nil
	}()
	if err != nil {
		return nil, err
	}
	if waitFn != nil {
		if err := waitFn(ctx); err != nil {
			return nil, err
		}
	}
	return attr, nil
}

func (v *Volume) AllocFh(inodeID uint64) uint64 {
	inodeID = v.normalizeInodeID(inodeID)
	fh := v.nextFh.Add(1)
	v.handlesMu.Lock()
	if v.handles == nil {
		v.handles = make(map[uint64]uint64)
	}
	if v.openInodes == nil {
		v.openInodes = make(map[uint64]int)
	}
	v.handles[fh] = inodeID
	v.openInodes[inodeID]++
	v.handlesMu.Unlock()
	return fh
}

func (v *Volume) hasOpenHandlesLocked(inodeID uint64) bool {
	v.handlesMu.Lock()
	defer v.handlesMu.Unlock()
	return v.openInodes != nil && v.openInodes[inodeID] > 0
}

func (v *Volume) Open(ctx context.Context, inodeID uint64, flags uint32) (uint64, *pb.EntryAttr, uint64, error) {
	v.mu.RLock()
	inodeID = v.normalizeInodeID(inodeID)
	node, err := v.getOrLoadInodeLocked(ctx, nil, inodeID)
	if err != nil {
		v.mu.RUnlock()
		return 0, nil, 0, err
	}
	if node == nil {
		v.mu.RUnlock()
		return 0, nil, 0, syscall.ENOENT
	}
	attr := v.toEntryAttr(node.Row, "", node.RedirectURL)
	pos := v.lastCommitSeq.Load()
	v.mu.RUnlock()

	fh := v.AllocFh(inodeID)
	return fh, attr, pos, nil
}

// Release closes an open file handle and deletes the inode if it was an unlinked orphan.
// Takes v.mu for mutations and commits; durability wait is performed outside v.mu.
func (v *Volume) Release(ctx context.Context, inodeID uint64, fh uint64) error {
	waitFn, err := func() (func(context.Context) error, error) {
		v.mu.Lock()
		defer v.mu.Unlock()

		tx := v.beginTxLocked("Release")

		inodeID = v.normalizeInodeID(inodeID)

		v.handlesMu.Lock()
		if fh != 0 {
			ino, ok := v.handles[fh]
			if !ok || ino != inodeID {
				v.handlesMu.Unlock()
				// A Release for a handle id this volume did not issue, has already
				// released, or currently maps to a different inode returns success and
				// changes nothing. An unknown handle happens when the same Release
				// arrives twice, or when a Release arrives for a handle issued before a
				// controller restart or a volume reload, since handles live only in
				// memory. A handle id mapped to a different inode happens because
				// handle ids come from a per-volume counter that starts again when the
				// volume is loaded, so a Release for a handle issued before a restart
				// or reload can carry the same id as a new, unrelated open. Ignoring
				// either case is safe because the open the caller means no longer
				// exists on this volume, so there is no count to give back; falling
				// through to the handleless per-inode path or honouring the reused id
				// would decrement or close somebody else's open and could delete an
				// unlinked file that is still open.
				scoped.Log(ctx).V(2).Info("ignoring Release for unknown or mismatched handle", "volume", v.volumeID, "inode", inodeID, "handleInode", ino, "handle", fh)
				return nil, nil
			}
			delete(v.handles, fh)
		}
		if v.openInodes != nil {
			if v.openInodes[inodeID] > 1 {
				v.openInodes[inodeID]--
				v.handlesMu.Unlock()
				return nil, nil
			}
			delete(v.openInodes, inodeID)
		}
		v.handlesMu.Unlock()

		node, err := v.getOrLoadInodeLocked(ctx, tx, inodeID)
		if err != nil || node == nil {
			return nil, nil
		}

		if !node.Row.GetIsDir() && node.Row.GetNlink() == 0 {
			if err := v.deleteInodeRowsLocked(ctx, tx, inodeID); err != nil {
				return nil, err
			}
			commitSeq, err := v.commitTxLocked(ctx, tx)
			if err != nil {
				return nil, fmt.Errorf("failed to commit orphan deletion transaction: %w", err)
			}
			return v.makeMetadataWaitFn(commitSeq), nil
		}
		return nil, nil
	}()
	if err != nil {
		return err
	}
	if waitFn != nil {
		// When the wait fails, the deletion has already been applied in memory
		// and committed to the stream; no rollback is attempted.
		if err := waitFn(ctx); err != nil {
			return fmt.Errorf("failed to wait for orphan deletion sync: %w", err)
		}
	}
	return nil
}

func (v *Volume) ResolvePath(ctx context.Context, p string) (uint64, error) {
	v.mu.RLock()
	defer v.mu.RUnlock()
	inodeID, _, _, err := v.resolvePathLocked(ctx, p)
	return inodeID, err
}

func (v *Volume) trimStreamHistory(ctx context.Context, snapshotPosition uint64) {
	if !v.trimWALHistory || snapshotPosition == 0 {
		return
	}
	v.mu.RLock()
	stream := v.stream
	v.mu.RUnlock()
	if stream == nil {
		return
	}
	if err := stream.TrimHistory(ctx, snapshotPosition, snapshotPosition); err != nil {
		scoped.Log(ctx).Error(err, "failed to trim volume WAL stream history",
			"volume", v.volumeID,
			"stream", v.streamID,
			"snapshotPosition", snapshotPosition,
		)
	}
}

func (v *Volume) flushToBackendLocked(ctx context.Context) (uint64, error) {
	if v.stream.ReplicationLevel() == walclient.Permanent {
		flushCtx := ctx
		if _, hasDeadline := ctx.Deadline(); !hasDeadline {
			var cancel context.CancelFunc
			flushTimeout := v.limits.syncTimeout
			if flushTimeout <= 0 {
				flushTimeout = 10 * time.Minute
			}
			flushCtx, cancel = context.WithTimeout(ctx, flushTimeout)
			defer cancel()
		}
		if err := v.stream.Flush(flushCtx); err != nil {
			return 0, fmt.Errorf("failed to flush WAL stream: %w", err)
		}
	}

	if v.effective.blobDurability == pb.BlobDurability_BLOB_DURABILITY_NONE {
		return 0, nil
	}

	var snapshotPosition uint64
	if snap, ok := v.metadataView.Index().(sds.Snapshotter); ok {
		if err := v.flushOverlayLocked(ctx); err != nil {
			return 0, err
		}
		snapKey, actualPos, err := snap.PublishSnapshot(ctx, v.snapshotBackend())
		if err != nil {
			return 0, fmt.Errorf("failed to publish index snapshot: %w", err)
		}
		if v.metadataStream != nil && snapKey != "" {
			pointer := &sdsv1.SnapshotPointer{
				Position:  actualPos,
				Format:    v.indexFactory.Format(),
				Location:  snapKey,
				Name:      path.Base(snapKey),
				CreatedAt: timestamppb.New(v.now().UTC()),
			}
			if _, err := v.metadataStream.AppendSnapshotPointer(ctx, pointer); err != nil {
				return 0, fmt.Errorf("failed to append snapshot pointer: %w", err)
			}
			v.snapshotPointers = append(v.snapshotPointers, pointer)
			snapshotPosition = actualPos
			if err := v.pruneSnapshotsLocked(ctx); err != nil {
				return snapshotPosition, err
			}
		}
	}

	return snapshotPosition, nil
}

func (v *Volume) FlushToBackend(ctx context.Context) error {
	if err := v.rejectMutation(); err != nil {
		return err
	}
	blobDurability := v.BlobDurability()
	if usesOpenLocalPack(blobDurability) {
		if err := v.sealOpenLocalPack(ctx, blobDurability); err != nil {
			return err
		}
	}
	if err := v.waitForSequence(ctx, v.Position()); err != nil {
		return err
	}

	v.snapshotMu.Lock()
	if err := v.lockForSnapshotPublishLocked(ctx, false); err != nil {
		v.snapshotMu.Unlock()
		return err
	}
	snapshotPosition, err := v.flushToBackendLocked(ctx)
	v.mu.Unlock()
	v.snapshotMu.Unlock()
	if err != nil {
		return err
	}
	v.trimStreamHistory(ctx, snapshotPosition)
	return nil
}

// ApplySDSChangeLocked applies a single committed SDS change to the metadata index.
func (v *Volume) ApplySDSChangeLocked(ctx context.Context, change sds.Change) error {
	if v.metadataView != nil {
		if err := v.metadataView.ApplyChangesSync(ctx, []sds.Change{change}); err != nil {
			return err
		}
		if change.Seq > v.lastCommitSeq.Load() {
			v.lastCommitSeq.Store(change.Seq)
		}
		if change.TypeName == InodeTypeName {
			if inode, ok := change.Row.(*pb.Inode); ok {
				ino := inode.GetIno()
				if ino >= v.nextInode {
					v.nextInode = ((ino / erofs.DefaultInodeStride) + 1) * erofs.DefaultInodeStride
				}
			}
		}
	}
	return nil
}

// ReplaySDSChanges applies an ordered list of committed SDS changes to the volume.
func (v *Volume) ReplaySDSChanges(changes []sds.Change) error {
	v.mu.Lock()
	defer v.mu.Unlock()
	ctx := context.Background()
	for _, c := range changes {
		if err := v.ApplySDSChangeLocked(ctx, c); err != nil {
			return err
		}
	}
	return nil
}

func (v *Volume) initNextInodeFromStatsLocked(ctx context.Context, highestReplayedIno uint64) error {
	var maxIno uint64
	if v.liveStats != nil {
		maxIno = v.liveStats.GetMaxIno()
	} else if v.metadataView != nil {
		if m := v.metadataView.Stats(); m != nil {
			if vs, ok := m.(*pb.VolumeStats); ok && vs != nil {
				maxIno = vs.GetMaxIno()
			}
		}
	}
	if highestReplayedIno > maxIno {
		maxIno = highestReplayedIno
	}
	if maxIno > 0 {
		next := ((maxIno + erofs.DefaultInodeStride) / erofs.DefaultInodeStride) * erofs.DefaultInodeStride
		if next > v.nextInode {
			v.nextInode = next
		}
	}
	if v.nextInode < erofs.DefaultInodeStride {
		v.nextInode = erofs.DefaultInodeStride
	}
	return nil
}

func (v *Volume) shouldDebugCheckStats() bool {
	if v.debugStatsCheck != nil {
		return *v.debugStatsCheck
	}
	return testing.Testing()
}

func (v *Volume) assertStatsMatchLocked(reason string) {
	if !v.shouldDebugCheckStats() || v.liveStats == nil || v.metadataView == nil {
		return
	}
	if v.metadataView.Lag(v.lastCommitSeq.Load()) > 0 || v.metadataView.UnappliedBytes() > 0 {
		return
	}
	var durable *pb.VolumeStats
	if m := v.metadataView.Stats(); m != nil {
		if vs, ok := m.(*pb.VolumeStats); ok && vs != nil {
			durable = vs
		}
	}
	if durable == nil {
		durable = &pb.VolumeStats{Name: VolumeStatsRowName}
	}
	if !proto.Equal(v.liveStats, durable) {
		panic(fmt.Sprintf("volume stats divergence [%s] (%s):\n  live:    %+v\n  durable: %+v", v.volumeID, reason, v.liveStats, durable))
	}
}

// checkStatsOnBatchApplied is called by the view's background applier outside the view lock
// when a batch is applied. In debug mode, it starts a goroutine per applied batch to check
// stats consistency without blocking the applier or deadlocking with callers holding v.mu;
// this is intended and safe for test and debug verification.
func (v *Volume) checkStatsOnBatchApplied(appliedPos uint64) {
	v.batchCheckMu.Lock()
	v.batchCheckActive++
	v.batchCheckMu.Unlock()

	go func() {
		defer func() {
			v.batchCheckMu.Lock()
			v.batchCheckActive--
			if v.batchCheckActive == 0 {
				v.batchCheckCond.Broadcast()
			}
			v.batchCheckMu.Unlock()
		}()
		v.mu.Lock()
		defer v.mu.Unlock()
		if v.closed {
			return
		}
		lastSeq := v.lastCommitSeq.Load()
		if appliedPos >= lastSeq && lastSeq > 0 {
			v.assertStatsMatchLocked("batch brought appliedPos to lastCommitSeq")
		}
	}()
}

func (v *Volume) waitBatchChecks() {
	v.batchCheckMu.Lock()
	for v.batchCheckActive > 0 {
		v.batchCheckCond.Wait()
	}
	v.batchCheckMu.Unlock()
}

func (v *Volume) initLiveStatsLocked() {
	if v.metadataView != nil {
		if m := v.metadataView.Stats(); m != nil {
			if vs, ok := m.(*pb.VolumeStats); ok && vs != nil {
				v.liveStats = proto.CloneOf(vs)
				return
			}
		}
	}
	v.liveStats = &pb.VolumeStats{Name: VolumeStatsRowName}
}

func (v *Volume) rebuildRestoreSnapshot(ctx context.Context, oldIdx sds.LocalIndex, ptr *sdsv1.SnapshotPointer, seq uint64, highestReplayedIno uint64) (sds.LocalIndex, error) {
	if oldIdx != nil {
		statsPK := sds.NewKeyFromBytes([]byte(VolumeStatsRowName))
		if msg, ok, sErr := oldIdx.Get(ctx, VolumeStatsTypeName, statsPK); sErr == nil && ok && msg != nil {
			if vs, ok := msg.(*pb.VolumeStats); ok && vs != nil && vs.GetMaxIno() > highestReplayedIno {
				highestReplayedIno = vs.GetMaxIno()
			}
		}
		if err := oldIdx.Close(); err != nil {
			return nil, fmt.Errorf("failed to close previous index during rebuild: %w", err)
		}
	}
	restoredIdx, _, err := v.indexFactory.RestoreSnapshot(ctx, v.snapshotBackend(), v.streamID.String(), ptr.GetRestoredFrom(), v.localStorageDir)
	if err != nil {
		return nil, fmt.Errorf("failed to restore snapshot %q during rebuild: %w", ptr.GetRestoredFrom(), err)
	}
	if err := restoredIdx.SetPosition(seq); err != nil {
		if closeErr := restoredIdx.Close(); closeErr != nil {
			return nil, fmt.Errorf("failed to set position (%v) and close failed: %w", err, closeErr)
		}
		return nil, fmt.Errorf("failed to set position on restored index during rebuild: %w", err)
	}
	if highestReplayedIno > 0 {
		statsPK := sds.NewKeyFromBytes([]byte(VolumeStatsRowName))
		if msg, ok, sErr := restoredIdx.Get(ctx, VolumeStatsTypeName, statsPK); sErr == nil && ok && msg != nil {
			if vs, ok := msg.(*pb.VolumeStats); ok && vs != nil && highestReplayedIno > vs.GetMaxIno() {
				updatedStats := proto.CloneOf(vs)
				updatedStats.MaxIno = highestReplayedIno
				if v.metadataStream != nil {
					if def, _, ok := v.metadataStream.Registry().LookupByName(VolumeStatsTypeName); ok {
						kBytes, vBytes, err := sds.SplitKeyAndNonKey(updatedStats, def.GetKeyFields())
						if err != nil {
							if closeErr := restoredIdx.Close(); closeErr != nil {
								return nil, fmt.Errorf("failed to split stats row (%v) and close failed: %w", err, closeErr)
							}
							return nil, fmt.Errorf("failed to split stats row: %w", err)
						}
						if err := restoredIdx.ApplyBatch(ctx, []sds.Change{
							{
								Seq:      seq,
								TypeName: VolumeStatsTypeName,
								TypeID:   def.GetId(),
								Op:       sds.OpUpdate,
								Key:      sds.NewKeyFromBytes(kBytes),
								RawKey:   kBytes,
								RawVal:   vBytes,
								Row:      updatedStats,
							},
						}); err != nil {
							if closeErr := restoredIdx.Close(); closeErr != nil {
								return nil, fmt.Errorf("failed to update stats (%v) and close failed: %w", err, closeErr)
							}
							return nil, fmt.Errorf("failed to update stats in restored index: %w", err)
						}
					}
				}
			}
		}
	}
	if err := v.importIndexRegistryLocked(restoredIdx); err != nil {
		if closeErr := restoredIdx.Close(); closeErr != nil {
			return nil, fmt.Errorf("failed to import snapshot registry (%v) and close failed: %w", err, closeErr)
		}
		return nil, err
	}
	if err := v.registerMetadataTypesLocked(ctx, restoredIdx); err != nil {
		if closeErr := restoredIdx.Close(); closeErr != nil {
			return nil, fmt.Errorf("failed to register metadata types (%v) and close failed: %w", err, closeErr)
		}
		return nil, err
	}
	return restoredIdx, nil
}

func (v *Volume) applyRestoreRecordLocked(ctx context.Context, ptr *sdsv1.SnapshotPointer, seq uint64, highestReplayedIno *uint64) error {
	var curHigh uint64
	if highestReplayedIno != nil {
		curHigh = *highestReplayedIno
	}
	var oldIdx sds.LocalIndex
	if v.metadataView != nil {
		oldIdx = v.metadataView.Index()
		if err := v.metadataView.Close(); err != nil {
			return fmt.Errorf("failed to close metadata view during replay restore: %w", err)
		}
		v.metadataView = nil
	}
	restoredIdx, err := v.rebuildRestoreSnapshot(ctx, oldIdx, ptr, seq, curHigh)
	if err != nil {
		return err
	}
	if err := v.initMetadataViewLocked(ctx, restoredIdx); err != nil {
		return fmt.Errorf("failed to init metadata view from replay restored snapshot: %w", err)
	}
	v.replayStartPos = ptr.GetPosition()
	v.replaySnapshotLocation = ptr.GetRestoredFrom()
	v.lastCommitSeq.Store(seq)
	return nil
}

func (v *Volume) rebuildIndex(ctx context.Context) (sds.LocalIndex, uint64, error) {
	var (
		rebuiltIdx  sds.LocalIndex
		snapPos     uint64
		snapshotKey string
		err         error
	)

	// 1. Try to restore latest snapshot from object storage
	snapshotBackend := v.snapshotBackend()
	snapKey, _, err := v.indexFactory.FindLatestSnapshot(ctx, snapshotBackend, v.streamID.String(), 0)
	if err != nil {
		return nil, 0, fmt.Errorf("failed to find latest snapshot: %w", err)
	}
	if snapKey != "" {
		restoredIdx, rPos, err := v.indexFactory.RestoreSnapshot(ctx, snapshotBackend, v.streamID.String(), snapKey, v.localStorageDir)
		if err != nil {
			return nil, 0, fmt.Errorf("failed to restore latest snapshot: %w", err)
		}
		if restoredIdx != nil {
			rebuiltIdx = restoredIdx
			snapPos = rPos
			snapshotKey = snapKey
		}
	}

	// 2. If no snapshot restored, create new empty local index
	if rebuiltIdx == nil {
		rebuiltIdx, err = v.indexFactory.NewEmpty(ctx, v.streamID.String(), v.localStorageDir)
		if err != nil {
			return nil, 0, fmt.Errorf("failed to create new empty index: %w", err)
		}
		snapPos = 0
	}
	v.replayStartPos = snapPos
	if snapPos > 0 {
		v.replaySnapshotLocation = snapshotKey
	}

	// 3. Sync registry
	if v.metadataStream != nil {
		if err := rebuiltIdx.SyncRegistry(ctx, v.metadataStream.Registry()); err != nil {
			errutil.CloseAndLog(rebuiltIdx, "rebuilt index")
			return nil, 0, fmt.Errorf("failed to sync registry to rebuilt index: %w", err)
		}
	}

	// 4. If starting from scratch (snapPos == 0), initialize root inode
	if snapPos == 0 {
		rootInodeMsg := &pb.Inode{
			Ino:       proto.Uint64(1),
			Mode:      0755 | syscall.S_IFDIR,
			Mtime:     timestamppb.Now(),
			IsDir:     true,
			Nlink:     2,
			ParentIno: proto.Uint64(1),
		}
		keyBytes, valBytes, err := sds.SplitKeyAndNonKey(rootInodeMsg, []int32{1})
		if err != nil {
			if closeErr := rebuiltIdx.Close(); closeErr != nil {
				return nil, 0, fmt.Errorf("failed to split key for root inode in rebuilt index (%v) and close failed: %w", err, closeErr)
			}
			return nil, 0, fmt.Errorf("failed to split key for root inode in rebuilt index: %w", err)
		}
		initChanges := []sds.Change{
			{
				Seq:      0,
				TypeName: InodeTypeName,
				Op:       sds.OpCreate,
				Key:      sds.NewKeyFromBytes(keyBytes),
				RawKey:   keyBytes,
				RawVal:   valBytes,
				Row:      rootInodeMsg,
			},
		}
		if err := rebuiltIdx.ApplyBatch(ctx, initChanges); err != nil {
			errutil.CloseAndLog(rebuiltIdx, "rebuilt index")
			return nil, 0, fmt.Errorf("failed to init root inode in rebuilt index: %w", err)
		}
	}

	// 5. Replay the stream from snapPos up to current position.
	var highestReplayedIno uint64
	cr := sds.NewChangeReader(record.WithDecoderRegistry(v.metadataStream.Registry()))
	cr.SetAcceptUnversioned(v.acceptUnversioned)
	dec := record.NewDecoder(record.WithDecoderRegistry(v.metadataStream.Registry()))
	seenSeqs := make(map[uint64]bool)
	expectedSeq := snapPos + 1

	applyChanges := func(changes []sds.Change) error {
		if len(changes) == 0 {
			return nil
		}
		if err := rebuiltIdx.ApplyBatch(ctx, changes); err != nil {
			return fmt.Errorf("failed to apply replayed changes: %w", err)
		}
		for _, ch := range changes {
			if ch.Seq > snapPos {
				snapPos = ch.Seq
			}
			if ch.TypeName == InodeTypeName {
				if in, ok := ch.Row.(*pb.Inode); ok && in != nil && in.GetIno() > highestReplayedIno {
					highestReplayedIno = in.GetIno()
				}
			}
		}
		return nil
	}

	localHead, witnessHead, _ := v.stream.Watermarks()
	targetHead := witnessHead
	if witnessHead == 0 && (v.stream.ReplicationLevel() == walclient.Local || len(v.stream.RecoveredRecords()) == 0) {
		targetHead = localHead
	}

	// 5a. Authoritative tail from stream up to targetHead
	if targetHead > snapPos {
		tailIter, err := v.stream.Tail(ctx, snapPos)
		if err != nil {
			errutil.CloseAndLog(rebuiltIdx, "rebuilt index")
			return nil, 0, fmt.Errorf("failed to tail stream during rebuild: %w", err)
		}
		for seq, payload := range tailIter {
			if seq <= snapPos || seenSeqs[seq] {
				continue
			}
			if seq != expectedSeq {
				errutil.CloseAndLog(rebuiltIdx, "rebuilt index")
				return nil, 0, fmt.Errorf("stream contiguity violation in stream tail during rebuild: expected seq %d, got %d", expectedSeq, seq)
			}
			expectedSeq++
			seenSeqs[seq] = true
			rec, decErr := dec.Decode(payload)
			if decErr == nil && rec.TypeID == record.TypeIDSnapshotPointer {
				if ptr, ok := rec.Message.(*sdsv1.SnapshotPointer); ok && ptr != nil && ptr.GetRestoredFrom() != "" {
					newIdx, err := v.rebuildRestoreSnapshot(ctx, rebuiltIdx, ptr, seq, highestReplayedIno)
					if err != nil {
						return nil, 0, err
					}
					rebuiltIdx = newIdx
					snapPos = seq
					cr.DiscardPending()
					if seq >= targetHead {
						break
					}
					continue
				}
			}
			changes, err := cr.Feed(seq, payload)
			if err != nil {
				errutil.CloseAndLog(rebuiltIdx, "rebuilt index")
				return nil, 0, fmt.Errorf("failed to feed stream record at seq %d during rebuild: %w", seq, err)
			}
			if err := applyChanges(changes); err != nil {
				errutil.CloseAndLog(rebuiltIdx, "rebuilt index")
				return nil, 0, err
			}
			if seq >= targetHead {
				break
			}
		}
		if expectedSeq-1 < targetHead {
			errutil.CloseAndLog(rebuiltIdx, "rebuilt index")
			return nil, 0, fmt.Errorf("failed to rebuild stream: expected head %d but only reached %d", targetHead, expectedSeq-1)
		}
	}

	// 5b. Local unacknowledged records > witnessHead
	recovered := v.stream.RecoveredRecords()
	for _, rec := range recovered {
		if rec.StreamSeq <= snapPos || rec.StreamSeq <= witnessHead || seenSeqs[rec.StreamSeq] {
			continue
		}
		if rec.StreamSeq != expectedSeq {
			errutil.CloseAndLog(rebuiltIdx, "rebuilt index")
			return nil, 0, fmt.Errorf("stream contiguity violation in local records during rebuild: expected seq %d, got %d", expectedSeq, rec.StreamSeq)
		}
		expectedSeq++
		seenSeqs[rec.StreamSeq] = true
		r, decErr := dec.Decode(rec.Payload)
		if decErr == nil && r.TypeID == record.TypeIDSnapshotPointer {
			if ptr, ok := r.Message.(*sdsv1.SnapshotPointer); ok && ptr != nil && ptr.GetRestoredFrom() != "" {
				newIdx, err := v.rebuildRestoreSnapshot(ctx, rebuiltIdx, ptr, rec.StreamSeq, highestReplayedIno)
				if err != nil {
					return nil, 0, err
				}
				rebuiltIdx = newIdx
				snapPos = rec.StreamSeq
				cr.DiscardPending()
				continue
			}
		}
		changes, err := cr.Feed(rec.StreamSeq, rec.Payload)
		if err != nil {
			errutil.CloseAndLog(rebuiltIdx, "rebuilt index")
			return nil, 0, fmt.Errorf("failed to feed local record at seq %d during rebuild: %w", rec.StreamSeq, err)
		}
		if err := applyChanges(changes); err != nil {
			errutil.CloseAndLog(rebuiltIdx, "rebuilt index")
			return nil, 0, err
		}
	}

	cr.DiscardPending()

	if err := v.registerMetadataTypesLocked(ctx, rebuiltIdx); err != nil {
		errutil.CloseAndLog(rebuiltIdx, "rebuilt index")
		return nil, 0, fmt.Errorf("failed to register metadata types after rebuild replay: %w", err)
	}

	// 6. Ensure stats row exists or backfill stats in the rebuilt index
	statsPK := sds.NewKeyFromBytes([]byte(VolumeStatsRowName))
	if msg, ok, sErr := rebuiltIdx.Get(ctx, VolumeStatsTypeName, statsPK); sErr == nil && ok && msg != nil {
		if vs, ok := msg.(*pb.VolumeStats); ok && vs != nil && highestReplayedIno > vs.GetMaxIno() {
			updatedStats := proto.CloneOf(vs)
			updatedStats.MaxIno = highestReplayedIno
			if def, _, ok := v.metadataStream.Registry().LookupByName(VolumeStatsTypeName); ok {
				kBytes, vBytes, err := sds.SplitKeyAndNonKey(updatedStats, def.GetKeyFields())
				if err != nil {
					if closeErr := rebuiltIdx.Close(); closeErr != nil {
						return nil, 0, fmt.Errorf("failed to split updated stats row (%v) and close failed: %w", err, closeErr)
					}
					return nil, 0, fmt.Errorf("failed to split updated stats row: %w", err)
				}
				if err := rebuiltIdx.ApplyBatch(ctx, []sds.Change{
					{
						Seq:      snapPos,
						TypeName: VolumeStatsTypeName,
						TypeID:   def.GetId(),
						Op:       sds.OpUpdate,
						Key:      sds.NewKeyFromBytes(kBytes),
						RawKey:   kBytes,
						RawVal:   vBytes,
						Row:      updatedStats,
					},
				}); err != nil {
					if closeErr := rebuiltIdx.Close(); closeErr != nil {
						return nil, 0, fmt.Errorf("failed to update stats in rebuilt index (%v) and close failed: %w", err, closeErr)
					}
					return nil, 0, fmt.Errorf("failed to update stats in rebuilt index: %w", err)
				}
			}
		}
	} else if sErr == nil && !ok {
		if stats, cErr := v.countStatsFromIndex(ctx, rebuiltIdx); cErr == nil && stats != nil {
			if def, _, ok := v.metadataStream.Registry().LookupByName(VolumeStatsTypeName); ok {
				kBytes, vBytes, err := sds.SplitKeyAndNonKey(stats, def.GetKeyFields())
				if err != nil {
					if closeErr := rebuiltIdx.Close(); closeErr != nil {
						return nil, 0, fmt.Errorf("failed to split backfilled stats row (%v) and close failed: %w", err, closeErr)
					}
					return nil, 0, fmt.Errorf("failed to split backfilled stats row: %w", err)
				}
				if err := rebuiltIdx.ApplyBatch(ctx, []sds.Change{
					{
						Seq:      snapPos,
						TypeName: VolumeStatsTypeName,
						TypeID:   def.GetId(),
						Op:       sds.OpCreate,
						Key:      sds.NewKeyFromBytes(kBytes),
						RawKey:   kBytes,
						RawVal:   vBytes,
						Row:      stats,
					},
				}); err != nil {
					if closeErr := rebuiltIdx.Close(); closeErr != nil {
						return nil, 0, fmt.Errorf("failed to apply backfilled stats (%v) and close failed: %w", err, closeErr)
					}
					return nil, 0, fmt.Errorf("failed to apply backfilled stats: %w", err)
				}
			}
		}
	}
	return rebuiltIdx, snapPos, nil
}

func (v *Volume) countStatsFromIndex(ctx context.Context, target sds.LocalIndex) (*pb.VolumeStats, error) {
	st := &pb.VolumeStats{Name: VolumeStatsRowName}
	for msg, err := range target.Scan(ctx, "objectfs.v1alpha1.Inode", nil) {
		if err != nil {
			return nil, err
		}
		if inode, ok := msg.(*pb.Inode); ok {
			UpdateStatsForInodeChange(st, nil, inode)
		}
	}
	for msg, err := range target.Scan(ctx, "objectfs.v1alpha1.FileChunk", nil) {
		if err != nil {
			return nil, err
		}
		if chunk, ok := msg.(*pb.FileChunk); ok {
			UpdateStatsForFileChunkChange(st, nil, chunk)
		}
	}
	return st, nil
}

// clearLocalMetadataDirLocked removes stale local metadata index entries from
// v.localStorageDir while preserving v.stagingDir and its sealed packs.
func (v *Volume) clearLocalMetadataDirLocked() error {
	entries, err := os.ReadDir(v.localStorageDir)
	if err != nil {
		if os.IsNotExist(err) {
			if mkdirErr := os.MkdirAll(v.localStorageDir, 0755); mkdirErr != nil {
				return fmt.Errorf("failed to recreate local storage dir %s: %w", v.localStorageDir, mkdirErr)
			}
			return nil
		}
		return fmt.Errorf("failed to read local storage dir %s: %w", v.localStorageDir, err)
	}
	stagingBase := filepath.Base(v.stagingDir)
	for _, entry := range entries {
		if v.stagingDir != "" && entry.Name() == stagingBase {
			continue
		}
		entryPath := filepath.Join(v.localStorageDir, entry.Name())
		if removeErr := os.RemoveAll(entryPath); removeErr != nil && !os.IsNotExist(removeErr) {
			return fmt.Errorf("failed to clear stale local metadata entry %s: %w", entryPath, removeErr)
		}
	}
	return nil
}

func (v *Volume) restoreSnapshotLocked(ctx context.Context) (initialized bool, err error) {
	ctx, span := scoped.StartSpan(ctx, spanVolumeOpenSnapshot)
	source := "none"
	var snapPos uint64
	defer func() {
		span.SetAttributes(attribute.String(attributeOpenSnapshotSource, source), attribute.Int64(attributeOpenSnapshotPosition, int64(snapPos)))
		scoped.EndSpan(span, &err)
	}()

	var remoteSnapKey string
	var remoteSnapPos uint64
	snapshotBackend := v.snapshotBackend()
	snapKey, rPos, err := v.indexFactory.FindLatestSnapshot(ctx, snapshotBackend, v.streamID.String(), 0)
	if err != nil {
		return false, fmt.Errorf("failed to find latest snapshot: %w", err)
	}
	if snapKey != "" {
		remoteSnapKey = snapKey
		remoteSnapPos = rPos
	}

	// 1. Check if local index is already open or existing, and not stale compared to remote snapshot
	// or ahead of v.stream's local watermark.
	isRemoteWAL := v.stream.ReplicationLevel() > walclient.Local
	discardLocalIndex := false
	if !isRemoteWAL {
		localWALHead, _, _ := v.stream.Watermarks()
		if v.metadataView != nil {
			pos := v.metadataView.Position()
			if pos > localWALHead {
				klog.Infof("Volume %s: local SQLite metadata index is ahead of local WAL watermark (local pos %d > WAL head %d); rebuilding", v.volumeID, pos, localWALHead)
				discardLocalIndex = true
			} else if pos > 0 && pos >= remoteSnapPos {
				snapPos = pos
				initialized = true
				source = "local"
			}
		} else if v.localStorageDir != "" {
			localIdx, found, err := v.indexFactory.OpenLocal(ctx, v.streamID.String(), v.localStorageDir)
			if err == nil && found && localIdx != nil {
				if localIdx.Position() > localWALHead {
					klog.Infof("Volume %s: local SQLite metadata index on disk is ahead of local WAL watermark (local pos %d > WAL head %d); rebuilding", v.volumeID, localIdx.Position(), localWALHead)
					errutil.CloseAndLog(localIdx, "ahead local index")
					discardLocalIndex = true
				} else if localIdx.Position() >= remoteSnapPos {
					if err := v.initMetadataViewLocked(ctx, localIdx); err != nil {
						return false, fmt.Errorf("failed to init metadata view from local index: %w", err)
					}
					if localIdx.Position() > 0 {
						snapPos = localIdx.Position()
						initialized = true
						source = "local"
					}
				} else {
					klog.Infof("Volume %s: local SQLite metadata index on disk is stale (local pos %d < remote snapshot pos %d); restoring snapshot %s", v.volumeID, localIdx.Position(), remoteSnapPos, remoteSnapKey)
					errutil.CloseAndLog(localIdx, "stale local index")
				}
			}
		}
	}

	// 2. Otherwise restore latest published snapshot
	if !initialized && remoteSnapKey != "" {
		if v.metadataView != nil {
			errutil.CloseAndLog(v.metadataView, "metadata view")
			v.metadataView = nil
		}
		restoredIdx, rPos, err := v.indexFactory.RestoreSnapshot(ctx, snapshotBackend, v.streamID.String(), remoteSnapKey, v.localStorageDir)
		if err != nil {
			return false, fmt.Errorf("failed to restore latest snapshot: %w", err)
		}
		if restoredIdx != nil {
			if err := v.importIndexRegistryLocked(restoredIdx); err != nil {
				errutil.CloseAndLog(restoredIdx, "restored index")
				return false, err
			}
			if err := v.initMetadataViewLocked(ctx, restoredIdx); err != nil {
				return false, fmt.Errorf("failed to init metadata view from restored snapshot: %w", err)
			}
			snapPos = rPos
			initialized = true
			source = "remote"
		}
	}

	if !initialized {
		if isRemoteWAL || discardLocalIndex {
			if v.metadataView != nil {
				errutil.CloseAndLog(v.metadataView, "metadata view")
				v.metadataView = nil
			}
			if v.localStorageDir != "" {
				if err := v.clearLocalMetadataDirLocked(); err != nil {
					return false, err
				}
			}
		}
		if v.metadataView == nil {
			if err := v.initMetadataViewLocked(ctx, nil); err != nil {
				return false, fmt.Errorf("failed to init empty metadata view: %w", err)
			}
		}
		source = "empty"
	}

	if snapPos > v.lastCommitSeq.Load() {
		v.lastCommitSeq.Store(snapPos)
	}
	v.replayStartPos = snapPos
	v.replaySnapshotLocation = remoteSnapKey
	v.latestSnapshotPosition = remoteSnapPos
	return initialized, nil
}

func (v *Volume) replayStreamLocked(ctx context.Context, snapPos uint64) (highestReplayedIno uint64, err error) {
	ctx, span := scoped.StartSpan(ctx, spanVolumeOpenReplay, attribute.Int64(attributeOpenReplayStartPosition, int64(snapPos)))
	var targetHead uint64
	var replayedRecords int64
	defer func() {
		span.SetAttributes(attribute.Int64(attributeOpenReplayTargetPosition, int64(targetHead)), attribute.Int64(attributeOpenReplayRecords, replayedRecords))
		scoped.EndSpan(span, &err)
	}()

	// Replay stream from snapPos
	cr := sds.NewChangeReader(record.WithDecoderRegistry(v.metadataStream.Registry()))
	cr.SetAcceptUnversioned(v.acceptUnversioned)
	seenSeqs := make(map[uint64]bool)
	expectedSeq := snapPos + 1

	applyChangeList := func(changes []sds.Change) error {
		if len(changes) == 0 {
			return nil
		}
		if err := v.metadataView.ApplyChangesSync(ctx, changes); err != nil {
			return fmt.Errorf("failed to apply recovered SDS changes: %w", err)
		}
		for _, ch := range changes {
			if ch.Seq > v.lastCommitSeq.Load() {
				v.lastCommitSeq.Store(ch.Seq)
			}
			if ch.TypeName == InodeTypeName {
				if in, ok := ch.Row.(*pb.Inode); ok && in != nil && in.GetIno() > highestReplayedIno {
					highestReplayedIno = in.GetIno()
				}
			}
		}
		return nil
	}

	localHead, witnessHead, _ := v.stream.Watermarks()
	targetHead = witnessHead
	if witnessHead == 0 && (v.stream.ReplicationLevel() == walclient.Local || len(v.stream.RecoveredRecords()) == 0) {
		targetHead = localHead
	}
	dec := record.NewDecoder(record.WithDecoderRegistry(v.metadataStream.Registry()))

	// 1. Authoritative tail from stream up to targetHead
	if targetHead > snapPos {
		tailIter, err := v.stream.Tail(ctx, snapPos)
		if err != nil {
			return 0, fmt.Errorf("failed to tail stream: %w", err)
		}
		for seq, payload := range tailIter {
			if seq <= snapPos || seenSeqs[seq] {
				continue
			}
			if seq != expectedSeq {
				return 0, fmt.Errorf("stream contiguity violation in stream tail: expected seq %d, got %d", expectedSeq, seq)
			}
			expectedSeq++
			seenSeqs[seq] = true
			replayedRecords++
			rec, decErr := dec.Decode(payload)
			if decErr != nil {
				klog.Warningf("volume %s: failed to decode authoritative record at seq %d: %v", v.volumeID, seq, decErr)
			} else if rec.TypeID == record.TypeIDTypeDefinition {
				if v.metadataView != nil && v.metadataStream != nil {
					if err := v.metadataView.SyncRegistry(ctx, v.metadataStream.Registry()); err != nil {
						return 0, fmt.Errorf("failed to sync registry with metadata view during replay: %w", err)
					}
				}
			} else if rec.TypeID == record.TypeIDSnapshotPointer {
				if ptr, ok := rec.Message.(*sdsv1.SnapshotPointer); ok && ptr != nil {
					if ptr.GetRestoredFrom() != "" {
						if err := v.applyRestoreRecordLocked(ctx, ptr, seq, &highestReplayedIno); err != nil {
							return 0, err
						}
						cr.DiscardPending()
						if seq >= targetHead {
							break
						}
						continue
					}
					v.snapshotPointers = append(v.snapshotPointers, ptr)
				}
			}
			changes, err := cr.Feed(seq, payload)
			if err != nil {
				return 0, fmt.Errorf("failed to feed authoritative record at seq %d: %w", seq, err)
			}
			if err := applyChangeList(changes); err != nil {
				return 0, err
			}
			if seq >= targetHead {
				break
			}
		}
		if expectedSeq-1 < targetHead {
			return 0, fmt.Errorf("failed to recover stream: expected head %d but only reached %d", targetHead, expectedSeq-1)
		}
	}

	// 2. Local records for the part the buffer doesn't have (unacknowledged writes > witnessHead, or local-only stream)
	recovered := v.stream.RecoveredRecords()
	for _, rec := range recovered {
		if rec.StreamSeq <= snapPos || rec.StreamSeq <= witnessHead || seenSeqs[rec.StreamSeq] {
			continue
		}
		if rec.StreamSeq != expectedSeq {
			return 0, fmt.Errorf("stream contiguity violation in local recovered records: expected seq %d, got %d", expectedSeq, rec.StreamSeq)
		}
		expectedSeq++
		seenSeqs[rec.StreamSeq] = true
		replayedRecords++
		r, decErr := dec.Decode(rec.Payload)
		if decErr != nil {
			klog.Warningf("volume %s: failed to decode local recovered record at seq %d: %v", v.volumeID, rec.StreamSeq, decErr)
		} else if r.TypeID == record.TypeIDTypeDefinition {
			if v.metadataView != nil && v.metadataStream != nil {
				if err := v.metadataView.SyncRegistry(ctx, v.metadataStream.Registry()); err != nil {
					return 0, fmt.Errorf("failed to sync registry with metadata view during replay: %w", err)
				}
			}
		} else if r.TypeID == record.TypeIDSnapshotPointer {
			if ptr, ok := r.Message.(*sdsv1.SnapshotPointer); ok && ptr != nil {
				if ptr.GetRestoredFrom() != "" {
					if err := v.applyRestoreRecordLocked(ctx, ptr, rec.StreamSeq, &highestReplayedIno); err != nil {
						return 0, err
					}
					cr.DiscardPending()
					continue
				}
				v.snapshotPointers = append(v.snapshotPointers, ptr)
			}
		}
		changes, err := cr.Feed(rec.StreamSeq, rec.Payload)
		if err != nil {
			return 0, fmt.Errorf("failed to feed local recovered record at seq %d: %w", rec.StreamSeq, err)
		}
		if err := applyChangeList(changes); err != nil {
			return 0, err
		}
	}

	cr.DiscardPending()
	return highestReplayedIno, nil
}

func (v *Volume) loadFromBackendMetadataLocked(ctx context.Context) error {
	initialized, err := v.restoreSnapshotLocked(ctx)
	if err != nil {
		return err
	}
	highestReplayedIno, err := v.replayStreamLocked(ctx, v.replayStartPos)
	if err != nil {
		return err
	}

	if err := v.registerMetadataTypesLocked(ctx, v.metadataView); err != nil {
		return fmt.Errorf("failed to register metadata types after replay: %w", err)
	}
	if v.metadataView != nil {
		if err := v.metadataView.LoadStats(ctx); err != nil {
			return fmt.Errorf("failed to load metadata view stats after replay: %w", err)
		}
	}

	if !initialized {
		rootKey := pb.InodeKey(1)
		msg, ok, err := v.metadataView.Get(ctx, InodeTypeName, rootKey)
		if err != nil {
			return fmt.Errorf("failed to get root inode: %w", err)
		}
		if !ok || msg == nil {
			rootInodeMsg := &pb.Inode{
				Ino:        proto.Uint64(1),
				Mode:       0755 | syscall.S_IFDIR,
				Mtime:      timestamppb.Now(),
				IsDir:      true,
				Nlink:      2,
				XattrCount: proto.Uint32(0),
			}
			keyBytes, valBytes, err := sds.SplitKeyAndNonKey(rootInodeMsg, []int32{1})
			if err != nil {
				return fmt.Errorf("failed to split key for root inode: %w", err)
			}
			initChanges := []sds.Change{
				{
					Seq:      0,
					TypeName: InodeTypeName,
					Op:       sds.OpCreate,
					Key:      sds.NewKeyFromBytes(keyBytes),
					RawKey:   keyBytes,
					RawVal:   valBytes,
					Row:      rootInodeMsg,
				},
			}
			if err := v.metadataView.ApplyChangesSync(ctx, initChanges); err != nil {
				return fmt.Errorf("failed to apply root inode change: %w", err)
			}
		}
		v.rootInodeID = 1
		v.nextInode = erofs.DefaultInodeStride
	}

	v.initLiveStatsLocked()

	cleanedCount, err := v.cleanOrphanInodesLocked(ctx)
	if err != nil {
		klog.Warningf("Failed to clean orphan inodes during volume load: %v", err)
	}
	if cleanedCount > 0 {
		if err := v.flushOverlayLocked(ctx); err != nil {
			return fmt.Errorf("failed to flush overlay after clean orphan inodes: %w", err)
		}
	}

	if v.metadataView != nil {
		v.metadataView.ClearCache()
	}

	if err := v.initNextInodeFromStatsLocked(ctx, highestReplayedIno); err != nil {
		return fmt.Errorf("failed to initialize next inode from stats: %w", err)
	}
	v.assertStatsMatchLocked("after loadFromBackendMetadataLocked")
	return nil
}

func (v *Volume) LoadFromBackend(ctx context.Context) error {
	v.mu.Lock()
	defer v.mu.Unlock()

	return v.loadFromBackendMetadataLocked(ctx)
}

// CreateSnapshot creates and returns a new index snapshot of the current volume state,
// waiting until the appended SnapshotPointer record reaches the volume's durability level.
func (v *Volume) CreateSnapshot(ctx context.Context, name string) (string, error) {
	snapshotName, snapshotPosition, sequence, err := v.writeSnapshotPointer(ctx, name)
	if err != nil {
		return "", err
	}
	// Wait for the SnapshotPointer record's sequence to reach the volume's durability level
	// with no locks held. On wait failure, the pointer is already sequenced and applied
	// in memory, so a retry with the same name appends a second pointer with that name.
	if err := v.waitForSequence(ctx, sequence); err != nil {
		return "", fmt.Errorf("failed to wait for snapshot pointer durability: %w", err)
	}
	v.trimStreamHistory(ctx, snapshotPosition)
	return snapshotName, nil
}

func isValidSnapshotName(name string) bool {
	return isValidVolumeID(name)
}

// lockForSnapshotPublishLocked acquires v.mu after ensuring that any local
// packs needed for a self-contained snapshot have been sealed and uploaded to
// object storage. On BLOB_DURABILITY_LOCAL volumes, it always seals any open
// local pack and waits for pending background uploads. On BLOB_DURABILITY_NONE
// volumes, when uploadLocalOnlyPacks is true (explicit CreateSnapshot), it
// seals any open local pack and synchronously uploads local-only packs to
// object storage; when false (periodic FlushToBackend), it skips pack uploads.
// When it returns nil, v.mu is held for writing and the caller must unlock it.
// Requires v.snapshotMu held and v.mu not held.
func (v *Volume) lockForSnapshotPublishLocked(ctx context.Context, uploadLocalOnlyPacks bool) error {
	for {
		v.mu.Lock()
		switch v.effective.blobDurability {
		case pb.BlobDurability_BLOB_DURABILITY_LOCAL:
			v.stagingMu.Lock()
			hasOpenPack := v.activePack != nil && v.activePack.Count() > 0
			pendingPackIDs := v.pendingLocalPackIDsLocked()
			v.stagingMu.Unlock()
			gate := v.walGate.Load()
			hasQueuedWAL := gate != nil && gate.HasPending()
			var targetWALSeq uint64
			if hasQueuedWAL {
				targetWALSeq = gate.AssignedSeq()
			}
			if !hasOpenPack && len(pendingPackIDs) == 0 && !hasQueuedWAL {
				return nil
			}
			v.mu.Unlock()
			if hasOpenPack {
				if err := v.sealOpenLocalPack(ctx, pb.BlobDurability_BLOB_DURABILITY_LOCAL); err != nil {
					return fmt.Errorf("failed sealing open local pack before snapshot: %w", err)
				}
			}
			if len(pendingPackIDs) > 0 {
				if err := v.waitForLocalPackUploads(ctx, pendingPackIDs); err != nil {
					return fmt.Errorf("failed waiting for local pack uploads before snapshot: %w", err)
				}
			}
			if hasQueuedWAL {
				if err := v.waitForLocalGate(ctx, targetWALSeq); err != nil {
					return fmt.Errorf("failed draining queued WAL records before snapshot: %w", err)
				}
			}
		case pb.BlobDurability_BLOB_DURABILITY_NONE:
			if !uploadLocalOnlyPacks {
				return nil
			}
			v.stagingMu.Lock()
			hasOpenPack := v.activePack != nil && v.activePack.Count() > 0
			pendingPackIDs := v.unuploadedNonePackIDsLocked()
			v.stagingMu.Unlock()
			if !hasOpenPack && len(pendingPackIDs) == 0 {
				return nil
			}
			v.mu.Unlock()
			if hasOpenPack {
				if err := v.sealOpenLocalPack(ctx, pb.BlobDurability_BLOB_DURABILITY_NONE); err != nil {
					return fmt.Errorf("failed sealing open local pack before snapshot: %w", err)
				}
			}
			if len(pendingPackIDs) > 0 {
				if err := v.uploadNonePacksForSnapshot(ctx, pendingPackIDs); err != nil {
					return fmt.Errorf("failed uploading local packs before snapshot: %w", err)
				}
			}
		default:
			return nil
		}
	}
}

// writeSnapshotPointer publishes a snapshot to backend and records its pointer under locks.
// Takes snapshotMu and v.mu.
func (v *Volume) writeSnapshotPointer(ctx context.Context, name string) (string, uint64, uint64, error) {
	if name != "" && !isValidSnapshotName(name) {
		return "", 0, 0, fmt.Errorf("%w: %q (must match [A-Za-z0-9._-] and not be '.' or '..')", ErrInvalidSnapshotName, name)
	}

	if err := v.Fsync(ctx, v.rootInodeID); err != nil {
		return "", 0, 0, fmt.Errorf("failed to sync volume before snapshot: %w", err)
	}

	v.snapshotMu.Lock()
	defer v.snapshotMu.Unlock()

	if err := v.lockForSnapshotPublishLocked(ctx, true); err != nil {
		return "", 0, 0, err
	}
	defer v.mu.Unlock()

	snap, ok := v.metadataView.Index().(sds.Snapshotter)
	if !ok {
		return "", 0, 0, fmt.Errorf("volume metadata index does not support snapshots")
	}

	if name != "" {
		existing, err := v.getSnapshotCatalogEntryLocked(ctx, name)
		if err != nil && !errors.Is(err, objectstore.ErrNotFound) {
			return "", 0, 0, err
		}
		if existing != nil {
			return "", 0, 0, fmt.Errorf("%w: %q", ErrSnapshotAlreadyExists, name)
		}
	}

	if err := v.flushOverlayLocked(ctx); err != nil {
		return "", 0, 0, fmt.Errorf("failed to flush overlay before snapshot: %w", err)
	}

	snapKey, actualPos, err := snap.PublishSnapshot(ctx, v.snapshotBackend())
	if err != nil {
		return "", 0, 0, fmt.Errorf("failed to publish index snapshot: %w", err)
	}

	snapshotName := name
	if snapshotName == "" {
		snapshotName = path.Base(snapKey)
	}

	pointer := &sdsv1.SnapshotPointer{
		Position:  actualPos,
		Format:    v.indexFactory.Format(),
		Location:  snapKey,
		Name:      snapshotName,
		CreatedAt: timestamppb.New(v.now().UTC()),
	}

	var sequence uint64
	var snapshotPosition uint64
	if v.metadataStream != nil && snapKey != "" {
		appendedSequence, err := v.metadataStream.AppendSnapshotPointer(ctx, pointer)
		if err != nil {
			return "", 0, 0, fmt.Errorf("failed to append snapshot pointer: %w", err)
		}
		sequence = appendedSequence
		snapshotPosition = actualPos
	}
	if name != "" && snapKey != "" {
		if err := v.putSnapshotCatalogEntryLocked(ctx, pointer); err != nil {
			return "", 0, 0, err
		}
	}
	v.snapshotPointers = append(v.snapshotPointers, pointer)
	if name == "" && snapKey != "" {
		if err := v.pruneSnapshotsLocked(ctx); err != nil {
			return "", 0, 0, err
		}
	}

	return snapshotName, snapshotPosition, sequence, nil
}

func (v *Volume) snapshotCatalogPrefixLocked() string {
	return fmt.Sprintf("volumes/%s/snapshots/", v.volumeID)
}

func (v *Volume) snapshotCatalogKeyLocked(name string) string {
	return v.snapshotCatalogPrefixLocked() + name + ".json"
}

func (v *Volume) putSnapshotCatalogEntryLocked(ctx context.Context, pointer *sdsv1.SnapshotPointer) error {
	encoded, err := protojson.Marshal(pointer)
	if err != nil {
		return fmt.Errorf("failed to encode snapshot catalogue entry: %w", err)
	}
	entryStream := blob.NewByteStreamFromBytes(encoded)
	defer errutil.CloseAndLog(entryStream, "snapshot catalogue entry")
	if _, err := v.backend.PutObject(ctx, "", v.snapshotCatalogKeyLocked(pointer.GetName()), entryStream); err != nil {
		return fmt.Errorf("failed to write snapshot catalogue entry for %q: %w", pointer.GetName(), err)
	}
	return nil
}

func (v *Volume) getSnapshotCatalogEntryLocked(ctx context.Context, name string) (*sdsv1.SnapshotPointer, error) {
	key := v.snapshotCatalogKeyLocked(name)
	var encoded bytes.Buffer
	if _, err := v.backend.GetObject(ctx, "", key, 0, 0, &encoded); err != nil {
		return nil, fmt.Errorf("failed to read snapshot catalogue entry %s: %w", key, err)
	}
	pointer := &sdsv1.SnapshotPointer{}
	if err := (protojson.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(encoded.Bytes(), pointer); err != nil {
		return nil, fmt.Errorf("failed to decode snapshot catalogue entry %s: %w", key, err)
	}
	if pointer.GetName() == "" || pointer.GetLocation() == "" {
		return nil, fmt.Errorf("snapshot catalogue entry %s is empty or missing required fields", key)
	}
	if pointer.GetName() != name {
		return nil, fmt.Errorf("snapshot catalogue entry %s has name %q, want %q", key, pointer.GetName(), name)
	}
	return pointer, nil
}

func (v *Volume) readSnapshotCatalogLocked(ctx context.Context) (map[string]*sdsv1.SnapshotPointer, error) {
	prefix := v.snapshotCatalogPrefixLocked()
	entries := make(map[string]*sdsv1.SnapshotPointer)
	for object, err := range v.backend.ListObjects(ctx, "", prefix) {
		if err != nil {
			return nil, fmt.Errorf("failed to list snapshot catalogue: %w", err)
		}
		if !strings.HasSuffix(object.Key, ".json") {
			return nil, fmt.Errorf("unexpected snapshot catalogue object %s", object.Key)
		}
		keyName := strings.TrimSuffix(strings.TrimPrefix(object.Key, prefix), ".json")
		if !isValidSnapshotName(keyName) {
			return nil, fmt.Errorf("invalid snapshot catalogue key %s", object.Key)
		}
		pointer, err := v.getSnapshotCatalogEntryLocked(ctx, keyName)
		if err != nil {
			return nil, err
		}
		entries[keyName] = pointer
	}
	return entries, nil
}

// ListSnapshots returns all snapshot pointers for this volume sorted chronologically / by position.
func (v *Volume) ListSnapshots(ctx context.Context) ([]*sdsv1.SnapshotPointer, error) {
	v.mu.RLock()
	defer v.mu.RUnlock()
	return v.listSnapshotsLocked(ctx)
}

func (v *Volume) listSnapshotsLocked(ctx context.Context) ([]*sdsv1.SnapshotPointer, error) {
	pointers, _, _, err := v.listSnapshotsWithMissingLocked(ctx)
	return pointers, err
}

func (v *Volume) listSnapshotsWithMissingLocked(ctx context.Context) ([]*sdsv1.SnapshotPointer, map[string]bool, map[string]*sdsv1.SnapshotPointer, error) {
	missing := make(map[string]bool)
	pointersByLoc := make(map[string]*sdsv1.SnapshotPointer)
	for _, ptr := range v.snapshotPointers {
		if ptr.GetRestoredFrom() != "" {
			continue
		}
		if ptr.GetLocation() != "" && (ptr.GetName() != path.Base(ptr.GetLocation()) || ptr.GetClonedFrom() != "") {
			unnamed := proto.CloneOf(ptr)
			unnamed.Name = path.Base(ptr.GetLocation())
			unnamed.ClonedFrom = ""
			pointersByLoc[ptr.GetLocation()] = unnamed
			continue
		}
		pointersByLoc[ptr.GetLocation()] = ptr
	}

	var res []*sdsv1.SnapshotPointer
	format := v.indexFactory.Format()
	prefix := fmt.Sprintf("streams/%s/snapshots/%s/", v.streamID.String(), format)
	var entries []objectstore.ObjectEntry
	for entry, listErr := range v.backend.ListObjects(ctx, "", prefix) {
		if listErr != nil {
			return nil, nil, nil, fmt.Errorf("failed to list snapshot objects from backend: %w", listErr)
		}
		entries = append(entries, entry)
	}
	existingKeys := make(map[string]bool, len(entries))
	for _, entry := range entries {
		existingKeys[entry.Key] = true
	}
	for location := range pointersByLoc {
		if strings.HasPrefix(location, prefix) && !existingKeys[location] {
			delete(pointersByLoc, location)
		}
	}
	for _, entry := range entries {
		key := entry.Key
		if _, ok := pointersByLoc[key]; !ok {
			var pos uint64
			var parseErr error
			if format == "sqlite" {
				_, pos, parseErr = sqlite.ParseSnapshotKey(key)
			} else if format == "memory" {
				_, pos, parseErr = memtable.ParseSnapshotKey(key)
			} else if format == "table" {
				_, pos, parseErr = table.ParseSnapshotKey(key)
			}
			if parseErr != nil {
				return nil, nil, nil, fmt.Errorf("failed to parse snapshot key %q: %w", key, parseErr)
			}
			pointer := &sdsv1.SnapshotPointer{
				Position: pos,
				Format:   format,
				Location: key,
				Name:     path.Base(key),
			}
			if !entry.LastModified.IsZero() {
				pointer.CreatedAt = timestamppb.New(entry.LastModified.UTC())
			}
			pointersByLoc[key] = pointer
		}
	}

	catalog, err := v.readSnapshotCatalogLocked(ctx)
	if err != nil {
		return nil, nil, nil, err
	}
	for _, pointer := range catalog {
		location := pointer.GetLocation()
		if !existingKeys[location] {
			missing[location] = true
			scoped.Log(ctx).Error(objectstore.ErrNotFound, "snapshot in catalogue has no snapshot object",
				"volume", v.volumeID, "snapshot", pointer.GetName(), "location", location)
		}
		delete(pointersByLoc, location)
		res = append(res, pointer)
	}

	for _, ptr := range pointersByLoc {
		res = append(res, ptr)
	}
	sort.Slice(res, func(i, j int) bool {
		if res[i].GetPosition() != res[j].GetPosition() {
			return res[i].GetPosition() < res[j].GetPosition()
		}
		return res[i].GetName() < res[j].GetName()
	})
	return res, missing, catalog, nil
}

// LookupSnapshot resolves a snapshot by catalogue name or unnamed file/location and verifies its object exists.
func (v *Volume) LookupSnapshot(ctx context.Context, snapshotName string) (*sdsv1.SnapshotPointer, error) {
	v.mu.RLock()
	defer v.mu.RUnlock()
	return v.lookupSnapshotLocked(ctx, snapshotName, true)
}

func (v *Volume) lookupSnapshotPointer(ctx context.Context, snapshotName string) (*sdsv1.SnapshotPointer, error) {
	v.mu.RLock()
	defer v.mu.RUnlock()
	return v.lookupSnapshotLocked(ctx, snapshotName, false)
}

func (v *Volume) lookupSnapshotLocked(ctx context.Context, snapshotName string, requireObject bool) (*sdsv1.SnapshotPointer, error) {
	if snapshotName == "" {
		return nil, fmt.Errorf("%w: %q", ErrSnapshotNotFound, snapshotName)
	}
	var pointer *sdsv1.SnapshotPointer
	if isValidSnapshotName(snapshotName) {
		entry, err := v.getSnapshotCatalogEntryLocked(ctx, snapshotName)
		if err == nil {
			pointer = entry
		} else if !errors.Is(err, objectstore.ErrNotFound) {
			return nil, err
		}
	}
	if pointer == nil {
		pointers, err := v.listSnapshotsLocked(ctx)
		if err != nil {
			return nil, err
		}
		for _, candidate := range pointers {
			if snapshotMatches(candidate, snapshotName) {
				pointer = candidate
				break
			}
		}
	}
	if pointer == nil {
		return nil, fmt.Errorf("%w: %q", ErrSnapshotNotFound, snapshotName)
	}
	if requireObject && pointer.GetLocation() != "" {
		if _, err := v.backend.GetObject(ctx, "", pointer.GetLocation(), 0, 1, io.Discard); err != nil {
			if errors.Is(err, objectstore.ErrNotFound) {
				return nil, fmt.Errorf("%w: snapshot %q object %q is missing", ErrSnapshotObjectMissing, snapshotName, pointer.GetLocation())
			}
			return nil, fmt.Errorf("failed to verify snapshot %q object %q: %w", snapshotName, pointer.GetLocation(), err)
		}
	}
	return pointer, nil
}

// GetSnapshotInfo returns metadata (position, created_at timestamp) for a snapshot.
func (v *Volume) GetSnapshotInfo(ctx context.Context, snapshotName string) (*pb.SnapshotInfo, error) {
	v.mu.RLock()
	defer v.mu.RUnlock()
	return v.getSnapshotInfoLocked(ctx, snapshotName)
}

// snapshotMatches reports whether pointer matches the specified name by Name, Location,
// or basename of Location.
func snapshotMatches(pointer *sdsv1.SnapshotPointer, name string) bool {
	if pointer == nil || name == "" {
		return false
	}
	return pointer.GetName() == name || pointer.GetLocation() == name || path.Base(pointer.GetLocation()) == name
}

func snapshotInfoFromPointer(pointer *sdsv1.SnapshotPointer) *pb.SnapshotInfo {
	if pointer == nil {
		return nil
	}
	return &pb.SnapshotInfo{
		Name:      pointer.GetName(),
		Position:  pointer.GetPosition(),
		CreatedAt: pointer.GetCreatedAt(),
	}
}

func (v *Volume) getSnapshotInfoLocked(ctx context.Context, snapshotName string) (*pb.SnapshotInfo, error) {
	pointer, err := v.lookupSnapshotLocked(ctx, snapshotName, false)
	if err != nil {
		return nil, err
	}
	return snapshotInfoFromPointer(pointer), nil
}

// ErrSnapshotNotFound indicates that the requested snapshot was not found.
var ErrSnapshotNotFound = errors.New("snapshot not found")

// DeleteSnapshot removes the named snapshot pointer and its backend snapshot object.
// Rules enforced:
// - Never delete the newest snapshot (recovery needs it).
// - Never delete a snapshot the live stream still depends on (the one the current replay starts from).
// - Deletion is idempotent (returns success if the snapshot is not found).
// A failed delete leaves the snapshot listed and the call is safe to repeat.
// Blobs are not touched: they are content-addressed and global, and global GC reclaims them later.
func (v *Volume) DeleteSnapshot(ctx context.Context, name string) error {
	v.snapshotMu.Lock()
	defer v.snapshotMu.Unlock()

	v.mu.Lock()
	defer v.mu.Unlock()

	return v.deleteSnapshotLocked(ctx, name)
}

func (v *Volume) deleteSnapshotLocked(ctx context.Context, name string) error {
	pointers, missing, catalog, err := v.listSnapshotsWithMissingLocked(ctx)
	if err != nil {
		return fmt.Errorf("failed to list snapshots: %w", err)
	}
	if len(pointers) == 0 {
		return nil
	}

	var targetPointer *sdsv1.SnapshotPointer
	for _, pointer := range pointers {
		if snapshotMatches(pointer, name) {
			targetPointer = pointer
			break
		}
	}
	if targetPointer == nil {
		return nil
	}

	catalogEntry, targetInCatalog := catalog[targetPointer.GetName()]
	targetInCatalog = targetInCatalog && catalogEntry.GetLocation() == targetPointer.GetLocation()
	if targetInCatalog {
		for entryName, entryPointer := range catalog {
			if entryName != targetPointer.GetName() && entryPointer.GetLocation() == targetPointer.GetLocation() {
				if err := v.backend.DeleteObject(ctx, "", v.snapshotCatalogKeyLocked(targetPointer.GetName())); err != nil {
					return fmt.Errorf("failed to delete snapshot catalogue entry for %q: %w", name, err)
				}
				return nil
			}
		}
	}

	var newestPointer *sdsv1.SnapshotPointer
	for index := len(pointers) - 1; index >= 0; index-- {
		if !missing[pointers[index].GetLocation()] {
			newestPointer = pointers[index]
			break
		}
	}
	if newestPointer != nil && targetPointer.GetLocation() == newestPointer.GetLocation() {
		return ErrNewestSnapshot
	}

	if (v.replayStartPos > 0 && targetPointer.GetPosition() == v.replayStartPos) ||
		(v.replaySnapshotLocation != "" && targetPointer.GetLocation() == v.replaySnapshotLocation) {
		return ErrSnapshotInUse
	}

	if targetPointer.GetLocation() != "" {
		if err := v.backend.DeleteObject(ctx, "", targetPointer.GetLocation()); err != nil {
			return fmt.Errorf("failed to delete snapshot object %s: %w", targetPointer.GetLocation(), err)
		}
	}
	if targetInCatalog {
		if err := v.backend.DeleteObject(ctx, "", v.snapshotCatalogKeyLocked(targetPointer.GetName())); err != nil {
			return fmt.Errorf("failed to delete snapshot catalogue entry for %q: %w", name, err)
		}
	}

	var remainingPointers []*sdsv1.SnapshotPointer
	for _, pointer := range v.snapshotPointers {
		if pointer.GetLocation() == targetPointer.GetLocation() {
			continue
		}
		remainingPointers = append(remainingPointers, pointer)
	}
	v.snapshotPointers = remainingPointers

	return nil
}

// pruneSnapshotsLocked deletes unnamed snapshots excluded by the volume's effective
// SnapshotPolicy. Named catalogue snapshots, the newest snapshot, and any snapshot
// pinned by live recovery are preserved; backend delete errors are propagated without
// dropping in-memory pointers. Requires v.snapshotMu and v.mu held.
func (v *Volume) pruneSnapshotsLocked(ctx context.Context) error {
	policy := v.effective.snapshotPolicy
	if policy == nil || (policy.GetKeepLast() == 0 && len(policy.GetTiers()) == 0) {
		return nil
	}
	pointers, _, catalog, err := v.listSnapshotsWithMissingLocked(ctx)
	if err != nil {
		return fmt.Errorf("failed to list snapshots for pruning: %w", err)
	}
	catalogLocations := make(map[string]bool, len(catalog))
	for _, entry := range catalog {
		if entry.GetLocation() != "" {
			catalogLocations[entry.GetLocation()] = true
		}
	}
	candidates := selectSnapshotsToPrune(pointers, policy)
	for _, candidate := range candidates {
		if catalogLocations[candidate.GetLocation()] {
			continue
		}
		target := candidate.GetLocation()
		if target == "" {
			target = candidate.GetName()
		}
		if err := v.deleteSnapshotLocked(ctx, target); err != nil {
			if errors.Is(err, ErrNewestSnapshot) || errors.Is(err, ErrSnapshotInUse) {
				continue
			}
			return err
		}
	}
	return nil
}

// ErrVolumeAlreadyExists indicates that the volume already has durable state.
var ErrVolumeAlreadyExists = errors.New("volume already exists")

// RestoreSnapshot restores the volume filesystem state to a specific snapshot,
// waiting until the appended restore record reaches the volume's durability level.
// A restore is appended to the stream as a Restore record (SnapshotPointer with restored_from set)
// at the head (H+1). The index is restored from the snapshot, its position set to H+1, stats and
// allocator re-initialized (with inode numbers monotonic across the restore), and a fresh index
// snapshot published at H+1 so recovery has a snapshot that already reflects the restore.
// Returns the published snapshot info on success.
func (v *Volume) RestoreSnapshot(ctx context.Context, snapshotName string) (*pb.SnapshotInfo, error) {
	snapshotInfo, restoreSequence, err := v.writeRestoreRecord(ctx, snapshotName)
	if err != nil {
		return nil, err
	}
	// Wait for the restore record's sequence to reach the volume's durability level
	// with no locks held. On wait failure, the restore has already occurred in memory
	// and published a fresh snapshot, so a retry will perform the restore again.
	if err := v.waitForSequence(ctx, restoreSequence); err != nil {
		return nil, fmt.Errorf("failed to wait for restore record durability: %w", err)
	}
	v.trimStreamHistory(ctx, snapshotInfo.GetPosition())
	if v.broadcaster != nil {
		v.broadcaster.Broadcast(v.volumeID, &pb.WatchVolumeResponse{
			EventType:      pb.WatchEventType_EVENT_RESTORED,
			StreamPosition: restoreSequence,
		})
	}
	return snapshotInfo, nil
}

// writeRestoreRecord restores the filesystem state under locks and returns the new snapshot info and restore sequence.
// Takes stagingMu (temporarily), snapshotMu, and v.mu.
func (v *Volume) writeRestoreRecord(ctx context.Context, snapshotName string) (*pb.SnapshotInfo, uint64, error) {
	if gate := v.walGate.Load(); gate != nil {
		gate.DiscardPending()
	}
	v.stagingMu.Lock()
	if err := v.resetStagingDirLocked(ctx); err != nil {
		v.stagingMu.Unlock()
		return nil, 0, err
	}
	v.stagingMu.Unlock()

	v.snapshotMu.Lock()
	defer v.snapshotMu.Unlock()

	v.mu.Lock()
	defer v.mu.Unlock()
	if gate := v.walGate.Load(); gate != nil {
		gate.DiscardPending()
	}
	v.contentGenEpoch++
	v.inodeContentGen = nil

	targetPtr, err := v.lookupSnapshotLocked(ctx, snapshotName, true)
	if err != nil {
		return nil, 0, err
	}

	if err := v.flushOverlayLocked(ctx); err != nil {
		return nil, 0, fmt.Errorf("failed to flush overlay before restore: %w", err)
	}

	var preRestoreMaxIno uint64
	if v.liveStats != nil {
		preRestoreMaxIno = v.liveStats.GetMaxIno()
	}
	if v.nextInode > preRestoreMaxIno {
		preRestoreMaxIno = v.nextInode
	}

	restorePtr := &sdsv1.SnapshotPointer{
		Position:     targetPtr.GetPosition(),
		Format:       targetPtr.GetFormat(),
		Location:     targetPtr.GetLocation(),
		Name:         snapshotName,
		CreatedAt:    timestamppb.Now(),
		RestoredFrom: targetPtr.GetLocation(),
	}

	var restoreSeq uint64
	if v.metadataStream != nil {
		seq, err := v.metadataStream.AppendSnapshotPointer(ctx, restorePtr)
		if err != nil {
			return nil, 0, fmt.Errorf("failed to append restore record: %w", err)
		}
		restoreSeq = seq
	} else {
		restoreSeq = v.lastCommitSeq.Load() + 1
	}
	v.lastCommitSeq.Store(restoreSeq)

	if v.stream.ReplicationLevel() == walclient.Permanent {
		if err := v.stream.Flush(ctx); err != nil {
			return nil, 0, fmt.Errorf("failed to flush WAL stream after restore: %w", err)
		}
	}

	if v.metadataView != nil {
		if err := v.metadataView.Close(); err != nil {
			return nil, 0, fmt.Errorf("failed to close metadata view: %w", err)
		}
		v.metadataView = nil
	}

	restoredIdx, err := v.rebuildRestoreSnapshot(ctx, nil, restorePtr, restoreSeq, preRestoreMaxIno)
	if err != nil {
		return nil, 0, fmt.Errorf("failed to restore snapshot %q: %w", snapshotName, err)
	}

	if err := v.initMetadataViewLocked(ctx, restoredIdx); err != nil {
		return nil, 0, fmt.Errorf("failed to init metadata view from restored snapshot: %w", err)
	}
	v.lastCommitSeq.Store(restoreSeq)

	v.metadataView.ClearCache()
	// Active file handles (v.handles) and open inode refcounts (v.openInodes)
	// are retained across snapshot restore because they refer to the running clients.
	v.initLiveStatsLocked()
	if err := v.initNextInodeFromStatsLocked(ctx, preRestoreMaxIno); err != nil {
		return nil, 0, fmt.Errorf("failed to initialize next inode from stats: %w", err)
	}
	v.assertStatsMatchLocked("after RestoreSnapshot")

	snap, ok := v.metadataView.Index().(sds.Snapshotter)
	if !ok {
		return nil, 0, fmt.Errorf("volume metadata index does not support snapshots")
	}

	freshKey, freshPos, err := snap.PublishSnapshot(ctx, v.snapshotBackend())
	if err != nil {
		return nil, 0, fmt.Errorf("failed to publish fresh index snapshot after restore: %w", err)
	}

	freshPtr := &sdsv1.SnapshotPointer{
		Position:  freshPos,
		Format:    v.indexFactory.Format(),
		Location:  freshKey,
		Name:      path.Base(freshKey),
		CreatedAt: timestamppb.Now(),
	}
	v.replayStartPos = freshPos
	v.replaySnapshotLocation = freshKey
	v.snapshotPointers = append(v.snapshotPointers, restorePtr, freshPtr)

	return snapshotInfoFromPointer(freshPtr), restoreSeq, nil
}

// InitFromSnapshot initializes the volume with a fresh metadata stream whose initial state
// is loaded from the specified source snapshot, and publishes the new volume's first snapshot.
func (v *Volume) InitFromSnapshot(ctx context.Context, sourceVolumeID string, sourceSnapshotBackend ObjectStorageBackend, snapshotName, snapshotLocation string) error {
	if sourceSnapshotBackend == nil {
		sourceSnapshotBackend = v.backend
	}

	v.stagingMu.Lock()
	if err := v.resetStagingDirLocked(ctx); err != nil {
		v.stagingMu.Unlock()
		return err
	}
	v.stagingMu.Unlock()

	v.snapshotMu.Lock()
	defer v.snapshotMu.Unlock()

	v.mu.Lock()
	defer v.mu.Unlock()

	if v.stream != nil {
		localHead, witnessHead, permanentHead := v.stream.Watermarks()
		if localHead > 0 || witnessHead > 0 || permanentHead > 0 || len(v.stream.RecoveredRecords()) > 0 {
			return fmt.Errorf("%w: volume %s stream has existing records", ErrVolumeAlreadyExists, v.volumeID)
		}
	}
	existingSnapshots, err := v.listSnapshotsLocked(ctx)
	if err != nil {
		return fmt.Errorf("failed to check existing snapshots: %w", err)
	}
	if len(existingSnapshots) > 0 {
		return fmt.Errorf("%w: volume %s has existing snapshots", ErrVolumeAlreadyExists, v.volumeID)
	}

	if v.metadataView != nil {
		if err := v.metadataView.Close(); err != nil {
			return fmt.Errorf("failed to close existing metadata view: %w", err)
		}
		v.metadataView = nil
	}

	restoredIndex, _, err := v.indexFactory.RestoreSnapshot(ctx, sourceSnapshotBackend, v.streamID.String(), snapshotLocation, v.localStorageDir)
	if err != nil {
		return fmt.Errorf("failed to restore snapshot index: %w", err)
	}

	if err := restoredIndex.SetPosition(0); err != nil {
		if closeErr := restoredIndex.Close(); closeErr != nil {
			return fmt.Errorf("failed to set position (%v) and close failed: %w", err, closeErr)
		}
		return fmt.Errorf("failed to set position on restored index: %w", err)
	}

	if err := v.importIndexRegistryLocked(restoredIndex); err != nil {
		if closeErr := restoredIndex.Close(); closeErr != nil {
			return fmt.Errorf("failed to import snapshot registry (%v) and close failed: %w", err, closeErr)
		}
		return err
	}

	if err := v.registerMetadataTypesLocked(ctx, restoredIndex); err != nil {
		if closeErr := restoredIndex.Close(); closeErr != nil {
			return fmt.Errorf("failed to register metadata types (%v) and close failed: %w", err, closeErr)
		}
		return err
	}

	if err := clearClonedEncryptionKeys(ctx, restoredIndex); err != nil {
		clearErr := fmt.Errorf("failed to clear inherited encryption keys: %w", err)
		if closeErr := restoredIndex.Close(); closeErr != nil {
			return errors.Join(clearErr, fmt.Errorf("close restored index: %w", closeErr))
		}
		return clearErr
	}

	cloneCtx, releaseDEK, err := v.seedInitialDEKLocked(ctx, restoredIndex)
	if err != nil {
		if closeErr := restoredIndex.Close(); closeErr != nil {
			return errors.Join(err, fmt.Errorf("close restored index: %w", closeErr))
		}
		return err
	}
	defer releaseDEK()

	if err := v.copySnapshotBlobsLocked(cloneCtx, restoredIndex, sourceVolumeID); err != nil {
		copyErr := fmt.Errorf("failed to copy snapshot blobs: %w", err)
		if closeErr := restoredIndex.Close(); closeErr != nil {
			return errors.Join(copyErr, fmt.Errorf("close restored index: %w", closeErr))
		}
		return copyErr
	}

	if err := v.initMetadataViewLocked(ctx, restoredIndex); err != nil {
		return fmt.Errorf("failed to init metadata view from restored snapshot: %w", err)
	}
	v.lastCommitSeq.Store(0)

	v.metadataView.ClearCache()
	v.initLiveStatsLocked()
	if err := v.initNextInodeFromStatsLocked(ctx, 0); err != nil {
		return fmt.Errorf("failed to initialize next inode from stats: %w", err)
	}
	v.assertStatsMatchLocked("after InitFromSnapshot")

	snapshotter, ok := v.metadataView.Index().(sds.Snapshotter)
	if !ok {
		return fmt.Errorf("volume metadata index does not support snapshots")
	}

	freshKey, freshPosition, err := snapshotter.PublishSnapshot(ctx, v.snapshotBackend())
	if err != nil {
		return fmt.Errorf("failed to publish initial snapshot: %w", err)
	}

	pointer := &sdsv1.SnapshotPointer{
		Position:   freshPosition,
		Format:     v.indexFactory.Format(),
		Location:   freshKey,
		Name:       path.Base(freshKey),
		CreatedAt:  timestamppb.Now(),
		ClonedFrom: fmt.Sprintf("%s/%s", sourceVolumeID, snapshotName),
	}

	if v.metadataStream != nil {
		if _, err := v.metadataStream.AppendSnapshotPointer(ctx, pointer); err != nil {
			return fmt.Errorf("failed to append initial snapshot pointer: %w", err)
		}
	}

	if v.stream != nil && v.stream.ReplicationLevel() == walclient.Permanent {
		if err := v.stream.Flush(ctx); err != nil {
			return fmt.Errorf("failed to flush WAL stream: %w", err)
		}
	}

	if freshKey != "" {
		if err := v.putSnapshotCatalogEntryLocked(ctx, pointer); err != nil {
			return err
		}
	}

	v.snapshotPointers = append(v.snapshotPointers, pointer)
	return nil
}

type clonedSnapshotChunk struct {
	row    *pb.FileChunk
	digest [32]byte
	op     sds.Op
}

type clonedSnapshotRefs struct {
	chunks           []clonedSnapshotChunk
	uniqueDigests    [][32]byte
	sourcePackTimes  map[[32]byte]int64
	legacyChunkCount int64
}

func (r *clonedSnapshotRefs) recordDigest(digest [32]byte, packTime int64) {
	if existing, seen := r.sourcePackTimes[digest]; !seen {
		r.sourcePackTimes[digest] = packTime
		r.uniqueDigests = append(r.uniqueDigests, digest)
	} else if existing == 0 && packTime > 0 {
		r.sourcePackTimes[digest] = packTime
	}
}

// copySnapshotBlobsLocked copies every live blob referenced by restoredIndex
// into durable sealed packfiles under packs/<v.volumeID>/ and rewrites the
// restored chunk rows with the new pack times. Requires v.mu held.
func (v *Volume) copySnapshotBlobsLocked(ctx context.Context, restoredIndex sds.LocalIndex, sourceVolumeID string) error {
	refs, err := collectSnapshotBlobRefs(ctx, restoredIndex)
	if err != nil || len(refs.uniqueDigests) == 0 {
		return err
	}
	newPackTimes, err := v.copySnapshotBlobBatches(ctx, sourceVolumeID, refs)
	if err != nil {
		return err
	}
	if err := applyClonedChunkPackTimes(ctx, restoredIndex, refs, newPackTimes); err != nil {
		return err
	}
	scoped.Log(ctx).V(1).Info("copied snapshot blobs into cloned volume prefix",
		"volume", v.volumeID, "sourceVolume", sourceVolumeID,
		"blobs", len(refs.uniqueDigests), "chunks", len(refs.chunks))
	return nil
}

func collectSnapshotBlobRefs(ctx context.Context, restoredIndex sds.LocalIndex) (*clonedSnapshotRefs, error) {
	refs := &clonedSnapshotRefs{sourcePackTimes: make(map[[32]byte]int64)}
	inodesWithChunks := make(map[uint64]struct{})

	for message, err := range restoredIndex.Scan(ctx, FileChunkTypeName, nil) {
		if err != nil {
			return nil, fmt.Errorf("scan chunk rows: %w", err)
		}
		chunk, ok := message.(*pb.FileChunk)
		if !ok || chunk == nil {
			continue
		}
		inodesWithChunks[chunk.GetIno()] = struct{}{}
		digest, hasDigest, err := sha256FromBytes(chunk.GetSha256())
		if err != nil {
			return nil, fmt.Errorf("inode %d chunk %d: %w", chunk.GetIno(), chunk.GetIndex(), err)
		}
		if hasDigest {
			refs.chunks = append(refs.chunks, clonedSnapshotChunk{row: proto.CloneOf(chunk), digest: digest, op: sds.OpUpdate})
			refs.recordDigest(digest, chunk.GetPackTimeUnixNano())
		}
	}

	for message, err := range restoredIndex.Scan(ctx, InodeTypeName, nil) {
		if err != nil {
			return nil, fmt.Errorf("scan inode rows: %w", err)
		}
		inode, ok := message.(*pb.Inode)
		if !ok || inode == nil || inode.GetIsDir() || inode.GetSize() <= 0 {
			continue
		}
		if _, hasChunks := inodesWithChunks[inode.GetIno()]; hasChunks {
			continue
		}
		digest, hasDigest, err := sha256FromBytes(inode.GetContentSha256())
		if err != nil {
			return nil, fmt.Errorf("inode %d content_sha256: %w", inode.GetIno(), err)
		}
		if hasDigest {
			refs.chunks = append(refs.chunks, clonedSnapshotChunk{
				row:    &pb.FileChunk{Ino: proto.Uint64(inode.GetIno()), Index: proto.Uint32(0), Sha256: sha256Bytes(digest)},
				digest: digest,
				op:     sds.OpCreate,
			})
			refs.legacyChunkCount++
			refs.recordDigest(digest, 0)
		}
	}
	return refs, nil
}

func (v *Volume) copySnapshotBlobBatches(ctx context.Context, sourceVolumeID string, refs *clonedSnapshotRefs) (map[[32]byte]int64, error) {
	maxPackBytes := v.limits.maxPackBytes
	if maxPackBytes <= 0 {
		maxPackBytes = defaultMaxLocalPackBytes
	}

	newPackTimes := make(map[[32]byte]int64, len(refs.uniqueDigests))
	var batch []*blob.EncodedBlob
	var batchBytes int64
	defer func() {
		for _, encoded := range batch {
			errutil.CloseAndLog(encoded, "cloned encoded blob")
		}
	}()

	for _, digest := range refs.uniqueDigests {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		stream, err := v.blobStore.GetBlobByPackTime(ctx, sourceVolumeID, digest, refs.sourcePackTimes[digest])
		if err != nil {
			return nil, fmt.Errorf("read source blob %x: %w", digest, err)
		}
		encoded, err := blob.EncodeBlob(ctx, stream, true)
		if err != nil {
			errutil.CloseAndLog(stream, "cloned source blob stream")
			return nil, fmt.Errorf("encode source blob %x: %w", digest, err)
		}
		if encoded.Stream != stream {
			errutil.CloseAndLog(stream, "cloned source blob stream")
		}
		if encoded.SHA256 != digest {
			errutil.CloseAndLog(encoded, "cloned encoded blob")
			return nil, fmt.Errorf("source blob %x checksum mismatch: got %x", digest, encoded.SHA256)
		}
		if len(batch) > 0 && (len(batch) >= int(blob.DefaultPackSlots) || batchBytes+int64(encoded.StoredLength) > maxPackBytes) {
			err = v.uploadClonedPack(ctx, batch, newPackTimes)
			batch, batchBytes = batch[:0], 0
			if err != nil {
				errutil.CloseAndLog(encoded, "cloned encoded blob")
				return nil, err
			}
		}
		batch = append(batch, encoded)
		batchBytes += int64(encoded.StoredLength)
	}
	if len(batch) > 0 {
		err := v.uploadClonedPack(ctx, batch, newPackTimes)
		batch = batch[:0]
		if err != nil {
			return nil, err
		}
	}
	return newPackTimes, nil
}

func (v *Volume) uploadClonedPack(ctx context.Context, batch []*blob.EncodedBlob, newPackTimes map[[32]byte]int64) error {
	defer func() {
		for _, encoded := range batch {
			errutil.CloseAndLog(encoded, "cloned encoded blob")
		}
	}()

	tempPackFile, err := tempfile.Create("", "objectfs-clone-pack-*")
	if err != nil {
		return fmt.Errorf("create temp packfile: %w", err)
	}
	defer tempPackFile.CloseAndLog(ctx)

	packFile, err := blob.WritePackfileWithSlots(ctx, tempPackFile.File, batch, uint32(len(batch)))
	if err != nil {
		return fmt.Errorf("write packfile: %w", err)
	}
	if _, err := tempPackFile.Seek(0, io.SeekStart); err != nil {
		return fmt.Errorf("seek temp packfile: %w", err)
	}
	packHasher := sha256.New()
	packSize, err := io.Copy(packHasher, tempPackFile.File)
	if err != nil {
		return fmt.Errorf("hash temp packfile: %w", err)
	}
	if _, err := tempPackFile.Seek(0, io.SeekStart); err != nil {
		return fmt.Errorf("rewind temp packfile: %w", err)
	}

	packTime := v.now()
	packKey := blob.PackKey(v.volumeID, packTime, packTime, hex.EncodeToString(packHasher.Sum(nil)))
	packStream := blob.NewByteStreamFromReadSeekCloser(tempPackFile, packSize)
	if err := v.blobStore.PutPackFile(ctx, packKey, packStream, packFile.Entries, nil); err != nil {
		return err
	}
	packTimeUnixNano := packTime.UnixNano()
	for _, encoded := range batch {
		newPackTimes[encoded.SHA256] = packTimeUnixNano
	}
	return nil
}

func buildClonedIndexChange(registry *record.Registry, typeName string, op sds.Op, row proto.Message) (sds.Change, error) {
	definition, _, ok := registry.LookupByName(typeName)
	if !ok {
		return sds.Change{}, fmt.Errorf("metadata type %s not registered", typeName)
	}
	keyBytes, valueBytes, err := sds.SplitKeyAndNonKey(row, definition.GetKeyFields())
	if err != nil {
		return sds.Change{}, fmt.Errorf("split %s row: %w", typeName, err)
	}
	return sds.Change{
		TypeName: typeName,
		TypeID:   definition.GetId(),
		Op:       op,
		Key:      sds.NewKeyFromBytes(keyBytes),
		RawKey:   keyBytes,
		RawVal:   valueBytes,
		Row:      row,
	}, nil
}

func applyClonedChunkPackTimes(ctx context.Context, restoredIndex sds.LocalIndex, refs *clonedSnapshotRefs, newPackTimes map[[32]byte]int64) error {
	registry := restoredIndex.Registry()
	changes := make([]sds.Change, 0, len(refs.chunks)+1)
	for _, entry := range refs.chunks {
		entry.row.PackTimeUnixNano = newPackTimes[entry.digest]
		change, err := buildClonedIndexChange(registry, FileChunkTypeName, entry.op, entry.row)
		if err != nil {
			return err
		}
		changes = append(changes, change)
	}

	if refs.legacyChunkCount > 0 {
		statsDefinition, _, ok := registry.LookupByName(VolumeStatsTypeName)
		if !ok {
			return fmt.Errorf("metadata type %s not registered", VolumeStatsTypeName)
		}
		statsKeyBytes, _, err := sds.SplitKeyAndNonKey(&pb.VolumeStats{Name: VolumeStatsRowName}, statsDefinition.GetKeyFields())
		if err != nil {
			return fmt.Errorf("encode volume stats key: %w", err)
		}
		message, exists, err := restoredIndex.Get(ctx, VolumeStatsTypeName, sds.NewKeyFromBytes(statsKeyBytes))
		if err != nil {
			return fmt.Errorf("read restored volume stats: %w", err)
		}
		if exists {
			if stats, ok := message.(*pb.VolumeStats); ok && stats != nil {
				updatedStats := proto.CloneOf(stats)
				updatedStats.FileChunks += refs.legacyChunkCount
				change, err := buildClonedIndexChange(registry, VolumeStatsTypeName, sds.OpUpdate, updatedStats)
				if err != nil {
					return err
				}
				changes = append(changes, change)
			}
		}
	}
	return restoredIndex.ApplyBatch(ctx, changes)
}

func clearClonedEncryptionKeys(ctx context.Context, restoredIndex sds.LocalIndex) error {
	registry := restoredIndex.Registry()
	if _, _, ok := registry.LookupByName(EncryptionKeyTypeName); !ok {
		return nil
	}
	var changes []sds.Change
	for message, err := range restoredIndex.Scan(ctx, EncryptionKeyTypeName, nil) {
		if err != nil {
			return fmt.Errorf("scan inherited encryption keys: %w", err)
		}
		change, err := buildClonedIndexChange(registry, EncryptionKeyTypeName, sds.OpDelete, message)
		if err != nil {
			return err
		}
		changes = append(changes, change)
	}
	if len(changes) == 0 {
		return nil
	}
	return restoredIndex.ApplyBatch(ctx, changes)
}
