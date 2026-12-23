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
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	walpb "github.com/gke-labs/in-cluster-storage/pkg/api/wal/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/crypto/aead"
	"github.com/gke-labs/in-cluster-storage/pkg/errutil"
	"github.com/gke-labs/in-cluster-storage/pkg/grpcutil"
	"github.com/gke-labs/in-cluster-storage/pkg/lifecycle"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/blob"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/meta"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/waldurability"
	"github.com/gke-labs/in-cluster-storage/pkg/objectstore"
	"github.com/gke-labs/in-cluster-storage/pkg/scoped"
	"github.com/gke-labs/in-cluster-storage/pkg/sds/view"
	walclient "github.com/gke-labs/in-cluster-storage/pkg/wal/client"
	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
	"k8s.io/klog/v2"
)

func volErrToSyscall(err error) int32 {
	if err == nil {
		return 0
	}
	var degradedErr *walclient.DegradedError
	if errors.As(err, &degradedErr) {
		return int32(syscall.EIO)
	}
	var errno syscall.Errno
	if errors.As(err, &errno) {
		return int32(errno)
	}
	if errors.Is(err, syscall.ENOENT) {
		return int32(syscall.ENOENT)
	}
	if errors.Is(err, syscall.EEXIST) {
		return int32(syscall.EEXIST)
	}
	if errors.Is(err, syscall.ENOTEMPTY) {
		return int32(syscall.ENOTEMPTY)
	}
	if errors.Is(err, syscall.EISDIR) {
		return int32(syscall.EISDIR)
	}
	if errors.Is(err, syscall.ENOTDIR) {
		return int32(syscall.ENOTDIR)
	}
	if errors.Is(err, syscall.EBUSY) {
		return int32(syscall.EBUSY)
	}
	if errors.Is(err, syscall.EINVAL) {
		return int32(syscall.EINVAL)
	}
	if errors.Is(err, syscall.EACCES) {
		return int32(syscall.EACCES)
	}
	if errors.Is(err, syscall.EPERM) {
		return int32(syscall.EPERM)
	}
	if errors.Is(err, syscall.ENOSYS) {
		return int32(syscall.ENOSYS)
	}
	if errors.Is(err, syscall.ETIMEDOUT) {
		return int32(syscall.ETIMEDOUT)
	}
	if errors.Is(err, syscall.ENOSPC) {
		return int32(syscall.ENOSPC)
	}
	if errors.Is(err, syscall.ENAMETOOLONG) {
		return int32(syscall.ENAMETOOLONG)
	}
	return int32(syscall.EIO)
}

// isValidVolumeID validates that volumeID conforms to a safe alphanumeric and separator character set
// ([A-Za-z0-9._-]) and does not contain path traversal characters (such as . or .. or slashes).
func isValidVolumeID(volumeID string) bool {
	if volumeID == "" || volumeID == "." || volumeID == ".." || len(volumeID) > 255 {
		return false
	}
	for _, r := range volumeID {
		if !((r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '.' || r == '_' || r == '-') {
			return false
		}
	}
	return true
}

func volInitError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, objectstore.ErrUnavailable) {
		return grpcutil.ResendStatus("object store unavailable", time.Second)
	}
	if _, ok := status.FromError(err); ok {
		return err
	}
	return status.Errorf(codes.Internal, "%v", err)
}

func checkRPCErr(err error) error {
	if errors.Is(err, ErrVolumeStopping) {
		return status.Errorf(codes.Unavailable, "%v", err)
	}
	if errors.Is(err, context.Canceled) {
		return status.Errorf(codes.Canceled, "%v", err)
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return status.Errorf(codes.DeadlineExceeded, "%v", err)
	}
	if errors.Is(err, objectstore.ErrUnavailable) {
		// Safe to re-send: sync uploads all pending packs before appending any
		// metadata record, so a failed upload leaves nothing committed and the
		// node side, not the controller, does the retrying.
		return grpcutil.ResendStatus("object store unavailable", time.Second)
	}
	if _, resend := grpcutil.ResendDelay(err); resend {
		return err
	}
	return nil
}

// serverWAL holds the WAL settings and the connection built from them.
type serverWAL struct {
	// dir is the base directory on the local filesystem where WAL segments are stored.
	dir string
	// dirErr records an error encountered when validating or preparing the WAL directory.
	dirErr error
	// target is the gRPC endpoint address for the remote WAL buffer service.
	target string
	// noFsync configures WAL client streams to skip per-record fsync (intended for tests and benchmarks).
	noFsync bool
	// tempDir is a temporary WAL directory to be removed when the server is closed.
	tempDir string
	// testCleanup is an optional cleanup callback executed when the server is closed.
	testCleanup func()
	// dialOpts contains additional gRPC dial options when dialing the WAL buffer.
	dialOpts []grpc.DialOption
	// transportCredentials overrides the default insecure transport credentials when dialing the WAL buffer.
	transportCredentials credentials.TransportCredentials
	// conn is the active gRPC client connection to the WAL buffer.
	conn *grpc.ClientConn
	// client is the gRPC client stub for the WAL buffer service.
	client walpb.StreamServerClient
	// err records any dial or configuration error encountered when setting up the WAL buffer connection.
	err error
	// defaultDurability is the default sync durability level requested for volume WAL streams.
	defaultDurability walclient.Level
	// trimHistory controls whether covered sealed WAL stream files are trimmed after durable snapshots.
	trimHistory bool
	// streamFactory overrides stream creation with a custom factory function (useful for testing).
	streamFactory func(volumeID string) (walclient.Stream, error)
}

// serverMetadataConfig groups configuration options for volume metadata indexing, caching, and views.
type serverMetadataConfig struct {
	// defaultDurability is the default durability mode for metadata operations (operation or barrier).
	defaultDurability pb.MetadataDurability
	// index configures the metadata index engine ("sqlite" or "memory").
	index string
	// dir is the base directory under which volume-specific metadata subdirectories are created.
	dir string
	// cacheEntries configures the maximum entry capacity for the metadata LRU read cache.
	cacheEntries int
	// cacheBytes configures the maximum byte capacity for the metadata LRU read cache.
	cacheBytes int64
	// overlayMaxBytes sets the maximum byte bound for unapplied overlay rows before applying backpressure.
	overlayMaxBytes int64
	// applierBatchSize sets the maximum batch size for the background SQLite applier.
	applierBatchSize int
	// localStorageDir sets the local directory for metadata storage across all volumes.
	localStorageDir string
	// debugStatsCheck enables debug stats assertions across all volumes.
	debugStatsCheck bool
	// debugMutationCheck enables debug mutation checking on metadata views created by the server.
	debugMutationCheck bool
	// viewOpts holds custom SDS view options applied to all volumes created by the server.
	viewOpts []view.Option
}

// serverDiskLimits groups configuration, accounting, and synchronization for controller-wide local pack limits and pack cache accounting.
//
// Local disk usage is bounded by two mechanisms: unuploaded BLOB_DURABILITY_LOCAL
// pack bytes are bounded by --max-staging-bytes per volume and
// --max-local-staging-bytes controller-wide; uploaded packs are kept near the
// controller-wide soft target only.
type serverDiskLimits struct {
	// mu guards controller-wide disk accounting fields and coordinates spaceAvailable.
	mu sync.Mutex
	// stagedBytes tracks the controller-wide total of unuploaded local pack bytes across all volumes. Guarded by mu.
	stagedBytes int64
	// maxStagingBytes configures the controller-wide ceiling of unuploaded local pack bytes across all volumes (0 disables). Guarded by mu.
	maxStagingBytes int64
	// packCacheBytes tracks the controller-wide total of uploaded pack bytes kept in the local cache across all volumes. Guarded by mu.
	packCacheBytes int64
	// packCacheTargetBytes configures the controller-wide target byte size for uploaded pack bytes kept in the local cache across all volumes (0 disables). Guarded by mu.
	packCacheTargetBytes int64
	// spaceAvailable coordinates writers waiting for unuploaded pack bytes to fall below maxStagingBytes.
	spaceAvailable *sync.Cond
	// lastCeilingLog records the last time the ceiling log line was emitted for rate limiting. Guarded by mu.
	lastCeilingLog time.Time
}

const (
	spanVolumeOpen           = "objectfs.volume.open"
	spanVolumeOpenCatalogue  = "objectfs.volume.open.catalogue"
	spanVolumeOpenStream     = "objectfs.volume.open.stream"
	spanVolumeEvictIdle      = "objectfs.volume.evict_idle"
	spanPackCacheEvictorPass = "objectfs.controller.pack_cache_evictor.pass"
	spanListVolumes          = "objectfs.controller.list_volumes"
	spanCompactPacks         = "objectfs.controller.compact_packs"

	attributeOpenCatalogueDeleted       = "objectfs.open.catalogue.deleted"
	attributeOpenStreamLocalHead        = "objectfs.open.stream.local_head"
	attributeOpenStreamWitnessHead      = "objectfs.open.stream.witness_head"
	attributeOpenStreamRecoveredRecords = "objectfs.open.stream.recovered_records"

	attributeEvictorPacks = "objectfs.pack_cache_evictor.packs"
	attributeEvictorBytes = "objectfs.pack_cache_evictor.bytes"
)

var errPackCacheBytesUnderflow = errors.New("local pack cache bytes underflow")

const (
	// DefaultMaxLocalStagingBytes sets the default controller-wide ceiling of unuploaded local pack bytes (16 GiB).
	DefaultMaxLocalStagingBytes int64 = 16 * 1024 * 1024 * 1024

	// DefaultLocalPackCacheTargetBytes sets the default controller-wide target byte size for uploaded pack bytes kept in the local cache across all volumes (1 GiB).
	DefaultLocalPackCacheTargetBytes int64 = 1024 * 1024 * 1024

	// DefaultCompactDeleteGracePeriod is the default minimum age of a covering
	// pack before compaction deletes covered input packs from the backend.
	DefaultCompactDeleteGracePeriod = 15 * time.Minute

	// DefaultCompactInterval is the default interval between background pack
	// compaction passes across served volumes (0 disables).
	DefaultCompactInterval = 5 * time.Minute

	// DefaultCompactMaxInputPackBytes is the default upper bound on input pack
	// size for background compaction (packs strictly smaller than this are eligible).
	DefaultCompactMaxInputPackBytes int64 = 1 << 20

	// DefaultCompactTargetPackBytes is the default target size of a compacted
	// output pack produced by background compaction.
	DefaultCompactTargetPackBytes int64 = 64 << 20

	// DefaultVolumeIdleTimeout is the default idle duration after which a loaded
	// volume with no active watchers, leases, restores, or unsynced writes is
	// stopped and evicted from Server.volumes.
	DefaultVolumeIdleTimeout = 30 * time.Minute
)

// volumeState tracks a volume's lifecycle in Server.volumes under Server.mu.
// A loaded, idle volume has done == nil and volume != nil. While an open,
// reload, snapshot initialization, lost-leadership drop, or idle eviction is in
// flight, done is a non-nil channel closed when the transition finishes; once
// closed, the entry is never mutated again and is replaced or removed from
// Server.volumes.
type volumeState struct {
	volume       *Volume
	done         chan struct{}
	err          error
	deleted      bool
	retryWaiters bool
}

type Server struct {
	pb.UnimplementedObjectFSControllerServer
	mu          sync.RWMutex
	closeOnce   sync.Once
	closed      bool
	volumes     map[string]*volumeState
	backend     ObjectStorageBackend
	blobStore   *blob.Store
	clock       blob.Clock
	broadcaster *EventBroadcaster

	shuttingDownOnce sync.Once
	shuttingDown     chan struct{}

	// wal holds the WAL settings and the connection built from them.
	wal serverWAL
	// metadata groups configuration options for volume metadata indexing, caching, and views.
	metadata serverMetadataConfig
	// syncCoalesceWindow sets the idle window before sealing an open local pack on BLOB_DURABILITY_LOCAL volumes.
	syncCoalesceWindow time.Duration
	// maxStagingBytes sets the maximum byte bound for unuploaded local pack data per volume.
	maxStagingBytes int64
	// syncTimeout sets the timeout duration for sync operations.
	syncTimeout time.Duration
	// compactInterval sets the interval between background pack compaction passes across served volumes (0 disables).
	compactInterval time.Duration
	// compactDeleteGracePeriod sets the minimum age of a covering pack before compaction deletes covered input packs (0 deletes immediately).
	compactDeleteGracePeriod time.Duration
	// garbageCollectInterval sets the interval between background unreferenced-pack garbage collection passes across served volumes (0 disables).
	garbageCollectInterval time.Duration
	// volumeIdleTimeout sets how long an idle volume remains loaded before background eviction (0 disables).
	volumeIdleTimeout time.Duration
	// acceptUnversioned configures whether unversioned segments, streams, and snapshots are accepted.
	acceptUnversioned bool
	// defaultBlobDurability configures the default blob durability level for volumes whose catalogue info leaves it unspecified.
	defaultBlobDurability pb.BlobDurability
	// defaultSnapshotPolicy configures the default snapshot retention policy for volumes whose catalogue info leaves it unset.
	defaultSnapshotPolicy *pb.SnapshotPolicy
	// keyProvider wraps and unwraps per-volume root keys (K_vol); nil disables encryption.
	keyProvider aead.KeyProvider

	// diskLimits groups configuration, accounting, and synchronization for controller-wide local pack limits.
	diskLimits serverDiskLimits

	// evictor coordinates background eviction of uploaded packs in the local cache across volumes.
	evictor packCacheEvictor

	// background owns the server's background Runnables (evictor, indexRefresh, snapshotScheduler, compactPacks, garbageCollectPacks, idleVolumeEvictor).
	background             lifecycle.Group
	snapshotSchedulerMu    sync.Mutex
	flushInterval          time.Duration
	lastMetaSnapshotBucket time.Time
	skipCloseFlush         atomic.Bool

	checkpointMu      sync.Mutex
	checkpointWaiters map[string]checkpointWaiter

	metaMu         sync.Mutex
	metaController *meta.Controller
	metaStream     walclient.Stream
	metaClosed     bool
	// exclusiveLeaseTTL configures the lease duration for exclusive-local holds.
	exclusiveLeaseTTL time.Duration

	restoringMu sync.Mutex
	restoring   map[string]bool
}

// WithExclusiveLeaseTTL configures the lease duration for exclusive-local holds.
func WithExclusiveLeaseTTL(ttl time.Duration) ServerOption {
	return func(s *Server) {
		s.exclusiveLeaseTTL = ttl
	}
}

// ServerOption configures the controller Server.
type ServerOption func(*Server)

// WithServerClock sets the clock used for pack read and upload timestamps.
func WithServerClock(clock blob.Clock) ServerOption {
	return func(s *Server) {
		s.clock = clock
	}
}

// WithServerKeyProvider sets the KeyProvider used to wrap and unwrap per-volume root keys.
func WithServerKeyProvider(provider aead.KeyProvider) ServerOption {
	return func(s *Server) {
		s.keyProvider = provider
	}
}

// WithServerMutationCheck enables debug mutation checking on metadata views created by the server.
func WithServerMutationCheck() ServerOption {
	return func(s *Server) {
		s.metadata.debugMutationCheck = true
		s.metadata.viewOpts = append(s.metadata.viewOpts, view.WithMutationCheck())
		s.metadata.debugStatsCheck = true
	}
}

// WithServerStatsCheck enables debug stats assertions across all volumes.
func WithServerStatsCheck() ServerOption {
	return func(s *Server) {
		s.metadata.debugStatsCheck = true
	}
}

// WithoutServerStatsCheck disables debug stats assertions.
func WithoutServerStatsCheck() ServerOption {
	return func(s *Server) {
		s.metadata.debugStatsCheck = false
	}
}

// WithServerViewOptions appends custom view options for all volumes created by the server.
func WithServerViewOptions(opts ...view.Option) ServerOption {
	return func(s *Server) {
		s.metadata.viewOpts = append(s.metadata.viewOpts, opts...)
	}
}

// WithServerMetadataIndex configures the metadata index engine ("sqlite" or "memory").
func WithServerMetadataIndex(index string) ServerOption {
	return func(s *Server) {
		s.metadata.index = index
	}
}

// WithServerMetadataDir configures the base directory for persistent local metadata storage (e.g. SQLite databases).
func WithServerMetadataDir(dir string) ServerOption {
	return func(s *Server) {
		s.metadata.dir = dir
	}
}

// WithServerWAL configures the WAL directory, buffer target, and default durability level.
func WithServerWAL(walDir, walTarget string, durability walclient.Level) ServerOption {
	return func(s *Server) {
		if walDir != "" {
			s.wal.dir = walDir
		}
		if walTarget != "" {
			s.wal.target = walTarget
		}
		s.wal.defaultDurability = durability
	}
}

// InspectServerTarget applies opts to a zero Server to read the configured WAL target, if any.
func InspectServerTarget(opts ...ServerOption) string {
	s := &Server{}
	for _, opt := range opts {
		opt(s)
	}
	return s.wal.target
}

// WithServerWALDialOptions configures additional gRPC dial options when dialing the WAL buffer.
// This is the extension point for TLS/mTLS credentials (e.g. issue #319).
func WithServerWALDialOptions(opts ...grpc.DialOption) ServerOption {
	return func(s *Server) {
		s.wal.dialOpts = append(s.wal.dialOpts, opts...)
	}
}

// WithServerWALTransportCredentials configures the gRPC transport credentials
// used when dialing the WAL buffer. When unset, NewServer falls back to
// insecure credentials (for --insecure local dev and unit tests).
func WithServerWALTransportCredentials(transportCredentials credentials.TransportCredentials) ServerOption {
	return func(s *Server) {
		s.wal.transportCredentials = transportCredentials
	}
}

// WithServerStreamFactory sets a custom stream factory function (useful for testing).
func WithServerStreamFactory(factory func(volumeID string) (walclient.Stream, error)) ServerOption {
	return func(s *Server) {
		s.wal.streamFactory = factory
	}
}

// WithServerDurability sets the default durability level for streams.
func WithServerDurability(durability walclient.Level) ServerOption {
	return func(s *Server) {
		s.wal.defaultDurability = durability
	}
}

// WithServerMetadataDurability sets the default metadata durability mode for volumes.
// Takes no locks.
func WithServerMetadataDurability(mode pb.MetadataDurability) ServerOption {
	return func(s *Server) {
		if mode != pb.MetadataDurability_METADATA_DURABILITY_UNSPECIFIED {
			s.metadata.defaultDurability = mode
		}
	}
}

// WithServerMetadataCacheLimits configures the metadata read cache entry and byte capacity.
func WithServerMetadataCacheLimits(maxEntries int, maxBytes int64) ServerOption {
	return func(s *Server) {
		s.metadata.cacheEntries = maxEntries
		s.metadata.cacheBytes = maxBytes
	}
}

// WithServerMetadataOverlayMaxBytes sets the maximum byte bound for unapplied overlay rows before applying backpressure.
func WithServerMetadataOverlayMaxBytes(maxBytes int64) ServerOption {
	return func(s *Server) {
		s.metadata.overlayMaxBytes = maxBytes
	}
}

// WithServerMetadataApplierBatchSize sets the maximum batch size for the background SQLite applier.
func WithServerMetadataApplierBatchSize(batchSize int) ServerOption {
	return func(s *Server) {
		s.metadata.applierBatchSize = batchSize
	}
}

// WithServerLocalStorageDir sets the local directory for metadata storage for all volumes.
func WithServerLocalStorageDir(dir string) ServerOption {
	return func(s *Server) {
		s.metadata.localStorageDir = dir
	}
}

// WithServerSyncCoalesceWindow sets the window duration for coalescing non-blocking sync requests across all volumes.
func WithServerSyncCoalesceWindow(d time.Duration) ServerOption {
	return func(s *Server) {
		s.syncCoalesceWindow = d
	}
}

// WithServerMaxStagingBytes sets the maximum byte bound for in-memory staged writes across all volumes.
func WithServerMaxStagingBytes(b int64) ServerOption {
	return func(s *Server) {
		s.maxStagingBytes = b
	}
}

// WithServerMaxLocalStagingBytes sets the controller-wide ceiling for unuploaded staged bytes across all volumes (0 disables).
// Requires no locks held.
func WithServerMaxLocalStagingBytes(bytes int64) ServerOption {
	return func(s *Server) {
		s.diskLimits.maxStagingBytes = bytes
	}
}

// WithServerLocalPackCacheTargetBytes configures the controller-wide target byte size for uploaded packs kept in the local cache across all volumes (0 disables).
// Requires no locks held.
func WithServerLocalPackCacheTargetBytes(bytes int64) ServerOption {
	return func(s *Server) {
		s.diskLimits.packCacheTargetBytes = bytes
	}
}

// WithServerSyncTimeout sets the timeout duration for sync operations.
func WithServerSyncTimeout(d time.Duration) ServerOption {
	return func(s *Server) {
		if d > 0 {
			s.syncTimeout = d
		}
	}
}

// WithServerCompactInterval configures the interval between background pack
// compaction passes across served volumes (0 disables).
func WithServerCompactInterval(interval time.Duration) ServerOption {
	return func(s *Server) {
		s.compactInterval = interval
	}
}

// WithServerCompactDeleteGracePeriod configures the minimum age of a covering
// pack before compaction deletes covered input packs (0 deletes immediately).
func WithServerCompactDeleteGracePeriod(duration time.Duration) ServerOption {
	return func(s *Server) {
		s.compactDeleteGracePeriod = duration
	}
}

// WithServerGarbageCollectInterval configures the interval between background
// unreferenced-pack garbage collection passes across served volumes (0 disables).
func WithServerGarbageCollectInterval(interval time.Duration) ServerOption {
	return func(s *Server) {
		s.garbageCollectInterval = interval
	}
}

// WithServerVolumeIdleTimeout configures how long an idle volume remains loaded
// in Server.volumes before background eviction stops and unloads it (0 disables).
func WithServerVolumeIdleTimeout(timeout time.Duration) ServerOption {
	return func(s *Server) {
		if timeout < 0 {
			timeout = 0
		}
		s.volumeIdleTimeout = timeout
	}
}

// WithServerAcceptUnversioned configures whether unversioned segments, streams, and snapshots are accepted.
func WithServerAcceptUnversioned(accept bool) ServerOption {
	return func(s *Server) {
		s.acceptUnversioned = accept
	}
}

// WithServerTrimWALHistory configures whether covered sealed WAL stream files are
// trimmed after durable volume and meta snapshots. Defaults to true.
func WithServerTrimWALHistory(enabled bool) ServerOption {
	return func(s *Server) {
		s.wal.trimHistory = enabled
	}
}

// WithServerBlobDurability configures the default blob durability level for volumes on this server.
func WithServerBlobDurability(durability pb.BlobDurability) ServerOption {
	return func(s *Server) {
		if durability != pb.BlobDurability_BLOB_DURABILITY_UNSPECIFIED {
			s.defaultBlobDurability = durability
		}
	}
}

// WithServerSnapshotPolicy configures the default snapshot retention policy for volumes on this server.
func WithServerSnapshotPolicy(policy *pb.SnapshotPolicy) ServerOption {
	return func(s *Server) {
		s.defaultSnapshotPolicy = proto.CloneOf(policy)
	}
}

// WithServerFlushInterval configures the default UTC-aligned periodic checkpoint interval
// for volumes without an explicit SnapshotPolicy.interval. Zero disables the default flush interval.
func WithServerFlushInterval(interval time.Duration) ServerOption {
	return func(s *Server) {
		if interval < 0 {
			interval = 0
		}
		s.flushInterval = interval
	}
}

// WithServerWithoutFsync configures the server's WAL client streams to skip per-record fsync.
// This is intended only for tests and benchmarks.
func WithServerWithoutFsync() ServerOption {
	return func(s *Server) {
		s.wal.noFsync = true
	}
}

// WithServerWALClient sets an existing gRPC client for the WAL buffer service (for testing).
func WithServerWALClient(client walpb.StreamServerClient) ServerOption {
	return func(s *Server) {
		s.wal.client = client
	}
}

// WithServerTestCleanup sets a cleanup callback executed when the server is closed (for testing).
func WithServerTestCleanup(cleanup func()) ServerOption {
	return func(s *Server) {
		s.wal.testCleanup = cleanup
	}
}

// WithServerTempWALDir sets a temporary directory to be removed on server close (for testing).
func WithServerTempWALDir(dir string) ServerOption {
	return func(s *Server) {
		s.wal.dir = dir
		s.wal.tempDir = dir
	}
}

// NewServer creates a new Server. Callers must call Server.Start(ctx) to start background loops.
func NewServer(backend ObjectStorageBackend, opts ...ServerOption) (*Server, error) {
	if backend == nil {
		return nil, errors.New("server requires an object storage backend")
	}
	s := &Server{
		shuttingDown:             make(chan struct{}),
		volumes:                  make(map[string]*volumeState),
		backend:                  backend,
		blobStore:                blob.NewStore(backend, 0),
		broadcaster:              NewEventBroadcaster(),
		checkpointWaiters:        make(map[string]checkpointWaiter),
		exclusiveLeaseTTL:        30 * time.Second,
		syncTimeout:              10 * time.Minute,
		compactInterval:          DefaultCompactInterval,
		compactDeleteGracePeriod: DefaultCompactDeleteGracePeriod,
		garbageCollectInterval:   DefaultGarbageCollectInterval,
		volumeIdleTimeout:        DefaultVolumeIdleTimeout,
		wal: serverWAL{
			defaultDurability: walclient.Local,
			trimHistory:       true,
		},
		metadata: serverMetadataConfig{
			defaultDurability: pb.MetadataDurability_OPERATION,
		},
		defaultBlobDurability: pb.BlobDurability_BLOB_DURABILITY_LOCAL,
		diskLimits: serverDiskLimits{
			maxStagingBytes:      DefaultMaxLocalStagingBytes,
			packCacheTargetBytes: DefaultLocalPackCacheTargetBytes,
		},
		restoring: make(map[string]bool),
		evictor: packCacheEvictor{
			wake: make(chan struct{}, 1),
		},
	}
	s.diskLimits.spaceAvailable = sync.NewCond(&s.diskLimits.mu)
	s.background.Add("evictor", lifecycle.RunnableFunc(s.evictorLoop))
	s.background.Add("indexRefresh", lifecycle.RunnableFunc(s.refreshBlobIndexes))
	for _, opt := range opts {
		opt(s)
	}
	if err := meta.ValidateSnapshotPolicy(s.defaultSnapshotPolicy); err != nil {
		return nil, fmt.Errorf("invalid snapshot policy: %w", err)
	}
	s.background.Add("snapshotScheduler", lifecycle.RunnableFunc(s.snapshotSchedulerLoop))
	if s.compactInterval > 0 {
		s.background.Add("compactPacks", lifecycle.RunnableFunc(s.compactPacksLoop))
	}
	if s.garbageCollectInterval > 0 {
		s.background.Add("garbageCollectPacks", lifecycle.RunnableFunc(s.garbageCollectPacksLoop))
	}
	if s.volumeIdleTimeout > 0 {
		s.background.Add("idleVolumeEvictor", lifecycle.RunnableFunc(s.evictIdleVolumes))
	}
	if s.clock != nil {
		s.blobStore.SetClock(s.clock)
	}
	if s.flushInterval > 0 {
		s.lastMetaSnapshotBucket = s.now().UTC().Truncate(s.flushInterval)
	}
	if s.metadata.dir != "" {
		s.blobStore.SetPackTableCacheDirectory(filepath.Join(s.metadata.dir, "_pack-tables"))
	}
	if s.keyProvider != nil {
		s.blobStore.SetPackKeyResolver(serverPackKeyResolver{server: s})
	}
	if s.wal.client != nil {
		// Existing WAL client provided by test constructor
	} else if s.wal.target != "" {
		transportCredentials := s.wal.transportCredentials
		if transportCredentials == nil {
			transportCredentials = insecure.NewCredentials()
		}
		dialOptions := append(grpcutil.DialOptions(grpc.WithTransportCredentials(transportCredentials)), s.wal.dialOpts...)
		conn, err := grpc.NewClient(s.wal.target, dialOptions...)
		if err != nil {
			klog.Errorf("failed to dial WAL buffer target %s: %v", s.wal.target, err)
			s.wal.err = err
		} else {
			s.wal.conn = conn
			s.wal.client = walpb.NewStreamServerClient(conn)
		}
	} else if s.wal.streamFactory == nil {
		s.wal.err = errors.New("wal target is required: no --wal-target configured")
	}
	if s.wal.dir == "" && s.wal.streamFactory == nil && s.wal.testCleanup == nil {
		s.wal.dirErr = errors.New("wal directory is required: no --wal-dir configured")
	}
	return s, nil
}

func (s *Server) walClientOptions() []walclient.Option {
	var options []walclient.Option
	if s.acceptUnversioned {
		options = append(options, walclient.WithAcceptUnversioned(true))
	}
	if s.wal.noFsync {
		options = append(options, walclient.WithoutFsync())
	}
	if s.wal.client != nil {
		options = append(options, walclient.WithGRPCClient(s.wal.client))
	}
	if s.wal.transportCredentials != nil {
		options = append(options, walclient.WithDialOptions(grpc.WithTransportCredentials(s.wal.transportCredentials)))
	}
	if len(s.wal.dialOpts) > 0 {
		options = append(options, walclient.WithDialOptions(s.wal.dialOpts...))
	}
	return options
}

func (s *Server) walDirectory() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.wal.dir
}

func (s *Server) openStreamForVolume(ctx context.Context, volumeID string, streamID uuid.UUID, directory string, streamKey *[aead.KeySize]byte) (stream walclient.Stream, err error) {
	_, span := scoped.StartSpan(ctx, spanVolumeOpenStream)
	defer func() {
		if err == nil && stream != nil {
			localHead, witnessHead, _ := stream.Watermarks()
			span.SetAttributes(attribute.Int64(attributeOpenStreamLocalHead, int64(localHead)), attribute.Int64(attributeOpenStreamWitnessHead, int64(witnessHead)), attribute.Int64(attributeOpenStreamRecoveredRecords, int64(len(stream.RecoveredRecords()))))
		}
		scoped.EndSpan(span, &err)
	}()
	if s.wal.streamFactory != nil {
		return s.wal.streamFactory(volumeID)
	}
	if streamID == uuid.Nil {
		return nil, fmt.Errorf("missing stream_id for volume %s", volumeID)
	}
	if s.wal.dirErr != nil {
		return nil, fmt.Errorf("failed to initialize WAL directory: %w", s.wal.dirErr)
	}
	if directory == "" {
		directory = s.walDirectory()
	}
	if s.wal.err != nil {
		return nil, fmt.Errorf("failed to connect to WAL buffer: %w", s.wal.err)
	}
	options := s.walClientOptions()
	if streamKey != nil {
		options = append(options, walEncryptionOption(*streamKey))
	}
	return walclient.Open(context.Background(), directory, streamID, s.wal.target, options...)
}

func parseVolumeStreamID(volumeID string, volumeInfo *pb.VolumeInfo) (uuid.UUID, error) {
	rawStreamID := volumeInfo.GetStreamId()
	if rawStreamID == "" {
		return uuid.Nil, fmt.Errorf("missing stream_id for volume %s", volumeID)
	}
	streamID, err := uuid.Parse(rawStreamID)
	if err != nil {
		return uuid.Nil, fmt.Errorf("invalid stream_id %q for volume %s: %w", rawStreamID, volumeID, err)
	}
	if streamID == uuid.Nil {
		return uuid.Nil, fmt.Errorf("invalid nil stream_id for volume %s", volumeID)
	}
	return streamID, nil
}

func (s *Server) createVolumeInstance(ctx context.Context, volumeID string, volumeInfo *pb.VolumeInfo) (*Volume, error) {
	streamID, err := parseVolumeStreamID(volumeID, volumeInfo)
	if err != nil {
		return nil, err
	}
	volumeKey, encrypted, err := meta.UnwrapVolumeKey(s.keyProvider, volumeInfo)
	if err != nil {
		return nil, err
	}
	var volumeOptions []VolumeOption
	var streamKeyPointer *[aead.KeySize]byte
	if encrypted {
		defer clear(volumeKey[:])
		volumeOptions = append(volumeOptions, WithVolumeKey(volumeKey))
		streamKey, deriveErr := deriveStreamKey(volumeKey, streamID)
		if deriveErr != nil {
			return nil, fmt.Errorf("derive stream key for volume %s: %w", volumeID, deriveErr)
		}
		defer clear(streamKey[:])
		streamKeyPointer = &streamKey
	}
	stream, err := s.openStreamForVolume(ctx, volumeID, streamID, s.walDirectory(), streamKeyPointer)
	if err != nil {
		return nil, fmt.Errorf("failed to open stream for volume %s: %w", volumeID, err)
	}
	if stream != nil {
		volumeOptions = append(volumeOptions, WithStream(stream))
	}
	volumeOptions = append(volumeOptions, WithStreamID(streamID))
	volumeOptions = append(volumeOptions, WithWalDurability(waldurability.FromLevel(s.wal.defaultDurability)))
	volumeOptions = append(volumeOptions, WithMetadataDurability(s.metadata.defaultDurability))
	volumeOptions = append(volumeOptions, WithBlobDurability(s.defaultBlobDurability))
	if s.defaultSnapshotPolicy != nil {
		volumeOptions = append(volumeOptions, WithSnapshotPolicy(s.defaultSnapshotPolicy))
	}
	volumeOptions = append(volumeOptions, withConfiguredVolumeInfo(volumeInfo))
	if s.metadata.index != "" {
		volumeOptions = append(volumeOptions, WithMetadataIndex(s.metadata.index))
	}
	if s.metadata.dir != "" {
		volumeDirectory := filepath.Join(s.metadata.dir, volumeID)
		if err := os.MkdirAll(volumeDirectory, 0755); err != nil {
			return nil, fmt.Errorf("failed to create metadata dir %s for volume %s: %w", volumeDirectory, volumeID, err)
		}
		volumeOptions = append(volumeOptions, WithLocalStorageDir(volumeDirectory))
	}
	if s.metadata.cacheEntries > 0 || s.metadata.cacheBytes > 0 {
		volumeOptions = append(volumeOptions, WithMetadataCacheLimits(s.metadata.cacheEntries, s.metadata.cacheBytes))
	}
	if s.metadata.overlayMaxBytes > 0 {
		volumeOptions = append(volumeOptions, WithMaxUnappliedBytes(s.metadata.overlayMaxBytes))
	}
	if s.metadata.applierBatchSize > 0 {
		volumeOptions = append(volumeOptions, WithApplierBatchSize(s.metadata.applierBatchSize))
	}
	if s.metadata.localStorageDir != "" {
		volumeOptions = append(volumeOptions, WithLocalStorageDir(s.metadata.localStorageDir))
	}
	if len(s.metadata.viewOpts) > 0 {
		volumeOptions = append(volumeOptions, WithVolumeViewOptions(s.metadata.viewOpts...))
	}
	if s.metadata.debugMutationCheck {
		volumeOptions = append(volumeOptions, WithVolumeMutationCheck())
	}
	if s.metadata.debugStatsCheck {
		volumeOptions = append(volumeOptions, WithVolumeStatsCheck())
	}
	if s.syncCoalesceWindow > 0 {
		volumeOptions = append(volumeOptions, WithSyncCoalesceWindow(s.syncCoalesceWindow))
	}
	if s.maxStagingBytes > 0 {
		volumeOptions = append(volumeOptions, WithMaxStagingBytes(s.maxStagingBytes))
	}
	if s.syncTimeout > 0 {
		volumeOptions = append(volumeOptions, WithSyncTimeout(s.syncTimeout))
	}
	if s.acceptUnversioned {
		volumeOptions = append(volumeOptions, WithAcceptUnversioned(true))
	}
	volumeOptions = append(volumeOptions, WithTrimWALHistory(s.wal.trimHistory))
	volumeOptions = append(volumeOptions, WithBlobStore(s.blobStore), WithServer(s))

	return NewVolume(volumeID, s.backend, s.broadcaster, volumeOptions...)
}

func (s *Server) openVolume(ctx context.Context, volumeID string) (volume *Volume, err error) {
	openCtx, span := scoped.StartSpan(context.WithoutCancel(ctx), spanVolumeOpen, scoped.VolumeID(volumeID))
	defer scoped.EndSpan(span, &err)

	volumeInfo, err := s.readVolumeInfoForOpen(openCtx, volumeID)
	if err != nil {
		return nil, err
	}

	volume, err = s.createVolumeInstance(openCtx, volumeID, volumeInfo)
	if err != nil {
		return nil, fmt.Errorf("failed to create volume %s: %w", volumeID, err)
	}
	if err = volume.LoadFromBackend(openCtx); err != nil {
		errutil.CloseAndLog(volume, "unloaded volume")
		return nil, fmt.Errorf("failed to load volume %s from backend: %w", volumeID, err)
	}
	return volume, nil
}

// dropLostLeadershipVolume tears down a volume for which this controller is no
// longer the leader and isolates its local WAL segments before reload or
// shutdown. It uses Close rather than Stop because a controller that has lost
// leadership must not attempt to flush or commit into a stream it no longer
// owns. Callers keep the closed volume tracked in s.volumes if MoveSegmentsAside
// fails; because Close is idempotent and stateClosed preserves LostLeadership,
// a move-aside failure causes the next lookup to retry dropLostLeadershipVolume
// instead of reopening over local segments from the superseded leader epoch.
func (s *Server) dropLostLeadershipVolume(ctx context.Context, volumeID string, volume *Volume, lostLeadershipError *walclient.NotLeaderError, cause error, reason string) error {
	log := scoped.Log(ctx)
	if lostLeadershipError != nil {
		log.Info("dropping volume after lost leadership",
			"volume", volumeID,
			"reason", reason,
			"writerEpoch", lostLeadershipError.WriterEpoch,
			"acceptedEpoch", lostLeadershipError.AcceptedEpoch,
		)
	} else {
		log.Info("dropping volume after lost leadership",
			"volume", volumeID,
			"reason", reason,
			"err", cause,
		)
	}
	if err := volume.Close(); err != nil {
		log.Error(err, "failed to close volume after lost leadership", "volume", volumeID)
	}
	if walDirectory := s.walDirectory(); walDirectory != "" {
		movedPath, err := walclient.MoveSegmentsAside(walDirectory, volume.StreamID())
		if err != nil {
			return fmt.Errorf("failed to move superseded WAL segments aside for volume %s: %w", volumeID, err)
		}
		log.Info("moved superseded volume WAL segments aside", "volume", volumeID, "path", movedPath)
	}
	return nil
}

func (s *Server) loadedVolumes() []*Volume {
	s.mu.RLock()
	volumes := make([]*Volume, 0, len(s.volumes))
	for _, state := range s.volumes {
		if state != nil && state.done == nil && state.volume != nil {
			volumes = append(volumes, state.volume)
		}
	}
	s.mu.RUnlock()
	return volumes
}

func (s *Server) startTransitionLocked(volumeID string, retryWaiters bool) *volumeState {
	if s.volumes == nil {
		s.volumes = make(map[string]*volumeState)
	}
	state := &volumeState{done: make(chan struct{}), retryWaiters: retryWaiters}
	s.volumes[volumeID] = state
	return state
}

func (s *Server) transitionAbortedErrorLocked(volumeID string, state *volumeState) error {
	if s.closed {
		return status.Error(codes.Unavailable, "server is closed")
	}
	if state.deleted {
		return status.Errorf(codes.NotFound, "volume %s has been deleted", volumeID)
	}
	return nil
}

// finishTransition completes an in-flight volumeState transition. If err == nil
// and volume != nil, volume is published as an idle entry (unless the server
// closed or the volume was deleted, in which case it is closed outside s.mu).
// If err != nil and volume != nil (for example, a closed lost-leadership volume
// whose MoveSegmentsAside failed), volume remains tracked in s.volumes while
// coalesced callers receive err. Otherwise the map entry is deleted.
func (s *Server) finishTransition(ctx context.Context, volumeID string, state *volumeState, volume *Volume, err error) {
	s.mu.Lock()
	var volumeToClose *Volume
	if err == nil && volume != nil {
		if abortErr := s.transitionAbortedErrorLocked(volumeID, state); abortErr != nil {
			volumeToClose, volume, err = volume, nil, abortErr
		}
	}
	if volumeToClose != nil {
		s.mu.Unlock()
		if closeError := volumeToClose.Close(); closeError != nil {
			scoped.Log(ctx).Error(closeError, "failed to close discarded volume", "volume", volumeID)
		}
		s.mu.Lock()
	}
	if s.volumes[volumeID] == state {
		if volume != nil {
			s.volumes[volumeID] = &volumeState{volume: volume}
		} else {
			delete(s.volumes, volumeID)
		}
	}
	if err == nil {
		state.volume = volume
	}
	state.err = err
	close(state.done)
	s.mu.Unlock()
}

func (s *Server) openOrReloadVolume(ctx context.Context, volumeID string, state *volumeState, lostVolume *Volume, lostLeadershipError *walclient.NotLeaderError) {
	var volume *Volume
	var err error
	defer func() { s.finishTransition(ctx, volumeID, state, volume, err) }()

	if lostVolume != nil {
		if err = s.dropLostLeadershipVolume(ctx, volumeID, lostVolume, lostLeadershipError, lostLeadershipError, "reload"); err != nil {
			volume = lostVolume
			return
		}
		s.mu.RLock()
		err = s.transitionAbortedErrorLocked(volumeID, state)
		s.mu.RUnlock()
		if err != nil {
			return
		}
	}
	volume, err = s.openVolume(ctx, volumeID)
}

func (s *Server) now() time.Time {
	if s.clock != nil {
		return s.clock.Now()
	}
	return time.Now()
}

func (s *Server) borrowLoadedVolume(volumeID string, touchAccess bool) (*Volume, func(), bool) {
	s.mu.RLock()
	var volume *Volume
	if state := s.volumes[volumeID]; state != nil && state.done == nil && state.volume != nil {
		volume = state.volume
		volume.activeUses.Add(1)
		if touchAccess {
			volume.touchLastAccess()
		}
	}
	s.mu.RUnlock()
	if volume == nil {
		return nil, nil, false
	}
	return volume, func() { volume.releaseUse(touchAccess) }, true
}

func (s *Server) borrowVolume(ctx context.Context, volumeID string) (*Volume, func(), error) {
	if !isValidVolumeID(volumeID) {
		return nil, nil, status.Errorf(codes.InvalidArgument, "invalid volume ID %q (must match [A-Za-z0-9._-] and not be '.' or '..')", volumeID)
	}

	var checkedLostVolume *Volume
	var checkedLostError *walclient.NotLeaderError

	s.mu.RLock()
	if s.closed {
		s.mu.RUnlock()
		return nil, nil, status.Error(codes.Unavailable, "server is closed")
	}
	var volume *Volume
	if state := s.volumes[volumeID]; state != nil && state.done == nil && state.volume != nil {
		volume = state.volume
		volume.activeUses.Add(1)
	}
	s.mu.RUnlock()
	if volume != nil {
		lostLeadershipError := volume.LostLeadership()
		if lostLeadershipError == nil {
			volume.touchLastAccess()
			return volume, func() { volume.releaseUse(true) }, nil
		}
		volume.releaseUse(false)
		checkedLostVolume = volume
		checkedLostError = lostLeadershipError
	}

	for {
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			return nil, nil, status.Error(codes.Unavailable, "server is closed")
		}
		state := s.volumes[volumeID]
		if state == nil || state.done == nil {
			var lostVolume *Volume
			var lostLeadershipError *walclient.NotLeaderError
			if state != nil && state.volume != nil {
				if state.volume != checkedLostVolume {
					candidate := state.volume
					candidate.activeUses.Add(1)
					s.mu.Unlock()
					candidateLostError := candidate.LostLeadership()
					if candidateLostError == nil {
						candidate.touchLastAccess()
						return candidate, func() { candidate.releaseUse(true) }, nil
					}
					candidate.releaseUse(false)
					checkedLostVolume = candidate
					checkedLostError = candidateLostError
					continue
				}
				lostVolume = state.volume
				lostLeadershipError = checkedLostError
			}
			if err := ctx.Err(); err != nil {
				s.mu.Unlock()
				return nil, nil, status.FromContextError(err).Err()
			}
			state = s.startTransitionLocked(volumeID, false)
			s.mu.Unlock()
			go s.openOrReloadVolume(context.WithoutCancel(ctx), volumeID, state, lostVolume, lostLeadershipError)
		} else {
			s.mu.Unlock()
		}

		select {
		case <-state.done:
			if state.err != nil {
				if state.retryWaiters {
					continue
				}
				return nil, nil, state.err
			}
			// Loop to pin the volume under s.mu while state.done == nil.
		case <-ctx.Done():
			return nil, nil, status.FromContextError(ctx.Err()).Err()
		}
	}
}

func (s *Server) getOrCreateVolume(ctx context.Context, volumeID string) (*Volume, error) {
	volume, release, err := s.borrowVolume(ctx, volumeID)
	if err != nil {
		return nil, err
	}
	release()
	return volume, nil
}

// Start starts background loops tied to ctx lifecycle. Callers must call Server.Start
// to enable the local pack cache evictor loop, startup background blob index refresh,
// periodic background pack compaction, and periodic background pack garbage collection.
// Returns an error if called more than once or after the server is closed.
// Requires no locks held.
func (s *Server) Start(ctx context.Context) error {
	if err := s.background.Start(ctx); err != nil {
		return fmt.Errorf("server %w", err)
	}
	return nil
}

// refreshBlobIndexes warms the blob store pack index once in the background at
// server start. Stopping indexRefresh at shutdown cancels ctx so this call
// returns via RefreshIndexes's caller-side select, while the shared refresh
// itself runs detached and is left to finish or end with the process.
func (s *Server) refreshBlobIndexes(ctx context.Context) error {
	if ctx.Err() != nil {
		return nil
	}
	if err := s.blobStore.RefreshIndexes(ctx); err != nil && ctx.Err() == nil {
		scoped.Log(ctx).Error(err, "background blob index refresh failed")
	}
	return nil
}

// compactPacksLoop runs periodic background pack compaction across served
// volumes until ctx is cancelled.
// Requires no locks held upon entry.
func (s *Server) compactPacksLoop(ctx context.Context) error {
	ticker := time.NewTicker(s.compactInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}

		s.runCompactPacksPass(ctx)
	}
}

// runCompactPacksPass runs one bounded compaction pass for each currently
// served volume that stores blobs in the object store.
// Requires no locks held upon entry.
func (s *Server) runCompactPacksPass(ctx context.Context) {
	for _, volumeID := range s.servedVolumeIDs() {
		if ctx.Err() != nil {
			return
		}
		s.compactVolumePacks(ctx, volumeID)
	}
}

func (s *Server) servedVolumeIDs() []string {
	volumes := s.loadedVolumes()
	volumeIDs := make([]string, 0, len(volumes))
	for _, volume := range volumes {
		volumeIDs = append(volumeIDs, volume.VolumeID())
	}
	sort.Strings(volumeIDs)
	return volumeIDs
}

func (s *Server) compactVolumePacks(ctx context.Context, volumeID string) {
	volume, release, ok := s.borrowLoadedVolume(volumeID, false)
	if !ok {
		return
	}
	defer release()
	if volume.BlobDurability() == pb.BlobDurability_BLOB_DURABILITY_NONE || volume.LostLeadership() != nil {
		return
	}

	ctx, span := scoped.StartSpan(ctx, spanCompactPacks, scoped.VolumeID(volumeID))
	var err error
	defer scoped.EndSpan(span, &err)

	_, err = s.blobStore.CompactPacks(ctx, blob.CompactPacksOptions{
		VolumeID:          volumeID,
		MaxInputPackBytes: DefaultCompactMaxInputPackBytes,
		TargetPackBytes:   DefaultCompactTargetPackBytes,
		DeleteGracePeriod: s.compactDeleteGracePeriod,
	})
	if err != nil && ctx.Err() == nil {
		scoped.Log(ctx).Error(err, "background pack compaction failed", "volume_id", volumeID)
	}
}

// Close stops background loops, periodic flushing, and closes all active volumes and streams.
//
// Close discards unsynced staged writes; Server.Close alone does not drain.
// Writes that were staged but not yet acknowledged by an fsync are lost; Close
// has crash semantics. A caller who wants them kept must call Shutdown
// as the draining path and check its error. Close does not call Stop itself so
// it can still complete when the object store or stream server is unreachable,
// though closing an established WAL stream may wait up to the client's 2 s
// release timeout against a silent stream server (volumes are closed
// concurrently).
func (s *Server) Close() error {
	var errs []error
	var ran bool
	s.closeOnce.Do(func() {
		ran = true
		s.background.Stop()

		if s.flushInterval > 0 && !s.skipCloseFlush.Load() {
			if err := s.FlushAll(context.Background()); err != nil {
				errs = append(errs, err)
			}
		}

		s.mu.Lock()
		s.closed = true
		s.mu.Unlock()
		if err := s.closeMetaController(); err != nil {
			errs = append(errs, err)
		}
		s.mu.Lock()
		for {
			var inFlight []*volumeState
			for _, state := range s.volumes {
				if state != nil && state.done != nil {
					inFlight = append(inFlight, state)
				}
			}
			if len(inFlight) == 0 {
				break
			}
			s.mu.Unlock()
			for _, state := range inFlight {
				<-state.done
			}
			s.mu.Lock()
		}
		defer s.mu.Unlock()

		volumes := make([]*Volume, 0, len(s.volumes))
		for _, state := range s.volumes {
			if state != nil && state.volume != nil {
				volumes = append(volumes, state.volume)
			}
		}
		errs = append(errs, s.closeVolumes(volumes)...)
		clear(s.volumes)
		if s.wal.conn != nil {
			if err := s.wal.conn.Close(); err != nil {
				errs = append(errs, err)
			}
			s.wal.conn = nil
			s.wal.client = nil
		}
		if s.wal.tempDir != "" {
			if err := os.RemoveAll(s.wal.tempDir); err != nil {
				errs = append(errs, err)
			}
			s.wal.tempDir = ""
		}
		if s.wal.testCleanup != nil {
			s.wal.testCleanup()
			s.wal.testCleanup = nil
		}
	})
	if !ran {
		return nil
	}
	return errors.Join(errs...)
}

// closeVolumes closes all volumes concurrently so shutdown time scales with the
// slowest volume (for example, when closing a stream waits on an unresponsive
// stream server) rather than summing across volumes.
func (s *Server) closeVolumes(volumes []*Volume) []error {
	closeErrors := make([]error, len(volumes))
	var waitGroup sync.WaitGroup
	for index, volume := range volumes {
		waitGroup.Add(1)
		go func() {
			defer waitGroup.Done()
			closeErrors[index] = volume.Close()
		}()
	}
	waitGroup.Wait()
	return closeErrors
}

func lostLeadershipErrorForVolume(volume *Volume, err error) *walclient.NotLeaderError {
	var lostLeadershipError *walclient.NotLeaderError
	if errors.As(err, &lostLeadershipError) {
		return lostLeadershipError
	}
	return volume.LostLeadership()
}

func (s *Server) dropLostLeadershipVolumeForShutdown(ctx context.Context, volume *Volume, lostLeadershipError *walclient.NotLeaderError, cause error) (err error) {
	volumeID := volume.VolumeID()
	var state *volumeState
	for {
		s.mu.Lock()
		existing := s.volumes[volumeID]
		if existing != nil && existing.done != nil {
			s.mu.Unlock()
			<-existing.done
			continue
		}
		if existing == nil || existing.volume != volume {
			s.mu.Unlock()
			return nil
		}
		state = s.startTransitionLocked(volumeID, true)
		s.mu.Unlock()
		break
	}

	var retainedVolume *Volume
	defer func() {
		s.finishTransition(ctx, volumeID, state, retainedVolume, err)
	}()

	if err = s.dropLostLeadershipVolume(ctx, volumeID, volume, lostLeadershipError, cause, "shutdown"); err != nil {
		retainedVolume = volume
		scoped.Log(ctx).Error(err, "failed to drop volume after lost leadership during shutdown", "volume", volumeID)
		return err
	}
	return nil
}

// stopVolumes runs Volume.Stop concurrently on volumes under timeout and returns
// the volumes that failed to drain along with their retryable errors, plus any
// non-retryable errors from dropping volumes after lost leadership. Volumes for
// which this controller has already lost leadership, or loses leadership while
// draining, are closed without draining, have their local WAL segments moved
// aside, and are removed from s.volumes under s.mu instead of being returned
// for retry.
func (s *Server) stopVolumes(ctx context.Context, volumes []*Volume, timeout time.Duration) ([]*Volume, []error, []error) {
	attemptCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	stopErrors := make([]error, len(volumes))
	lostLeadershipDropErrors := make([]error, len(volumes))
	var waitGroup sync.WaitGroup
	for index, volume := range volumes {
		waitGroup.Add(1)
		go func() {
			defer waitGroup.Done()
			if lostLeadershipError := volume.LostLeadership(); lostLeadershipError != nil {
				lostLeadershipDropErrors[index] = s.dropLostLeadershipVolumeForShutdown(ctx, volume, lostLeadershipError, lostLeadershipError)
				return
			}
			err := volume.Stop(attemptCtx)
			if err == nil {
				return
			}
			if lostLeadershipError := lostLeadershipErrorForVolume(volume, err); lostLeadershipError != nil || errors.Is(err, walclient.ErrNotLeader) {
				lostLeadershipDropErrors[index] = s.dropLostLeadershipVolumeForShutdown(ctx, volume, lostLeadershipError, err)
				return
			}
			stopErrors[index] = err
		}()
	}
	waitGroup.Wait()

	var failed []*Volume
	var failedErrors []error
	var dropErrors []error
	for index, volume := range volumes {
		if err := stopErrors[index]; err != nil {
			failed = append(failed, volume)
			failedErrors = append(failedErrors, err)
		}
		if err := lostLeadershipDropErrors[index]; err != nil {
			dropErrors = append(dropErrors, err)
		}
	}
	return failed, failedErrors, dropErrors
}

// BeginShutdown marks the server as shutting down so open WatchVolume streams
// end promptly and new WatchVolume requests are refused with Unavailable.
// Call this before grpc.Server.GracefulStop so GracefulStop can return once
// in-flight unary calls finish. Safe to call more than once.
func (s *Server) BeginShutdown() {
	s.shuttingDownOnce.Do(func() {
		if s.shuttingDown != nil {
			close(s.shuttingDown)
		}
	})
}

// Shutdown marks the server as shutting down, stops background loops, and drains
// all volumes with Volume.Stop in a loop until every volume has drained or ctx
// is cancelled. Each attempt waits up to attemptTimeout per volume; failed
// volumes are logged once per attempt and retried after retryInterval. Volumes
// for which this controller has lost leadership are closed without draining and
// have their local WAL segments moved aside under s.mu so shutdown does not loop
// on a stream this controller no longer owns and a restarted controller cannot
// replay uncommitted segments from the superseded leader epoch. Close is called
// only after every remaining volume has drained, so an early cancellation never
// discards staged data.
func (s *Server) Shutdown(ctx context.Context, attemptTimeout, retryInterval time.Duration) error {
	s.BeginShutdown()
	s.skipCloseFlush.Store(true)
	s.background.Stop()

	pending := s.loadedVolumes()

	var lastErrors []error
	var lostLeadershipDropErrors []error
	for attempt := 1; len(pending) > 0; attempt++ {
		if err := ctx.Err(); err != nil {
			cancelErr := fmt.Errorf("shutdown cancelled with %d undrained volumes: %w", len(pending), errors.Join(append(lastErrors, err)...))
			if len(lostLeadershipDropErrors) == 0 {
				return cancelErr
			}
			return errors.Join(append(lostLeadershipDropErrors, cancelErr)...)
		}

		var dropErrors []error
		pending, lastErrors, dropErrors = s.stopVolumes(ctx, pending, attemptTimeout)
		lostLeadershipDropErrors = append(lostLeadershipDropErrors, dropErrors...)
		if len(pending) == 0 {
			break
		}
		if ctx.Err() != nil {
			continue
		}

		scoped.Log(ctx).Error(errors.Join(lastErrors...), "volume drain attempt failed; retrying", "attempt", attempt, "retryIn", retryInterval)

		timer := time.NewTimer(retryInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
		case <-timer.C:
		}
	}

	closeErr := s.Close()
	if len(lostLeadershipDropErrors) == 0 {
		return closeErr
	}
	return errors.Join(append(lostLeadershipDropErrors, closeErr)...)
}

func (s *Server) FlushAll(ctx context.Context) error {
	var firstErr error
	for _, volumeID := range s.servedVolumeIDs() {
		volume, release, ok := s.borrowLoadedVolume(volumeID, false)
		if !ok {
			continue
		}
		err := volume.FlushToBackend(ctx)
		release()
		if err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if err := s.snapshotMetaController(ctx); err != nil && firstErr == nil {
		firstErr = err
	}
	return firstErr
}

// Target returns the configured WAL buffer target, if any.
func (s *Server) Target() string {
	return s.wal.target
}

// GetVolume returns the Volume instance for the given volumeID, or an error if creation fails.
func (s *Server) GetVolume(volumeID string) (*Volume, error) {
	return s.getOrCreateVolume(context.Background(), volumeID)
}

// CreateVolumeFromSnapshot creates a new volume initialized from a snapshot of a source volume.
func (s *Server) CreateVolumeFromSnapshot(ctx context.Context, newVolumeID, sourceVolumeID, snapshotName string) (err error) {
	if !isValidVolumeID(newVolumeID) {
		return status.Errorf(codes.InvalidArgument, "invalid new volume ID %q (must match [A-Za-z0-9._-] and not be '.' or '..')", newVolumeID)
	}
	if !isValidVolumeID(sourceVolumeID) {
		return status.Errorf(codes.InvalidArgument, "invalid source volume ID %q (must match [A-Za-z0-9._-] and not be '.' or '..')", sourceVolumeID)
	}
	if snapshotName == "" {
		return status.Error(codes.InvalidArgument, "snapshot_name is required")
	}

	sourceVolume, releaseSource, err := s.borrowVolume(ctx, sourceVolumeID)
	if err != nil {
		return volInitError(err)
	}
	defer releaseSource()

	targetPointer, err := sourceVolume.LookupSnapshot(ctx, snapshotName)
	if err != nil {
		if errors.Is(err, ErrSnapshotNotFound) {
			return status.Errorf(codes.NotFound, "snapshot %q not found on source volume %s", snapshotName, sourceVolumeID)
		}
		if errors.Is(err, ErrSnapshotObjectMissing) {
			return status.Errorf(codes.FailedPrecondition, "%v", err)
		}
		return status.Errorf(codes.Internal, "failed to look up snapshot %q on source volume %s: %v", snapshotName, sourceVolumeID, err)
	}

	var state *volumeState
	for {
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			return status.Error(codes.Unavailable, "server is closed")
		}
		if existing := s.volumes[newVolumeID]; existing != nil {
			if existing.done != nil {
				s.mu.Unlock()
				select {
				case <-existing.done:
					continue
				case <-ctx.Done():
					return status.FromContextError(ctx.Err()).Err()
				}
			}
			s.mu.Unlock()
			return status.Errorf(codes.AlreadyExists, "volume %s already exists", newVolumeID)
		}
		state = s.startTransitionLocked(newVolumeID, true)
		s.mu.Unlock()
		break
	}

	var publishedVolume *Volume
	defer func() {
		s.finishTransition(ctx, newVolumeID, state, publishedVolume, err)
		err = state.err
	}()

	volumeInfo, err := s.readVolumeInfoForOpen(ctx, newVolumeID)
	if err != nil {
		return err
	}

	newVolume, err := s.createVolumeInstance(ctx, newVolumeID, volumeInfo)
	if err != nil {
		return fmt.Errorf("failed to create volume %s: %w", newVolumeID, err)
	}

	targetName := targetPointer.GetName()
	if targetName == "" {
		targetName = snapshotName
	}
	if err := newVolume.InitFromSnapshot(ctx, sourceVolumeID, sourceVolume.snapshotBackend(), targetName, targetPointer.GetLocation()); err != nil {
		if closeErr := newVolume.Close(); closeErr != nil {
			return fmt.Errorf("failed to initialize volume from snapshot (%v) and close failed: %w", err, closeErr)
		}
		if errors.Is(err, ErrVolumeAlreadyExists) {
			return status.Errorf(codes.AlreadyExists, "volume %s already exists", newVolumeID)
		}
		return fmt.Errorf("failed to initialize volume %s from snapshot %s: %w", newVolumeID, snapshotName, err)
	}

	publishedVolume = newVolume
	return nil
}

// withVolume resolves the volume for volumeID and runs body with it.
// Empty volumeID returns codes.InvalidArgument; volume lookup or load failures
// are mapped with volInitError.
func withVolume[Response any](ctx context.Context, s *Server, volumeID string,
	body func(volume *Volume) (Response, error)) (Response, error) {
	if volumeID == "" {
		var zero Response
		return zero, status.Error(codes.InvalidArgument, "volume_id is required")
	}
	volume, release, err := s.borrowVolume(ctx, volumeID)
	if err != nil {
		var zero Response
		return zero, volInitError(err)
	}
	defer release()
	return body(volume)
}

// withVolumeMutation validates leaseID against the volume's exclusive lease
// in the in-process meta.Controller before resolving the volume and running body.
func withVolumeMutation[Response any](ctx context.Context, server *Server, volumeID, leaseID string,
	body func(volume *Volume) (Response, error)) (Response, error) {
	if volumeID == "" {
		var zero Response
		return zero, status.Error(codes.InvalidArgument, "volume_id is required")
	}
	if !isValidVolumeID(volumeID) {
		var zero Response
		return zero, status.Errorf(codes.InvalidArgument, "invalid volume ID %q (must match [A-Za-z0-9._-] and not be '.' or '..')", volumeID)
	}
	metaController, err := server.getMetaController(ctx)
	if err != nil {
		var zero Response
		return zero, err
	}
	var response Response
	err = metaController.WithExclusiveLeaseCheck(ctx, volumeID, leaseID, func() error {
		var bodyErr error
		response, bodyErr = withVolume(ctx, server, volumeID, body)
		return bodyErr
	})
	if err != nil {
		var zero Response
		return zero, err
	}
	return response, nil
}

// RestoreSnapshot restores the volume filesystem state to a specific snapshot in-place.
// The restore operation is logged to the stream and published as a fresh snapshot,
// making it durable across controller restarts and rebuilds.
func (s *Server) RestoreSnapshot(ctx context.Context, req *pb.RestoreSnapshotRequest) (*pb.RestoreSnapshotResponse, error) {
	if req.GetVolumeId() == "" {
		return nil, status.Error(codes.InvalidArgument, "volume_id is required")
	}
	if req.GetSnapshotName() == "" {
		return nil, status.Error(codes.InvalidArgument, "snapshot_name is required")
	}

	volumeID := req.GetVolumeId()
	s.restoringMu.Lock()
	if s.restoring[volumeID] {
		s.restoringMu.Unlock()
		return nil, status.Errorf(codes.FailedPrecondition, "restore is already running on volume %s", volumeID)
	}
	s.restoring[volumeID] = true
	s.restoringMu.Unlock()

	defer func() {
		s.restoringMu.Lock()
		delete(s.restoring, volumeID)
		s.restoringMu.Unlock()
	}()

	return withVolume(ctx, s, volumeID,
		func(volume *Volume) (*pb.RestoreSnapshotResponse, error) {
			snapshotInfo, err := volume.RestoreSnapshot(ctx, req.GetSnapshotName())
			if err != nil {
				if errors.Is(err, ErrSnapshotNotFound) {
					return nil, status.Errorf(codes.NotFound, "snapshot %q not found", req.GetSnapshotName())
				}
				if errors.Is(err, ErrSnapshotObjectMissing) {
					return nil, status.Errorf(codes.FailedPrecondition, "%v", err)
				}
				return nil, status.Errorf(codes.Internal, "failed to restore snapshot: %v", err)
			}

			return &pb.RestoreSnapshotResponse{
				Snapshot: snapshotInfo,
			}, nil
		})
}

func (s *Server) GetAttr(ctx context.Context, req *pb.GetAttrRequest) (*pb.GetAttrResponse, error) {
	return withVolume(ctx, s, req.GetVolumeId(),
		func(volume *Volume) (*pb.GetAttrResponse, error) {
			attr, err := volume.GetAttr(ctx, req.GetInode())
			if err != nil {
				return &pb.GetAttrResponse{Error: volErrToSyscall(err)}, nil
			}
			return &pb.GetAttrResponse{Attr: attr}, nil
		})
}

func (s *Server) SetAttr(ctx context.Context, req *pb.SetAttrRequest) (*pb.SetAttrResponse, error) {
	return withVolumeMutation(ctx, s, req.GetVolumeId(), req.GetLeaseId(),
		func(volume *Volume) (*pb.SetAttrResponse, error) {
			if req.Size != nil {
				if _, err := volume.TruncateFile(ctx, req.GetInode(), req.GetSize()); err != nil {
					if rpcErr := checkRPCErr(err); rpcErr != nil {
						return nil, rpcErr
					}
					return &pb.SetAttrResponse{Error: volErrToSyscall(err)}, nil
				}
			}

			var atime, mtime, ctime *time.Time
			if req.GetAtime() != nil {
				t := req.GetAtime().AsTime()
				atime = &t
			}
			if req.GetMtime() != nil {
				t := req.GetMtime().AsTime()
				mtime = &t
			}
			if req.GetCtime() != nil {
				t := req.GetCtime().AsTime()
				ctime = &t
			}

			attr, err := volume.SetAttr(ctx, req.GetInode(), req.Mode, req.Uid, req.Gid, atime, req.GetAtimeNow(), mtime, req.GetMtimeNow(), ctime, req.GetCtimeNow())
			if err != nil {
				if rpcErr := checkRPCErr(err); rpcErr != nil {
					return nil, rpcErr
				}
				return &pb.SetAttrResponse{Error: volErrToSyscall(err)}, nil
			}
			return &pb.SetAttrResponse{Attr: attr}, nil
		})
}

func (s *Server) Lookup(ctx context.Context, req *pb.LookupRequest) (*pb.LookupResponse, error) {
	return withVolume(ctx, s, req.GetVolumeId(),
		func(volume *Volume) (*pb.LookupResponse, error) {
			attr, err := volume.Lookup(ctx, req.GetParentInode(), req.GetName())
			if err != nil {
				return &pb.LookupResponse{Error: volErrToSyscall(err)}, nil
			}
			return &pb.LookupResponse{Attr: attr}, nil
		})
}

func (s *Server) ReadDir(ctx context.Context, req *pb.ReadDirRequest) (*pb.ReadDirResponse, error) {
	return withVolume(ctx, s, req.GetVolumeId(),
		func(volume *Volume) (*pb.ReadDirResponse, error) {
			entries, err := volume.ReadDir(ctx, req.GetInode())
			if err != nil {
				return &pb.ReadDirResponse{Error: volErrToSyscall(err)}, nil
			}
			return &pb.ReadDirResponse{Entries: entries}, nil
		})
}

func (s *Server) Mkdir(ctx context.Context, req *pb.MkdirRequest) (*pb.MkdirResponse, error) {
	return withVolumeMutation(ctx, s, req.GetVolumeId(), req.GetLeaseId(),
		func(volume *Volume) (*pb.MkdirResponse, error) {
			attr, err := volume.Mkdir(ctx, req)
			if err != nil {
				if rpcErr := checkRPCErr(err); rpcErr != nil {
					return nil, rpcErr
				}
				return &pb.MkdirResponse{Error: volErrToSyscall(err)}, nil
			}
			return &pb.MkdirResponse{Attr: attr, StreamPosition: attr.GetStreamPosition()}, nil
		})
}

func (s *Server) CreateFile(ctx context.Context, req *pb.CreateFileRequest) (*pb.CreateFileResponse, error) {
	return withVolumeMutation(ctx, s, req.GetVolumeId(), req.GetLeaseId(),
		func(volume *Volume) (*pb.CreateFileResponse, error) {
			attr, err := volume.CreateFile(ctx, req)
			if err != nil {
				if rpcErr := checkRPCErr(err); rpcErr != nil {
					return nil, rpcErr
				}
				return &pb.CreateFileResponse{Error: volErrToSyscall(err)}, nil
			}
			var fh uint64
			if !req.GetNoHandle() {
				fh = volume.AllocFh(attr.GetInode().GetIno())
			}
			return &pb.CreateFileResponse{Attr: attr, Fh: fh, StreamPosition: attr.GetStreamPosition()}, nil
		})
}

func (s *Server) ReadFile(ctx context.Context, req *pb.ReadFileRequest) (*pb.ReadFileResponse, error) {
	return withVolume(ctx, s, req.GetVolumeId(),
		func(volume *Volume) (*pb.ReadFileResponse, error) {
			data, totalSize, redirectURL, err := volume.ReadFile(ctx, req.GetInode(), req.GetOffset(), req.GetSize())
			if err != nil {
				if rpcErr := checkRPCErr(err); rpcErr != nil {
					return nil, rpcErr
				}
				return &pb.ReadFileResponse{Error: volErrToSyscall(err)}, nil
			}

			eof := (req.GetOffset() + int64(len(data))) >= totalSize
			return &pb.ReadFileResponse{
				Data:        data,
				RedirectUrl: redirectURL,
				Eof:         eof,
				TotalSize:   totalSize,
			}, nil
		})
}

func (s *Server) WriteFile(ctx context.Context, req *pb.WriteFileRequest) (*pb.WriteFileResponse, error) {
	return withVolumeMutation(ctx, s, req.GetVolumeId(), req.GetLeaseId(),
		func(volume *Volume) (*pb.WriteFileResponse, error) {
			result, err := volume.writeFile(ctx, req.GetInode(), req.GetOffset(), req.GetData())
			if err != nil {
				if rpcErr := checkRPCErr(err); rpcErr != nil {
					return nil, rpcErr
				}
				return &pb.WriteFileResponse{Error: volErrToSyscall(err)}, nil
			}
			streamPos := result.streamPosition
			if streamPos == 0 {
				streamPos = volume.Position()
			}
			return &pb.WriteFileResponse{
				BytesWritten:      result.bytesWritten,
				NewSize:           result.newSize,
				ModTime:           timestamppb.New(result.modTime),
				StreamPosition:    streamPos,
				WriteVerifier:     result.writeVerifier,
				WriteToken:        result.writeToken,
				DurableWriteToken: result.durableWriteToken,
			}, nil
		})
}

func (s *Server) TruncateFile(ctx context.Context, req *pb.TruncateFileRequest) (*pb.TruncateFileResponse, error) {
	return withVolumeMutation(ctx, s, req.GetVolumeId(), req.GetLeaseId(),
		func(volume *Volume) (*pb.TruncateFileResponse, error) {
			var (
				attr *pb.EntryAttr
				err  error
			)
			if req.GetGrowOnly() {
				attr, err = volume.GrowFile(ctx, req.GetInode(), req.GetSize())
			} else {
				attr, err = volume.TruncateFile(ctx, req.GetInode(), req.GetSize())
			}
			if err != nil {
				if rpcErr := checkRPCErr(err); rpcErr != nil {
					return nil, rpcErr
				}
				return &pb.TruncateFileResponse{Error: volErrToSyscall(err)}, nil
			}
			return &pb.TruncateFileResponse{Attr: attr, StreamPosition: attr.GetStreamPosition()}, nil
		})
}

func (s *Server) PunchHole(ctx context.Context, req *pb.PunchHoleRequest) (*pb.PunchHoleResponse, error) {
	return withVolumeMutation(ctx, s, req.GetVolumeId(), req.GetLeaseId(),
		func(volume *Volume) (*pb.PunchHoleResponse, error) {
			attr, err := volume.PunchHole(ctx, req.GetInode(), req.GetOffset(), req.GetLength(), req.GetKeepSize())
			if err != nil {
				if rpcErr := checkRPCErr(err); rpcErr != nil {
					return nil, rpcErr
				}
				return &pb.PunchHoleResponse{Error: volErrToSyscall(err)}, nil
			}
			return &pb.PunchHoleResponse{Attr: attr, StreamPosition: attr.GetStreamPosition()}, nil
		})
}

func (s *Server) Unlink(ctx context.Context, req *pb.UnlinkRequest) (*pb.UnlinkResponse, error) {
	return withVolumeMutation(ctx, s, req.GetVolumeId(), req.GetLeaseId(),
		func(volume *Volume) (*pb.UnlinkResponse, error) {
			pos, err := volume.Unlink(ctx, req)
			if err != nil {
				if rpcErr := checkRPCErr(err); rpcErr != nil {
					return nil, rpcErr
				}
				return &pb.UnlinkResponse{Success: false, Error: volErrToSyscall(err)}, nil
			}
			return &pb.UnlinkResponse{Success: true, StreamPosition: pos}, nil
		})
}

func (s *Server) Rmdir(ctx context.Context, req *pb.RmdirRequest) (*pb.RmdirResponse, error) {
	return withVolumeMutation(ctx, s, req.GetVolumeId(), req.GetLeaseId(),
		func(volume *Volume) (*pb.RmdirResponse, error) {
			pos, err := volume.Rmdir(ctx, req)
			if err != nil {
				if rpcErr := checkRPCErr(err); rpcErr != nil {
					return nil, rpcErr
				}
				return &pb.RmdirResponse{Success: false, Error: volErrToSyscall(err)}, nil
			}
			return &pb.RmdirResponse{Success: true, StreamPosition: pos}, nil
		})
}

func (s *Server) Rename(ctx context.Context, req *pb.RenameRequest) (*pb.RenameResponse, error) {
	return withVolumeMutation(ctx, s, req.GetVolumeId(), req.GetLeaseId(),
		func(volume *Volume) (*pb.RenameResponse, error) {
			attr, err := volume.Rename(ctx, req)
			if err != nil {
				if rpcErr := checkRPCErr(err); rpcErr != nil {
					return nil, rpcErr
				}
				return &pb.RenameResponse{Error: volErrToSyscall(err)}, nil
			}
			return &pb.RenameResponse{Attr: attr, StreamPosition: attr.GetStreamPosition()}, nil
		})
}

func (s *Server) Fsync(ctx context.Context, req *pb.FsyncRequest) (*pb.FsyncResponse, error) {
	return withVolumeMutation(ctx, s, req.GetVolumeId(), req.GetLeaseId(),
		func(volume *Volume) (*pb.FsyncResponse, error) {
			pos, err := volume.FsyncWithTrigger(ctx, req.GetInode(), req.GetBlocking(), req.GetTrigger())
			if err != nil {
				if rpcErr := checkRPCErr(err); rpcErr != nil {
					return nil, rpcErr
				}
				return &pb.FsyncResponse{Success: false, Error: volErrToSyscall(err), StreamPosition: pos}, nil
			}
			return &pb.FsyncResponse{
				Success:           true,
				StreamPosition:    pos,
				WriteVerifier:     volume.WriteVerifier(),
				DurableWriteToken: volume.DurableWriteToken(),
			}, nil
		})
}

func (s *Server) Symlink(ctx context.Context, req *pb.SymlinkRequest) (*pb.SymlinkResponse, error) {
	return withVolumeMutation(ctx, s, req.GetVolumeId(), req.GetLeaseId(),
		func(volume *Volume) (*pb.SymlinkResponse, error) {
			attr, err := volume.Symlink(ctx, req)
			if err != nil {
				if rpcErr := checkRPCErr(err); rpcErr != nil {
					return nil, rpcErr
				}
				return &pb.SymlinkResponse{Error: volErrToSyscall(err)}, nil
			}
			return &pb.SymlinkResponse{Attr: attr, StreamPosition: attr.GetStreamPosition()}, nil
		})
}

func (s *Server) Readlink(ctx context.Context, req *pb.ReadlinkRequest) (*pb.ReadlinkResponse, error) {
	return withVolume(ctx, s, req.GetVolumeId(),
		func(volume *Volume) (*pb.ReadlinkResponse, error) {
			target, err := volume.Readlink(ctx, req.GetInode())
			if err != nil {
				return &pb.ReadlinkResponse{Error: volErrToSyscall(err)}, nil
			}
			return &pb.ReadlinkResponse{Target: target}, nil
		})
}

func (s *Server) Link(ctx context.Context, req *pb.LinkRequest) (*pb.LinkResponse, error) {
	return withVolumeMutation(ctx, s, req.GetVolumeId(), req.GetLeaseId(),
		func(volume *Volume) (*pb.LinkResponse, error) {
			attr, err := volume.Link(ctx, req)
			if err != nil {
				if rpcErr := checkRPCErr(err); rpcErr != nil {
					return nil, rpcErr
				}
				return &pb.LinkResponse{Error: volErrToSyscall(err)}, nil
			}
			return &pb.LinkResponse{Attr: attr, StreamPosition: attr.GetStreamPosition()}, nil
		})
}

func (s *Server) Open(ctx context.Context, req *pb.OpenRequest) (*pb.OpenResponse, error) {
	return withVolume(ctx, s, req.GetVolumeId(),
		func(volume *Volume) (*pb.OpenResponse, error) {
			fh, attr, pos, err := volume.Open(ctx, req.GetInode(), req.GetFlags())
			if err != nil {
				return &pb.OpenResponse{Error: volErrToSyscall(err)}, nil
			}
			return &pb.OpenResponse{Fh: fh, Attr: attr, StreamPosition: pos}, nil
		})
}

func (s *Server) Release(ctx context.Context, req *pb.ReleaseRequest) (*pb.ReleaseResponse, error) {
	return withVolume(ctx, s, req.GetVolumeId(),
		func(volume *Volume) (*pb.ReleaseResponse, error) {
			if err := volume.Release(ctx, req.GetInode(), req.GetFh()); err != nil {
				return &pb.ReleaseResponse{Error: volErrToSyscall(err)}, nil
			}
			return &pb.ReleaseResponse{}, nil
		})
}

func (s *Server) GetXAttr(ctx context.Context, req *pb.GetXAttrRequest) (*pb.GetXAttrResponse, error) {
	return withVolume(ctx, s, req.GetVolumeId(),
		func(volume *Volume) (*pb.GetXAttrResponse, error) {
			val, err := volume.GetXAttr(ctx, req.GetInode(), req.GetName())
			if err != nil {
				return &pb.GetXAttrResponse{Error: volErrToSyscall(err)}, nil
			}
			return &pb.GetXAttrResponse{Value: val}, nil
		})
}

func (s *Server) SetXAttr(ctx context.Context, req *pb.SetXAttrRequest) (*pb.SetXAttrResponse, error) {
	return withVolumeMutation(ctx, s, req.GetVolumeId(), req.GetLeaseId(),
		func(volume *Volume) (*pb.SetXAttrResponse, error) {
			if err := volume.SetXAttr(ctx, req); err != nil {
				if rpcErr := checkRPCErr(err); rpcErr != nil {
					return nil, rpcErr
				}
				return &pb.SetXAttrResponse{Error: volErrToSyscall(err)}, nil
			}
			return &pb.SetXAttrResponse{}, nil
		})
}

func (s *Server) ListXAttr(ctx context.Context, req *pb.ListXAttrRequest) (*pb.ListXAttrResponse, error) {
	return withVolume(ctx, s, req.GetVolumeId(),
		func(volume *Volume) (*pb.ListXAttrResponse, error) {
			xattrs, err := volume.ListXAttr(ctx, req.GetInode())
			if err != nil {
				return &pb.ListXAttrResponse{Error: volErrToSyscall(err)}, nil
			}
			return &pb.ListXAttrResponse{Xattrs: xattrs}, nil
		})
}

func (s *Server) RemoveXAttr(ctx context.Context, req *pb.RemoveXAttrRequest) (*pb.RemoveXAttrResponse, error) {
	return withVolumeMutation(ctx, s, req.GetVolumeId(), req.GetLeaseId(),
		func(volume *Volume) (*pb.RemoveXAttrResponse, error) {
			if err := volume.RemoveXAttr(ctx, req); err != nil {
				if rpcErr := checkRPCErr(err); rpcErr != nil {
					return nil, rpcErr
				}
				return &pb.RemoveXAttrResponse{Error: volErrToSyscall(err)}, nil
			}
			return &pb.RemoveXAttrResponse{}, nil
		})
}

// Broadcaster returns the EventBroadcaster for the server.
func (s *Server) Broadcaster() *EventBroadcaster {
	return s.broadcaster
}

func (s *Server) WatchVolume(req *pb.WatchVolumeRequest, stream pb.ObjectFSController_WatchVolumeServer) error {
	select {
	case <-s.shuttingDown:
		return status.Error(codes.Unavailable, "server shutting down")
	default:
	}

	if !isValidVolumeID(req.GetVolumeId()) {
		return status.Errorf(codes.InvalidArgument, "invalid volume ID %q (must match [A-Za-z0-9._-] and not be '.' or '..')", req.GetVolumeId())
	}

	// The volume is now always loaded so the initial bookmark can carry its position,
	// whereas previously it was loaded only when a consistency mode was sent.
	volume, releaseVolume, err := s.borrowVolume(stream.Context(), req.GetVolumeId())
	if err != nil {
		return volInitError(err)
	}
	defer func() {
		if releaseVolume != nil {
			releaseVolume()
		}
	}()

	if req.GetConsistencyMode() != pb.ConsistencyMode_CONSISTENCY_MODE_UNSPECIFIED {
		currentMode := volume.StoredConsistencyMode()
		clientMode := req.GetConsistencyMode()
		if currentMode == pb.ConsistencyMode_CONSISTENCY_MODE_UNSPECIFIED {
			if clientMode == pb.ConsistencyMode_CLOSE_TO_OPEN {
				if err := volume.PersistConsistencyMode(stream.Context(), clientMode); err != nil {
					klog.Warningf("WatchVolume %s: failed to persist consistency mode: %v", req.GetVolumeId(), err)
				}
			}
		} else if clientMode != currentMode {
			klog.Warningf("WatchVolume %s: client requested consistency mode %v but volume has %v; rejecting connection", req.GetVolumeId(), clientMode, currentMode)
			return status.Errorf(codes.InvalidArgument, "consistency mode mismatch: volume is %v, client requested %v", currentMode, clientMode)
		}
	}

	volumeID := req.GetVolumeId()
	ch := s.broadcaster.Subscribe(volumeID)
	defer s.broadcaster.Unsubscribe(volumeID, ch)

	// Read the position after subscribing so that any change committed in between
	// is both at or below the bookmark and will still be delivered to this subscriber;
	// the other order leaves a gap.
	bookmark := &pb.WatchVolumeResponse{
		EventType:         pb.WatchEventType_EVENT_BOOKMARK,
		StreamPosition:    volume.Position(),
		WriteVerifier:     volume.WriteVerifier(),
		DurableWriteToken: volume.DurableWriteToken(),
	}
	releaseVolume()
	releaseVolume = nil
	if err := stream.Send(bookmark); err != nil {
		return fmt.Errorf("failed to send bookmark: %w", err)
	}

	// Deliver checkpoint requests that were already pending when this watcher
	// subscribed. Reading after Subscribe ensures a concurrent Checkpoint is
	// either seen here or delivered on ch; sentPending drops duplicates when both occur.
	pendingRequestIDs := s.pendingCheckpointRequests(volumeID)
	var sentPending map[string]struct{}
	if len(pendingRequestIDs) > 0 {
		sentPending = make(map[string]struct{}, len(pendingRequestIDs))
		for _, requestID := range pendingRequestIDs {
			if err := stream.Send(&pb.WatchVolumeResponse{
				EventType:           pb.WatchEventType_EVENT_CHECKPOINT_REQUEST,
				CheckpointRequestId: requestID,
			}); err != nil {
				return fmt.Errorf("failed to send pending checkpoint request: %w", err)
			}
			sentPending[requestID] = struct{}{}
		}
	}

	ctx := stream.Context()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-s.shuttingDown:
			return status.Error(codes.Unavailable, "server shutting down")
		case event, ok := <-ch:
			if !ok {
				return nil
			}
			if event.GetEventType() == pb.WatchEventType_EVENT_CHECKPOINT_REQUEST {
				if _, alreadySent := sentPending[event.GetCheckpointRequestId()]; alreadySent {
					delete(sentPending, event.GetCheckpointRequestId())
					continue
				}
			}
			if err := stream.Send(event); err != nil {
				return fmt.Errorf("failed to send event: %w", err)
			}
		}
	}
}

func (s *Server) ListBlobs(ctx context.Context, req *pb.ListBlobsRequest) (*pb.ListBlobsResponse, error) {
	digests, endOfData, err := s.blobStore.ListBlobs(ctx, blob.ListBlobsOptions{
		FromSHA:   req.GetFromSha(),
		Limit:     int(req.GetLimit()),
		SHAPrefix: req.GetShaPrefix(),
	})
	if err != nil {
		return nil, status.Errorf(codes.Internal, "failed to list blobs: %v", err)
	}
	rawDigests := make([][]byte, len(digests))
	for i := range digests {
		rawDigests[i] = digests[i][:]
	}
	return &pb.ListBlobsResponse{
		Sha256:    rawDigests,
		EndOfData: endOfData,
	}, nil
}

// CompactPacks merges a contiguous run of neighbouring small version-2 packs
// for one volume served by this controller under packs/<volume>/ and defers
// deletion of covered input packs according to the controller's grace period.
func (s *Server) CompactPacks(ctx context.Context, request *pb.CompactPacksRequest) (*pb.CompactPacksResponse, error) {
	volumeID := request.GetVolumeId()
	if !isValidVolumeID(volumeID) {
		return nil, status.Errorf(codes.InvalidArgument, "invalid volume ID %q (must match [A-Za-z0-9._-] and not be '.' or '..')", volumeID)
	}
	_, release, served := s.borrowLoadedVolume(volumeID, true)
	if !served {
		return nil, status.Errorf(codes.FailedPrecondition, "volume %s is not served by this controller", volumeID)
	}
	defer release()

	result, err := s.blobStore.CompactPacks(ctx, blob.CompactPacksOptions{
		VolumeID:          volumeID,
		MaxInputPackBytes: request.GetMaxInputPackBytes(),
		TargetPackBytes:   request.GetTargetPackBytes(),
		DeleteGracePeriod: s.compactDeleteGracePeriod,
	})
	if err != nil {
		if errors.Is(err, blob.ErrInvalidCompactOptions) {
			return nil, status.Error(codes.InvalidArgument, err.Error())
		}
		if errors.Is(err, context.Canceled) {
			return nil, status.Error(codes.Canceled, err.Error())
		}
		if errors.Is(err, context.DeadlineExceeded) {
			return nil, status.Error(codes.DeadlineExceeded, err.Error())
		}
		if errors.Is(err, objectstore.ErrUnavailable) {
			return nil, status.Errorf(codes.Unavailable, "object store unavailable: %v", err)
		}
		scoped.Log(ctx).Error(err, "failed to compact packs",
			"volume_id", volumeID,
			"max_input_pack_bytes", request.GetMaxInputPackBytes(),
			"target_pack_bytes", request.GetTargetPackBytes(),
		)
		return nil, status.Errorf(codes.Internal, "failed to compact packs: %v", err)
	}

	return &pb.CompactPacksResponse{
		InputPackKeys: result.InputPackKeys,
		OutputPackKey: result.OutputPackKey,
		BlobsCopied:   result.BlobsCopied,
		BytesRead:     result.BytesRead,
		BytesWritten:  result.BytesWritten,
	}, nil
}

func (s *Server) GetBlob(req *pb.GetBlobRequest, stream pb.ObjectFSController_GetBlobServer) error {
	rawSHA := req.GetSha256()
	if len(rawSHA) == 0 {
		return status.Error(codes.InvalidArgument, "sha256 is required")
	}
	if len(rawSHA) != sha256.Size {
		return status.Errorf(codes.InvalidArgument, "invalid sha256 length %d: expected %d bytes", len(rawSHA), sha256.Size)
	}
	var digest [32]byte
	copy(digest[:], rawSHA)

	volumeID := req.GetVolumeId()
	if volumeID != "" && !isValidVolumeID(volumeID) {
		return status.Errorf(codes.InvalidArgument, "invalid volume ID %q (must match [A-Za-z0-9._-] and not be '.' or '..')", volumeID)
	}

	offset := req.GetOffset()
	if offset < 0 {
		return status.Error(codes.InvalidArgument, "offset cannot be negative")
	}
	limit := req.GetLimit()
	if limit < 0 {
		return status.Error(codes.InvalidArgument, "limit cannot be negative")
	}

	ctx := stream.Context()
	if volumeID != "" && s.keyProvider != nil {
		_, release, err := s.borrowVolume(ctx, volumeID)
		if err != nil {
			return volInitError(err)
		}
		defer release()
	}
	blobStream, err := s.blobStore.GetBlobByPackTime(ctx, volumeID, digest, req.GetPackTimeUnixNano())
	if err != nil {
		if errors.Is(err, blob.ErrNotFound) {
			return status.Errorf(codes.NotFound, "blob %x not found", digest)
		}
		if errors.Is(err, objectstore.ErrUnavailable) {
			return grpcutil.ResendStatus("object store unavailable", time.Second)
		}
		scoped.Log(ctx).Error(err, "failed to get blob", "sha256", fmt.Sprintf("%x", digest))
		return status.Errorf(codes.Internal, "failed to get blob %x", digest)
	}
	defer errutil.CloseAndLog(blobStream, "blob stream")

	if offset > 0 {
		if _, err := blobStream.Seek(offset, io.SeekStart); err != nil {
			scoped.Log(ctx).Error(err, "failed seeking blob", "sha256", fmt.Sprintf("%x", digest), "offset", offset)
			return status.Errorf(codes.Internal, "failed seeking blob %x", digest)
		}
	}

	var reader io.Reader = blobStream
	if limit > 0 {
		reader = io.LimitReader(blobStream, limit)
	}

	buffer := make([]byte, 64*1024)
	for {
		bytesRead, readErr := reader.Read(buffer)
		if bytesRead > 0 {
			if err := stream.Send(&pb.GetBlobResponse{Data: buffer[:bytesRead]}); err != nil {
				scoped.Log(ctx).Error(err, "failed to send blob chunk", "sha256", fmt.Sprintf("%x", digest))
				return status.Errorf(codes.Internal, "failed to send blob %x", digest)
			}
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			scoped.Log(ctx).Error(readErr, "failed reading blob", "sha256", fmt.Sprintf("%x", digest))
			return status.Errorf(codes.Internal, "failed reading blob %x", digest)
		}
	}

	return nil
}

func (s *Server) GetManifest(ctx context.Context, req *pb.GetManifestRequest) (*pb.GetManifestResponse, error) {
	return withVolume(ctx, s, req.GetVolumeId(),
		func(volume *Volume) (*pb.GetManifestResponse, error) {
			resp, err := volume.GetManifest(ctx, req.GetInode())
			if err != nil {
				return &pb.GetManifestResponse{Error: volErrToSyscall(err)}, nil
			}
			return resp, nil
		})
}

func parseSnapshotTime(name string) time.Time {
	trimmed := strings.TrimSuffix(name, ".erofs")
	formats := []string{
		"20060102T150405.000000Z",
		"20060102T150405Z",
		time.RFC3339Nano,
		time.RFC3339,
	}
	for _, f := range formats {
		t, err := time.Parse(f, trimmed)
		if err != nil {
			continue
		}
		return t
	}
	return time.Time{}
}

// compareVolumeIDs orders volume IDs consistently for pagination.
func compareVolumeIDs(first, second string) int {
	return strings.Compare(first+"/", second+"/")
}

func (s *Server) ListVolumes(ctx context.Context, req *pb.ListVolumesRequest) (response *pb.ListVolumesResponse, err error) {
	ctx, span := scoped.StartSpan(ctx, spanListVolumes)
	defer scoped.EndSpan(span, &err)

	metaController, err := s.getMetaController(ctx)
	if err != nil {
		return nil, err
	}
	listed, err := metaController.ListVolumes(ctx, &pb.MetaListVolumesRequest{})
	if err != nil {
		return nil, err
	}

	volumes := listed.GetVolumes()
	slices.SortFunc(volumes, func(first, second *pb.VolumeInfo) int {
		return compareVolumeIDs(first.GetVolumeId(), second.GetVolumeId())
	})

	fromVolumeID := req.GetFromVolumeId()
	limit := int(req.GetLimit())

	var volumeInfos []*pb.VolumeInfo
	endOfData := true
	for _, info := range volumes {
		volumeID := info.GetVolumeId()
		if fromVolumeID != "" && compareVolumeIDs(volumeID, fromVolumeID) <= 0 {
			continue
		}
		if limit > 0 && len(volumeInfos) == limit {
			endOfData = false
			break
		}
		volumeInfos = append(volumeInfos, info)
	}

	loadedVolumes := make([]*Volume, len(volumeInfos))
	s.mu.RLock()
	for i, info := range volumeInfos {
		info.WrappedVolumeKey = nil
		if state := s.volumes[info.GetVolumeId()]; state != nil && state.done == nil && state.volume != nil {
			loadedVolumes[i] = state.volume
		}
	}
	s.mu.RUnlock()
	for i, volume := range loadedVolumes {
		if volume == nil {
			continue
		}
		if degraded := volume.Degraded(); degraded != nil {
			volumeInfos[i].Degraded = &pb.Degraded{
				Code:    pb.Degraded_WAL_STREAM_DEGRADED,
				Message: degraded.Error(),
				Since:   timestamppb.New(degraded.At),
			}
		}
	}

	return &pb.ListVolumesResponse{
		Volumes:   volumeInfos,
		EndOfData: endOfData,
	}, nil
}

func (s *Server) ListSnapshots(ctx context.Context, req *pb.ListSnapshotsRequest) (*pb.ListSnapshotsResponse, error) {
	return withVolume(ctx, s, req.GetVolumeId(),
		func(volume *Volume) (*pb.ListSnapshotsResponse, error) {
			allSnapshots, err := volume.ListSnapshots(ctx)
			if err != nil {
				return nil, status.Errorf(codes.Internal, "failed to list snapshots: %v", err)
			}

			var fromTime, toTime time.Time
			if req.GetFromTime() != nil {
				fromTime = req.GetFromTime().AsTime()
			}
			if req.GetToTime() != nil {
				toTime = req.GetToTime().AsTime()
			}
			fromSnapshot := req.GetFromSnapshot()

			var snapInfos []*pb.SnapshotInfo
			for _, ptr := range allSnapshots {
				name := ptr.GetName()
				if name == "" {
					name = path.Base(ptr.GetLocation())
				}
				if fromSnapshot != "" && (name <= fromSnapshot || ptr.GetLocation() <= fromSnapshot) {
					continue
				}
				info := &pb.SnapshotInfo{
					Name:      name,
					Position:  ptr.GetPosition(),
					CreatedAt: ptr.GetCreatedAt(),
				}
				if info.CreatedAt == nil {
					t := parseSnapshotTime(name)
					if !t.IsZero() {
						info.CreatedAt = timestamppb.New(t)
					}
				}
				if info.CreatedAt != nil {
					st := info.CreatedAt.AsTime()
					if !fromTime.IsZero() && st.Before(fromTime) {
						continue
					}
					if !toTime.IsZero() && st.After(toTime) {
						continue
					}
				}
				snapInfos = append(snapInfos, info)
			}

			limit := int(req.GetLimit())
			endOfData := true
			if limit > 0 && len(snapInfos) > limit {
				snapInfos = snapInfos[:limit]
				endOfData = false
			}

			return &pb.ListSnapshotsResponse{
				Snapshots: snapInfos,
				EndOfData: endOfData,
			}, nil
		})
}

func (s *Server) CreateSnapshot(ctx context.Context, req *pb.CreateSnapshotRequest) (*pb.CreateSnapshotResponse, error) {
	return withVolume(ctx, s, req.GetVolumeId(),
		func(volume *Volume) (*pb.CreateSnapshotResponse, error) {
			snapName, err := volume.CreateSnapshot(ctx, req.GetName())
			if err != nil {
				if errors.Is(err, ErrInvalidSnapshotName) {
					return nil, status.Errorf(codes.InvalidArgument, "%v", err)
				}
				if errors.Is(err, ErrSnapshotAlreadyExists) {
					return nil, status.Errorf(codes.AlreadyExists, "%v", err)
				}
				if errors.Is(err, ErrSnapshotUnsupported) {
					return nil, status.Errorf(codes.FailedPrecondition, "%v", err)
				}
				return nil, status.Errorf(codes.Internal, "failed to create snapshot: %v", err)
			}

			snapInfo, err := volume.GetSnapshotInfo(ctx, snapName)
			if err != nil {
				snapInfo = &pb.SnapshotInfo{
					Name:      snapName,
					CreatedAt: timestamppb.Now(),
				}
			}

			return &pb.CreateSnapshotResponse{
				SnapshotName: snapName,
				Snapshot:     snapInfo,
			}, nil
		})
}

func (s *Server) findVolume(ctx context.Context, volumeID string) (*Volume, func(), error) {
	if volume, release, exists := s.borrowLoadedVolume(volumeID, true); exists {
		if volume.LostLeadership() == nil {
			return volume, release, nil
		}
		release()
		return s.borrowVolume(ctx, volumeID)
	}
	metaController, err := s.getMetaController(ctx)
	if err != nil {
		return nil, nil, err
	}
	if _, err := metaController.GetVolume(ctx, &pb.GetVolumeRequest{VolumeId: volumeID}); err != nil {
		if status.Code(err) == codes.NotFound {
			return nil, nil, status.Errorf(codes.NotFound, "volume %s not found", volumeID)
		}
		return nil, nil, err
	}
	return s.borrowVolume(ctx, volumeID)
}

func (s *Server) DeleteSnapshot(ctx context.Context, request *pb.DeleteSnapshotRequest) (*pb.DeleteSnapshotResponse, error) {
	if request.GetVolumeId() == "" {
		return nil, status.Error(codes.InvalidArgument, "volume_id is required")
	}
	if request.GetSnapshotName() == "" {
		return nil, status.Error(codes.InvalidArgument, "snapshot_name is required")
	}
	if !isValidVolumeID(request.GetVolumeId()) {
		return nil, status.Errorf(codes.InvalidArgument, "invalid volume ID %q", request.GetVolumeId())
	}

	volume, release, err := s.findVolume(ctx, request.GetVolumeId())
	if err != nil {
		return nil, err
	}
	defer release()
	if err := volume.DeleteSnapshot(ctx, request.GetSnapshotName()); err != nil {
		if errors.Is(err, ErrNewestSnapshot) {
			return nil, status.Errorf(codes.FailedPrecondition, "cannot delete newest snapshot %s", request.GetSnapshotName())
		}
		if errors.Is(err, ErrSnapshotInUse) {
			return nil, status.Errorf(codes.FailedPrecondition, "cannot delete snapshot %s: live stream depends on it", request.GetSnapshotName())
		}
		return nil, err
	}
	return &pb.DeleteSnapshotResponse{}, nil
}

func validateBlobDurability(durability pb.BlobDurability) error {
	switch durability {
	case pb.BlobDurability_BLOB_DURABILITY_NONE,
		pb.BlobDurability_BLOB_DURABILITY_LOCAL,
		pb.BlobDurability_BLOB_DURABILITY_OBJECT_STORE:
		return nil
	default:
		return fmt.Errorf("unsupported blob durability %v", durability)
	}
}

func validateVolumeInfo(info *pb.VolumeInfo) error {
	if mode := info.GetConsistencyMode(); mode != pb.ConsistencyMode_CONSISTENCY_MODE_UNSPECIFIED && mode != pb.ConsistencyMode_STANDARD && mode != pb.ConsistencyMode_CLOSE_TO_OPEN {
		return fmt.Errorf("unsupported consistency mode %v", mode)
	}
	if mode := info.GetMetadataDurability(); mode != pb.MetadataDurability_METADATA_DURABILITY_UNSPECIFIED && mode != pb.MetadataDurability_BARRIER && mode != pb.MetadataDurability_OPERATION {
		return fmt.Errorf("unsupported metadata durability %v", mode)
	}
	if durability := info.GetWalDurability(); durability != pb.WalDurability_WAL_DURABILITY_UNSPECIFIED {
		if _, err := waldurability.ToLevel(durability); err != nil {
			return fmt.Errorf("unsupported WAL durability: %w", err)
		}
	}
	if durability := info.GetBlobDurability(); durability != pb.BlobDurability_BLOB_DURABILITY_UNSPECIFIED {
		if err := validateBlobDurability(durability); err != nil {
			return err
		}
	}
	if (len(info.GetWrappedVolumeKey()) == 0) != (info.GetKekId() == "") {
		return fmt.Errorf("incomplete encryption metadata: kek_id=%q wrapped_volume_key=%d bytes",
			info.GetKekId(), len(info.GetWrappedVolumeKey()))
	}
	return nil
}

func (s *Server) readVolumeInfoForOpen(ctx context.Context, volumeID string) (info *pb.VolumeInfo, err error) {
	ctx, span := scoped.StartSpan(ctx, spanVolumeOpenCatalogue)
	defer scoped.EndSpan(span, &err)

	metaController, err := s.getMetaController(ctx)
	if err != nil {
		return nil, err
	}
	getResponse, err := metaController.GetVolume(ctx, &pb.GetVolumeRequest{
		VolumeId:       volumeID,
		IncludeDeleted: true,
	})
	if err != nil {
		if status.Code(err) != codes.NotFound {
			return nil, err
		}
		createResponse, createErr := metaController.CreateVolume(ctx, &pb.CreateVolumeRequest{
			VolumeId: volumeID,
			StreamId: StreamIDForVolume(volumeID).String(),
		})
		if createErr == nil {
			span.SetAttributes(attribute.Bool(attributeOpenCatalogueDeleted, false))
			return createResponse.GetVolume(), nil
		}
		if status.Code(createErr) != codes.AlreadyExists && status.Code(createErr) != codes.FailedPrecondition {
			return nil, createErr
		}
		getResponse, err = metaController.GetVolume(ctx, &pb.GetVolumeRequest{
			VolumeId:       volumeID,
			IncludeDeleted: true,
		})
		if err != nil {
			return nil, err
		}
	}

	volumeInfo := getResponse.GetVolume()
	deleted := volumeInfo.GetDeletedAt() != nil
	span.SetAttributes(attribute.Bool(attributeOpenCatalogueDeleted, deleted))
	if deleted {
		return nil, status.Errorf(codes.NotFound, "volume %s has been deleted", volumeID)
	}
	if err := validateVolumeInfo(volumeInfo); err != nil {
		return nil, fmt.Errorf("invalid volume catalogue info for %s: %w", volumeID, err)
	}
	return volumeInfo, nil
}

func (v *Volume) updateVolumeInfoSetting(ctx context.Context, mutate func(*pb.VolumeInfo) bool, applyLocked func()) error {
	if v.server == nil {
		return errors.New("volume has no server configured")
	}
	v.settingsMu.Lock()
	defer v.settingsMu.Unlock()
	if err := v.server.updateVolumeInfo(ctx, v.volumeID, func(info *pb.VolumeInfo) (bool, error) {
		if info.GetDeletedAt() != nil {
			return false, status.Errorf(codes.NotFound, "volume %s has been deleted", v.volumeID)
		}
		return mutate(info), nil
	}); err != nil {
		return err
	}
	v.mu.Lock()
	applyLocked()
	v.recomputeEffectiveLocked()
	v.mu.Unlock()
	return nil
}

// updateVolumeInfo performs a serialized read-modify-write of the volume's
// catalogue record in the in-process meta.Controller. mutate runs under the
// meta controller's mutex and must not acquire s.mu or any Volume lock;
// returning changed=false skips persistence for existing records.
func (s *Server) updateVolumeInfo(ctx context.Context, volumeID string, mutate func(*pb.VolumeInfo) (bool, error)) error {
	metaController, err := s.getMetaController(ctx)
	if err != nil {
		return err
	}
	_, err = metaController.UpdateVolume(ctx, volumeID, mutate)
	return err
}

// DeleteVolume records deletion in the meta controller's volume catalogue
// and unloads the volume from this controller if loaded. It is idempotent
// and removes nothing from the object store.
func (s *Server) DeleteVolume(ctx context.Context, request *pb.DeleteVolumeRequest) (*pb.DeleteVolumeResponse, error) {
	volumeID := request.GetVolumeId()
	if volumeID == "" {
		return nil, status.Error(codes.InvalidArgument, "volume_id is required")
	}
	if !isValidVolumeID(volumeID) {
		return nil, status.Errorf(codes.InvalidArgument, "invalid volume ID %q (must match [A-Za-z0-9._-] and not be '.' or '..')", volumeID)
	}

	if err := s.updateVolumeInfo(ctx, volumeID, func(info *pb.VolumeInfo) (bool, error) {
		if info.GetDeletedAt() != nil {
			return false, nil
		}
		now := time.Now()
		if s.clock != nil {
			now = s.clock.Now()
		}
		info.DeletedAt = timestamppb.New(now.UTC())
		return true, nil
	}); err != nil {
		return nil, deleteVolumeError(err)
	}

	s.unloadLoadedVolume(ctx, volumeID)
	return &pb.DeleteVolumeResponse{}, nil
}

func (s *Server) unloadLoadedVolume(ctx context.Context, volumeID string) {
	for {
		s.mu.Lock()
		state := s.volumes[volumeID]
		if state == nil {
			s.mu.Unlock()
			return
		}
		if state.done != nil {
			state.deleted = true
			s.mu.Unlock()
			<-state.done
			continue
		}
		volume := state.volume
		delete(s.volumes, volumeID)
		s.mu.Unlock()
		if volume != nil {
			if err := volume.Close(); err != nil {
				scoped.Log(ctx).Error(err, "failed to close volume", "volume", volumeID)
			}
		}
		return
	}
}

func deleteVolumeError(err error) error {
	if rpcError := checkRPCErr(err); rpcError != nil {
		return rpcError
	}
	if statusError, ok := status.FromError(err); ok {
		return statusError.Err()
	}
	return status.Errorf(codes.Internal, "%v", err)
}

const (
	defaultNominalCapacityBytes = 4 * 1024 * 1024 * 1024 * 1024 // 4 TiB nominal capacity
	defaultNominalTotalInodes   = 10000000                      // 10,000,000 nominal inodes
)

func (s *Server) GetVolumeStats(ctx context.Context, req *pb.GetVolumeStatsRequest) (*pb.GetVolumeStatsResponse, error) {
	return withVolume(ctx, s, req.GetVolumeId(),
		func(volume *Volume) (*pb.GetVolumeStatsResponse, error) {
			st := volume.Stats()

			totalBytes := int64(defaultNominalCapacityBytes)
			usedBytes := st.Stats.GetLogicalBytes()
			availBytes := totalBytes - usedBytes
			if availBytes < 0 {
				availBytes = 0
			}

			totalInodes := int64(defaultNominalTotalInodes)
			usedInodes := st.Stats.GetInodesFile() + st.Stats.GetInodesDir() + st.Stats.GetInodesSymlink() + st.Stats.GetInodesOther()
			freeInodes := totalInodes - usedInodes
			if freeInodes < 0 {
				freeInodes = 0
			}

			var degraded *pb.Degraded
			if deg := volume.Degraded(); deg != nil {
				degraded = &pb.Degraded{
					Code:    pb.Degraded_WAL_STREAM_DEGRADED,
					Message: deg.Error(),
					Since:   timestamppb.New(deg.At),
				}
			}

			return &pb.GetVolumeStatsResponse{
				Stats:          st.Stats,
				TotalBytes:     totalBytes,
				UsedBytes:      usedBytes,
				AvailableBytes: availBytes,
				TotalInodes:    totalInodes,
				UsedInodes:     usedInodes,
				FreeInodes:     freeInodes,
				Error:          0,
				Degraded:       degraded,
			}, nil
		})
}

type checkpointWaiter struct {
	volumeID string
	position chan uint64
}

func (s *Server) pendingCheckpointRequests(volumeID string) []string {
	s.checkpointMu.Lock()
	defer s.checkpointMu.Unlock()

	var requestIDs []string
	for requestID, waiter := range s.checkpointWaiters {
		if waiter.volumeID == volumeID {
			requestIDs = append(requestIDs, requestID)
		}
	}
	return requestIDs
}

// Checkpoint requests an immediate checkpoint commit on an exclusive-local volume and waits
// for the mounting node daemon to acknowledge it. Only exclusive-local mounts act on the event;
// FUSE mounts ignore it.
func (s *Server) Checkpoint(ctx context.Context, req *pb.CheckpointRequest) (*pb.CheckpointResponse, error) {
	volumeID := req.GetVolumeId()
	return withVolume(ctx, s, volumeID,
		func(_ *Volume) (*pb.CheckpointResponse, error) {
			requestID := uuid.NewString()
			position := make(chan uint64, 1)

			s.checkpointMu.Lock()
			s.checkpointWaiters[requestID] = checkpointWaiter{
				volumeID: volumeID,
				position: position,
			}
			s.checkpointMu.Unlock()

			defer func() {
				s.checkpointMu.Lock()
				delete(s.checkpointWaiters, requestID)
				s.checkpointMu.Unlock()
			}()

			// Broadcast checkpoint request to all active watchers on this volume
			s.broadcaster.Broadcast(volumeID, &pb.WatchVolumeResponse{
				EventType:           pb.WatchEventType_EVENT_CHECKPOINT_REQUEST,
				CheckpointRequestId: requestID,
			})

			// Server-side timeout: return DeadlineExceeded if no exclusive-local mount acks within 60s
			timer := time.NewTimer(60 * time.Second)
			defer timer.Stop()

			select {
			case streamPosition := <-position:
				return &pb.CheckpointResponse{
					StreamPosition: streamPosition,
				}, nil
			case <-timer.C:
				return nil, status.Errorf(codes.DeadlineExceeded, "checkpoint timed out after 60s waiting for exclusive-local mount acknowledgement on volume %s", volumeID)
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		})
}

// AckCheckpoint acknowledges completion of an explicit checkpoint commit by a node daemon.
func (s *Server) AckCheckpoint(ctx context.Context, req *pb.AckCheckpointRequest) (*pb.AckCheckpointResponse, error) {
	if req.GetVolumeId() == "" || req.GetRequestId() == "" {
		return nil, status.Error(codes.InvalidArgument, "volume_id and request_id are required")
	}

	s.checkpointMu.Lock()
	waiter, ok := s.checkpointWaiters[req.GetRequestId()]
	if ok {
		if waiter.volumeID != req.GetVolumeId() {
			s.checkpointMu.Unlock()
			return nil, status.Errorf(codes.InvalidArgument, "checkpoint request %s is for volume %s, not %s", req.GetRequestId(), waiter.volumeID, req.GetVolumeId())
		}
		delete(s.checkpointWaiters, req.GetRequestId())
	}
	s.checkpointMu.Unlock()

	if ok {
		select {
		case waiter.position <- req.GetStreamPosition():
		default:
		}
	}
	return &pb.AckCheckpointResponse{}, nil
}

// RepairVolume repairs a degraded volume by closing its stream and segment store,
// moving the volume's local segment files aside as <dir>/stream-<id>.<unix-ts>.degraded, and reopening
// the stream to resume from the buffer witness watermark.
func (s *Server) RepairVolume(ctx context.Context, req *pb.RepairVolumeRequest) (*pb.RepairVolumeResponse, error) {
	volumeID := req.GetVolumeId()
	if !isValidVolumeID(volumeID) {
		return nil, status.Errorf(codes.InvalidArgument, "invalid volume ID %q", volumeID)
	}

	vol, release, ok := s.borrowLoadedVolume(volumeID, true)
	if !ok {
		return nil, status.Errorf(codes.NotFound, "volume %s not found", volumeID)
	}
	defer release()

	if deg := vol.Degraded(); deg == nil && !req.GetForce() {
		return nil, status.Errorf(codes.FailedPrecondition, "volume %s is not degraded (use --force to repair anyway)", volumeID)
	}

	stream := vol.Stream()
	if stream == nil {
		return nil, status.Errorf(codes.FailedPrecondition, "volume %s has no WAL stream configured", volumeID)
	}

	if err := stream.Close(); err != nil {
		return nil, status.Errorf(codes.Internal, "failed to close stream for volume %s: %v", volumeID, err)
	}

	var oldPath string
	walDirectory := s.walDirectory()
	if walDirectory != "" {
		movedPath, err := walclient.MoveSegmentsAside(walDirectory, vol.StreamID())
		if err != nil {
			return nil, status.Errorf(codes.Internal, "failed to move segment directory aside for volume %s: %v", volumeID, err)
		}
		oldPath = movedPath
	}

	streamKey, encrypted, err := vol.StreamKey(vol.StreamID())
	if err != nil {
		return nil, status.Errorf(codes.Internal, "failed to derive stream key for volume %s: %v", volumeID, err)
	}
	var streamKeyPointer *[aead.KeySize]byte
	if encrypted {
		defer clear(streamKey[:])
		streamKeyPointer = &streamKey
	}

	newStream, err := s.openStreamForVolume(ctx, volumeID, vol.StreamID(), walDirectory, streamKeyPointer)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "failed to reopen stream for volume %s: %v", volumeID, err)
	}
	if newStream == nil {
		return nil, status.Errorf(codes.Internal, "no stream opened for volume %s", volumeID)
	}

	if err := vol.ResetStream(newStream); err != nil {
		return nil, status.Errorf(codes.Internal, "failed to reset volume stream for volume %s: %v", volumeID, err)
	}

	_, witnessWatermark, _ := newStream.Watermarks()

	return &pb.RepairVolumeResponse{
		OldPath:      oldPath,
		NewWatermark: witnessWatermark,
	}, nil
}

// ServerStats contains aggregated operational and capacity metrics for the controller server.
type ServerStats struct {
	LocalStagingBytes         int64
	MaxLocalStagingBytes      int64
	LocalPackCacheBytes       int64
	LocalPackCacheTargetBytes int64
}

// Stats returns a snapshot of controller operational and capacity metrics.
// Requires no locks held; acquires diskLimits.mu.
func (s *Server) Stats() ServerStats {
	s.diskLimits.mu.Lock()
	defer s.diskLimits.mu.Unlock()

	return ServerStats{
		LocalStagingBytes:         s.diskLimits.stagedBytes,
		MaxLocalStagingBytes:      s.diskLimits.maxStagingBytes,
		LocalPackCacheBytes:       s.diskLimits.packCacheBytes,
		LocalPackCacheTargetBytes: s.diskLimits.packCacheTargetBytes,
	}
}

// addLocalPackCacheBytes adds delta to the controller-wide total of uploaded pack bytes kept in the local cache across all volumes.
// Always called with the volume's stagingMu held; requires no Server lock held. Acquires diskLimits.mu.
// Lock order: Server.mu, then Volume.stagingMu, then serverDiskLimits.mu.
func (s *Server) addLocalPackCacheBytes(delta int64) {
	s.diskLimits.mu.Lock()
	s.diskLimits.packCacheBytes += delta
	wake := s.diskLimits.packCacheTargetBytes > 0 && s.diskLimits.packCacheBytes > s.diskLimits.packCacheTargetBytes
	s.diskLimits.mu.Unlock()
	if wake {
		s.evictor.wakeEvictor()
	}
}

// subLocalPackCacheBytes subtracts delta from the controller-wide total of uploaded pack bytes kept in the local cache across all volumes.
// Always called with the volume's stagingMu held; requires no Server lock held. Acquires diskLimits.mu.
// Lock order: Server.mu, then Volume.stagingMu, then serverDiskLimits.mu.
func (s *Server) subLocalPackCacheBytes(ctx context.Context, delta int64) {
	s.diskLimits.mu.Lock()
	previousBytes := s.diskLimits.packCacheBytes
	s.diskLimits.packCacheBytes -= delta
	underflow := s.diskLimits.packCacheBytes < 0
	if underflow {
		s.diskLimits.packCacheBytes = 0
	}
	s.diskLimits.mu.Unlock()
	if underflow {
		scoped.Error(ctx, errPackCacheBytesUnderflow, "local pack cache bytes went below zero",
			"total", previousBytes,
			"delta", delta,
		)
	}
}

// add adds delta to the controller-wide total of unuploaded local pack bytes.
// Always called with the volume's stagingMu held. Lock order: Server.mu, then Volume.stagingMu, then serverDiskLimits.mu.
func (l *serverDiskLimits) add(delta int64) {
	l.mu.Lock()
	l.stagedBytes += delta
	l.mu.Unlock()
}

// subtract subtracts delta from the controller-wide total of unuploaded staged bytes
// and signals waiters on spaceAvailable.
// Always called with the volume's stagingMu held. Lock order: Server.mu, then Volume.stagingMu, then serverDiskLimits.mu.
func (l *serverDiskLimits) subtract(delta int64) {
	l.mu.Lock()
	l.stagedBytes -= delta
	l.spaceAvailable.Broadcast()
	l.mu.Unlock()
}

const (
	// stagingWaitDeadlineMargin is the duration subtracted from an incoming context deadline
	// before which waiting stops, allowing the ENOSPC response to be delivered before the client gives up with DeadlineExceeded.
	stagingWaitDeadlineMargin = 500 * time.Millisecond

	// stagingWaitIndefiniteTimeout is the maximum duration a writer will wait when the incoming context has no deadline.
	stagingWaitIndefiniteTimeout = 30 * time.Second
)

// logCeilingReachedLocked emits a rate-limited log line when the staging ceiling wait times out.
// Requires l.mu held.
func (l *serverDiskLimits) logCeilingReachedLocked(ctx context.Context, volumeID string) {
	now := time.Now()
	if l.lastCeilingLog.IsZero() || now.Sub(l.lastCeilingLog) >= 5*time.Second {
		l.lastCeilingLog = now
		scoped.Log(ctx).Info("local staging ceiling reached",
			"volume", volumeID,
			"total", l.stagedBytes,
			"ceiling", l.maxStagingBytes)
	}
}

// wait enforces backpressure when total staged bytes would exceed maxStagingBytes.
// If the write can never fit (neededBytes > maxStagingBytes), it returns ENOSPC immediately.
// Otherwise, it initiates coalesce syncs and waits on spaceAvailable until total staged bytes
// fall far enough, the write call's deadline is within stagingWaitDeadlineMargin (500ms),
// or stagingWaitIndefiniteTimeout (30s) elapses for deadline-free contexts.
//
// The ceiling is a soft bound: concurrent writers that each pass capacity checks when space is available
// can proceed simultaneously and add on top of each other, exceeding the ceiling by up to the sum of
// in-flight touched chunk writes (or by up to one write's touched chunks, numChunks * chunkSize, for sequential writes).
// Other paths that stage bytes (such as inline data migration or metadata operations) are not covered by this check.
//
// If ctx is cancelled, wait returns ctx.Err() without logging. If the wait expires, it logs a rate-limited
// message and returns ENOSPC.
// Requires no locks held; acquires l.mu and calls triggerSyncs with no locks held.
func (l *serverDiskLimits) wait(ctx context.Context, volumeID string, neededBytes int64, triggerSyncs func()) error {
	if neededBytes <= 0 {
		return nil
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	ceiling := l.maxStagingBytes
	if ceiling <= 0 {
		return nil
	}
	if neededBytes > ceiling {
		return syscall.ENOSPC
	}
	if l.stagedBytes+neededBytes <= ceiling {
		return nil
	}

	now := time.Now()
	var waitCtx context.Context
	var waitCancel context.CancelFunc
	if deadline, hasDeadline := ctx.Deadline(); hasDeadline {
		waitDeadline := deadline.Add(-stagingWaitDeadlineMargin)
		if !now.Before(waitDeadline) {
			l.logCeilingReachedLocked(ctx, volumeID)
			return syscall.ENOSPC
		}
		waitCtx, waitCancel = context.WithDeadline(ctx, waitDeadline)
	} else {
		waitCtx, waitCancel = context.WithTimeout(ctx, stagingWaitIndefiniteTimeout)
	}
	defer waitCancel()

	stopTimer := context.AfterFunc(waitCtx, func() {
		l.mu.Lock()
		l.spaceAvailable.Broadcast()
		l.mu.Unlock()
	})
	defer stopTimer()

	for l.maxStagingBytes > 0 && l.stagedBytes+neededBytes > l.maxStagingBytes && waitCtx.Err() == nil {
		l.mu.Unlock()
		triggerSyncs()
		l.mu.Lock()
		if l.maxStagingBytes > 0 && l.stagedBytes+neededBytes > l.maxStagingBytes && waitCtx.Err() == nil {
			l.spaceAvailable.Wait()
		}
	}

	if ctx.Err() != nil {
		return ctx.Err()
	}
	if waitCtx.Err() != nil {
		l.logCeilingReachedLocked(ctx, volumeID)
		return syscall.ENOSPC
	}
	return nil
}

// volumeUnuploadedBytes pairs a registered volume with its snapshot of unuploaded
// local pack bytes for sorting candidate volumes at the controller disk ceiling.
type volumeUnuploadedBytes struct {
	volume          *Volume
	unuploadedBytes int64
}

// triggerLocalPackUploads seals open BLOB_DURABILITY_LOCAL packs and wakes any
// backing-off upload loops across volumes holding unuploaded pack bytes, ordered
// descending by each volume's unuploaded byte count.
//
// Lock hierarchy and order:
// Requires no locks held upon entry. Acquires s.mu for reading to snapshot
// volumes and releases s.mu before acquiring each volume's stagingMu.
func (s *Server) triggerLocalPackUploads() {
	volumes := s.loadedVolumes()

	candidates := make([]volumeUnuploadedBytes, 0, len(volumes))
	for _, volume := range volumes {
		unuploaded := volume.UnuploadedPackBytes()
		if unuploaded > 0 {
			candidates = append(candidates, volumeUnuploadedBytes{
				volume:          volume,
				unuploadedBytes: unuploaded,
			})
		}
	}

	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].unuploadedBytes != candidates[j].unuploadedBytes {
			return candidates[i].unuploadedBytes > candidates[j].unuploadedBytes
		}
		return candidates[i].volume.volumeID < candidates[j].volume.volumeID
	})

	for _, entry := range candidates {
		entry.volume.triggerLocalPackUpload()
	}
}
