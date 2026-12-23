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

package fuse

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/grpcutil"
	"github.com/gke-labs/in-cluster-storage/pkg/scoped"
	"github.com/go-logr/logr"
	"github.com/hanwen/go-fuse/v2/fuse"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// MaxNameLength is the maximum allowed byte length for a path component name
// (matching the POSIX NAME_MAX limit of 255 bytes advertised by statfs).
const MaxNameLength = 255

// DefaultRPCTimeout is the default deadline applied to ObjectFS controller RPCs (metadata, reads).
const DefaultRPCTimeout = 30 * time.Second

// DefaultSyncTimeout is the default deadline applied to sync operations (Fsync, Flush, Write).
const DefaultSyncTimeout = 10 * time.Minute

// DefaultConnectedEntryTimeout is the dentry cache timeout returned while the watcher is connected.
const DefaultConnectedEntryTimeout = 60 * time.Second

// DefaultConnectedAttrTimeout is the attribute cache timeout returned while the watcher is connected.
const DefaultConnectedAttrTimeout = 60 * time.Second

// DisconnectedTimeout is the entry and attribute timeout returned while the watcher is disconnected.
const DisconnectedTimeout = 1 * time.Second

// LongWatcherGapThreshold is the duration after which an ongoing watcher disconnect
// triggers a warning log.
const LongWatcherGapThreshold = 10 * time.Second

// DefaultPrefetchWindow is the number of chunks to prefetch ahead (32 chunks * 64KB = 2 MiB).
const DefaultPrefetchWindow = 32

type dentryKey struct {
	parent uint64
	name   string
}

// TrackedDentry represents a (parent, name) directory entry held in kernel cache.
type TrackedDentry struct {
	Parent uint64
	Name   string
}

type fileManifest struct {
	inode      uint64
	chunkSize  uint32
	totalSize  int64
	chunkSHAs  [][32]byte
	packTimes  []int64
	inlineData []byte
	loadedAt   time.Time
}

func (m *fileManifest) chunkPackTime(index int) int64 {
	if m == nil || len(m.packTimes) == 0 {
		return 0
	}
	return m.packTimes[index]
}

type prefetchHandle struct {
	cancel context.CancelFunc
	inode  uint64
}

type ObjectFS struct {
	client                 pb.ObjectFSControllerClient
	volumeID               string
	consistencyMode        pb.ConsistencyMode
	cache                  *NodeCache
	diskCache              *DiskBlobCache
	conn                   atomic.Pointer[fuse.Conn]
	rpcTimeout             time.Duration
	syncTimeout            time.Duration
	backgroundSyncInterval time.Duration
	errMu                  sync.Mutex
	lastLoggedErr          time.Time

	manifestMu         sync.RWMutex
	manifests          map[uint64]*fileManifest
	prefetchMu         sync.Mutex
	activePrefetches   map[uint64]*prefetchHandle
	lastReadChunk      map[uint64]int
	furthestPrefetched map[uint64]int

	statfsMu     sync.Mutex
	statfsCache  fuse.StatfsOut
	statfsExpiry time.Time
	statfsTTL    time.Duration

	entryTimeout     time.Duration
	attrTimeout      time.Duration
	watcherConnected atomic.Bool

	lookupMu      sync.Mutex
	lookups       map[uint64]uint64
	dentries      map[uint64]map[string]uint64
	childDentries map[uint64]map[dentryKey]struct{}

	inodeSyncMu    sync.Mutex
	inodeSyncLocks map[uint64]*inodeSyncLock

	inodeAttrsMu   sync.RWMutex
	inodeAttrs     map[uint64]*pb.Inode
	unlinkedInodes map[uint64]struct{}

	logger logr.Logger

	notifyHook func(notifyEvent)
}

type inodeSyncLock struct {
	mu       sync.Mutex
	refCount int
}

func (fs *ObjectFS) lockInodeSync(inode uint64) func() {
	fs.inodeSyncMu.Lock()
	l, ok := fs.inodeSyncLocks[inode]
	if !ok {
		l = &inodeSyncLock{}
		fs.inodeSyncLocks[inode] = l
	}
	l.refCount++
	fs.inodeSyncMu.Unlock()

	l.mu.Lock()

	return func() {
		l.mu.Unlock()
		fs.inodeSyncMu.Lock()
		l.refCount--
		if l.refCount == 0 {
			delete(fs.inodeSyncLocks, inode)
		}
		fs.inodeSyncMu.Unlock()
	}
}

var _ fuse.RawFileSystem = (*ObjectFS)(nil)

func NewObjectFS(client pb.ObjectFSControllerClient, volumeID string, cache *NodeCache) *ObjectFS {
	return NewObjectFSWithTimeouts(client, volumeID, cache, DefaultRPCTimeout, DefaultSyncTimeout)
}

func NewObjectFSWithTimeout(client pb.ObjectFSControllerClient, volumeID string, cache *NodeCache, rpcTimeout time.Duration) *ObjectFS {
	return NewObjectFSWithTimeouts(client, volumeID, cache, rpcTimeout, DefaultSyncTimeout)
}

func NewObjectFSWithTimeouts(client pb.ObjectFSControllerClient, volumeID string, cache *NodeCache, rpcTimeout, syncTimeout time.Duration) *ObjectFS {
	if cache == nil {
		cache = NewNodeCache(128 * 1024 * 1024)
	}
	if rpcTimeout <= 0 {
		rpcTimeout = DefaultRPCTimeout
	}
	if syncTimeout <= 0 {
		syncTimeout = DefaultSyncTimeout
	}
	fs := &ObjectFS{
		client:                 client,
		volumeID:               volumeID,
		cache:                  cache,
		rpcTimeout:             rpcTimeout,
		syncTimeout:            syncTimeout,
		backgroundSyncInterval: 30 * time.Second,
		inodeSyncLocks:         make(map[uint64]*inodeSyncLock),
		manifests:              make(map[uint64]*fileManifest),
		activePrefetches:       make(map[uint64]*prefetchHandle),
		lastReadChunk:          make(map[uint64]int),
		furthestPrefetched:     make(map[uint64]int),
		statfsTTL:              time.Second,
		entryTimeout:           DefaultConnectedEntryTimeout,
		attrTimeout:            DefaultConnectedAttrTimeout,
		lookups:                make(map[uint64]uint64),
		dentries:               make(map[uint64]map[string]uint64),
		childDentries:          make(map[uint64]map[dentryKey]struct{}),
		inodeAttrs:             make(map[uint64]*pb.Inode),
		unlinkedInodes:         make(map[uint64]struct{}),
	}
	fs.lookups[fuse.FUSE_ROOT_ID] = 1
	fs.logger = scoped.Log(context.Background()).WithValues("volume", volumeID)
	return fs
}

// SetLogger sets the logger used for operation contexts and filesystem logging.
func (fs *ObjectFS) SetLogger(logger logr.Logger) {
	fs.logger = logger
}

// Logger returns the logger configured on this filesystem mount.
func (fs *ObjectFS) Logger() logr.Logger {
	return fs.logger
}

func (fs *ObjectFS) SetDiskBlobCache(dc *DiskBlobCache) {
	fs.diskCache = dc
}

func (fs *ObjectFS) DiskBlobCache() *DiskBlobCache {
	return fs.diskCache
}

func (fs *ObjectFS) invalidateManifest(inode uint64) {
	fs.manifestMu.Lock()
	delete(fs.manifests, inode)
	fs.manifestMu.Unlock()
}

func (fs *ObjectFS) invalidateAllManifests() {
	fs.manifestMu.Lock()
	fs.manifests = make(map[uint64]*fileManifest)
	fs.manifestMu.Unlock()
}

func (fs *ObjectFS) getOrLoadManifest(ctx context.Context, inode uint64) (*fileManifest, error) {
	fs.manifestMu.RLock()
	m, ok := fs.manifests[inode]
	fs.manifestMu.RUnlock()
	if ok && m != nil && time.Since(m.loadedAt) < 5*time.Minute {
		return m, nil
	}

	request := &pb.GetManifestRequest{
		VolumeId: fs.volumeID,
		Inode:    inode,
	}
	resp, err := grpcutil.Retry(ctx, func(ctx context.Context) (*pb.GetManifestResponse, error) {
		return fs.client.GetManifest(ctx, request)
	})
	if err != nil {
		return nil, err
	}
	if resp.GetError() != 0 {
		return nil, syscall.Errno(resp.GetError())
	}
	if len(resp.GetChunkPackTimeUnixNano()) != 0 && len(resp.GetChunkPackTimeUnixNano()) != len(resp.GetChunkSha256()) {
		err := fmt.Errorf("invalid manifest for inode %d: %d chunk pack times for %d chunks", inode, len(resp.GetChunkPackTimeUnixNano()), len(resp.GetChunkSha256()))
		scoped.Error(ctx, err, "refusing manifest", "inode", inode)
		return nil, err
	}

	cs := resp.GetChunkSize()
	if cs == 0 {
		cs = DefaultChunkSize
	}

	rawChunkSHAs := resp.GetChunkSha256()
	chunkSHAs := make([][32]byte, len(rawChunkSHAs))
	for i, raw := range rawChunkSHAs {
		if len(raw) == 0 {
			continue
		}
		if len(raw) != sha256.Size {
			err := fmt.Errorf("invalid manifest for inode %d: chunk %d sha256 length %d, want %d", inode, i, len(raw), sha256.Size)
			scoped.Error(ctx, err, "refusing manifest", "inode", inode)
			return nil, err
		}
		copy(chunkSHAs[i][:], raw)
	}

	m = &fileManifest{
		inode:      resp.GetInode(),
		chunkSize:  cs,
		totalSize:  resp.GetTotalSize(),
		chunkSHAs:  chunkSHAs,
		packTimes:  resp.GetChunkPackTimeUnixNano(),
		inlineData: resp.GetInlineData(),
		loadedAt:   time.Now(),
	}

	fs.manifestMu.Lock()
	if fs.manifests == nil {
		fs.manifests = make(map[uint64]*fileManifest)
	}
	fs.manifests[inode] = m
	fs.manifestMu.Unlock()

	return m, nil
}

func (fs *ObjectFS) startPrefetchOnOpen(ctx context.Context, inode, fh uint64) {
	if fs.diskCache == nil {
		return
	}

	prefetchCtx, cancel := context.WithCancel(scoped.WithLog(context.Background(), scoped.Log(ctx)))

	manifest, err := fs.getOrLoadManifest(prefetchCtx, inode)
	if err != nil || manifest == nil || len(manifest.chunkSHAs) == 0 || (len(manifest.inlineData) > 0 && len(manifest.chunkSHAs) <= 1) {
		cancel()
		return
	}

	fs.diskCache.RecordKnownBlobs(prefetchCtx, manifest.chunkSHAs)

	fs.prefetchMu.Lock()
	if fs.activePrefetches == nil {
		fs.activePrefetches = make(map[uint64]*prefetchHandle)
	}
	fs.activePrefetches[fh] = &prefetchHandle{
		cancel: cancel,
		inode:  inode,
	}
	if fs.lastReadChunk == nil {
		fs.lastReadChunk = make(map[uint64]int)
	}
	fs.lastReadChunk[fh] = -1
	if fs.furthestPrefetched == nil {
		fs.furthestPrefetched = make(map[uint64]int)
	}

	limit := len(manifest.chunkSHAs)
	if limit > DefaultPrefetchWindow {
		limit = DefaultPrefetchWindow
	}
	fs.furthestPrefetched[fh] = limit
	fs.prefetchMu.Unlock()

	go fs.prefetchChunks(prefetchCtx, manifest, 0, limit)
}

func (fs *ObjectFS) prefetchChunks(ctx context.Context, manifest *fileManifest, start, end int) {
	if start < 0 {
		start = 0
	}
	if end > len(manifest.chunkSHAs) {
		end = len(manifest.chunkSHAs)
	}
	if start >= end {
		return
	}

	concurrency := 4
	sem := make(chan struct{}, concurrency)
	var wg sync.WaitGroup

	for i := start; i < end; i++ {
		select {
		case <-ctx.Done():
			return
		default:
		}

		digest := manifest.chunkSHAs[i]
		if digest == [32]byte{} || fs.diskCache.HasBlob(digest) {
			continue
		}
		packTimeUnixNano := manifest.chunkPackTime(i)

		select {
		case <-ctx.Done():
			return
		case sem <- struct{}{}:
		}

		wg.Add(1)
		go func(chunkSHA [32]byte, chunkPackTime int64) {
			defer func() {
				<-sem
				wg.Done()
			}()
			if err := fs.diskCache.EnsureBlob(ctx, fs.client, fs.volumeID, chunkSHA, chunkPackTime); err != nil {
				scoped.Log(ctx).V(4).Info("prefetch EnsureBlob failed", "sha", fmt.Sprintf("%x", chunkSHA), "err", err)
			}
		}(digest, packTimeUnixNano)
	}
	wg.Wait()
}

func (fs *ObjectFS) SetBackgroundSyncInterval(d time.Duration) {
	fs.backgroundSyncInterval = d
}

func (fs *ObjectFS) StartBackgroundSync(ctx context.Context) {
	interval := fs.backgroundSyncInterval
	if interval <= 0 {
		interval = 30 * time.Second
	}
	ticker := time.NewTicker(interval)
	go func() {
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				syncCtx, cancel := context.WithTimeout(ctx, fs.syncTimeout)
				if err := fs.FlushDirty(syncCtx); err != nil {
					scoped.Log(syncCtx).Info("ObjectFS background flush failed", "err", err)
				}
				cancel()
			}
		}
	}()
}

func (fs *ObjectFS) SetRPCTimeout(d time.Duration) {
	if d <= 0 {
		d = DefaultRPCTimeout
	}
	fs.rpcTimeout = d
}

func (fs *ObjectFS) SetSyncTimeout(d time.Duration) {
	if d <= 0 {
		d = DefaultSyncTimeout
	}
	fs.syncTimeout = d
}

// SetConsistencyMode sets the consistency mode for this filesystem mount.
func (fs *ObjectFS) SetConsistencyMode(mode pb.ConsistencyMode) {
	fs.consistencyMode = mode
}

// ConsistencyMode returns the consistency mode for this filesystem mount.
func (fs *ObjectFS) ConsistencyMode() pb.ConsistencyMode {
	return fs.consistencyMode
}

func (fs *ObjectFS) String() string {
	return fmt.Sprintf("ObjectFS(%s)", fs.volumeID)
}

func (fs *ObjectFS) Init(in *fuse.InitIn, out *fuse.InitOut) {}

func (fs *ObjectFS) OnConnect(conn *fuse.Conn) {
	fs.conn.Store(conn)
}

// Conn returns the negotiated FUSE connection, or nil before OnConnect.
func (fs *ObjectFS) Conn() *fuse.Conn {
	return fs.conn.Load()
}

func (fs *ObjectFS) SetEntryTimeout(d time.Duration) {
	fs.entryTimeout = d
}

func (fs *ObjectFS) SetAttrTimeout(d time.Duration) {
	fs.attrTimeout = d
}

func (fs *ObjectFS) EntryTimeout() time.Duration {
	return fs.entryTimeout
}

func (fs *ObjectFS) AttrTimeout() time.Duration {
	return fs.attrTimeout
}

func (fs *ObjectFS) SetWatcherConnected(connected bool) {
	fs.watcherConnected.Store(connected)
}

func (fs *ObjectFS) IsWatcherConnected() bool {
	return fs.watcherConnected.Load()
}

func (fs *ObjectFS) currentEntryTimeout() time.Duration {
	if fs.IsWatcherConnected() {
		if fs.entryTimeout > 0 {
			return fs.entryTimeout
		}
		return DefaultConnectedEntryTimeout
	}
	return DisconnectedTimeout
}

func (fs *ObjectFS) currentAttrTimeout() time.Duration {
	if fs.IsWatcherConnected() {
		if fs.attrTimeout > 0 {
			return fs.attrTimeout
		}
		return DefaultConnectedAttrTimeout
	}
	return DisconnectedTimeout
}

func (fs *ObjectFS) trackDentryLocked(parent uint64, name string, childInode uint64) {
	if parent == 0 || name == "" || childInode == 0 {
		return
	}
	if fs.dentries == nil {
		fs.dentries = make(map[uint64]map[string]uint64)
	}
	names, ok := fs.dentries[parent]
	if !ok {
		names = make(map[string]uint64)
		fs.dentries[parent] = names
	}
	key := dentryKey{parent: parent, name: name}
	if oldChildInode, existed := names[name]; existed && oldChildInode != childInode {
		if oldKeys, ok := fs.childDentries[oldChildInode]; ok {
			delete(oldKeys, key)
			if len(oldKeys) == 0 {
				delete(fs.childDentries, oldChildInode)
			}
		}
	}
	names[name] = childInode

	if fs.childDentries == nil {
		fs.childDentries = make(map[uint64]map[dentryKey]struct{})
	}
	dentryKeys, ok := fs.childDentries[childInode]
	if !ok {
		dentryKeys = make(map[dentryKey]struct{})
		fs.childDentries[childInode] = dentryKeys
	}
	dentryKeys[key] = struct{}{}
}

func (fs *ObjectFS) lookupTrackedDentry(parent uint64, name string) uint64 {
	if parent == 0 || name == "" {
		return 0
	}
	fs.lookupMu.Lock()
	defer fs.lookupMu.Unlock()
	if fs.dentries == nil {
		return 0
	}
	return fs.dentries[parent][name]
}

func (fs *ObjectFS) untrackDentry(parent uint64, name string) uint64 {
	if parent == 0 || name == "" {
		return 0
	}
	fs.lookupMu.Lock()
	defer fs.lookupMu.Unlock()
	names, ok := fs.dentries[parent]
	if !ok {
		return 0
	}
	childInode, ok := names[name]
	if !ok {
		return 0
	}
	delete(names, name)
	if len(names) == 0 {
		delete(fs.dentries, parent)
	}
	if dentryKeys, ok := fs.childDentries[childInode]; ok {
		delete(dentryKeys, dentryKey{parent: parent, name: name})
		if len(dentryKeys) == 0 {
			delete(fs.childDentries, childInode)
		}
	}
	return childInode
}

// TrackedDentries returns a sorted slice of all (parent, name) pairs currently tracked as held by the kernel.
func (fs *ObjectFS) TrackedDentries() []TrackedDentry {
	fs.lookupMu.Lock()
	defer fs.lookupMu.Unlock()
	var res []TrackedDentry
	for parent, names := range fs.dentries {
		for name := range names {
			res = append(res, TrackedDentry{Parent: parent, Name: name})
		}
	}
	sort.Slice(res, func(i, j int) bool {
		if res[i].Parent != res[j].Parent {
			return res[i].Parent < res[j].Parent
		}
		return res[i].Name < res[j].Name
	})
	return res
}

// Forget is called by the kernel when discarding an entry from its dentry/inode cache.
func (fs *ObjectFS) Forget(nodeid, nlookup uint64) {
	if nodeid == 0 || nlookup == 0 {
		return
	}
	fs.lookupMu.Lock()
	defer fs.lookupMu.Unlock()
	if fs.lookups == nil {
		return
	}
	cur := fs.lookups[nodeid]
	if cur <= nlookup {
		delete(fs.lookups, nodeid)
		if fs.childDentries != nil {
			if dentryKeys, ok := fs.childDentries[nodeid]; ok {
				for key := range dentryKeys {
					if names, ok := fs.dentries[key.parent]; ok {
						if names[key.name] == nodeid {
							delete(names, key.name)
							if len(names) == 0 {
								delete(fs.dentries, key.parent)
							}
						}
					}
				}
				delete(fs.childDentries, nodeid)
			}
		}
		fs.removeInodeAttr(nodeid)
		fs.clearUnlinkedInode(nodeid)
	} else {
		fs.lookups[nodeid] = cur - nlookup
	}
}

// LookupCount returns the kernel lookup count currently tracked for the inode.
func (fs *ObjectFS) LookupCount(nodeid uint64) uint64 {
	fs.lookupMu.Lock()
	defer fs.lookupMu.Unlock()
	if fs.lookups == nil {
		return 0
	}
	return fs.lookups[nodeid]
}

// HeldInodes returns a sorted slice of all inode IDs currently tracked as held by the kernel.
func (fs *ObjectFS) HeldInodes() []uint64 {
	fs.lookupMu.Lock()
	defer fs.lookupMu.Unlock()
	if fs.lookups == nil {
		return nil
	}
	inodes := make([]uint64, 0, len(fs.lookups))
	for ino, count := range fs.lookups {
		if count > 0 {
			inodes = append(inodes, ino)
		}
	}
	sort.Slice(inodes, func(i, j int) bool { return inodes[i] < inodes[j] })
	return inodes
}

// SweepRevalidateInodes sends EntryNotify(parent, name) for every tracked dentry
// and InodeNotify(ino, -1, 0) for every held inode, invalidating kernel caches
// after a watcher reconnection.
func (fs *ObjectFS) SweepRevalidateInodes(ctx context.Context) {
	dentries := fs.TrackedDentries()
	inodes := fs.HeldInodes()

	scoped.Log(ctx).V(2).Info("sweeping dentries and inodes on reconnect", "dentries", len(dentries), "inodes", len(inodes))

	for _, d := range dentries {
		fs.notifyEntry(ctx, d.Parent, d.Name)
	}
	for _, ino := range inodes {
		fs.notifyInode(ctx, ino, -1, 0)
	}
}

// SweepInvalidateAll sends EntryNotify(parent, name) for every tracked dentry
// and InodeNotify(ino, 0, -1) for every held inode, invalidating kernel dentries,
// attributes, and page caches after an in-place snapshot restore.
func (fs *ObjectFS) SweepInvalidateAll(ctx context.Context) {
	dentries := fs.TrackedDentries()
	inodes := fs.HeldInodes()

	scoped.Log(ctx).V(2).Info("sweeping dentries, attributes, and page caches on restore", "dentries", len(dentries), "inodes", len(inodes))

	for _, entry := range dentries {
		fs.notifyEntry(ctx, entry.Parent, entry.Name)
	}
	for _, inode := range inodes {
		fs.notifyInode(ctx, inode, 0, -1)
	}
}

func (fs *ObjectFS) makeContext(parent context.Context) (context.Context, context.CancelFunc) {
	return fs.makeContextWithTimeout(parent, fs.rpcTimeout, DefaultRPCTimeout)
}

func (fs *ObjectFS) makeSyncContext(parent context.Context) (context.Context, context.CancelFunc) {
	return fs.makeContextWithTimeout(parent, fs.syncTimeout, DefaultSyncTimeout)
}

func (fs *ObjectFS) makeContextWithTimeout(parent context.Context, timeout, defaultTimeout time.Duration) (context.Context, context.CancelFunc) {
	if timeout <= 0 {
		timeout = defaultTimeout
	}
	if parent == nil {
		parent = context.Background()
	}
	return context.WithTimeout(scoped.WithLog(parent, fs.Logger()), timeout)
}

func (fs *ObjectFS) logRPCError(ctx context.Context, op string, err error) {
	if err == nil {
		return
	}
	st, ok := status.FromError(err)
	if !ok {
		return
	}
	if st.Code() == codes.Unavailable || st.Code() == codes.DeadlineExceeded {
		fs.errMu.Lock()
		now := time.Now()
		if now.Sub(fs.lastLoggedErr) >= 1*time.Second {
			fs.lastLoggedErr = now
			fs.errMu.Unlock()
			scoped.Log(ctx).Info("controller unreachable", "op", op, "err", err)
			return
		}
		fs.errMu.Unlock()
	}
}

func grpcErrorToStatus(err error) fuse.Status {
	if err == nil {
		return fuse.OK
	}
	st, ok := status.FromError(err)
	if !ok {
		return fuse.Status(syscall.EIO)
	}
	switch st.Code() {
	case codes.NotFound:
		return fuse.ENOENT
	case codes.AlreadyExists:
		return fuse.Status(syscall.EEXIST)
	case codes.InvalidArgument, codes.FailedPrecondition:
		return fuse.EINVAL
	case codes.PermissionDenied, codes.Unauthenticated:
		return fuse.EACCES
	case codes.Unimplemented:
		return fuse.ENOSYS
	case codes.DeadlineExceeded, codes.Unavailable:
		return fuse.Status(syscall.EIO)
	case codes.Canceled:
		return fuse.Status(syscall.EINTR)
	case codes.ResourceExhausted:
		return fuse.Status(syscall.ENOSPC)
	case codes.Aborted:
		return fuse.Status(syscall.EBUSY)
	default:
		return fuse.Status(syscall.EIO)
	}
}

func (fs *ObjectFS) grpcErrorToStatus(ctx context.Context, op string, err error) fuse.Status {
	fs.logRPCError(ctx, op, err)
	return grpcErrorToStatus(err)
}

func (fs *ObjectFS) fillAttrOut(attr *pb.EntryAttr, out *fuse.Attr) {
	if attr == nil || attr.GetInode() == nil {
		return
	}
	inoRow := attr.GetInode()
	out.Ino = inoRow.GetIno()
	out.Size = uint64(inoRow.GetSize())
	out.Mode = inoRow.GetMode()
	if inoRow.GetIsDir() {
		out.Mode |= syscall.S_IFDIR
		if inoRow.GetNlink() > 0 {
			out.Nlink = inoRow.GetNlink()
		} else {
			out.Nlink = 2
		}
	} else {
		if (out.Mode & syscall.S_IFMT) == 0 {
			out.Mode |= syscall.S_IFREG
		}
		out.Nlink = inoRow.GetNlink()
	}
	out.Rdev = inoRow.GetRdev()
	if inoRow.GetMtime() != nil {
		t := inoRow.GetMtime().AsTime()
		out.Mtime = uint64(t.Unix())
		out.Mtimensec = uint32(t.Nanosecond())
		out.Atime = out.Mtime
		out.Atimensec = out.Mtimensec
		out.Ctime = out.Mtime
		out.Ctimensec = out.Mtimensec
	}
	if inoRow.GetAtime() != nil {
		t := inoRow.GetAtime().AsTime()
		out.Atime = uint64(t.Unix())
		out.Atimensec = uint32(t.Nanosecond())
	}
	if inoRow.GetCtime() != nil {
		t := inoRow.GetCtime().AsTime()
		out.Ctime = uint64(t.Unix())
		out.Ctimensec = uint32(t.Nanosecond())
	}
	out.Owner = fuse.Owner{
		Uid: inoRow.GetUid(),
		Gid: inoRow.GetGid(),
	}

	isDir := inoRow.GetIsDir() || (out.Mode&syscall.S_IFMT) == syscall.S_IFDIR
	if fs.cache != nil && out.Ino != 0 {
		// Record attribute-derived positions only for regular files and symlinks.
		// A directory stat refreshes directory attributes but leaves child dentries
		// intact, so directory positions must only come from operations that update
		// dentries (this node's own mutations).
		if !isDir && attr.GetStreamPosition() > 0 {
			fs.cache.RecordPosition(out.Ino, attr.GetStreamPosition())
		}
		if dirtySize, dirtyModTime, isDirty := fs.cache.GetDirtyAttr(out.Ino); isDirty {
			out.Size = uint64(dirtySize)
			dirtySeconds := uint64(dirtyModTime.Unix())
			dirtyNanoseconds := uint32(dirtyModTime.Nanosecond())
			out.Mtime = dirtySeconds
			out.Mtimensec = dirtyNanoseconds
			// Preserve the newer of controller Ctime and local dirty ModTime so
			// metadata-only controller updates (Link, Unlink, Rename, SetXAttr,
			// RemoveXAttr) do not regress Ctime while local writes still advance it.
			if dirtySeconds > out.Ctime || (dirtySeconds == out.Ctime && dirtyNanoseconds > out.Ctimensec) {
				out.Ctime = dirtySeconds
				out.Ctimensec = dirtyNanoseconds
			}
		}
	}
	if attr != nil && attr.GetInode() != nil {
		fs.recordInodeAttr(attr.GetInode())
	}
}

func (fs *ObjectFS) recordInodeAttr(ino *pb.Inode) {
	if ino == nil || ino.GetIno() == 0 {
		return
	}
	fs.inodeAttrsMu.Lock()
	defer fs.inodeAttrsMu.Unlock()
	if fs.inodeAttrs == nil {
		fs.inodeAttrs = make(map[uint64]*pb.Inode)
	}
	fs.inodeAttrs[ino.GetIno()] = proto.CloneOf(ino)
}

func (fs *ObjectFS) removeInodeAttr(inodeID uint64) {
	fs.inodeAttrsMu.Lock()
	defer fs.inodeAttrsMu.Unlock()
	if fs.inodeAttrs != nil {
		delete(fs.inodeAttrs, inodeID)
	}
}

func (fs *ObjectFS) clearInodeAttrs() {
	fs.inodeAttrsMu.Lock()
	defer fs.inodeAttrsMu.Unlock()
	fs.inodeAttrs = make(map[uint64]*pb.Inode)
	fs.unlinkedInodes = make(map[uint64]struct{})
}

func (fs *ObjectFS) markUnlinkedInode(inodeID uint64) {
	if inodeID == 0 {
		return
	}
	fs.inodeAttrsMu.Lock()
	defer fs.inodeAttrsMu.Unlock()
	if fs.unlinkedInodes == nil {
		fs.unlinkedInodes = make(map[uint64]struct{})
	}
	fs.unlinkedInodes[inodeID] = struct{}{}
}

func (fs *ObjectFS) clearUnlinkedInode(inodeID uint64) {
	fs.inodeAttrsMu.Lock()
	defer fs.inodeAttrsMu.Unlock()
	if fs.unlinkedInodes != nil {
		delete(fs.unlinkedInodes, inodeID)
	}
}

func (fs *ObjectFS) isUnlinkedInode(inodeID uint64) bool {
	fs.inodeAttrsMu.RLock()
	defer fs.inodeAttrsMu.RUnlock()
	if fs.unlinkedInodes == nil {
		return false
	}
	_, ok := fs.unlinkedInodes[inodeID]
	return ok
}

func (fs *ObjectFS) discardDeletedInode(inode uint64) {
	if fs.cache != nil {
		fs.cache.Invalidate(inode)
	}
	fs.invalidateManifest(inode)
	fs.removeInodeAttr(inode)
	fs.clearUnlinkedInode(inode)
}

func (fs *ObjectFS) pruneIfDeleted(ctx context.Context, inode uint64) {
	if inode == 0 || fs.cache == nil || (!fs.cache.IsInodeDirty(inode) && !fs.cache.HasUnstableChunks(inode)) {
		return
	}
	request := &pb.GetAttrRequest{
		VolumeId: fs.volumeID,
		Inode:    inode,
	}
	response, err := grpcutil.Retry(ctx, func(ctx context.Context) (*pb.GetAttrResponse, error) {
		return fs.client.GetAttr(ctx, request)
	})
	if err != nil {
		return
	}
	if response.GetError() == int32(syscall.ENOENT) {
		unlock := fs.lockInodeSync(inode)
		fs.discardDeletedInode(inode)
		unlock()
		return
	}
	if response.GetError() == 0 && response.GetAttr() != nil && response.GetAttr().GetInode() != nil {
		inodeRow := response.GetAttr().GetInode()
		fs.recordInodeAttr(inodeRow)
		if !inodeRow.GetIsDir() && inodeRow.GetNlink() == 0 {
			fs.markUnlinkedInode(inode)
		} else {
			fs.clearUnlinkedInode(inode)
		}
	}
}

func (fs *ObjectFS) isXattrCountZero(inodeID uint64) bool {
	fs.inodeAttrsMu.RLock()
	defer fs.inodeAttrsMu.RUnlock()
	if fs.inodeAttrs == nil {
		return false
	}
	ino, ok := fs.inodeAttrs[inodeID]
	if !ok || ino == nil {
		return false
	}
	return ino.XattrCount != nil && ino.GetXattrCount() == 0
}

func (fs *ObjectFS) fillEntryOut(attr *pb.EntryAttr, out *fuse.EntryOut, parent uint64, name string) {
	fs.fillAttrOut(attr, &out.Attr)
	if attr != nil && attr.GetInode() != nil {
		out.NodeId = attr.GetInode().GetIno()
	}
	out.Generation = 1
	out.SetEntryTimeout(fs.currentEntryTimeout())
	out.SetAttrTimeout(fs.currentAttrTimeout())
	if out.NodeId != 0 {
		fs.lookupMu.Lock()
		if fs.lookups == nil {
			fs.lookups = make(map[uint64]uint64)
		}
		fs.lookups[out.NodeId]++
		if parent != 0 && name != "" {
			fs.trackDentryLocked(parent, name, out.NodeId)
		}
		fs.lookupMu.Unlock()
	}
}

func (fs *ObjectFS) Lookup(ctx context.Context, header *fuse.InHeader, name string, out *fuse.EntryOut) fuse.Status {
	if len(name) > MaxNameLength {
		return fuse.Status(syscall.ENAMETOOLONG)
	}
	ctx, cancelFunc := fs.makeContext(ctx)
	defer cancelFunc()

	request := &pb.LookupRequest{
		VolumeId:    fs.volumeID,
		ParentInode: header.NodeId,
		Name:        name,
	}
	resp, err := grpcutil.Retry(ctx, func(ctx context.Context) (*pb.LookupResponse, error) {
		return fs.client.Lookup(ctx, request)
	})
	if err != nil {
		return fs.grpcErrorToStatus(ctx, "Lookup", err)
	}
	if resp.GetError() != 0 {
		return fuse.Status(resp.GetError())
	}
	attr := resp.GetAttr()
	if attr == nil {
		return fuse.ENOENT
	}
	fs.fillEntryOut(attr, out, header.NodeId, name)
	return fuse.OK
}

func (fs *ObjectFS) GetAttr(ctx context.Context, input *fuse.GetAttrIn, out *fuse.AttrOut) fuse.Status {
	ctx, cancelFunc := fs.makeContext(ctx)
	defer cancelFunc()

	request := &pb.GetAttrRequest{
		VolumeId: fs.volumeID,
		Inode:    input.NodeId,
	}
	resp, err := grpcutil.Retry(ctx, func(ctx context.Context) (*pb.GetAttrResponse, error) {
		return fs.client.GetAttr(ctx, request)
	})
	if err != nil {
		return fs.grpcErrorToStatus(ctx, "GetAttr", err)
	}
	if resp.GetError() != 0 {
		return fuse.Status(resp.GetError())
	}
	attr := resp.GetAttr()
	if attr == nil {
		return fuse.ENOENT
	}
	fs.fillAttrOut(attr, &out.Attr)
	out.SetTimeout(fs.currentAttrTimeout())
	return fuse.OK
}

func (fs *ObjectFS) SetAttr(requestContext context.Context, input *fuse.SetAttrIn, out *fuse.AttrOut) fuse.Status {
	ctx, cancelFunc := fs.makeContext(requestContext)
	defer cancelFunc()

	var finalAttr *pb.EntryAttr

	if input.Valid&fuse.FATTR_SIZE != 0 {
		status := func() fuse.Status {
			unlock := fs.lockInodeSync(input.NodeId)
			defer unlock()

			if fs.cache != nil && fs.cache.IsInodeDirty(input.NodeId) {
				syncCtx, syncCancel := fs.makeSyncContext(requestContext)
				err := fs.flushInodeToControllerLocked(syncCtx, input.NodeId)
				syncCancel()
				if err != nil {
					return fs.grpcErrorToStatus(syncCtx, "Truncate:Flush", err)
				}
			}

			request := &pb.TruncateFileRequest{
				VolumeId: fs.volumeID,
				Inode:    input.NodeId,
				Size:     int64(input.Size),
			}
			resp, err := grpcutil.Retry(ctx, func(ctx context.Context) (*pb.TruncateFileResponse, error) {
				return fs.client.TruncateFile(ctx, request)
			})
			if err != nil {
				return fs.grpcErrorToStatus(ctx, "TruncateFile", err)
			}
			if resp.GetError() != 0 {
				return fuse.Status(resp.GetError())
			}
			fs.invalidateManifest(input.NodeId)
			if fs.cache != nil {
				if resp.GetStreamPosition() > 0 {
					fs.cache.RecordPosition(input.NodeId, resp.GetStreamPosition())
				}
				modTime := time.Now()
				if mtime := resp.GetAttr().GetInode().GetMtime(); mtime != nil {
					modTime = mtime.AsTime()
				}
				fs.cache.Truncate(input.NodeId, int64(input.Size), modTime)
			}
			finalAttr = resp.GetAttr()
			return fuse.OK
		}()
		if status != fuse.OK {
			return status
		}
	}

	hasOtherAttrs := input.Valid&(fuse.FATTR_MODE|fuse.FATTR_UID|fuse.FATTR_GID|fuse.FATTR_ATIME|fuse.FATTR_ATIME_NOW|fuse.FATTR_MTIME|fuse.FATTR_MTIME_NOW|fuse.FATTR_CTIME) != 0

	if hasOtherAttrs {
		status := func() fuse.Status {
			unlock := fs.lockInodeSync(input.NodeId)
			defer unlock()

			// Flush any locally dirty data for this inode before updating
			// attributes so a later flush cannot overwrite the requested mtime (or
			// move ctime backwards) and fillAttrOut reflects the updated attributes.
			if fs.cache != nil && fs.cache.IsInodeDirty(input.NodeId) {
				syncCtx, syncCancel := fs.makeSyncContext(requestContext)
				err := fs.flushInodeToControllerLocked(syncCtx, input.NodeId)
				syncCancel()
				if err != nil {
					return fs.grpcErrorToStatus(syncCtx, "SetAttr:Flush", err)
				}
			}

			request := &pb.SetAttrRequest{
				VolumeId: fs.volumeID,
				Inode:    input.NodeId,
			}
			if input.Valid&fuse.FATTR_MODE != 0 {
				request.Mode = proto.Uint32(input.Mode)
			}
			if input.Valid&fuse.FATTR_UID != 0 {
				request.Uid = proto.Uint32(input.Uid)
			}
			if input.Valid&fuse.FATTR_GID != 0 {
				request.Gid = proto.Uint32(input.Gid)
			}
			if input.Valid&fuse.FATTR_ATIME_NOW != 0 {
				request.AtimeNow = true
			} else if input.Valid&fuse.FATTR_ATIME != 0 {
				request.Atime = timestamppb.New(time.Unix(int64(input.Atime), int64(input.Atimensec)))
			}
			if input.Valid&fuse.FATTR_MTIME_NOW != 0 {
				request.MtimeNow = true
			} else if input.Valid&fuse.FATTR_MTIME != 0 {
				request.Mtime = timestamppb.New(time.Unix(int64(input.Mtime), int64(input.Mtimensec)))
			}
			if input.Valid&fuse.FATTR_CTIME != 0 {
				request.Ctime = timestamppb.New(time.Unix(int64(input.Ctime), int64(input.Ctimensec)))
			}

			resp, err := grpcutil.Retry(ctx, func(ctx context.Context) (*pb.SetAttrResponse, error) {
				return fs.client.SetAttr(ctx, request)
			})
			if err != nil {
				return fs.grpcErrorToStatus(ctx, "SetAttr", err)
			}
			if resp.GetError() != 0 {
				return fuse.Status(resp.GetError())
			}
			finalAttr = resp.GetAttr()
			if fs.cache != nil && finalAttr.GetStreamPosition() > 0 {
				fs.cache.RecordPosition(input.NodeId, finalAttr.GetStreamPosition())
			}
			return fuse.OK
		}()
		if status != fuse.OK {
			return status
		}
	}

	if finalAttr == nil {
		request := &pb.GetAttrRequest{
			VolumeId: fs.volumeID,
			Inode:    input.NodeId,
		}
		resp, err := grpcutil.Retry(ctx, func(ctx context.Context) (*pb.GetAttrResponse, error) {
			return fs.client.GetAttr(ctx, request)
		})
		if err != nil {
			return fs.grpcErrorToStatus(ctx, "GetAttr", err)
		}
		if resp.GetError() != 0 {
			return fuse.Status(resp.GetError())
		}
		if resp.GetAttr() == nil {
			return fuse.ENOENT
		}
		finalAttr = resp.GetAttr()
	}

	fs.fillAttrOut(finalAttr, &out.Attr)
	if input.Valid&fuse.FATTR_SIZE != 0 {
		out.Attr.Size = input.Size
	}
	out.SetTimeout(fs.currentAttrTimeout())
	return fuse.OK
}

const (
	fallocAllocRange    uint32 = 0x00
	fallocKeepSize      uint32 = 0x01
	fallocPunchHole     uint32 = 0x02
	fallocCollapseRange uint32 = 0x08
	fallocZeroRange     uint32 = 0x10
	fallocInsertRange   uint32 = 0x20
	fallocUnshareRange  uint32 = 0x40
)

func (fs *ObjectFS) Fallocate(requestContext context.Context, input *fuse.FallocateIn) fuse.Status {
	// 1. Check for unsupported modes: COLLAPSE_RANGE, INSERT_RANGE, UNSHARE_RANGE, and any unknown flags.
	if input.Mode&(fallocCollapseRange|fallocInsertRange|fallocUnshareRange) != 0 {
		return fuse.Status(syscall.EOPNOTSUPP)
	}
	const knownFlags = fallocKeepSize | fallocPunchHole | fallocCollapseRange | fallocZeroRange | fallocInsertRange | fallocUnshareRange
	if input.Mode&^knownFlags != 0 {
		return fuse.Status(syscall.EOPNOTSUPP)
	}

	offset := int64(input.Offset)
	length := int64(input.Length)
	if offset < 0 || length <= 0 || offset+length < 0 {
		return fuse.Status(syscall.EINVAL)
	}

	isPunchHole := input.Mode&fallocPunchHole != 0
	keepSize := input.Mode&fallocKeepSize != 0
	isZeroRange := input.Mode&fallocZeroRange != 0

	// Linux requires FALLOC_FL_PUNCH_HOLE to be used with FALLOC_FL_KEEP_SIZE.
	if isPunchHole && !keepSize {
		return fuse.Status(syscall.EINVAL)
	}

	// 2. Punch-hole and Zero-range operations.
	if isPunchHole || isZeroRange {
		punchKeepSize := keepSize
		if isPunchHole {
			punchKeepSize = true
		}

		status := func() fuse.Status {
			unlock := fs.lockInodeSync(input.NodeId)
			defer unlock()

			if fs.cache != nil && fs.cache.IsInodeDirty(input.NodeId) {
				syncCtx, syncCancel := fs.makeSyncContext(requestContext)
				err := fs.flushInodeToControllerLocked(syncCtx, input.NodeId)
				syncCancel()
				if err != nil {
					return fs.grpcErrorToStatus(syncCtx, "PunchHole:Flush", err)
				}
			}

			ctx, cancelFunc := fs.makeContext(requestContext)
			defer cancelFunc()

			request := &pb.PunchHoleRequest{
				VolumeId: fs.volumeID,
				Inode:    input.NodeId,
				Offset:   offset,
				Length:   length,
				KeepSize: punchKeepSize,
			}
			resp, err := grpcutil.Retry(ctx, func(ctx context.Context) (*pb.PunchHoleResponse, error) {
				return fs.client.PunchHole(ctx, request)
			})
			if err != nil {
				return fs.grpcErrorToStatus(ctx, "PunchHole", err)
			}
			if resp.GetError() != 0 {
				return fuse.Status(resp.GetError())
			}
			fs.invalidateManifest(input.NodeId)
			if fs.cache != nil {
				if resp.GetStreamPosition() > 0 {
					fs.cache.RecordPosition(input.NodeId, resp.GetStreamPosition())
				}
				fs.cache.PunchHole(input.NodeId, offset, length, punchKeepSize, time.Now())
			}
			return fuse.OK
		}()
		return status
	}

	// 3. FALLOC_FL_KEEP_SIZE alone: no-op (no pre-allocation reservation).
	if input.Mode == fallocKeepSize {
		return fuse.OK
	}

	// 4. Mode 0 (allocate): extend file size to offset+len if target exceeds size (truncate-up with holes).
	if input.Mode == fallocAllocRange {
		status := func() fuse.Status {
			unlock := fs.lockInodeSync(input.NodeId)
			defer unlock()

			if fs.cache != nil && fs.cache.IsInodeDirty(input.NodeId) {
				syncCtx, syncCancel := fs.makeSyncContext(requestContext)
				err := fs.flushInodeToControllerLocked(syncCtx, input.NodeId)
				syncCancel()
				if err != nil {
					return fs.grpcErrorToStatus(syncCtx, "Fallocate:Flush", err)
				}
			}

			ctx, cancelFunc := fs.makeContext(requestContext)
			defer cancelFunc()

			truncateRequest := &pb.TruncateFileRequest{
				VolumeId: fs.volumeID,
				Inode:    input.NodeId,
				Size:     offset + length,
				GrowOnly: true,
			}
			response, err := grpcutil.Retry(ctx, func(ctx context.Context) (*pb.TruncateFileResponse, error) {
				return fs.client.TruncateFile(ctx, truncateRequest)
			})
			if err != nil {
				return fs.grpcErrorToStatus(ctx, "Fallocate:TruncateFile", err)
			}
			if response.GetError() != 0 {
				return fuse.Status(response.GetError())
			}
			// Invalidate the cached manifest before updating NodeCache so a
			// concurrent Read that misses NodeCache after SyncSize drops clean
			// chunks cannot load a stale pre-grow manifest.
			fs.invalidateManifest(input.NodeId)
			if fs.cache != nil {
				if response.GetStreamPosition() > 0 {
					fs.cache.RecordPosition(input.NodeId, response.GetStreamPosition())
				}
				if inode := response.GetAttr().GetInode(); inode != nil {
					modifiedTime := time.Now()
					if inode.GetMtime() != nil {
						modifiedTime = inode.GetMtime().AsTime()
					}
					fs.cache.SyncSize(input.NodeId, inode.GetSize(), modifiedTime)
				} else {
					fs.cache.InvalidateIfNotDirty(input.NodeId)
				}
			}
			return fuse.OK
		}()
		return status
	}

	return fuse.Status(syscall.EOPNOTSUPP)
}

var (
	requestIDPrefixOnce sync.Once
	requestIDPrefix     [8]byte
	requestIDCounter    atomic.Uint64
)

func nextRequestID() []byte {
	requestIDPrefixOnce.Do(func() {
		if _, err := rand.Read(requestIDPrefix[:]); err != nil {
			panic(fmt.Sprintf("objectfs/fuse: failed to read random bytes for request ID prefix: %v", err))
		}
	})
	var key [16]byte
	copy(key[:8], requestIDPrefix[:])
	binary.BigEndian.PutUint64(key[8:], requestIDCounter.Add(1))
	return key[:]
}

func (fs *ObjectFS) Mkdir(ctx context.Context, input *fuse.MkdirIn, name string, out *fuse.EntryOut) fuse.Status {
	if len(name) > MaxNameLength {
		return fuse.Status(syscall.ENAMETOOLONG)
	}
	ctx, cancelFunc := fs.makeContext(ctx)
	defer cancelFunc()

	request := &pb.MkdirRequest{
		VolumeId:    fs.volumeID,
		ParentInode: input.NodeId,
		Name:        name,
		Mode:        input.Mode,
		Uid:         input.Uid,
		Gid:         input.Gid,
		RequestId:   nextRequestID(),
	}
	resp, err := grpcutil.Retry(ctx, func(ctx context.Context) (*pb.MkdirResponse, error) {
		return fs.client.Mkdir(ctx, request)
	})
	if err != nil {
		return fs.grpcErrorToStatus(ctx, "Mkdir", err)
	}
	if resp.GetError() != 0 {
		return fuse.Status(resp.GetError())
	}
	attr := resp.GetAttr()
	if attr == nil {
		return fuse.EIO
	}
	if fs.cache != nil && resp.GetStreamPosition() > 0 {
		fs.cache.RecordPosition(input.NodeId, resp.GetStreamPosition())
	}
	fs.fillEntryOut(attr, out, input.NodeId, name)
	return fuse.OK
}

func (fs *ObjectFS) Create(ctx context.Context, input *fuse.CreateIn, name string, out *fuse.CreateOut) fuse.Status {
	if len(name) > MaxNameLength {
		return fuse.Status(syscall.ENAMETOOLONG)
	}
	ctx, cancelFunc := fs.makeContext(ctx)
	defer cancelFunc()

	truncate := input.Flags&syscall.O_TRUNC != 0
	var lockedInode uint64
	var unlockInode func()
	if truncate {
		if existingInode := fs.lookupTrackedDentry(input.NodeId, name); existingInode != 0 {
			lockedInode = existingInode
			unlockInode = fs.lockInodeSync(existingInode)
			defer func() {
				if unlockInode != nil {
					unlockInode()
				}
			}()
		}
	}

	request := &pb.CreateFileRequest{
		VolumeId:    fs.volumeID,
		ParentInode: input.NodeId,
		Name:        name,
		Mode:        input.Mode,
		Uid:         input.Uid,
		Gid:         input.Gid,
		RequestId:   nextRequestID(),
		Exclusive:   input.Flags&syscall.O_EXCL != 0,
		Truncate:    truncate,
	}
	resp, err := grpcutil.Retry(ctx, func(ctx context.Context) (*pb.CreateFileResponse, error) {
		return fs.client.CreateFile(ctx, request)
	})
	if err != nil {
		return fs.grpcErrorToStatus(ctx, "CreateFile", err)
	}
	if resp.GetError() != 0 {
		return fuse.Status(resp.GetError())
	}
	attr := resp.GetAttr()
	if attr == nil {
		return fuse.EIO
	}

	inode := attr.GetInode().GetIno()
	if truncate {
		if lockedInode != inode {
			if unlockInode != nil {
				unlockInode()
				unlockInode = nil
			}
			lockedInode = inode
			unlockInode = fs.lockInodeSync(inode)
		}
		if fs.cache != nil {
			fs.cache.Invalidate(inode)
			if attr.GetInode().GetSize() == 0 {
				fs.cache.Put(inode, []byte{}, time.Now(), "")
			}
		}
		fs.invalidateManifest(inode)
		unlockInode()
		unlockInode = nil
	} else if fs.cache != nil && attr.GetInode().GetSize() == 0 {
		fs.cache.Put(inode, []byte{}, time.Now(), "")
	}
	if fs.cache != nil && resp.GetStreamPosition() > 0 {
		fs.cache.RecordPosition(input.NodeId, resp.GetStreamPosition())
	}
	fs.fillEntryOut(attr, &out.EntryOut, input.NodeId, name)
	out.OpenOut.Fh = resp.GetFh()
	if !truncate {
		out.OpenOut.OpenFlags |= fuse.FOPEN_KEEP_CACHE
	}
	return fuse.OK
}

func (fs *ObjectFS) Mknod(ctx context.Context, input *fuse.MknodIn, name string, out *fuse.EntryOut) fuse.Status {
	if len(name) > MaxNameLength {
		return fuse.Status(syscall.ENAMETOOLONG)
	}
	ctx, cancelFunc := fs.makeContext(ctx)
	defer cancelFunc()

	request := &pb.CreateFileRequest{
		VolumeId:    fs.volumeID,
		ParentInode: input.NodeId,
		Name:        name,
		Mode:        input.Mode,
		Rdev:        input.Rdev,
		Uid:         input.Uid,
		Gid:         input.Gid,
		RequestId:   nextRequestID(),
		Exclusive:   true,
		NoHandle:    true,
	}
	resp, err := grpcutil.Retry(ctx, func(ctx context.Context) (*pb.CreateFileResponse, error) {
		return fs.client.CreateFile(ctx, request)
	})
	if err != nil {
		return fs.grpcErrorToStatus(ctx, "CreateFile", err)
	}
	if resp.GetError() != 0 {
		return fuse.Status(resp.GetError())
	}
	attr := resp.GetAttr()
	if attr == nil {
		return fuse.EIO
	}
	if fs.cache != nil && resp.GetStreamPosition() > 0 {
		fs.cache.RecordPosition(input.NodeId, resp.GetStreamPosition())
	}
	fs.fillEntryOut(attr, out, input.NodeId, name)
	return fuse.OK
}

func (fs *ObjectFS) Unlink(ctx context.Context, header *fuse.InHeader, name string) fuse.Status {
	if len(name) > MaxNameLength {
		return fuse.Status(syscall.ENAMETOOLONG)
	}
	ctx, cancelFunc := fs.makeContext(ctx)
	defer cancelFunc()

	request := &pb.UnlinkRequest{
		VolumeId:    fs.volumeID,
		ParentInode: header.NodeId,
		Name:        name,
		RequestId:   nextRequestID(),
	}
	resp, err := grpcutil.Retry(ctx, func(ctx context.Context) (*pb.UnlinkResponse, error) {
		return fs.client.Unlink(ctx, request)
	})
	if err != nil {
		return fs.grpcErrorToStatus(ctx, "Unlink", err)
	}
	if resp.GetError() != 0 {
		return fuse.Status(resp.GetError())
	}
	if fs.cache != nil && resp.GetStreamPosition() > 0 {
		fs.cache.RecordPosition(header.NodeId, resp.GetStreamPosition())
	}
	if childInode := fs.untrackDentry(header.NodeId, name); childInode != 0 {
		fs.pruneIfDeleted(ctx, childInode)
	}
	return fuse.OK
}

func (fs *ObjectFS) Rmdir(ctx context.Context, header *fuse.InHeader, name string) fuse.Status {
	if len(name) > MaxNameLength {
		return fuse.Status(syscall.ENAMETOOLONG)
	}
	ctx, cancelFunc := fs.makeContext(ctx)
	defer cancelFunc()

	request := &pb.RmdirRequest{
		VolumeId:    fs.volumeID,
		ParentInode: header.NodeId,
		Name:        name,
		RequestId:   nextRequestID(),
	}
	resp, err := grpcutil.Retry(ctx, func(ctx context.Context) (*pb.RmdirResponse, error) {
		return fs.client.Rmdir(ctx, request)
	})
	if err != nil {
		return fs.grpcErrorToStatus(ctx, "Rmdir", err)
	}
	if resp.GetError() != 0 {
		return fuse.Status(resp.GetError())
	}
	if fs.cache != nil && resp.GetStreamPosition() > 0 {
		fs.cache.RecordPosition(header.NodeId, resp.GetStreamPosition())
	}
	return fuse.OK
}

func (fs *ObjectFS) Rename(requestContext context.Context, input *fuse.RenameIn, oldName string, newName string) fuse.Status {
	if len(oldName) > MaxNameLength || len(newName) > MaxNameLength {
		return fuse.Status(syscall.ENAMETOOLONG)
	}
	ctx, cancelFunc := fs.makeContext(requestContext)
	defer cancelFunc()

	var resp *pb.RenameResponse
	status := func() fuse.Status {
		if fs.cache != nil {
			if trackedSource := fs.lookupTrackedDentry(input.NodeId, oldName); trackedSource != 0 && fs.cache.IsInodeDirty(trackedSource) {
				unlock := fs.lockInodeSync(trackedSource)
				defer unlock()

				if fs.cache.IsInodeDirty(trackedSource) {
					syncCtx, syncCancel := fs.makeSyncContext(requestContext)
					err := fs.flushInodeToControllerLocked(syncCtx, trackedSource)
					syncCancel()
					if err != nil {
						return fs.grpcErrorToStatus(syncCtx, "Rename:Flush", err)
					}
				}
			}
		}

		request := &pb.RenameRequest{
			VolumeId:       fs.volumeID,
			OldParentInode: input.NodeId,
			OldName:        oldName,
			NewParentInode: input.Newdir,
			NewName:        newName,
			RequestId:      nextRequestID(),
		}
		var err error
		resp, err = grpcutil.Retry(ctx, func(ctx context.Context) (*pb.RenameResponse, error) {
			return fs.client.Rename(ctx, request)
		})
		if err != nil {
			return fs.grpcErrorToStatus(ctx, "Rename", err)
		}
		if resp.GetError() != 0 {
			return fuse.Status(resp.GetError())
		}
		return fuse.OK
	}()
	if status != fuse.OK {
		return status
	}
	if fs.cache != nil && resp.GetStreamPosition() > 0 {
		pos := resp.GetStreamPosition()
		fs.cache.RecordPosition(input.NodeId, pos)
		fs.cache.RecordPosition(input.Newdir, pos)
		if attr := resp.GetAttr(); attr != nil && attr.GetInode() != nil {
			fs.cache.RecordPosition(attr.GetInode().GetIno(), pos)
		}
	}
	targetInode := fs.untrackDentry(input.Newdir, newName)
	sourceInode := fs.untrackDentry(input.NodeId, oldName)
	if attr := resp.GetAttr(); attr != nil && attr.GetInode() != nil && attr.GetInode().GetIno() != 0 {
		sourceInode = attr.GetInode().GetIno()
	}
	if sourceInode != 0 {
		fs.lookupMu.Lock()
		if fs.lookups[sourceInode] > 0 {
			fs.trackDentryLocked(input.Newdir, newName, sourceInode)
		}
		fs.lookupMu.Unlock()
	}
	if targetInode != 0 && targetInode != sourceInode {
		fs.pruneIfDeleted(ctx, targetInode)
	}
	return fuse.OK
}

func (fs *ObjectFS) Open(ctx context.Context, input *fuse.OpenIn, out *fuse.OpenOut) fuse.Status {
	ctx, cancelFunc := fs.makeContext(ctx)
	defer cancelFunc()

	request := &pb.OpenRequest{
		VolumeId: fs.volumeID,
		Inode:    input.NodeId,
		Flags:    input.Flags,
	}
	resp, err := grpcutil.Retry(ctx, func(ctx context.Context) (*pb.OpenResponse, error) {
		return fs.client.Open(ctx, request)
	})
	if err != nil {
		return fs.grpcErrorToStatus(ctx, "Open", err)
	}
	if resp.GetError() != 0 {
		return fuse.Status(resp.GetError())
	}
	out.Fh = resp.GetFh()

	if fs.consistencyMode == pb.ConsistencyMode_CLOSE_TO_OPEN {
		pos := resp.GetStreamPosition()
		streamPosMoved := pos == 0
		if pos > 0 {
			if fs.cache != nil {
				knownPos := fs.cache.KnownPosition(input.NodeId)
				if pos > knownPos {
					streamPosMoved = true
				}
			} else {
				streamPosMoved = true
			}
		}

		if streamPosMoved {
			if fs.cache != nil {
				fs.cache.InvalidateIfNotDirty(input.NodeId)
				if pos > 0 {
					fs.cache.RecordPosition(input.NodeId, pos)
				}
			}
			fs.invalidateManifest(input.NodeId)
			// notifyInode is called synchronously inside the OPEN handler for the same inode.
			// This cannot deadlock because the Linux kernel does not hold inode or page locks
			// across FUSE_OPEN operations while dispatching to user space.
			fs.notifyInode(ctx, input.NodeId, 0, -1)
			fs.notifyInode(ctx, input.NodeId, -1, 0)
		} else {
			out.OpenFlags |= fuse.FOPEN_KEEP_CACHE
		}
	} else {
		out.OpenFlags |= fuse.FOPEN_KEEP_CACHE
	}

	if fs.diskCache != nil {
		fs.startPrefetchOnOpen(ctx, input.NodeId, out.Fh)
	}

	return fuse.OK
}

func (fs *ObjectFS) OpenDir(ctx context.Context, input *fuse.OpenIn, out *fuse.OpenOut) fuse.Status {
	out.Fh = input.NodeId
	return fuse.OK
}

func (fs *ObjectFS) ReadDir(ctx context.Context, input *fuse.ReadIn, out *fuse.DirEntryList) fuse.Status {
	ctx, cancelFunc := fs.makeContext(ctx)
	defer cancelFunc()

	request := &pb.ReadDirRequest{
		VolumeId: fs.volumeID,
		Inode:    input.NodeId,
	}
	resp, err := grpcutil.Retry(ctx, func(ctx context.Context) (*pb.ReadDirResponse, error) {
		return fs.client.ReadDir(ctx, request)
	})
	if err != nil {
		return fs.grpcErrorToStatus(ctx, "ReadDir", err)
	}
	if resp.GetError() != 0 {
		return fuse.Status(resp.GetError())
	}

	entries := resp.GetEntries()
	for i := int(input.Offset); i < len(entries); i++ {
		entry := entries[i]
		inoRow := entry.GetInode()
		mode := inoRow.GetMode()
		if inoRow.GetIsDir() {
			mode = (mode & ^uint32(syscall.S_IFMT)) | syscall.S_IFDIR
		} else if (mode & syscall.S_IFMT) == 0 {
			mode |= syscall.S_IFREG
		}
		if !out.AddDirEntry(fuse.DirEntry{
			Mode: mode,
			Name: entry.GetName(),
			Ino:  inoRow.GetIno(),
			Off:  uint64(i + 1),
		}) {
			break
		}
	}
	return fuse.OK
}

func (fs *ObjectFS) ReadDirPlus(ctx context.Context, input *fuse.ReadIn, out *fuse.DirEntryList) fuse.Status {
	ctx, cancelFunc := fs.makeContext(ctx)
	defer cancelFunc()

	request := &pb.ReadDirRequest{
		VolumeId: fs.volumeID,
		Inode:    input.NodeId,
	}
	resp, err := grpcutil.Retry(ctx, func(ctx context.Context) (*pb.ReadDirResponse, error) {
		return fs.client.ReadDir(ctx, request)
	})
	if err != nil {
		return fs.grpcErrorToStatus(ctx, "ReadDir", err)
	}
	if resp.GetError() != 0 {
		return fuse.Status(resp.GetError())
	}

	entries := resp.GetEntries()
	for i := int(input.Offset); i < len(entries); i++ {
		entry := entries[i]
		inoRow := entry.GetInode()
		mode := inoRow.GetMode()
		if inoRow.GetIsDir() {
			mode = (mode & ^uint32(syscall.S_IFMT)) | syscall.S_IFDIR
		} else if (mode & syscall.S_IFMT) == 0 {
			mode |= syscall.S_IFREG
		}
		entryOut := out.AddDirLookupEntry(fuse.DirEntry{
			Mode: mode,
			Name: entry.GetName(),
			Ino:  inoRow.GetIno(),
			Off:  uint64(i + 1),
		})
		if entryOut == nil {
			break
		}
		fs.fillEntryOut(entry, entryOut, input.NodeId, entry.GetName())
	}
	return fuse.OK
}

func (fs *ObjectFS) Symlink(ctx context.Context, header *fuse.InHeader, pointedTo string, linkName string, out *fuse.EntryOut) fuse.Status {
	if len(linkName) > MaxNameLength {
		return fuse.Status(syscall.ENAMETOOLONG)
	}
	ctx, cancelFunc := fs.makeContext(ctx)
	defer cancelFunc()

	request := &pb.SymlinkRequest{
		VolumeId:    fs.volumeID,
		ParentInode: header.NodeId,
		Name:        linkName,
		Target:      pointedTo,
		Uid:         header.Uid,
		Gid:         header.Gid,
		RequestId:   nextRequestID(),
	}
	resp, err := grpcutil.Retry(ctx, func(ctx context.Context) (*pb.SymlinkResponse, error) {
		return fs.client.Symlink(ctx, request)
	})
	if err != nil {
		return fs.grpcErrorToStatus(ctx, "Symlink", err)
	}
	if resp.GetError() != 0 {
		return fuse.Status(resp.GetError())
	}
	attr := resp.GetAttr()
	if attr == nil {
		return fuse.EIO
	}
	if fs.cache != nil && resp.GetStreamPosition() > 0 {
		fs.cache.RecordPosition(header.NodeId, resp.GetStreamPosition())
	}
	fs.fillEntryOut(attr, out, header.NodeId, linkName)
	return fuse.OK
}

func (fs *ObjectFS) Readlink(ctx context.Context, header *fuse.InHeader) ([]byte, fuse.Status) {
	ctx, cancelFunc := fs.makeContext(ctx)
	defer cancelFunc()

	request := &pb.ReadlinkRequest{
		VolumeId: fs.volumeID,
		Inode:    header.NodeId,
	}
	resp, err := grpcutil.Retry(ctx, func(ctx context.Context) (*pb.ReadlinkResponse, error) {
		return fs.client.Readlink(ctx, request)
	})
	if err != nil {
		return nil, fs.grpcErrorToStatus(ctx, "Readlink", err)
	}
	if resp.GetError() != 0 {
		return nil, fuse.Status(resp.GetError())
	}
	return []byte(resp.GetTarget()), fuse.OK
}

func (fs *ObjectFS) Link(requestContext context.Context, input *fuse.LinkIn, filename string, out *fuse.EntryOut) fuse.Status {
	if len(filename) > MaxNameLength {
		return fuse.Status(syscall.ENAMETOOLONG)
	}
	ctx, cancelFunc := fs.makeContext(requestContext)
	defer cancelFunc()

	unlock := fs.lockInodeSync(input.Oldnodeid)
	defer unlock()

	if fs.cache != nil && fs.cache.IsInodeDirty(input.Oldnodeid) {
		syncCtx, syncCancel := fs.makeSyncContext(requestContext)
		err := fs.flushInodeToControllerLocked(syncCtx, input.Oldnodeid)
		syncCancel()
		if err != nil {
			return fs.grpcErrorToStatus(syncCtx, "Link:Flush", err)
		}
	}

	request := &pb.LinkRequest{
		VolumeId:       fs.volumeID,
		OldInode:       input.Oldnodeid,
		NewParentInode: input.NodeId,
		NewName:        filename,
		RequestId:      nextRequestID(),
	}
	resp, err := grpcutil.Retry(ctx, func(ctx context.Context) (*pb.LinkResponse, error) {
		return fs.client.Link(ctx, request)
	})
	if err != nil {
		return fs.grpcErrorToStatus(ctx, "Link", err)
	}
	if resp.GetError() != 0 {
		return fuse.Status(resp.GetError())
	}
	attr := resp.GetAttr()
	if attr == nil {
		return fuse.EIO
	}
	if fs.cache != nil && resp.GetStreamPosition() > 0 {
		pos := resp.GetStreamPosition()
		fs.cache.RecordPosition(input.NodeId, pos)
		fs.cache.RecordPosition(input.Oldnodeid, pos)
	}
	fs.fillEntryOut(attr, out, input.NodeId, filename)
	return fuse.OK
}

func (fs *ObjectFS) GetXAttr(ctx context.Context, header *fuse.InHeader, attr string, dest []byte) (uint32, fuse.Status) {
	if fs.isXattrCountZero(header.NodeId) {
		return 0, fuse.Status(syscall.ENODATA)
	}

	ctx, cancelFunc := fs.makeContext(ctx)
	defer cancelFunc()

	request := &pb.GetXAttrRequest{
		VolumeId: fs.volumeID,
		Inode:    header.NodeId,
		Name:     attr,
	}
	resp, err := grpcutil.Retry(ctx, func(ctx context.Context) (*pb.GetXAttrResponse, error) {
		return fs.client.GetXAttr(ctx, request)
	})
	if err != nil {
		return 0, fs.grpcErrorToStatus(ctx, "GetXAttr", err)
	}
	if resp.GetError() != 0 {
		return 0, fuse.Status(resp.GetError())
	}

	val := resp.GetValue()
	needed := uint32(len(val))
	if len(dest) == 0 {
		return needed, fuse.OK
	}
	if len(dest) < len(val) {
		return needed, fuse.ERANGE
	}
	copy(dest, val)
	return needed, fuse.OK
}

func (fs *ObjectFS) ListXAttr(ctx context.Context, header *fuse.InHeader, dest []byte) (uint32, fuse.Status) {
	if fs.isXattrCountZero(header.NodeId) {
		return 0, fuse.OK
	}

	ctx, cancelFunc := fs.makeContext(ctx)
	defer cancelFunc()

	request := &pb.ListXAttrRequest{
		VolumeId: fs.volumeID,
		Inode:    header.NodeId,
	}
	resp, err := grpcutil.Retry(ctx, func(ctx context.Context) (*pb.ListXAttrResponse, error) {
		return fs.client.ListXAttr(ctx, request)
	})
	if err != nil {
		return 0, fs.grpcErrorToStatus(ctx, "ListXAttr", err)
	}
	if resp.GetError() != 0 {
		return 0, fuse.Status(resp.GetError())
	}

	var encoded []byte
	for _, x := range resp.GetXattrs() {
		encoded = append(encoded, x.GetName()...)
		encoded = append(encoded, 0)
	}

	needed := uint32(len(encoded))
	if len(dest) == 0 {
		return needed, fuse.OK
	}
	if len(dest) < len(encoded) {
		return needed, fuse.ERANGE
	}
	copy(dest, encoded)
	return needed, fuse.OK
}

func (fs *ObjectFS) SetXAttr(requestContext context.Context, input *fuse.SetXAttrIn, attr string, data []byte) fuse.Status {
	ctx, cancelFunc := fs.makeContext(requestContext)
	defer cancelFunc()

	var flags pb.SetXAttrRequest_Flags
	switch input.Flags {
	case 0:
		flags = pb.SetXAttrRequest_FLAGS_NONE
	case unix.XATTR_CREATE:
		flags = pb.SetXAttrRequest_FLAGS_CREATE
	case unix.XATTR_REPLACE:
		flags = pb.SetXAttrRequest_FLAGS_REPLACE
	default:
		return fuse.EINVAL
	}

	unlock := fs.lockInodeSync(input.NodeId)
	defer unlock()

	if fs.cache != nil && fs.cache.IsInodeDirty(input.NodeId) {
		syncCtx, syncCancel := fs.makeSyncContext(requestContext)
		err := fs.flushInodeToControllerLocked(syncCtx, input.NodeId)
		syncCancel()
		if err != nil {
			return fs.grpcErrorToStatus(syncCtx, "SetXAttr:Flush", err)
		}
	}

	request := &pb.SetXAttrRequest{
		VolumeId:  fs.volumeID,
		Inode:     input.NodeId,
		Name:      attr,
		Value:     data,
		Flags:     flags,
		RequestId: nextRequestID(),
	}
	resp, err := grpcutil.Retry(ctx, func(ctx context.Context) (*pb.SetXAttrResponse, error) {
		return fs.client.SetXAttr(ctx, request)
	})
	if err != nil {
		return fs.grpcErrorToStatus(ctx, "SetXAttr", err)
	}
	if resp.GetError() != 0 {
		return fuse.Status(resp.GetError())
	}
	fs.removeInodeAttr(input.NodeId)
	return fuse.OK
}

func (fs *ObjectFS) RemoveXAttr(requestContext context.Context, header *fuse.InHeader, attr string) fuse.Status {
	ctx, cancelFunc := fs.makeContext(requestContext)
	defer cancelFunc()

	unlock := fs.lockInodeSync(header.NodeId)
	defer unlock()

	if fs.cache != nil && fs.cache.IsInodeDirty(header.NodeId) {
		syncCtx, syncCancel := fs.makeSyncContext(requestContext)
		err := fs.flushInodeToControllerLocked(syncCtx, header.NodeId)
		syncCancel()
		if err != nil {
			return fs.grpcErrorToStatus(syncCtx, "RemoveXAttr:Flush", err)
		}
	}

	request := &pb.RemoveXAttrRequest{
		VolumeId:  fs.volumeID,
		Inode:     header.NodeId,
		Name:      attr,
		RequestId: nextRequestID(),
	}
	resp, err := grpcutil.Retry(ctx, func(ctx context.Context) (*pb.RemoveXAttrResponse, error) {
		return fs.client.RemoveXAttr(ctx, request)
	})
	if err != nil {
		return fs.grpcErrorToStatus(ctx, "RemoveXAttr", err)
	}
	if resp.GetError() != 0 {
		return fuse.Status(resp.GetError())
	}
	fs.removeInodeAttr(header.NodeId)
	return fuse.OK
}

func (fs *ObjectFS) Read(ctx context.Context, input *fuse.ReadIn, buf []byte) (fuse.ReadResult, fuse.Status) {
	// Read serves data through four source tiers:
	// Tier 1: In-memory NodeCache (unflushed dirty writes must win so local updates are immediately visible).
	// Tier 2: File manifest inline data (small files stored directly within the metadata store).
	// Tier 3: Persistent on-disk blob cache (verified content-addressed blobs read from disk without network I/O).
	// Tier 4: Controller ReadFile RPC (fallback if not yet cached or manifest unavailable; fetched chunks are saved to disk cache).
	offset := int64(input.Offset)
	size := int64(input.Size)

	if size <= 0 {
		return fuse.ReadResultData([]byte{}), fuse.OK
	}

	if cachedBytes, ok := fs.cache.GetRange(input.NodeId, offset, size); ok {
		return fuse.ReadResultData(cachedBytes), fuse.OK
	}

	ctx, cancelFunc := fs.makeContext(ctx)
	defer cancelFunc()

	var manifest *fileManifest
	if fs.diskCache != nil {
		var mErr error
		manifest, mErr = fs.getOrLoadManifest(ctx, input.NodeId)
		if mErr != nil {
			scoped.Log(ctx).V(4).Info("getOrLoadManifest failed", "inode", input.NodeId, "err", mErr)
		}
	}

	cs := int64(DefaultChunkSize)
	if manifest != nil && manifest.chunkSize > 0 {
		cs = int64(manifest.chunkSize)
	}

	startChunk := int(offset / cs)
	endChunk := int((offset + size - 1) / cs)

	// Sequential read detection & prefetch extension
	if fs.diskCache != nil && manifest != nil {
		fs.prefetchMu.Lock()
		lastRead := fs.lastReadChunk[input.Fh]
		furthest := fs.furthestPrefetched[input.Fh]
		fs.lastReadChunk[input.Fh] = endChunk
		if startChunk >= lastRead && endChunk+DefaultPrefetchWindow > furthest {
			newEnd := endChunk + DefaultPrefetchWindow
			if newEnd > len(manifest.chunkSHAs) {
				newEnd = len(manifest.chunkSHAs)
			}
			fs.furthestPrefetched[input.Fh] = newEnd
			pHandle := fs.activePrefetches[input.Fh]
			fs.prefetchMu.Unlock()
			if pHandle != nil {
				go fs.prefetchChunks(ctx, manifest, furthest, newEnd)
			}
		} else {
			fs.prefetchMu.Unlock()
		}
	}

	clientSize, hasClientEntry := fs.cache.GetSize(input.NodeId)
	var totalSize int64
	if hasClientEntry {
		totalSize = clientSize
	} else if manifest != nil {
		totalSize = manifest.totalSize
	}

	numChunks := endChunk - startChunk + 1

	type chunkSlot struct {
		data []byte
	}
	slots := make([]chunkSlot, numChunks)

	type uncachedChunk struct {
		pIdx       int
		chunkIdx   int
		chunkStart int64
		sha        [32]byte
		packTime   int64
	}
	var uncached []uncachedChunk

	for i := startChunk; i <= endChunk; i++ {
		pIdx := i - startChunk

		// Tier 1: Check in-memory dirty cache (or memory cache)
		if cachedChunk, ok := fs.cache.GetChunk(input.NodeId, i); ok {
			slots[pIdx].data = cachedChunk
			continue
		}

		// Tier 2: Check inline data from manifest
		if manifest != nil && len(manifest.inlineData) > 0 && i == 0 {
			slots[pIdx].data = manifest.inlineData
			continue
		}

		// Tier 3: Check on-disk blob cache by SHA
		var chunkSHA [32]byte
		var chunkPackTime int64
		if manifest != nil && i < len(manifest.chunkSHAs) {
			chunkSHA = manifest.chunkSHAs[i]
			chunkPackTime = manifest.chunkPackTime(i)
		}
		if fs.diskCache != nil && chunkSHA != [32]byte{} && fs.diskCache.HasBlob(chunkSHA) {
			data, err := fs.diskCache.ReadBlob(ctx, chunkSHA)
			if err == nil {
				slots[pIdx].data = data
				continue
			}
			scoped.Log(ctx).V(4).Info("ReadBlob failed for cached sha", "sha", fmt.Sprintf("%x", chunkSHA), "err", err)
		}

		uncached = append(uncached, uncachedChunk{
			pIdx:       pIdx,
			chunkIdx:   i,
			chunkStart: int64(i) * cs,
			sha:        chunkSHA,
			packTime:   chunkPackTime,
		})
	}

	fetchChunk := func(fCtx context.Context, uc uncachedChunk) ([]byte, int64, fuse.Status, error) {
		// Tier 3 (disk fetch): fetch into disk cache if SHA is available
		if fs.diskCache != nil && uc.sha != [32]byte{} {
			data, err := fs.diskCache.FetchBlob(fCtx, fs.client, fs.volumeID, uc.sha, uc.packTime)
			if err == nil {
				return data, totalSize, fuse.OK, nil
			}
			scoped.Log(fCtx).V(4).Info("FetchBlob failed, falling back to ReadFile", "sha", fmt.Sprintf("%x", uc.sha), "err", err)
		}

		// Tier 4: Fallback to controller ReadFile RPC
		readGen := fs.cache.GetGeneration(input.NodeId)
		request := &pb.ReadFileRequest{
			VolumeId: fs.volumeID,
			Inode:    input.NodeId,
			Offset:   uc.chunkStart,
			Size:     cs,
		}
		resp, err := grpcutil.Retry(fCtx, func(ctx context.Context) (*pb.ReadFileResponse, error) {
			return fs.client.ReadFile(ctx, request)
		})
		if err != nil {
			return nil, 0, fs.grpcErrorToStatus(fCtx, "ReadFile", err), err
		}
		if resp.GetError() != 0 {
			return nil, 0, fuse.Status(resp.GetError()), nil
		}
		fetchedData := resp.GetData()
		if (int64(len(fetchedData)) == cs || resp.GetEof()) && len(fetchedData) > 0 {
			// When disk cache is configured, clean chunks live ONLY on disk (and kernel page cache)
			// to avoid duplicating memory. In-memory NodeCache is only updated when disk cache is absent.
			if fs.diskCache != nil {
				if pErr := fs.diskCache.PutBlob(fCtx, sha256.Sum256(fetchedData), fetchedData); pErr != nil {
					scoped.Log(fCtx).V(4).Info("cache PutBlob failed", "err", pErr)
				}
			} else {
				fs.cache.PutChunk(input.NodeId, uc.chunkIdx, uint32(cs), resp.GetTotalSize(), fetchedData, time.Now(), readGen)
			}
		}
		return fetchedData, resp.GetTotalSize(), fuse.OK, nil
	}

	if len(uncached) == 1 {
		u := uncached[0]
		data, tSize, st, err := fetchChunk(ctx, u)
		if st != fuse.OK {
			return nil, st
		}
		if err != nil {
			return nil, fs.grpcErrorToStatus(ctx, "ReadFile", err)
		}
		if tSize > totalSize {
			totalSize = tSize
		}
		slots[u.pIdx].data = data
	} else if len(uncached) > 1 {
		var wg sync.WaitGroup
		var errMu sync.Mutex
		var firstErr error
		var firstStatus fuse.Status = fuse.OK

		fetchCtx, fetchCancel := context.WithCancel(ctx)
		defer fetchCancel()

		for _, u := range uncached {
			wg.Add(1)
			go func(uc uncachedChunk) {
				defer wg.Done()

				if fetchCtx.Err() != nil {
					return
				}

				data, tSize, st, err := fetchChunk(fetchCtx, uc)
				if st != fuse.OK || err != nil {
					errMu.Lock()
					if firstErr == nil && firstStatus == fuse.OK {
						firstErr = err
						firstStatus = st
						fetchCancel()
					}
					errMu.Unlock()
					return
				}

				errMu.Lock()
				if tSize > totalSize {
					totalSize = tSize
				}
				errMu.Unlock()

				slots[uc.pIdx].data = data
			}(u)
		}
		wg.Wait()

		if firstStatus != fuse.OK {
			return nil, firstStatus
		}
		if firstErr != nil {
			return nil, fs.grpcErrorToStatus(ctx, "ReadFile", firstErr)
		}
		if err := ctx.Err(); err != nil {
			return nil, fs.grpcErrorToStatus(ctx, "ReadFile", err)
		}
	}

	var result []byte
	for i := startChunk; i <= endChunk; i++ {
		pIdx := i - startChunk
		chunkStart := int64(i) * cs
		rStart := offset - chunkStart
		if rStart < 0 {
			rStart = 0
		}
		rEnd := offset + size - chunkStart
		if rEnd > cs {
			rEnd = cs
		}

		chunkData := slots[pIdx].data
		chunkLen := int64(len(chunkData))
		if totalSize > 0 {
			expectedLen := cs
			if int64(i+1)*cs > totalSize {
				expectedLen = totalSize - chunkStart
			}
			if expectedLen < 0 {
				expectedLen = 0
			}
			if chunkLen < expectedLen {
				padded := make([]byte, expectedLen)
				copy(padded, chunkData)
				chunkData = padded
				chunkLen = expectedLen
			}
		}

		if rStart < chunkLen {
			end := rEnd
			if end > chunkLen {
				end = chunkLen
			}
			result = append(result, chunkData[rStart:end]...)
		}
	}

	return fuse.ReadResultData(result), fuse.OK
}

func (fs *ObjectFS) Write(ctx context.Context, input *fuse.WriteIn, data []byte) (uint32, fuse.Status) {
	if len(data) == 0 {
		return 0, fuse.OK
	}
	for {
		if ctx != nil && ctx.Err() != nil {
			return 0, fuse.EINTR
		}
		written, status, applied := fs.writeAttempt(ctx, input, data)
		if applied || status != fuse.OK {
			return written, status
		}
	}
}

func (fs *ObjectFS) writeAttempt(requestContext context.Context, input *fuse.WriteIn, data []byte) (uint32, fuse.Status, bool) {
	origLen := uint32(len(data))
	baseGeneration := fs.cache.GetGeneration(input.NodeId)
	knownSize, hasSize := fs.cache.GetSize(input.NodeId)
	if !hasSize {
		ctx, cancelFunc := fs.makeSyncContext(requestContext)
		request := &pb.GetAttrRequest{
			VolumeId: fs.volumeID,
			Inode:    input.NodeId,
		}
		resp, err := grpcutil.Retry(ctx, func(ctx context.Context) (*pb.GetAttrResponse, error) {
			return fs.client.GetAttr(ctx, request)
		})
		cancelFunc()
		if err != nil {
			return 0, fs.grpcErrorToStatus(ctx, "Write:GetAttr", err), false
		}
		if resp.GetError() != 0 {
			return 0, fuse.Status(resp.GetError()), false
		}
		if resp.GetAttr() == nil || resp.GetAttr().GetInode() == nil {
			return 0, fuse.EIO, false
		}
		knownSize = resp.GetAttr().GetInode().GetSize()
	}

	if input.WriteFlags&fuse.WRITE_CACHE != 0 {
		if int64(input.Offset) >= knownSize {
			// Mapped page writeback completely beyond EOF (e.g. truncated page) is discarded.
			fs.Logger().V(4).Info("Write: discarding WRITE_CACHE write beyond EOF", "inode", input.NodeId, "offset", input.Offset, "length", len(data), "clientSize", knownSize)
			return origLen, fuse.OK, true
		}
		if int64(input.Offset)+int64(len(data)) > knownSize {
			// Page-aligned writeback must not grow the file beyond EOF.
			fs.Logger().V(4).Info("Write: clamping WRITE_CACHE write to EOF", "inode", input.NodeId, "offset", input.Offset, "length", len(data), "clientSize", knownSize)
			data = data[:knownSize-int64(input.Offset)]
		}
	}

	if fs.cache.WouldDirtyOverflow(int64(len(data))) {
		if cachedSize, ok := fs.cache.GetSize(input.NodeId); ok {
			knownSize = cachedSize
		}
		syncCtx, cancelFunc := fs.makeSyncContext(requestContext)
		status := fs.drainCacheForWrite(syncCtx, input.NodeId, int64(len(data)))
		cancelFunc()
		if status != fuse.OK {
			return 0, status, false
		}
	}

	// Collect existing content for any partly written chunk inside the file locally
	// rather than parking clean chunks in the shared cache where concurrent invalidation can drop them.
	const chunkSize = int64(DefaultChunkSize)
	offset := int64(input.Offset)
	dataLength := int64(len(data))
	startChunk := offset / chunkSize
	endChunk := (offset + dataLength - 1) / chunkSize
	var baseChunks map[int][]byte

	for i := startChunk; i <= endChunk; i++ {
		chunkStart := i * chunkSize
		currentSize := knownSize
		if cachedSize, ok := fs.cache.GetSize(input.NodeId); ok {
			currentSize = cachedSize
		}
		if _, needsBase := chunkNeedsBase(chunkStart, chunkSize, currentSize, offset, dataLength); !needsBase {
			continue
		}
		if baseChunks == nil {
			baseChunks = make(map[int][]byte)
		}
		if cachedChunk, ok := fs.cache.GetChunk(input.NodeId, int(i)); ok {
			baseChunks[int(i)] = cachedChunk
			continue
		}

		ctx, cancelFunc := fs.makeSyncContext(requestContext)
		request := &pb.ReadFileRequest{
			VolumeId: fs.volumeID,
			Inode:    input.NodeId,
			Offset:   chunkStart,
			Size:     chunkSize,
		}
		response, err := grpcutil.Retry(ctx, func(ctx context.Context) (*pb.ReadFileResponse, error) {
			return fs.client.ReadFile(ctx, request)
		})
		cancelFunc()
		if err != nil {
			return 0, fs.grpcErrorToStatus(ctx, "Write:ReadFile", err), false
		}
		if response.GetError() != 0 {
			return 0, fuse.Status(response.GetError()), false
		}
		baseChunks[int(i)] = response.GetData()
		if !hasSize && response.GetTotalSize() > knownSize {
			knownSize = response.GetTotalSize()
		}
	}

	// Buffer write locally and mark dirty per chunk.
	base := ChunkBase{
		Chunks:     baseChunks,
		Generation: baseGeneration,
	}
	if _, ok := fs.cache.WriteAt(input.NodeId, offset, data, knownSize, base, time.Now()); !ok {
		return 0, fuse.OK, false
	}
	return origLen, fuse.OK, true
}

// MaxSyncRunChunks is the maximum number of contiguous chunks coalesced into a single WriteFile RPC.
const MaxSyncRunChunks = 32

// MaxSyncRunBytes is the maximum total payload size for a coalesced WriteFile RPC,
// capped at 2 MiB to remain comfortably within the default 4 MiB gRPC receive limit.
const MaxSyncRunBytes = 2 * 1024 * 1024

func (fs *ObjectFS) flushInodeToController(ctx context.Context, inode uint64) error {
	unlock := fs.lockInodeSync(inode)
	defer unlock()
	return fs.flushInodeToControllerLocked(ctx, inode)
}

func (fs *ObjectFS) flushInodeToControllerLocked(ctx context.Context, inode uint64) error {
	for {
		promoted, err := fs.flushInodeToControllerPassLocked(ctx, inode)
		if err != nil {
			return err
		}
		if promoted && fs.cache != nil && fs.cache.IsInodeDirty(inode) {
			if err := ctx.Err(); err != nil {
				return err
			}
			continue
		}
		return nil
	}
}

func (fs *ObjectFS) flushInodeToControllerPassLocked(ctx context.Context, inode uint64) (bool, error) {
	if fs.cache == nil {
		return false, nil
	}
	dirtyChunks, chunkGens, chunkSize, entrySize, isDirty := fs.cache.GetDirtyChunks(inode)
	if !isDirty || len(dirtyChunks) == 0 {
		return false, nil
	}
	if chunkSize == 0 {
		chunkSize = DefaultChunkSize
	}

	indices := make([]int, 0, len(dirtyChunks))
	for idx, chunkData := range dirtyChunks {
		chunkOffset := int64(idx) * int64(chunkSize)
		if chunkOffset >= entrySize {
			fs.cache.MarkChunkClean(inode, idx, chunkGens[idx])
			continue
		}
		if chunkOffset+int64(len(chunkData)) > entrySize {
			dirtyChunks[idx] = chunkData[:entrySize-chunkOffset]
		}
		indices = append(indices, idx)
	}
	if len(indices) == 0 {
		if fs.diskCache != nil {
			fs.cache.EvictIfClean(inode)
		}
		return false, nil
	}
	sort.Ints(indices)

	// Coalesce contiguous chunk indices into runs capped at MaxSyncRunChunks (32 chunks)
	// and MaxSyncRunBytes (2 MiB).
	var runs [][]int
	var currentRun []int
	currentRunBytes := 0

	for _, idx := range indices {
		chunkData := dirtyChunks[idx]
		if len(currentRun) > 0 {
			prevIdx := currentRun[len(currentRun)-1]
			prevData := dirtyChunks[prevIdx]
			// A chunk can continue currentRun only if:
			// 1. It is contiguous with the previous chunk index.
			// 2. The previous chunk has full chunkSize length (otherwise concatenating would misalign byte offsets).
			// 3. Adding this chunk does not exceed MaxSyncRunChunks.
			// 4. Adding this chunk does not exceed MaxSyncRunBytes.
			if idx != prevIdx+1 || len(prevData) != int(chunkSize) || len(currentRun) >= MaxSyncRunChunks || currentRunBytes+len(chunkData) > MaxSyncRunBytes {
				runs = append(runs, currentRun)
				currentRun = nil
				currentRunBytes = 0
			}
		}
		currentRun = append(currentRun, idx)
		currentRunBytes += len(chunkData)
	}
	if len(currentRun) > 0 {
		runs = append(runs, currentRun)
	}

	var drained bool
	var promoted bool

	for i := 0; i < len(runs); i++ {
		run := runs[i]
		startIdx := run[0]
		chunkOffset := int64(startIdx) * int64(chunkSize)

		var data []byte
		if len(run) == 1 {
			data = dirtyChunks[startIdx]
		} else {
			runLen := 0
			for _, idx := range run {
				runLen += len(dirtyChunks[idx])
			}
			data = make([]byte, 0, runLen)
			for _, idx := range run {
				data = append(data, dirtyChunks[idx]...)
			}
		}

		writeRequest := &pb.WriteFileRequest{
			VolumeId: fs.volumeID,
			Inode:    inode,
			Offset:   chunkOffset,
			Data:     data,
		}
		observedEpoch := fs.cache.WriteVerifierEpoch()
		resp, err := grpcutil.Retry(ctx, func(ctx context.Context) (*pb.WriteFileResponse, error) {
			return fs.client.WriteFile(ctx, writeRequest)
		})
		if err != nil {
			fs.logRPCError(ctx, "WriteFile", err)
			return false, err
		}
		if resp.GetError() == int32(syscall.ENOSPC) {
			// Controller local-pack staging cap reached (BLOB_DURABILITY_LOCAL).
			// Issue a blocking Fsync with SYNC_TRIGGER_CLIENT_REQUEST so the
			// controller drains pending local pack uploads and frees
			// unuploadedPackBytes before retrying this run.
			if !drained {
				drained = true
				fsyncRequest := &pb.FsyncRequest{
					VolumeId: fs.volumeID,
					Inode:    inode,
					Blocking: true,
					Trigger:  pb.FsyncRequest_SYNC_TRIGGER_CLIENT_REQUEST,
				}
				fResp, fErr := grpcutil.Retry(ctx, func(ctx context.Context) (*pb.FsyncResponse, error) {
					return fs.client.Fsync(ctx, fsyncRequest)
				})
				if fErr != nil {
					fs.logRPCError(ctx, "Fsync(ENOSPC)", fErr)
					return false, fErr
				}
				if fResp.GetError() == int32(syscall.ENOENT) {
					fs.discardDeletedInode(inode)
					return false, syscall.ENOENT
				}
				if fResp.GetError() != 0 {
					return false, syscall.Errno(fResp.GetError())
				}
				if fs.observeWriteVerifier(ctx, fResp.GetWriteVerifier(), fResp.GetDurableWriteToken()) {
					promoted = true
				}
				i--
				continue
			}
			return false, syscall.ENOSPC
		}
		drained = false
		if resp.GetError() == int32(syscall.ENOENT) {
			fs.discardDeletedInode(inode)
			return false, syscall.ENOENT
		}
		if resp.GetError() != 0 {
			return false, syscall.Errno(resp.GetError())
		}

		if fs.diskCache != nil {
			for _, idx := range run {
				cData := dirtyChunks[idx]
				if pErr := fs.diskCache.PutBlob(ctx, sha256.Sum256(cData), cData); pErr != nil {
					scoped.Log(ctx).V(4).Info("flush PutBlob failed", "err", pErr)
				}
			}
		}

		if fs.completeFlushRun(ctx, inode, resp, run, chunkGens, observedEpoch) {
			promoted = true
		}
	}

	if fs.diskCache != nil {
		fs.cache.EvictIfClean(inode)
	}
	return promoted, nil
}

// completeFlushRun invalidates the cached manifest before atomically updating
// the flushed chunk run and write verifier state in NodeCache.
func (fs *ObjectFS) completeFlushRun(ctx context.Context, inode uint64, response *pb.WriteFileResponse, run []int, generations map[int]Generation, observedEpoch uint64) bool {
	fs.invalidateManifest(inode)
	if fs.cache == nil {
		return false
	}
	promoted, confirmedInodes := fs.cache.CompleteFlushRun(
		inode,
		response.GetStreamPosition(),
		run,
		generations,
		observedEpoch,
		response.GetWriteVerifier(),
		response.GetWriteToken(),
		response.GetDurableWriteToken(),
	)
	return fs.applyVerifierResult(ctx, response.GetWriteVerifier(), promoted, confirmedInodes)
}

func (fs *ObjectFS) observeWriteVerifier(ctx context.Context, verifier, durableToken uint64) bool {
	if fs.cache == nil || verifier == 0 {
		return false
	}
	promoted, confirmedInodes := fs.cache.ObserveWriteVerifier(verifier, durableToken)
	return fs.applyVerifierResult(ctx, verifier, promoted, confirmedInodes)
}

func (fs *ObjectFS) applyVerifierResult(ctx context.Context, verifier uint64, promoted bool, confirmedInodes []uint64) bool {
	if fs.diskCache != nil {
		for _, confirmedInode := range confirmedInodes {
			fs.cache.EvictIfClean(confirmedInode)
		}
	}
	if promoted {
		scoped.Log(ctx).Info("controller write verifier changed; promoted unstable chunks to dirty", "verifier", verifier)
	}
	return promoted
}

func (fs *ObjectFS) replayPromotedDirty(ctx context.Context) {
	replayCtx, cancel := fs.makeSyncContext(ctx)
	defer cancel()
	if err := fs.FlushDirty(replayCtx); err != nil {
		scoped.Log(replayCtx).Info("background replay of promoted dirty chunks failed", "err", err)
	}
}

func (fs *ObjectFS) drainCacheForWrite(ctx context.Context, inode uint64, addedBytes int64) fuse.Status {
	request := &pb.FsyncRequest{
		VolumeId: fs.volumeID,
		Inode:    inode,
		Blocking: true,
		Trigger:  pb.FsyncRequest_SYNC_TRIGGER_CLIENT_REQUEST,
	}
	for fs.cache.WouldDirtyOverflow(addedBytes) {
		if fs.cache.GetDirtyBytes() > 0 {
			if err := fs.FlushDirty(ctx); err != nil {
				return fs.grpcErrorToStatus(ctx, "Write.Flush", err)
			}
			if !fs.cache.WouldDirtyOverflow(addedBytes) {
				return fuse.OK
			}
		}
		beforeUnstable := fs.cache.GetUnstableBytes()
		if beforeUnstable == 0 {
			return fuse.OK
		}
		fsyncResponse, fsyncError := grpcutil.Retry(ctx, func(ctx context.Context) (*pb.FsyncResponse, error) {
			return fs.client.Fsync(ctx, request)
		})
		if fsyncError != nil {
			return fs.grpcErrorToStatus(ctx, "Write.Fsync", fsyncError)
		}
		if fsyncResponse.GetError() == int32(syscall.ENOENT) {
			fs.discardDeletedInode(inode)
			return fuse.ENOENT
		}
		if fsyncResponse.GetError() != 0 {
			return fuse.Status(fsyncResponse.GetError())
		}
		promoted := fs.observeWriteVerifier(ctx, fsyncResponse.GetWriteVerifier(), fsyncResponse.GetDurableWriteToken())
		if !promoted && fs.cache.GetUnstableBytes() >= beforeUnstable {
			return fuse.OK
		}
	}
	return fuse.OK
}

// FlushDirty flushes all locally-buffered dirty inodes in NodeCache to the
// controller via WriteFile without issuing a durability Fsync RPC.
func (fs *ObjectFS) FlushDirty(ctx context.Context) error {
	if fs.cache == nil {
		return nil
	}
	entries := fs.cache.GetDirtyEntries()
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := fs.flushInodeToController(ctx, entry.Inode)
		if errors.Is(err, syscall.ENOENT) {
			scoped.Log(ctx).V(2).Info("skipping deleted inode during dirty flush", "inode", entry.Inode)
			continue
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (fs *ObjectFS) Flush(ctx context.Context, input *fuse.FlushIn) fuse.Status {
	ctx, cancelFunc := fs.makeSyncContext(ctx)
	defer cancelFunc()

	if err := fs.flushInodeToController(ctx, input.NodeId); err != nil {
		return fs.grpcErrorToStatus(ctx, "Flush", err)
	}
	return fuse.OK
}

func (fs *ObjectFS) Fsync(ctx context.Context, input *fuse.FsyncIn) fuse.Status {
	ctx, cancelFunc := fs.makeSyncContext(ctx)
	defer cancelFunc()

	unlock := fs.lockInodeSync(input.NodeId)
	defer unlock()

	request := &pb.FsyncRequest{
		VolumeId: fs.volumeID,
		Inode:    input.NodeId,
		Blocking: true,
		Trigger:  pb.FsyncRequest_SYNC_TRIGGER_CLIENT_REQUEST,
	}

	for {
		if err := fs.flushInodeToControllerLocked(ctx, input.NodeId); err != nil {
			if errors.Is(err, syscall.ENOENT) {
				return fuse.ENOENT
			}
			return fs.grpcErrorToStatus(ctx, "Fsync", err)
		}

		response, err := grpcutil.Retry(ctx, func(ctx context.Context) (*pb.FsyncResponse, error) {
			return fs.client.Fsync(ctx, request)
		})
		if err != nil {
			return fs.grpcErrorToStatus(ctx, "Fsync", err)
		}
		if response.GetError() == int32(syscall.ENOENT) {
			fs.discardDeletedInode(input.NodeId)
			return fuse.ENOENT
		}
		if response.GetError() != 0 {
			return fuse.Status(response.GetError())
		}

		fs.observeWriteVerifier(ctx, response.GetWriteVerifier(), response.GetDurableWriteToken())

		if fs.cache == nil || (!fs.cache.IsInodeDirty(input.NodeId) && !fs.cache.HasUnstableChunks(input.NodeId)) {
			return fuse.OK
		}
		if err := ctx.Err(); err != nil {
			return fs.grpcErrorToStatus(ctx, "Fsync", err)
		}
	}
}

// FsyncDir enforces a whole-volume durability barrier by issuing a blocking
// Fsync RPC for the directory inode. On the controller, blocking Fsync seals
// any open local pack, waits for the volume's latest WAL commit to reach its
// durability level, and waits for pending BLOB_DURABILITY_LOCAL pack uploads,
// so FsyncDir can be as slow as a file fsync and therefore uses the fsync
// deadline.
//
// FsyncDir intentionally does not advance NodeCache known positions on the
// directory inode: the RPC does not refresh local dentries, so recording the
// volume's stream position here could suppress watch invalidations for remote
// directory mutations.
func (fs *ObjectFS) FsyncDir(ctx context.Context, input *fuse.FsyncIn) fuse.Status {
	ctx, cancelFunc := fs.makeSyncContext(ctx)
	defer cancelFunc()

	request := &pb.FsyncRequest{
		VolumeId: fs.volumeID,
		Inode:    input.NodeId,
		Blocking: true,
		Trigger:  pb.FsyncRequest_SYNC_TRIGGER_CLIENT_REQUEST,
	}
	response, err := grpcutil.Retry(ctx, func(ctx context.Context) (*pb.FsyncResponse, error) {
		return fs.client.Fsync(ctx, request)
	})
	if err != nil {
		return fs.grpcErrorToStatus(ctx, "FsyncDir", err)
	}
	if response.GetError() != 0 {
		return fuse.Status(response.GetError())
	}
	fs.observeWriteVerifier(ctx, response.GetWriteVerifier(), response.GetDurableWriteToken())
	return fuse.OK
}

func (fs *ObjectFS) Release(ctx context.Context, input *fuse.ReleaseIn) {
	fh := input.Fh
	fs.prefetchMu.Lock()
	if handle, ok := fs.activePrefetches[fh]; ok {
		handle.cancel()
		delete(fs.activePrefetches, fh)
	}
	delete(fs.lastReadChunk, fh)
	delete(fs.furthestPrefetched, fh)
	fs.prefetchMu.Unlock()

	ctx, cancelFunc := fs.makeContext(ctx)
	defer cancelFunc()

	request := &pb.ReleaseRequest{
		VolumeId: fs.volumeID,
		Inode:    input.NodeId,
		Fh:       input.Fh,
	}
	resp, err := grpcutil.Retry(ctx, func(ctx context.Context) (*pb.ReleaseResponse, error) {
		return fs.client.Release(ctx, request)
	})
	if err != nil {
		fs.logRPCError(ctx, "Release", err)
		scoped.Log(ctx).Info("Release RPC failed", "inode", input.NodeId, "fh", input.Fh, "err", err)
	} else if resp.GetError() != 0 {
		scoped.Log(ctx).Info("Release returned error", "errno", resp.GetError(), "inode", input.NodeId, "fh", input.Fh)
	} else if fs.isUnlinkedInode(input.NodeId) {
		fs.pruneIfDeleted(ctx, input.NodeId)
	}
}

func (fs *ObjectFS) StatFs(ctx context.Context, input *fuse.InHeader, out *fuse.StatfsOut) fuse.Status {
	fs.statfsMu.Lock()
	if time.Now().Before(fs.statfsExpiry) {
		*out = fs.statfsCache
		fs.statfsMu.Unlock()
		return fuse.OK
	}
	fs.statfsMu.Unlock()

	if fs.client == nil {
		return fuse.EIO
	}

	ctx, cancelFunc := fs.makeContext(ctx)
	defer cancelFunc()

	request := &pb.GetVolumeStatsRequest{VolumeId: fs.volumeID}
	resp, err := grpcutil.Retry(ctx, func(ctx context.Context) (*pb.GetVolumeStatsResponse, error) {
		return fs.client.GetVolumeStats(ctx, request)
	})
	if err != nil {
		fs.logRPCError(ctx, "GetVolumeStats", err)
		return fuse.EIO
	}
	if resp.GetError() != 0 {
		return fuse.EIO
	}

	const blockSize = 4096
	var total, avail uint64
	if resp.GetTotalBytes() > 0 {
		total = uint64(resp.GetTotalBytes())
	}
	if resp.GetAvailableBytes() > 0 {
		avail = uint64(resp.GetAvailableBytes())
	}
	var files, ffree uint64
	if resp.GetTotalInodes() > 0 {
		files = uint64(resp.GetTotalInodes())
	}
	if resp.GetFreeInodes() > 0 {
		ffree = uint64(resp.GetFreeInodes())
	}

	res := fuse.StatfsOut{
		Blocks:  total / blockSize,
		Bfree:   avail / blockSize,
		Bavail:  avail / blockSize,
		Bsize:   blockSize,
		Frsize:  blockSize,
		Files:   files,
		Ffree:   ffree,
		NameLen: 255,
	}

	ttl := fs.statfsTTL
	if ttl <= 0 {
		ttl = time.Second
	}

	fs.statfsMu.Lock()
	fs.statfsCache = res
	fs.statfsExpiry = time.Now().Add(ttl)
	fs.statfsMu.Unlock()

	*out = res
	return fuse.OK
}

func (fs *ObjectFS) Access(ctx context.Context, input *fuse.AccessIn) fuse.Status {
	return fuse.OK
}

type notifyEvent struct {
	Op     string // "inode", "entry", "delete"
	Inode  uint64
	Parent uint64
	Child  uint64
	Name   string
	Off    int64
	Length int64
}

func (fs *ObjectFS) notifyInode(ctx context.Context, ino uint64, off, length int64) {
	if fs.notifyHook != nil {
		fs.notifyHook(notifyEvent{Op: "inode", Inode: ino, Off: off, Length: length})
	}
	if conn := fs.conn.Load(); conn != nil && conn.Notify() != nil {
		if st := conn.Notify().InvalInode(ino, off, length); !st.Ok() {
			if st == fuse.ENOENT {
				scoped.Log(ctx).V(4).Info("InodeNotify returned ENOENT (kernel does not cache inode)", "inode", ino, "offset", off, "length", length)
			} else {
				scoped.Log(ctx).V(2).Info("InodeNotify returned status", "inode", ino, "offset", off, "length", length, "status", st)
			}
		}
	}
}

func (fs *ObjectFS) notifyEntry(ctx context.Context, parent uint64, name string) {
	if fs.notifyHook != nil {
		fs.notifyHook(notifyEvent{Op: "entry", Parent: parent, Name: name})
	}
	if conn := fs.conn.Load(); conn != nil && conn.Notify() != nil {
		if st := conn.Notify().InvalEntry(parent, name); !st.Ok() {
			if st == fuse.ENOENT {
				scoped.Log(ctx).V(4).Info("EntryNotify returned ENOENT (kernel does not cache entry)", "parent", parent, "name", name)
			} else {
				scoped.Log(ctx).V(2).Info("EntryNotify returned status", "parent", parent, "name", name, "status", st)
			}
		}
	}
}

func (fs *ObjectFS) notifyDelete(ctx context.Context, parent, child uint64, name string) {
	if fs.notifyHook != nil {
		fs.notifyHook(notifyEvent{Op: "delete", Parent: parent, Child: child, Name: name})
	}
	if conn := fs.conn.Load(); conn != nil && conn.Notify() != nil {
		if st := conn.Notify().Delete(parent, child, name); !st.Ok() {
			if st == fuse.ENOENT {
				scoped.Log(ctx).V(4).Info("DeleteNotify returned ENOENT (kernel does not cache entry)", "parent", parent, "child", child, "name", name)
			} else {
				scoped.Log(ctx).V(2).Info("DeleteNotify returned status", "parent", parent, "child", child, "name", name, "status", st)
			}
		}
	}
}

func handleWatchEvent(ctx context.Context, ev *pb.WatchVolumeResponse, cache *NodeCache, fs []*ObjectFS) {
	if ev == nil {
		return
	}
	if verifier := ev.GetWriteVerifier(); verifier != 0 && cache != nil {
		promoted, confirmedInodes := cache.ObserveWriteVerifier(verifier, ev.GetDurableWriteToken())
		if len(confirmedInodes) > 0 {
			for _, filesystem := range fs {
				if filesystem != nil && filesystem.diskCache != nil {
					for _, confirmedInode := range confirmedInodes {
						cache.EvictIfClean(confirmedInode)
					}
					break
				}
			}
		}
		if promoted {
			scoped.Log(ctx).Info("controller write verifier changed on watch; replaying promoted dirty chunks", "verifier", verifier)
			for _, filesystem := range fs {
				if filesystem != nil && filesystem.client != nil {
					go filesystem.replayPromotedDirty(ctx)
					break
				}
			}
		}
	}
	if ev.GetEventType() == pb.WatchEventType_EVENT_CHECKPOINT_REQUEST || ev.GetEventType() == pb.WatchEventType_EVENT_BOOKMARK {
		return
	}
	if ev.GetEventType() == pb.WatchEventType_EVENT_RESTORED {
		if cache != nil {
			cache.ResetKnownPositions()
			cache.DiscardAllUnstable()
			cache.InvalidateAllClean()
		}
		for _, filesystem := range fs {
			if filesystem != nil {
				filesystem.invalidateAllManifests()
				filesystem.clearInodeAttrs()
				filesystem.SweepInvalidateAll(ctx)
			}
		}
		return
	}
	ino := ev.GetInode()
	isDirty := ino != 0 && cache != nil && cache.IsInodeDirty(ino)

	eventPos := ev.GetStreamPosition()
	var targets []uint64
	if ino != 0 {
		targets = append(targets, ino)
	}
	if parent := ev.GetParentInode(); parent != 0 {
		targets = append(targets, parent)
	}
	if oldParent := ev.GetOldParentInode(); oldParent != 0 {
		targets = append(targets, oldParent)
	}

	skip := false
	if cache != nil && eventPos > 0 && len(targets) > 0 {
		allKnown := true
		for _, target := range targets {
			if eventPos > cache.KnownPosition(target) {
				allKnown = false
				break
			}
		}
		skip = allKnown
	}

	scoped.Log(ctx).V(4).Info("handleWatchEvent",
		"eventType", ev.GetEventType(),
		"inode", ino,
		"parent", ev.GetParentInode(),
		"name", ev.GetName(),
		"oldParent", ev.GetOldParentInode(),
		"oldName", ev.GetOldName(),
		"position", eventPos,
		"dirtySkip", isDirty,
		"posSkip", skip,
	)

	for _, f := range fs {
		if f == nil {
			continue
		}
		if ino != 0 {
			f.removeInodeAttr(ino)
		}
		if ev.GetEventType() == pb.WatchEventType_EVENT_RENAMED {
			if oldParent := ev.GetOldParentInode(); oldParent != 0 {
				f.removeInodeAttr(oldParent)
			}
			if parent := ev.GetParentInode(); parent != 0 {
				f.removeInodeAttr(parent)
			}
		}
	}

	// Skip notifications for inodes the local cache holds dirty (the local writer wins locally; the #222/#263 rules)
	// or when event.position <= KnownPosition(ino) for every inode the event targets.
	if isDirty && ev.GetEventType() == pb.WatchEventType_EVENT_DELETED {
		for _, f := range fs {
			if f != nil {
				f.markUnlinkedInode(ino)
			}
		}
	}
	if isDirty || skip {
		return
	}

	if ino != 0 {
		if cache != nil {
			cache.InvalidateIfNotDirty(ino)
			if ev.GetEventType() == pb.WatchEventType_EVENT_DELETED && cache.HasUnstableChunks(ino) {
				for _, filesystem := range fs {
					if filesystem != nil && filesystem.client != nil {
						go func(target *ObjectFS) {
							pruneCtx, cancel := target.makeContext(ctx)
							defer cancel()
							target.pruneIfDeleted(pruneCtx, ino)
						}(filesystem)
						break
					}
				}
			}
		}
		for _, f := range fs {
			if f != nil {
				f.invalidateManifest(ino)
			}
		}
	}

	for _, f := range fs {
		if f == nil {
			continue
		}
		switch ev.GetEventType() {
		case pb.WatchEventType_EVENT_MODIFIED:
			if ino != 0 {
				f.notifyInode(ctx, ino, 0, -1)
			}
		case pb.WatchEventType_EVENT_CREATED:
			if parent := ev.GetParentInode(); parent != 0 && ev.GetName() != "" {
				f.notifyEntry(ctx, parent, ev.GetName())
			}
		case pb.WatchEventType_EVENT_DELETED:
			if parent := ev.GetParentInode(); parent != 0 && ev.GetName() != "" {
				if ino != 0 {
					f.notifyDelete(ctx, parent, ino, ev.GetName())
				} else {
					f.notifyEntry(ctx, parent, ev.GetName())
				}
			}
		case pb.WatchEventType_EVENT_RENAMED:
			oldParent := ev.GetOldParentInode()
			oldName := ev.GetOldName()
			newParent := ev.GetParentInode()
			newName := ev.GetName()

			if oldParent != 0 && oldName != "" {
				f.notifyEntry(ctx, oldParent, oldName)
				f.notifyInode(ctx, oldParent, -1, 0)
			}
			if newParent != 0 && newName != "" {
				f.notifyEntry(ctx, newParent, newName)
				if newParent != oldParent {
					f.notifyInode(ctx, newParent, -1, 0)
				}
			}
		}
	}

	if cache != nil && eventPos > 0 {
		for _, target := range targets {
			cache.RecordPosition(target, eventPos)
		}
	}
}

func StartWatcher(ctx context.Context, client pb.ObjectFSControllerClient, volumeID, nodeID string, consistency pb.ConsistencyMode, cache *NodeCache, fs ...*ObjectFS) {
	go func() {
		defer func() {
			for _, f := range fs {
				if f != nil {
					f.SetWatcherConnected(false)
				}
			}
		}()

		backoff := 100 * time.Millisecond
		maxBackoff := 1 * time.Second
		hasDisconnected := false
		var disconnectTime time.Time
		loggedLongGap := false

		for {
			select {
			case <-ctx.Done():
				return
			default:
			}

			stream, err := client.WatchVolume(ctx, &pb.WatchVolumeRequest{
				VolumeId:        volumeID,
				NodeId:          nodeID,
				ConsistencyMode: consistency,
			})
			var firstEvent *pb.WatchVolumeResponse
			if err == nil {
				// Connected now means the first message has arrived, and against a controller
				// from before this change that is the first real event, so on an idle volume
				// the watcher stays disconnected until something changes.
				firstEvent, err = stream.Recv()
			}
			if err != nil {
				if !hasDisconnected {
					hasDisconnected = true
					disconnectTime = time.Now()
					loggedLongGap = false
				}
				for _, f := range fs {
					if f != nil {
						f.SetWatcherConnected(false)
					}
				}
				gap := time.Since(disconnectTime)
				if gap >= LongWatcherGapThreshold && !loggedLongGap {
					scoped.Log(ctx).Info("WatchVolume disconnected", "node", nodeID, "gap", gap.Round(time.Millisecond), "threshold", LongWatcherGapThreshold)
					loggedLongGap = true
				}
				scoped.Log(ctx).V(2).Info("WatchVolume dial error", "node", nodeID, "err", err, "backoff", backoff)
				select {
				case <-ctx.Done():
					return
				case <-time.After(backoff):
				}
				backoff *= 2
				if backoff > maxBackoff {
					backoff = maxBackoff
				}
				continue
			}

			scoped.Log(ctx).V(2).Info("WatchVolume subscription established", "node", nodeID)
			if hasDisconnected {
				totalGap := time.Since(disconnectTime)
				scoped.Log(ctx).V(2).Info("WatchVolume reconnected; invalidating clean cache and manifests", "node", nodeID, "totalGap", totalGap.Round(time.Millisecond))
				if cache != nil {
					cache.ResetKnownPositions()
					cache.InvalidateAllClean()
				}
				for _, f := range fs {
					if f != nil {
						f.invalidateAllManifests()
						f.clearInodeAttrs()
						f.SweepRevalidateInodes(ctx)
					}
				}
				hasDisconnected = false
				loggedLongGap = false
			}
			for _, f := range fs {
				if f != nil {
					f.SetWatcherConnected(true)
				}
			}
			backoff = 100 * time.Millisecond

			handleWatchEvent(ctx, firstEvent, cache, fs)

			for {
				ev, err := stream.Recv()
				if err != nil {
					if !hasDisconnected {
						hasDisconnected = true
						disconnectTime = time.Now()
						loggedLongGap = false
					}
					for _, f := range fs {
						if f != nil {
							f.SetWatcherConnected(false)
						}
					}
					scoped.Log(ctx).V(2).Info("WatchVolume stream error", "node", nodeID, "err", err, "backoff", backoff)
					break
				}
				handleWatchEvent(ctx, ev, cache, fs)
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(backoff):
			}
		}
	}()
}
