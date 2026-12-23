# ObjectFS Architecture & Design

> **Project:** objectfs

This document describes the design, architecture, metadata management, storage layout, caching mechanisms, and future roadmap for **ObjectFS** in the `in-cluster-storage` project.

---

## Overview

**ObjectFS** is a high-performance, POSIX-like distributed filesystem engineered to run natively on Kubernetes clusters. The ultimate source of truth and persistent backing store for ObjectFS is cloud object storage (such as Google Cloud Storage or Amazon S3).

ObjectFS is built around the fundamental architectural principle of **splitting metadata storage from object payload storage**:
1. **Metadata Layer:** Tracks the hierarchical directory tree, file inodes, attributes, permissions, and timestamps. Metadata updates are recorded in an append-only change-log using a **stream** ([`docs/streams.md`](streams.md)) for low-latency persistence, combined with periodic immutable **EROFS** snapshots to avoid long replay times during recovery.
2. **Object/Blob Layer:** Stores file contents as deduplicated, immutable content-addressable blobs identified by their SHA-256 digests. ObjectFS adopts a storage strategy inspired by **Git**: large files are written as standalone loose blobs, while smaller files are aggregated into indexed packfiles (`.pack`) to eliminate small-object metadata overhead and API throttling in cloud object storage.

Mounting on Kubernetes worker nodes is currently handled via a user-space **FUSE** driver (`go-fuse`) that communicates with a cluster controller service. ObjectFS provides near-instant volume readiness, intelligent local node caching, push-based invalidations, and high-throughput data access without requiring cloud storage credentials to be distributed to worker nodes.

For deployment and installation instructions with real object storage (GCS/S3) and persistent WAL/metadata storage, see the [Installation Guide](install.md). For rolling upgrades, disaster recovery, key rotation, and production OpenTelemetry observability, see [Operations & Runbooks](#operations--runbooks).

---

## Architectural Design

```
+-----------------------------------------------------------------------------------------+
|                                    Kubernetes Node                                      |
|                                                                                         |
|  +--------------------+         POSIX Syscalls (read, write, lookup, mkdir, etc.)       |
|  | Application Pod    | -------------------------------------------------------------+  |
|  | (Standard Workload)|                                                              |  |
|  +--------------------+                                                              |  |
|                                                                                      |  |
|  +--------------------------------------------------------------------------------+  |  |
|  | Node CSI Driver & FUSE Client (objectfs-node-daemon)                           |  |  |
|  |                                                                                |  |  |
|  |  +-----------------------------+        +-----------------------------------+  |  |  |
|  |  | Inode / Path Mapper         |        | Local Node Cache (NodeCache)      |<-+  |  |
|  |  +-----------------------------+        | (In-Memory + Dirty Write Buffers) |     |  |
|  |                 |                       +-----------------------------------+     |  |
|  +-----------------|-----------------------------------------|-----------------------+  |
|                    | (gRPC: Lookup, GetAttr, Read, Write)     |                          |
|                    v                                         | (WatchVolume Stream)     |
|  +-----------------------------------------------------------v-----------------------+  |
|  | Enlightened App / CAS Socket (TODO): /.in-cluster-storage/api (SCM_RIGHTS FD)    |  |
+-----------------------------------------------------------------------------------------+
                                     |
                                     | Bidirectional gRPC
                                     v
+-----------------------------------------------------------------------------------------+
|                       Central Cluster Service (objectfs-controller)                     |
|                                                                                         |
|  +-----------------------------------------------------------------------------------+  |
|  | In-Memory Volume State & Metadata Engine                                          |  |
|  |  - Active Directory Tree & Inode Allocator                                        |  |
|  |  - EventBroadcaster (Push Invalidation to Node Watchers)                          |  |
|  +-----------------------------------------------------------------------------------+  |
|         |                                                       |                       |
|         | 1. Metadata Change-Log                                | 2. Blob Management    |
|         v                                                       v                       |
|  +------------------------------+             +--------------------------------------+  |
|  | Streams Layer (docs/streams) |             | Content-Addressable Blob Store       |  |
|  | (Append-Only WAL Engine)     |             | (Loose Blobs & Git-style Packfiles)  |  |
|  +------------------------------+             +--------------------------------------+  |
+-----------------|-----------------------------------------------|-----------------------+
                  |                                               |
                  | Flush / Commit                                | Put / Get / Range
                  v                                               v
+-----------------------------------------------------------------------------------------+
|                             Cloud Object Storage (GCS / S3)                             |
|                                                                                         |
|  Metadata (Snapshots & WAL):                                                            |
|    volumes/<volID>/meta/<stream_seq, 20 digits>.erofs (Immutable EROFS snapshot projection) |
|    volumes/<volID>/volumeinfo.json                    (Per-volume catalogue metadata)       |
|    streams/wal/segments/<first_pos>-<last_pos>.wal    (Streamserver log segments)           |
|                                                                                         |
|  Data Blobs:                                                                            |
|    blobs/<sha256>                                (Standalone loose blob for > 64MB)     |
|    packs/<volume>/<time>-<time>-<hash>.pack      (Packed small/medium blobs + index)    |
+-----------------------------------------------------------------------------------------+
```

### Key Components

1. **Central Controller Service (`objectfs-controller`, `pkg/objectfs/controller`):**
   - Runs as a central service or `StatefulSet` in the Kubernetes cluster.
   - Owns the single authoritative view of each volume (`Inode`, `DirEntry`, `FileChunk`, `XAttr`, and blob references), backed by a local disk metadata index (`--metadata-dir`) with a bounded in-memory hot cache, the WAL change-log stream, and periodic snapshots.
   - Manages credentials to backend cloud object storage (GCS/S3), isolating sensitive storage secrets from worker nodes.
   - Manages local packfiles, pack uploads to object storage according to each volume's `blob-durability` mode, and periodic consolidation of active volume states into snapshots.
   - Hosts an `EventBroadcaster` that transmits live filesystem events (`EVENT_CREATED`, `EVENT_MODIFIED`, `EVENT_DELETED`, `EVENT_RENAMED`) over `WatchVolume` gRPC streams to connected node daemons.

2. **Node CSI Driver & FUSE Client (`objectfs-node-daemon`, `pkg/objectfs/fuse`):**
   - Deployed as a `DaemonSet` on every Kubernetes node.
   - Implements the CSI node interface (`NodePublishVolume`, `NodeUnpublishVolume`) and mounts a POSIX filesystem at the pod volume path via `go-fuse` (or OverlayFS in `exclusive-local` mode).
   - Buffers dirty file writes in memory (`NodeCache`) and caches verified content-addressed blobs on node-local scratch disk (`DiskBlobCache`, LRU-evicted).
   - Subscribes to the controller's `WatchVolume` notification stream to proactively invalidate cached node attributes, directory entries, and file blocks upon remote mutations (and fully invalidates clean read caches on watch reconnect).

3. **Metadata Change-Log & Stream Integration (`pkg/wal`, `docs/streams.md`):**
   - Serves as the write-ahead log for all filesystem mutations (file creations, writes, truncates, renames, unlinks).
   - Enables fast multi-tier acknowledgements (`Local`, `Witness`, `Permanent`) for write operations before large EROFS snapshot generation.

4. **Content-Addressable Blob Storage (`pkg/objectfs/blob`):**
   - Handles storage, compression, and retrieval of file contents addressed exclusively by their cryptographic hash (SHA-256).
   - Partitions blobs into standalone loose objects (for files > 64MB) and consolidated packfiles (for files <= 64MB).

5. **Cloud Object Storage Backend (`pkg/objectstore`):**
   - Pluggable storage abstraction supporting Google Cloud Storage (GCS), Amazon S3, local filesystem emulation, and in-memory test backends.

---

## Mount Modes: Standard FUSE vs. Exclusive-Local

ObjectFS supports two distinct mount modes, selected via the `mode` parameter in the volume context (StorageClass parameters or CSI volume attributes):

1. **Standard FUSE Mode (`mode: fuse`, default):**
   - Workloads interact with the volume through a user-space FUSE driver (`go-fuse`).
   - Supports multi-node concurrent access (`ReadWriteMany` / `ReadWriteOnce`).
   - Read and write operations issue per-operation RPCs to the controller or interact with the local in-memory/disk cache, with remote writes invalidated proactively via `WatchVolume` event streams.
   - **FUSE Mount Descriptor Holder (`objectfs-fuse-holder`):** To keep active FUSE mounts alive across node daemon restarts, crashes, or rolling upgrades, mounts are performed by a dedicated `objectfs-fuse-holder` DaemonSet. The holder opens `/dev/fuse`, executes the privileged mount syscall, and passes the open file descriptor to the node daemon over a Unix domain socket (`SCM_RIGHTS`). The daemon then serves filesystem requests on the descriptor using go-fuse's `/dev/fd/N` mountpoint interface. Because both processes hold open descriptors to the connection, node daemon restarts or upgrades do not tear down kernel FUSE connections, allowing pending filesystem requests to queue safely in the kernel until the daemon resumes serving.

     On Linux 6.9+, fresh mounts negotiate `FUSE_HAS_RESEND` during `FUSE_INIT`, and a re-attaching daemon sends `FUSE_NOTIFY_RESEND` once so requests the previous daemon had already read but not answered are replayed by the kernel instead of hanging. Resent requests are handled by the ordinary FUSE handlers: reads, lookups, and offset-based writes are idempotent, whereas `create`, `mkdir`, `unlink`, and `rename` may already have been applied before the crash and can then return `EEXIST` or `ENOENT` to the one caller that was mid-call. On older kernels, `FUSE_HAS_RESEND` is not negotiated and in-flight requests from a crash are not replayed.

     This holder pattern also generalizes: because the holder does all the
     privileged work (opening `/dev/fuse`, the mount syscall, and passing the
     descriptor over a Unix socket), the component that serves the filesystem
     needs no privileges at all. Nothing in the holder is specific to objectfs,
     so the same binary could serve any FUSE-based CSI driver, and if the
     pattern were built into CSI itself, FUSE filesystems could run unprivileged
     by default. This is an architectural direction, not something objectfs
     ships today, and objectfs keeps its own holder until the filesystem itself
     is robust.

2. **Exclusive-Local Mode (`mode: exclusive-local`):**
   - The node daemon eagerly materialises the volume from the controller into a local directory (`<cacheDir>/<volume>/lower`), mounts an **OverlayFS** filesystem into the pod with local `upper` and `work` directories, and serves I/O at local kernel filesystem speed with **no FUSE overhead and no per-operation RPCs**.
   - **Durability Contract:** Writes remain entirely local on the node until a **checkpoint**. Writes are durable **at unmount, at each checkpoint, and on request**:
     - **At unmount:** when the pod terminates, `NodeUnpublishVolume` unmounts the overlay, scans `upper/` for changes, and commits the upper layer back to the controller via ordinary RPCs (`Mkdir`, `CreateFile`, `WriteFile`, `TruncateFile`, `Unlink`, `Rmdir`, `Symlink`, `SetAttr`, and blocking `Fsync`).
     - **At each checkpoint (periodic interval):** configured via the `checkpointInterval` parameter on the `objectfs-exclusive-local` StorageClass or as a volume attribute (duration string, e.g. `checkpointInterval: "10s"`, default off). The daemon runs the upper-layer commit on a timer without unmounting; pieces written since the last checkpoint are committed, tracked via a local checkpoint manifest without mutating `lower/` or `upper/`, the overlay stays mounted, and the pod keeps running. Concurrency: the scan tolerates files changing underneath it (commits what it reads as a point-in-time prefix per file; the next checkpoint picks up the rest).
     - **On request (explicit checkpoint):** triggered via `objectfsctl checkpoint <volume>`. The controller records the request with a unique request ID, broadcasts `EVENT_CHECKPOINT_REQUEST` over the existing `WatchVolume` stream to the node daemon, the daemon commits the upper layer and acknowledges via `AckCheckpoint` with the stream position of the commit, unblocking the CLI.
     - Writes are lost only when a worker node dies before unmount can run, which is bounded by the periodic checkpoint interval; a force-deleted pod still has its volume unpublished and committed by kubelet.
     - **Explicit Hand-off & Fencing via Controller Volume Lease:** When a pod is force-deleted (`--force --grace-period=0`), kubelet on the old node continues tearing down the container and executing the final unmount checkpoint while the claim is freed. To prevent race conditions and split-brain writes during hand-off, the controller coordinates and enforces exclusive volume possession through a durable `VolumeLease` row (`name = "exclusive"`) in the shared `"meta"` SDS stream with a bounded in-memory lease TTL (default 30s):
       - **Acquire on publish:** `NodePublishVolume` calls `AcquireExclusive` (after recovering any uncommitted leftover `upper/` layer under the previous `lease_id`) before materialising the volume. Each acquisition or takeover after expiry generates a fresh opaque `lease_id` (a UUID string), which the node daemon persists in `mount.json` and attaches to every checkpoint mutation, `RenewExclusive`, and `ReleaseExclusive` RPC. If another node holds a live lease, the controller returns `codes.Aborted`, which the node daemon surfaces as a retryable CSI error so kubelet retries publish with backoff while the pod waits in `ContainerCreating`.
       - **Enforced fencing (`lease_id` + `LeaseLost`):** While an exclusive lease row exists, all 14 mutating volume RPCs (`SetAttr`, `Mkdir`, `CreateFile`, `WriteFile`, `TruncateFile`, `PunchHole`, `Unlink`, `Rmdir`, `Rename`, `Fsync`, `Symlink`, `Link`, `SetXAttr`, `RemoveXAttr`), `RenewExclusive`, and `ReleaseExclusive` require the active `lease_id` (read RPCs are never blocked). When no exclusive lease is active, only an empty `lease_id` (shared FUSE mounts) is accepted; a stale holder presenting a non-empty `lease_id` is still fenced even after a subsequent holder takes over and releases. Any mismatch returns gRPC `codes.FailedPrecondition` carrying a typed `LeaseLost` status detail (`volume_id`, `presented_lease_id`, `current_lease_id`, `holder_node_id`). On `LeaseLost`, the evicted node daemon stops its checkpoint and renewal loops and preserves any uncommitted local directory as `<volume>.lost-<timestamp>` without touching the controller's authoritative state.
       - **Renew while mounted:** The daemon periodically renews the lease well inside the lease period (every 10s) via `RenewExclusive` presenting its `lease_id`.
       - **Release after final checkpoint:** `NodeUnpublishVolume` calls `ReleaseExclusive` with its `lease_id` strictly after the final checkpoint commits to the controller, durably deleting the `VolumeLease` row from the `"meta"` stream.
       - **Lease expiry on node death:** If a node crashes or the node daemon is terminated, its lease expires automatically upon lease TTL (30s), admitting the next node to take over with a fresh `lease_id` and materialise the volume up to the last committed checkpoint while fencing the previous node's stale `lease_id`.
       - **Controller restart durability:** Because `VolumeLease` rows are persisted in the `"meta"` SDS stream, active leases and their `lease_id` survive controller restarts; on startup, the controller replays `"meta"` and grants each active lease a fresh TTL window before enforcing incoming mutations, renewals, and acquisitions.
       - **Operator visibility:** Active leases (holder node, mount ID, `lease_id`, lease expiry) can be inspected via `objectfsctl volumes describe <volume>`.
       - **Degraded Volume Hold Safety:** If a volume enters a degraded state (#316, e.g. from a terminal WAL stream error), unmount replay fails repeatedly and the daemon continues renewing the lease indefinitely to prevent another node from mounting divergent state; the lease is not released until the underlying issue is resolved or the node is destroyed.
   - **Leftover Recovery & Checkpoint Failure Safety:** A failed checkpoint never discards or purges uncommitted local state. If scanning or replay fails during `NodeUnpublishVolume`, `upper/` is kept completely intact on disk, and an error is returned so kubelet retries unpublish until durability is achieved. Furthermore, if a new pod mounts the volume on the same node after an unmount failure, `publishExclusiveLocal` detects the non-empty `upper/`, replays and commits it to the controller first, and only then wipes the directory and materialises fresh. If recovery replay fails, publish fails with an error naming the leftover directory.
   - **Resumable Eager Materialisation & Kubelet Timeout:** Kubelet imposes a default 2-minute timeout on CSI `NodePublishVolume` calls. If a large volume exceeds 2 minutes to materialise, kubelet cancels and retries `NodePublishVolume`. Materialisation is designed to be resumable: files are written to temporary files and atomically renamed upon completion. Subsequent retries inspect existing files in `lower/` and skip downloading any file whose size and modification time already match the live volume. Active progress (files and bytes completed) is logged every 5 seconds.
   - **Access Mode & Exclusivity Requirement:** Because multiple concurrent writers to the same volume in exclusive-local mode would diverge without synchronization, exclusivity is enforced through CSI access modes. Drivers advertise `SINGLE_NODE_SINGLE_WRITER` (`NodeServiceCapability_RPC_SINGLE_NODE_MULTI_WRITER`). Volumes mounted in `exclusive-local` mode **must** be claimed with `ReadWriteOncePod` (RWOP). Mounting with any other access mode is rejected with `InvalidArgument`.
   - **Using Exclusive-Local via StorageClass:** The recommended and primary way to use exclusive-local mode in Kubernetes is via the `objectfs-exclusive-local` StorageClass (`volumeBindingMode: WaitForFirstConsumer`) paired with a `ReadWriteOncePod` PersistentVolumeClaim:
     ```yaml
     apiVersion: storage.k8s.io/v1
     kind: StorageClass
     metadata:
       name: objectfs-exclusive-local
     provisioner: objectfs.labs.gke.io
     volumeBindingMode: WaitForFirstConsumer
     reclaimPolicy: Delete
     parameters:
       mode: exclusive-local
       checkpointInterval: "10s" # optional: periodic checkpoint interval (e.g. "10s", "1m", default off)
     ---
     apiVersion: v1
     kind: PersistentVolumeClaim
     metadata:
       name: my-exclusive-pvc
     spec:
       accessModes:
         - ReadWriteOncePod
       storageClassName: objectfs-exclusive-local
       resources:
         requests:
           storage: 10Gi
     ```
     Static PersistentVolumes also remain supported by specifying `mode: exclusive-local` and optional `checkpointInterval: "10s"` in `spec.csi.volumeAttributes`.
   - **Local Disk Requirements:** The worker node must have sufficient local scratch disk capacity under the daemon's cache directory (`/var/cache/objectfs/<volume>`) to store the eagerly downloaded `lower/` layer, overlay `upper/`, and `work/` trees.
   - **Metadata Preservation Semantics:**
     - **Regular Files & Directories:** Permissions (mode) and modification times (mtime) are preserved.
     - **Ownership (UID / GID):** Preserved on materialisation and during checkpoint replay.
     - **Symlinks:** Preserved across mount and checkpoint.
     - **Hard Links:** Not preserved. Materialised as independent copies, and checkpoint replay commits them as separate files.
     - **Extended Attributes (xattr):** Preserved across checkpoints and materialisation (#378). All namespaces (`user.*`, `trusted.*`, `security.*`) are scanned and carried verbatim; only OverlayFS-internal names (`trusted.overlay.*` and `user.overlay.*`) are filtered. During materialisation, pairs are applied via `unix.Lsetxattr`; if the destination kernel or security policy rejects an attribute, materialise fails with an error naming the path and attribute.
       - *Caveat (reserved names):* OverlayFS reserves `*.overlay.*` attribute names, so user xattrs matching that pattern cannot be stored on an exclusive-local volume.
       - *Caveat (copy-up on setxattr):* The overlay is mounted without `metacopy`, so setting an xattr on a lower-only file copies the entire file into the upper layer and causes the next checkpoint to re-upload its data.
     - **Special Files (FIFOs, Sockets, Device Nodes):** Not supported; skipped with a warning during materialisation and checkpoint scan.
     - **Renames:** File renames performed in the upper layer appear natively to OverlayFS as an unlink of the old path plus a creation of the new path; these are replayed as `Unlink` followed by `CreateFile` during checkpoint commit.

---

## Metadata Architecture & Management

A core strength of ObjectFS is separating metadata operations from data payloads, eliminating the high latency and eventual-consistency hazards typical of naive object-storage-backed filesystems.

### 1. The Metadata Change-Log (Stream)

Every filesystem operation that mutates state—such as `mkdir`, `create`, `write`, `truncate`, `rename`, or `unlink`—is modeled as a discrete record appended to the volume's metadata change-log.

```
+-----------------------------------------------------------------------------------+
|                            Metadata Mutation Stream                               |
|                                                                                   |
|  [Seq 101: MKDIR /models] ──> [Seq 102: CREATE /models/config.json (SHA: 0a1b...)]|
|                                                                                   |
|  ──> [Seq 103: WRITE /models/weights.bin (offset: 0, len: 4MB, SHA: 8f3e...)]     |
|                                                                                   |
|  ──> [Seq 104: RENAME /temp/out.tmp -> /models/out.final] ──> ...                 |
+-----------------------------------------------------------------------------------+
```

- **Low Latency & High Durability:** Mutations are immediately durable upon being written to the stream without waiting for full cloud object flush cycles.
- **Ordered Replay & Recovery:** If the controller crashes or restarts, the filesystem state is deterministically reconstructed by loading the last EROFS snapshot and replaying subsequent change-log records from the stream.
- **Cross-Node Event Notification:** The change-log acts as the event source driving `WatchVolume` invalidation notifications across all cluster worker nodes.

> **Partial Writes on Large Files (TODO):** An important architectural trade-off is how to handle partial writes or in-place modifications to large files (e.g. updating a 4KB block in a 100MB file). Potential approaches include:
> - **Full Copy-on-Write Rewrite:** Simple and preserves single-blob integrity, but incurs write amplification on small edits to large files.
> - **Chunked Blobs / Extent Maps:** Splitting large files into fixed-size or Content-Defined Chunking (CDC) blocks, updating only dirty chunks and indexing chunk hashes in metadata.
> - **Append-Only Delta Log:** Recording write deltas in the stream change-log and compacting them during periodic snapshot creation.

> **Note on Implementation Roadmap:** ObjectFS currently maintains volume state in memory and flushes snapshots periodically to object storage. Integrating a stream ([`docs/streams.md`](streams.md)) as the live, authoritative change-log is the primary next step for ObjectFS metadata durability and multi-writer synchronization.

### 2. SQLite Metadata Storage, In-Memory Read Cache & Write-Behind Architecture

To provide bounded memory consumption, fast indexing, and ACID transaction safety when serving millions of files and directories, ObjectFS uses an embedded metadata store configured via the controller's `--metadata-index` flag (accepts `sqlite` and `table`, defaulting to `sqlite`; `memory` is test-only and rejected by the flag) with an asynchronous write-behind applier and an in-memory LRU read cache:

1. **Relational Schema Architecture (Inodes, DirEntries & FileChunks):**
   - **`objectfs.v1alpha1.Inode`:** Stores inode metadata (`ino`, `mode`, `size`, `mtime`, `atime`, `ctime`, `uid`, `gid`, `is_dir`, `content_sha256`, `chunk_size`).
   - **`objectfs.v1alpha1.DirEntry`:** Stores directory hierarchy (`parent_ino`, `name`, `ino`, `is_dir`, `mode`), enabling sub-millisecond single-entry lookups (`WHERE parent_ino = ? AND name = ?`) and sorted range scans for directory listings (`WHERE parent_ino = ?`).
   - **`objectfs.v1alpha1.FileChunk`:** Stores content block mappings (`ino`, `index`, `sha256`, `inline_data`) for chunked files and inline data.

2. **In-Memory Read Cache & Unapplied Overlay:**
   - **Read Cache:** Inodes and directory entries are cached in memory using a thread-safe LRU cache bounded by entry count and byte capacity (defaults to 64MB, configurable via `--metadata-cache-max-bytes`). Missing rows are loaded transparently from SQLite.
   - **Write-Behind Overlay & Async Applier:** Mutations append to the authoritative Structured Data Stream (SDS) / WAL log immediately and update an in-memory unapplied overlay map for zero-latency read-your-own-writes visibility. A background applier coalesces and batches committed transactions into SQLite (`WAL` journal mode with `NORMAL` synchronous settings) without blocking client operations. Backpressure is applied if the unapplied overlay exceeds configurable limits.

3. **Multi-Tier Volume Recovery:**
   When the controller starts or recovers, volume metadata is restored using a prioritized four-step recovery hierarchy:
   - **1. Local SQLite File (`metadata.sqlite`):** If a local SQLite database exists on disk, its position is loaded immediately for fast zero-download cold starts.
   - **2. Published SQLite Snapshot:** If local state is missing (e.g. after pod relocation), the latest published SQLite snapshot is downloaded from cloud storage and restored.
   - **3. EROFS Snapshot Import:** For legacy volumes that only have EROFS snapshots, the latest EROFS snapshot image is imported into SQLite once.
   - **4. Authoritative SDS Stream Replay:** Any stream changes logged beyond the snapshot position are replayed from the SDS stream, ensuring full point-in-time recovery of in-flight and post-snapshot mutations.

4. **Snapshot Publishing & Projections:**
   - **SQLite Snapshot Publishing:** Point-in-time SQLite database snapshots are uploaded to cloud object storage using SQLite backup APIs, and a `SnapshotPointer` with format `sqlite` is logged to the stream.
   - **EROFS Snapshot Projections:** ObjectFS compiles immutable EROFS filesystem snapshots serving as SDS projections for kernel-level image mounting and Composefs integration, accompanied by `SnapshotPointer` records.

### 3. Periodic Snapshots as Structured Data Stream Projections

ObjectFS writes filesystem metadata as a Structured Data Stream (SDS) using three registered relational tables: `Inode`, `DirEntry`, and `Content`. To prevent the change-log from growing indefinitely and to provide point-in-time recovery, ObjectFS periodically compiles the filesystem hierarchy into an immutable **EROFS (Enhanced Read-Only File System)** snapshot image serving as an SDS **projection**.

#### Why EROFS as a Projection?
- **Deterministic & Compact:** EROFS is a lightweight, read-only filesystem format supported in Linux kernels (>= 5.4). It organizes inodes, directory tables, and extended attributes with minimal space overhead.
- **Composefs Alignment:** ObjectFS follows the Composefs pattern: the EROFS snapshot contains directory hierarchies, file names, sizes, modes, and timestamps, but **contains no file data blocks**.
- **Digest Association via Extended Attributes:** Inode data associations are embedded directly in EROFS xattrs:
  - `user.digest`: The SHA-256 content hash of the blob.
  - `user.sha256`: Duplicate digest xattr for broad tool compatibility.
- **Embedded Schema Registry & Stream Position:** Snapshots embed SDS metadata in extended attributes on the root directory node:
  - `trusted.sds.position`: Stream sequence position of the snapshot.
  - `trusted.sds.registry`: Serialized `sds.v1.Registry` containing all table schemas and fingerprints.
  - `trusted.sds.snapshot_time`: RFC3339Nano creation timestamp.

#### Snapshot Storage Hierarchy & Discovery
Snapshots are written to cloud object storage under the volume metadata prefix:
- `volumes/<volumeID>/meta/<stream_seq, 20 digits>.erofs` (e.g. `volumes/vol-1/meta/00000000000000000042.erofs`)
- **No `meta/latest` pointer:** Snapshots are discovered by lexicographical listing where the highest stream sequence position wins, eliminating dual-object synchronization and skew.
- **Content Flushing:** Referenced `Content` rows are flushed to the blob store during snapshot compilation, while unreferenced rows are safely discarded. Following snapshot upload, a `SnapshotPointer` framework record is appended to the SDS log.
- **Crash Recovery:** Controller memory is reconstructed on startup by mounting the latest EROFS snapshot projection, extracting its position and registry from root xattrs, and replaying subsequent records from that position using `sds.StreamReader`.

#### In-Place Snapshot Restore
In-place restore rolls a volume's active filesystem state back to that of an earlier snapshot without truncating or diverging metadata history. The restore operation appends a Restore record (`SnapshotPointer` with `restored_from` set to the target snapshot location) at the current stream head ($H+1$), restores the metadata index to the target snapshot state with its stream sequence set to $H+1$, ensures monotonic inode numbering across the restore, and immediately publishes a fresh index snapshot at $H+1$. Because the restore advances the stream head monotonically rather than rewriting or truncating prior stream records, metadata history remains linear, earlier snapshots remain valid and restorable, and recovery deterministically reconstructs the post-restore volume state across controller restarts.

---

## Content-Addressable Blob Storage & Packfiles

ObjectFS stores all file data as content-addressable blobs. Content addressing provides automatic cross-file and cross-volume **data deduplication**: identical files or identical chunks uploaded across multiple containers share the same underlying storage.

### Git-Inspired Storage Model: Loose Blobs vs. Packfiles

In cloud object storage, storing millions of individual small objects introduces severe performance degradation due to API call overhead, rate-limiting, and cost amplification. ObjectFS resolves this using a model inspired by Git:

```
                                  File Write Request
                                          │
                         Is Blob Size > 64 MB (Large Threshold)?
                                   /              \
                            YES   /                \   NO
                                 /                  \
                                v                    v
                    [ Standalone Loose Blob ]   [ Aggregate into Packfile ]
                    blobs/<sha256>              packs/<volume>/<time>-<time>-<hash>.pack
```

1. **Standalone Loose Blobs (Large Files > 64MB):**
   - Stored directly as individual objects keyed by `blobs/<sha256>`.
   - Allows direct streaming, HTTP range queries, and signed cloud redirect URLs for high-throughput parallel reads.
2. **Packfiles (Small & Medium Files <= 64MB):**
   - Batched into a consolidated `.pack` file containing multiple blobs.
   - Named `packs/<volume>/<time>-<time>-<hash>.pack`, where `<time>` is the zero-padded Unix-nanosecond seal timestamp (repeated as start and end of the pack's time range) and `<hash>` is the SHA-256 hex digest of the packfile contents.
   - Older packfiles written under `blobs/` remain readable because index refresh lists both `packs/` and `blobs/`.
   - Contains a sorted index table enabling $O(\log N)$ binary search lookup without reading data payloads.

### Binary Wire & File Formats (`OBJB`)

All loose blob files and packfiles share the `OBJB` binary format (big-endian integer fields).

#### 1. File Base Header (8 Bytes)
```
+--------------------+-------------------+--------------------+--------------------+
|    Magic (4B)      |   Version (1B)    |   FileType (1B)    |   Reserved (2B)    |
|   0x4F424A42       |       0x01        |  1 (Blob) / 2 (Pack|       0x0000       |
+--------------------+-------------------+--------------------+--------------------+
```

#### 2. Standalone Loose Blob Format (64-Byte Header + Payload)
```
+-----------------------------------------------------------------------------------+
| Base Header (8B) | Encoding (4B) | FinalLength (8B) | SHA256 (32B) | Reserved (12B)|
+-----------------------------------------------------------------------------------+
|                                 Data Payload                                      |
+-----------------------------------------------------------------------------------+
```
- **Encoding:** `0 = Raw Uncompressed`, `1 = zlib Compressed`, `2 = Chunked`.

#### 3. Packfile Format (`.pack`)
```
+-----------------------------------------------------------------------------------+
| Base Header (8B) | Slots S (4B) | Used N (4B) | Flags (4B) | Reserved (12B)       |
+-----------------------------------------------------------------------------------+
| Table: S Fixed-Size Slots (S * 48 Bytes)                                          |
| First N sorted by SHA256, remaining S - N zeroed:                                 |
| [ SHA256 (32B) | Start (4B) | StoredLength (4B) | FinalLength (4B) | Encoding (4B)|
| ...                                                                               |
+-----------------------------------------------------------------------------------+
| Data Payload Section (Blob Items in arrival order)                                |
|   +-----------------------------------------------------------------------------+ |
|   | Item 0: Encoding (4B) | FinalLen (4B) | Reserved (8B) | Payload Data ...    | |
|   +-----------------------------------------------------------------------------+ |
|   | Item 1: Encoding (4B) | FinalLen (4B) | Reserved (8B) | Payload Data ...    | |
|   +-----------------------------------------------------------------------------+ |
+-----------------------------------------------------------------------------------+
```

- **Explicit Lengths & Reserved Slots (v2):** Packfile format version 2 decouples data payload order from table order. The pack reserves $S$ fixed-size slots up front (default $S = 1024$), with the first $N$ slots sorted by SHA-256 for $O(\log N)$ binary search and remaining slots zeroed. Each slot explicitly records `start`, `stored_length`, `final_length`, and `encoding`. Readers binary-search the first $N$ entries and range-read `[start, start+stored_length)` to retrieve the payload directly, sizing decode buffers and selecting the decoder without touching the item header. The 16-byte item header precedes each payload on disk so items remain self-describing for disaster recovery. Data items are written in arrival order rather than SHA-256 order, enabling packs to be built incrementally. Bit 0 of `Flags` marks a pack as sealed (`0x00000001`). Per-item compression is adaptive: payloads are stored compressed only when compression saves at least 10% in size; incompressible or already-compressed media (audio, video, images, archives) is stored as raw binary to eliminate decompression CPU.

Packfiles written in format version 1 (`OBJB` version byte `0x01`, with $N$ sorted hashes and $(N+1)$ offset deltas) remain supported and readable forever without requiring rewrites or migrations of existing packs; the version byte in the 8-byte base header selects the appropriate parser.

---

## Mounting, Client Architecture & Caching

### 1. FUSE Filesystem Driver (`pkg/objectfs/fuse`)
The node daemon mounts ObjectFS volumes into container pod paths using `go-fuse`. The driver maps POSIX operations to gRPC calls against the authoritative controller, with local read caching and write buffering:
- `Lookup` / `GetAttr` -> Retrieves inode attributes from the controller or local cache.
- `ReadDir` / `ReadDirPlus` -> Enumerates directory contents with populated inode attributes.
- `Read` -> Serves dirty bytes from `NodeCache`, or clean bytes from the kernel page cache, `DiskBlobCache`, or the controller.
- `Write` -> Buffers file writes locally in `NodeCache` (coalescing contiguous dirty chunks into runs) and flushes them to the controller via `WriteFile` before conflicting controller operations, on `Flush`/`close(2)`, under dirty-cache pressure, or on `Fsync`.
- `Flush` -> Pushes the inode's locally-buffered writes to the controller without waiting for S3/GCS blob upload durability (under `blob-durability: local` or `none`).
- `Fsync` / `FsyncDir` -> Flushes remaining locally-buffered writes and issues a blocking controller `Fsync` durability barrier.

### 2. Local Caching & Scratch Storage (`NodeCache` & `DiskBlobCache`)
Each node daemon and controller maintains local caching backed by memory and dedicated scratch disk storage:
- **Persistent On-Disk Blob Cache (`DiskBlobCache`):** Verified content-addressed blobs are stored in a node-local scratch disk directory (`--cache-dir`, default `/var/cache/objectfs`, sized via `--disk-cache-size-mb`, default 10 GiB) backed by a local SQLite index (`index.db`) in WAL mode. In Kubernetes deployments, `--cache-dir` must be mounted from a node-local `hostPath` volume so cached blobs persist across daemon restarts and pod reschedules. Eviction runs on an LRU basis to enforce the disk budget. On file `Open`, chunks are prefetched in parallel in offset order ahead of reads.
- **Read Caching & Shortcuts:** Clean chunks are served directly from the persistent on-disk blob cache and the kernel page cache without duplicating memory. Cached inodes with `xattr_count == 0` also short-circuit `GetXAttr`/`ListXAttr` locally without a controller RPC.
- **Dirty Write Buffering (`NodeCache`):** The in-memory cache holds uncommitted dirty write buffers (`--cache-size-mb`, default 128 MB) and serves local reads of dirty ranges. Buffers are marked clean as soon as `WriteFile` commits them to the controller (invalidating the inode manifest before marking chunks clean); see [FUSE/Controller Model, Flush vs. Fsync & Durability](#5-fusecontroller-model-flush-vs-fsync--durability).
- **Cache Invalidation & Kernel Notifications:** Subscribes to the controller's `WatchVolume` gRPC push notification stream. When another node modifies, renames, or deletes a file, the node daemon invalidates its local cache entries, file manifests, and pushes kernel invalidations via go-fuse (`InodeNotify`, `EntryNotify`, `DeleteNotify`). After a remote write, a process on another node that already has the file open sees the new size on its next `read(2)`, `stat`, or `open`; readers that use `sendfile`/`splice` on an existing descriptor keep the old EOF until one of those happens, because the kernel's splice path does not revalidate FUSE attributes (#274/#278). Reconnects invalidate all clean state, reset manifests, and sweep both `EntryNotify(parent, name)` for all tracked directory entries and `InodeNotify(ino, -1, 0)` over all kernel-held inodes. During a controller or watch-stream outage a node continues to serve cached data and names; it revalidates all of them (attributes, data, directory entries) as soon as the stream is re-established, so staleness is bounded by the outage length; a node resumes serving within a few seconds of the controller returning. Entry and attribute cache timeouts while healthy can be tuned via `--entry-timeout` and `--attr-timeout` (default 60s, e.g. in `objectfsctl mount`).

### 3. Security, TLS & Authentication

ObjectFS enforces network isolation, transport encryption, and role-based mutual TLS (mTLS) authentication:

1. **Network Isolation:**
   - Ingress to the controller's gRPC port (`50051`) is restricted by a Kubernetes `NetworkPolicy` strictly to pods labeled `app: objectfs-node-daemon` and `app: objectfs-admin`. All other cluster traffic to the controller is dropped at the network layer.

2. **Per-Directory Certificates & Transport Layer Security (mTLS):**
   - The controller serves gRPC over mutual TLS (`tls.RequireAndVerifyClientCert`), requiring and validating client certificates against its mounted trust bundle.
   - **Per-Directory Certificate Layout:** Every pod receives one directory per certificate it holds:
     ```
     <dir>/tls.key        private key (PEM)
     <dir>/tls.crt        certificate for that key (PEM, leaf first)
     <dir>/trust/*.crt    trust bundle: any number of PEM files; readers load all and dedupe
     ```
     - Server directory mounted at `/etc/objectfs/certs/server` (`--server-cert-dir`).
     - Client directory mounted at `/etc/objectfs/certs/client` (`--client-cert-dir`).
   - **Fail-Closed Security:** Plaintext gRPC is strictly disabled on both the controller and clients (`objectfs-node-daemon`, `objectfsctl`) unless explicitly opted into via `--insecure` (for local development). Missing or invalid certificate directories result in immediate client startup errors rather than falling back to plaintext.

3. **Client Certificate Identity & Role-Based Authorization:**
   - Client identity is derived directly from the client X.509-SVID certificate's SPIFFE URI Subject Alternative Name (SAN), formatted as `spiffe://<trust-domain>/ns/<namespace>/sa/<serviceaccount>` (default trust domain `cluster.local`, configurable via `--trust-domain`).
   - The controller verifies the trust domain and namespace and maps the Kubernetes ServiceAccount to an authorization role:
     - **`node-daemon` Role (`spiffe://<trust-domain>/ns/<namespace>/sa/objectfs-node-daemon`):** Allowed to execute filesystem, volume, blob, and CSI operations (`GetAttr`, `ReadFile`, `WriteFile`, `Fsync`, `WatchVolume`, `AckCheckpoint`, `AcquireExclusive`, `GetBlob`, `ListBlobs`, etc.). Calls to administrative methods are rejected with `PermissionDenied`.
     - **`admin` Role (`spiffe://<trust-domain>/ns/<namespace>/sa/objectfs-admin` and `spiffe://<trust-domain>/ns/<namespace>/sa/objectfs-controller`):** Allowed full access to all RPCs, including `CreateSnapshot`, `ListSnapshots`, `ListVolumes`, `Checkpoint`, and controller-to-controller meta calls.
     - **Cross-tenant / Unprivileged Certificates:** Any certificate from another trust domain, another namespace, or an unrecognized ServiceAccount receives `RoleNone` and is rejected with `PermissionDenied`; certificates without a valid single `spiffe://` URI SAN are rejected with `Unauthenticated`.

4. **`certsigner` Module & Secret Issuance:**
   - By default, `k8s/objectfs.yaml` runs a one-shot `objectfs-certsigner` Job under a dedicated `objectfs-certsigner` ServiceAccount (whose Role grants `get`/`update`/`patch` strictly scoped to the four TLS Secrets and `create` on Secrets).
   - `certsigner` generates an in-memory self-signed CA (10-year validity, private key never stored on disk or in Secrets) and 1-year SPIFFE X.509-SVID leaf certificates (with both `ServerAuth` and `ClientAuth` extended key usages).
   - It writes one Secret per workload:
     - `objectfs-controller-server` (`sa/objectfs-controller`, mounted at `/etc/objectfs/certs/server` on controller)
     - `objectfs-node-daemon-client` (`sa/objectfs-node-daemon`, mounted at `/etc/objectfs/certs/client` on node daemon; never mounts server key)
     - `objectfs-admin-client` (`sa/objectfs-admin`, mounted at `/etc/objectfs/certs/client` on admin pods; never mounted on the controller)
     - `streamserver-server` (`sa/streamserver`, for streamserver mTLS)
   - On initial deployment, node daemon pods may briefly log `secret "objectfs-node-daemon-client" not found` while the init Job completes; this is transient and resolves automatically once the Job creates the Secrets.
   - The controller logs a warning at startup and daily when within 30 days of leaf expiration.
   - **Rotation Procedure:** Re-running the `certsigner` Job updates the Secrets in place with new leaf certificates and a new CA, while carrying forward the previous CA certificate into the single `trust/ca.crt` trust bundle (carrying current and previous CA). This CA trust overlap allows controller and node daemons to verify both old and new certificates during the kubelet volume sync window without interruption or restart (no restart needed). Preserving this trust overlap is required for restart-free rotation:
     1. Delete the completed Job: `kubectl delete job objectfs-certsigner -n kube-objectfs-system`
     2. Re-apply the manifest (`kubectl apply -f k8s/objectfs.yaml`) to trigger a fresh Job run. Do not delete the Secrets, so `certsigner` can carry the previous CA forward into the trust bundle.
     Controller and node daemons pick up renewed certificates and the overlapping CA trust pool within the reload interval (60 s) without restart (no restart needed).
     3. Fallback restart path (if manual restart is desired or if Secrets were deleted, breaking CA overlap): `kubectl rollout restart statefulset objectfs-controller daemonset objectfs-node-daemon -n kube-objectfs-system`

5. **Administrative Path for `objectfsctl`:**
   - `objectfsctl` provides `--client-cert-dir` (also configurable via `OBJECTFS_CLIENT_CERT_DIR` environment variable, defaulting to `/etc/objectfs/certs/client`).
   - For administrative operations from an admin pod mounting `objectfs-admin-client` at `/etc/objectfs/certs/client`:
     ```bash
     objectfsctl --server objectfs-controller:50051 volumes list
     objectfsctl --server objectfs-controller:50051 checkpoint <volume_id>
     ```

6. **Node Privilege Separation & Unprivileged FUSE-Only Profile (`k8s-overlays/fuse-only`):**
   - `objectfs-fuse-holder` isolates `/dev/fuse` opens, `mount(2)`/`umount(2)`, target directory creation under `/var/lib/kubelet`, and `Bidirectional` mount propagation into a small stdlib-only `DaemonSet` with no network listeners, passing `/dev/fuse` file descriptors to `objectfs-node-daemon` over a Unix socket (`SCM_RIGHTS`).
   - The default manifest (`k8s/objectfs.yaml`) still grants `objectfs-node-daemon` `privileged: true`, `CAP_SYS_ADMIN`, `hostPID: true`, and `/var/lib/kubelet` (`Bidirectional`) solely to mount and manage `exclusive-local` OverlayFS volumes.
   - For deployments that only use FUSE volumes, apply the Kustomize overlay at `k8s-overlays/fuse-only` (`kubectl apply -k k8s-overlays/fuse-only`), which removes `objectfs-exclusive-local` and enforces the privilege boundary:

     | Component / Profile | `privileged` / Capabilities | User / RootFS | `hostPID` | Host Mounts |
     | :--- | :--- | :--- | :--- | :--- |
     | `objectfs-fuse-holder` | `privileged: true` | UID 0 | `false` | `/var/run/objectfs`, `/var/lib/kubelet` (`Bidirectional`) |
     | `objectfs-node-daemon` (`k8s/objectfs.yaml`, full) | `privileged: true`, `SYS_ADMIN` | UID 0 | `true` | CSI socket, holder socket, cache dir, `/var/lib/kubelet` (`Bidirectional`), SPIFFE client cert |
     | `objectfs-node-daemon` (`k8s-overlays/fuse-only`) | `privileged: false`, `drop: ["ALL"]`, `RuntimeDefault` seccomp | `runAsNonRoot: true` (`65532:65532`), `readOnlyRootFilesystem: true` | `false` | CSI socket, holder socket, cache dir, SPIFFE client cert only |

   - In the `k8s-overlays/fuse-only` profile, `objectfs-fuse-holder` runs with `--socket-gid=65532` (atomically publishing `/run/objectfs/fuse-holder.sock` as group `65532`, mode `0660`), a short-lived unprivileged `prepare-dirs` init container (dropping all capabilities except `CHOWN`) ensures `/csi` and `/var/cache/objectfs` are owned by `65532:65532`, and `objectfs-node-daemon` runs with `--fuse-only` so accidental `exclusive-local` requests fail fast with `FailedPrecondition`.

### 4. Trying It Locally

`dev/tasks/fuse-start` runs the whole stack on one machine with no cloud credentials: it starts `objectfs-controller` against a `file://` object store in a temp directory and mounts a volume there with `objectfsctl mount`. On Linux it runs natively; on macOS it cross-compiles Linux binaries and runs them in a Docker container with `/dev/fuse`, opening a shell inside the container where the mount is visible. See the header of the script for the environment variables it accepts (volume ID, data directory, extra `objectfsctl mount` flags such as `--debug`).

### 5. FUSE/Controller Model, Flush vs. Fsync & Durability

#### 1. Authoritative Controller Model & Local Read Caches

Start from the simple model: **all filesystem operations go to the controller**.

- The controller (`objectfs-controller`) owns the single authoritative view of every volume: `Inode`, `DirEntry`, `FileChunk`, `XAttr`, and blob references.
- Local read caches on `objectfs-node-daemon` (`DiskBlobCache`, kernel entry/attribute/page caches, and the zero-xattr shortcut when `xattr_count == 0`) are pure read optimizations. They are kept coherent by `WatchVolume` push invalidations (`InodeNotify`, `EntryNotify`, `DeleteNotify`) and are fully invalidated on watch reconnect.

#### 2. FUSE Local Write Buffering & the Flush-Before-Op Invariant

The FUSE layer (`pkg/objectfs/fuse`) optimizes selected operations locally—specifically buffering file writes in `NodeCache`, coalescing small contiguous writes into chunk runs (up to 32 chunks / 2 MiB per `WriteFile` RPC), and serving local reads of dirty buffers.

- **Flush-before-op invariant:** Whenever FUSE cannot guarantee an accurate local operation on a dirty inode, it **flushes that inode's locally-buffered writes to the controller first** (or discards local buffers when unlinking or overwriting a closed file). Specifically, FUSE flushes locally-buffered dirty writes:
  - before metadata- or content-mutating controller operations (`SetAttr`, `Truncate`, `Fallocate`, `PunchHole`, `Create` with `O_TRUNC`, `Rename`, `Link`, `SetXAttr`, `RemoveXAttr`),
  - on `Flush` / `close(2)`,
  - under local dirty-cache pressure (`WouldDirtyOverflow`, bounded by `--cache-size-mb`, default 128 MB),
  - on unmount (`NodeUnpublishVolume`), and
  - before `Fsync`.

#### 3. Flush-to-Controller Is NOT `Fsync`

A critical architectural boundary separates **flushing local writes to the controller** from an **`Fsync` durability barrier**:

- **Controller durability invariant:** Every namespace operation (`Create`, `Mkdir`, `Rename`, `Unlink`, `SetAttr`) and inline write is written **durably to the WAL stream** immediately at the configured `wal-durability` level (for example, fsynced to `streamserver` witness disk at ~1–2 ms). No metadata row committed to the WAL ever references an un-uploaded blob.
- **Flush-to-controller (`WriteFile`)** pushes locally-buffered FUSE writes to the controller so subsequent operations see the latest data, size, and `mtime`:
  - Under **`blob-durability: local` (default)**, chunked `WriteFile` appends blobs to an open local packfile on the controller (fsynced locally) and holds the corresponding `FileChunk`/`Inode` WAL commit in an in-memory overlay until background pack upload to S3/GCS completes (strict **blob-before-metadata** ordering, so controller PVC loss never leaves dangling metadata). `WriteFile` returns `(write_verifier, write_token, durable_write_token)`; FUSE marks dirty buffers clean for local reads while retaining unacknowledged chunks in its bounded active window (`NodeCache`) until `durable_write_token` advances (via `WriteFile`, `Fsync`, or `WatchVolume` `EVENT_BOOKMARK`). If the controller crashes and restarts with a new `write_verifier`, live FUSE clients automatically replay their active window before resuming.
  - Under **`blob-durability: object-store` (explicit opt-in)**, `WriteFile` synchronously uploads blobs to S3/GCS and commits metadata to the WAL before returning (`write_token == 0`), so FUSE needs no active-window retention.
  - Under **`blob-durability: none`**, blobs stay on controller local disk and metadata commits immediately without S3/GCS upload.
- **`Fsync` is the end-to-end durability barrier:** Explicit `fsync(2)`, `fdatasync(2)`, `FsyncDir`, exclusive-local checkpoint replay, `CreateSnapshot`, and graceful controller shutdown (`SIGTERM`) enforce full durability. FUSE flushes any remaining locally-buffered writes to the controller, and the controller blocks until:
  - blobs are durable in object storage (S3/GCS upload completed for `blob-durability: local` and `blob-durability: object-store`; local disk only for `blob-durability: none`), and
  - metadata is durable at the configured `wal-durability` level.

#### 4. Durability Configuration (`blob-durability`, `metadata-durability`, `wal-durability`)

Durability is configured along three orthogonal axes defined in [`proto/objectfs.proto`](../proto/objectfs.proto). StorageClass and volume-context parameters follow the lowercase-hyphenated convention. Unknown CSI `CreateVolume` parameter keys (other than `csi.storage.k8s.io/` extra-create-metadata keys) are rejected with `InvalidArgument`.

##### Blob Durability (`parameters: blob-durability`)

`BlobDurability` controls where a blob must be stored before metadata rows may reference it. It is configured per StorageClass via CSI `parameters: blob-durability` and persisted in `VolumeInfo` (conflicting re-creates fail with `AlreadyExists`). When unset, `VolumeInfo` stores `BLOB_DURABILITY_UNSPECIFIED` and the **default is `local`**. Use `parameters: blob-durability: object-store` (or the `objectfs-sync-on-close` StorageClass in `k8s/objectfs.yaml`) to opt into synchronous object-store upload on every `WriteFile`/`close(2)`.

| Mode (`blob-durability`) | Proto Enum | Write & Metadata Commit Path | Durability Barrier (`fsync`/`fdatasync`, snapshots, `SIGTERM`) | Failure Boundary |
| :--- | :--- | :--- | :--- | :--- |
| **`local`** *(default)* | `BLOB_DURABILITY_LOCAL` | Default ordered writeback mode. Appends chunks to an open packfile on controller local disk (fsynced locally) and holds `FileChunk`/`Inode` WAL commits in an in-memory overlay until background pack upload completes (sealed on slot/byte cap, `--sync-coalesce-window`, or barrier). Inline files (`<= maxInlineLen`) and namespace ops commit to WAL immediately. Returns `(write_verifier, write_token, durable_write_token)` for FUSE active-window replay. | Seals any open local pack, waits for pending pack uploads to finish in object storage, commits held metadata to the WAL, and waits for `wal-durability` (triggered by `Fsync` with `SYNC_TRIGGER_CLIENT_REQUEST`, `CreateSnapshot`, and graceful controller shutdown). | Strict blob-before-metadata ordering: no WAL row ever references an un-uploaded blob, so controller PVC loss never produces `EIO` dangling blobs. On controller crash (`kill -9`), live FUSE clients replay their unacknowledged active window automatically; un-fsynced writes from a simultaneously dead client roll back cleanly to the last durable WAL state. |
| **`object-store`** *(opt-in)* | `BLOB_DURABILITY_OBJECT_STORE` | Strict sync-on-close mode (`objectfs-sync-on-close` StorageClass). Uploads blobs/packs directly to object storage in `WriteFile` and commits `FileChunk` and `Inode` metadata rows immediately before replying (matching `CreateFile`, `TruncateFile`, and `PunchHole`). Inline files (`<= maxInlineLen`) commit directly into the metadata stream with zero blob-store I/O. | Blobs are already durable in object storage before metadata rows reference them; `Fsync` flushes any remaining client buffers and waits for WAL durability. | No logged metadata row references an un-uploaded blob; survives simultaneous controller and client loss once `WriteFile`/`close(2)` returns. |
| **`none`** | `BLOB_DURABILITY_NONE` | Throwaway/ephemeral volumes that keep blobs in local packs on controller local disk during normal writes without uploading to object storage, committing metadata rows immediately. Local packs are cleared on volume open and close. | Normal `Fsync` seals any open local pack and stays on local disk + WAL, and periodic snapshot publishing (`FlushToBackend`) is skipped; explicit `CreateSnapshot` seals any open local pack and uploads pending local packs to object storage so the published snapshot is self-contained. | Unsnapshotted blobs do not survive controller restart or node loss; explicit snapshots are durable and readable from object storage. |

##### Metadata Durability (`parameters: metadata-durability`)

`MetadataDurability` controls whether individual metadata operations wait for WAL durability on the controller. It is configured per StorageClass via `parameters: metadata-durability`, falling back to controller flag `--metadata-durability` (**current shipped default on `main`: `operation`**):

- **`operation` (default):** Each metadata operation waits for WAL durability at the volume's `wal-durability` level before returning. When no StorageClass parameter is specified, `VolumeInfo` stores `METADATA_DURABILITY_UNSPECIFIED` and the controller default (`--metadata-durability`) applies.
- **`barrier` *(legacy / discouraged)*:** Skips waiting for WAL durability per controller RPC and collects WAL durability at barriers (`fsync(2)`, `fdatasync(2)`, `FsyncDir`, and graceful controller shutdown). This controller-side flag is legacy and discouraged: under the authoritative controller model, the controller should write every RPC durably to the stream, and any `barrier` / `fsync`-batching belongs on the **node** side (buffering locally until `fsync`).

##### WAL Durability (`parameters: wal-durability`)

`WalDurability` controls the WAL stream replication level waited on at WAL durability barriers. It is configured per StorageClass via CSI `parameters: wal-durability` and persisted in `VolumeInfo` (conflicting re-creates fail with `AlreadyExists`). When unset, `VolumeInfo` stores `WAL_DURABILITY_UNSPECIFIED` and the controller flag `--wal-durability` applies (both `--wal-dir` and `--wal-target` are required; controller default is `witness`):

| Mode (`wal-durability`) | Proto Enum | Wait Behavior | Failure Boundary |
| :--- | :--- | :--- | :--- |
| **`local`** | `LOCAL` | Blocks until WAL records are appended and fsynced to node-local WAL segment files on host disk. | Survives controller restarts on the same node with the local WAL directory intact. If the node is lost, metadata since the last snapshot is lost. |
| **`witness`** *(default)* | `WITNESS` | Blocks until WAL records are replicated and fsynced to the `streamserver` witness disk. | Survives controller pod restarts and node failovers; restarted controllers replay the stream tail from `streamserver`. |
| **`permanent`** | `PERMANENT` | Blocks until WAL records are sealed and committed to cloud object storage (GCS/S3). | Survives total cluster loss; metadata is persisted in object storage alongside chunk packs (under `blob-durability: local` or `object-store`). |

**WAL Buffer Deployment Requirement for Witness Durability:**
When `wal-durability: witness` (or `--wal-durability=witness`) is used, metadata transactions are acknowledged as soon as they are committed and fsynced to `streamserver` local disk. For this guarantee to survive `streamserver` pod restarts or rescheduling across nodes:
- The default deployment manifest (`k8s/wal.yaml`) configures a `PersistentVolumeClaim` via `volumeClaimTemplates` for `data-dir` (using the cluster's default `StorageClass`), ensuring the volume re-attaches across pod restarts and rescheduling.
- If using `hostPath` storage for local development instead of PVCs, `streamserver` **must be node-pinned** (via `nodeSelector: kubernetes.io/hostname: <node>`). Otherwise, rescheduling the pod to a different node mounts an empty directory, regressing the local witness watermark to the last object-store flush and violating witness durability.

#### 5. Consistency Modes (`parameters: consistency`)

ObjectFS provides two cross-node visibility modes configured per StorageClass via `parameters: consistency`:

- **Standard Mode (default, `consistency: standard`):**
  - **On the writer's own node:** Visibility is immediate through its local cache (`NodeCache`).
  - **Across remote nodes (what is served during concurrent writes):** Remote nodes do **not** serve a snapshot frozen at `open(2)` time. Instead, reads serve whatever state has already been committed to the controller as of the moment the read or cache fetch occurs. While a writer on Node 1 is actively writing, unflushed data remains buffered in Node 1's `NodeCache`; a reader on Node 2 observes the previously committed version of those blocks (or pre-existing/zero data) until Node 1 flushes via `WriteFile`. Once `WriteFile` commits, the controller broadcasts an invalidation event via `WatchVolume`, allowing subsequent reads on Node 2 to fetch the newly committed data.
  - **Close behavior across nodes:** When an application calls `close(2)`, the kernel delivers FUSE `Flush`. The daemon flushes dirty chunks of that file from `NodeCache` to the controller (`flushInodeToController`, one or more `WriteFile` RPCs), which commits metadata directly and broadcasts `WatchVolume` invalidations, then marks the chunks clean before `close(2)` returns. If that flush fails, `close(2)` returns an error. On standard volumes, a remote node that relies on cached kernel pages without revalidating on `open(2)` may still observe stale pages briefly until the `WatchVolume` invalidation is processed.

- **Close-to-Open Mode (`consistency: close-to-open`):**
  - **Guaranteed visibility ordering:** If process $P_1$ on Node 1 writes to file $F$ and successfully completes `close(2)`, and process $P_2$ on Node 2 subsequently executes `open(2)` on $F$, $P_2$ is guaranteed to observe all modifications made by $P_1$ up to its close.
  - **How it works mechanically:**
    - **No pre-write registration or locks:** Nodes do not cooperatively record file locks, leases, or write intents with the controller before writing. Writes remain in the local daemon's `NodeCache` until `Flush` on close, the periodic dirty flush (`--background-sync-interval`, default 30 s), or dirty-budget overflow (`WouldDirtyOverflow`).
    - **Synchronous commit on `close(2)`:** When an application calls `close(2)`, FUSE `Flush` pushes every dirty chunk of that file from `NodeCache` to the controller (`WriteFile`), which commits the updated `FileChunk` and `Inode` metadata directly into the controller's authoritative state before replying. FUSE then invalidates its local manifest and marks the chunks clean. If the flush fails, `close(2)` returns an error. Under `blob-durability: local` or `none`, `close(2)` does not wait for background S3/GCS pack upload.
    - **Reader Cache Invalidation on `open(2)`:** Because `WriteFile` already committed metadata before `close(2)` returned, no controller open-side sync barrier is needed. When process $P_2$ on Node 2 calls `open(2)` on file $F$, the FUSE driver issues an `Open` RPC to the controller, which returns fresh `EntryAttr` and the committed `stream_position`. When the stream position moved, Node 2's daemon purges its local page cache (`InodeNotify(ino, 0, -1)`) and attribute cache (`InodeNotify(ino, -1, 0)`), invalidates clean cached chunks, and replies to FUSE without `FOPEN_KEEP_CACHE`, ensuring subsequent reads fetch the newly committed data.
  - **Visibility, NOT Crash Durability:** Close-to-open orders **visibility across nodes, NOT crash durability**. Until data reaches the configured WAL and object-store durability barriers, it is not crash-durable across controller node loss even though `close(2)` returned success. `fsync(2)` / `fdatasync(2)` is the barrier for applications to wait for durability.
  - **Interaction with Exclusive-Local Mode:** Exclusive-local volumes (`mode: exclusive-local`) satisfy close-to-open by construction via unmount checkpoints. The `consistency` parameter is ignored on exclusive-local volumes, and misspelled or unknown values return an error.
  - **Interaction with #174:** Issue #174 explores avoiding the per-FUSE-open `Open` RPC. Close-to-open consistency strictly requires the `Open` RPC so the node daemon receives the latest `stream_position` and invalidates stale reader caches on `open(2)`. Implementations must retain the `Open` RPC for close-to-open volumes, and any changes under #174 must preserve this path.

#### 6. Flush & Fsync Triggers, Local Pack Buffering, Backpressure & Graceful Shutdown

- **Flush vs. Fsync Triggers:**

| Trigger | Who | RPCs Issued | Blocks Caller? | Default |
| :--- | :--- | :--- | :--- | :--- |
| `fsync` / `fdatasync` | Application via FUSE `Fsync` | `WriteFile` (if locally dirty) + `Fsync` (`blocking=true`, `SYNC_TRIGGER_CLIENT_REQUEST`) | Yes, until WAL durability + object-store blob upload (for `local`/`object-store`) | Always |
| `fsync` on directory | Application via FUSE `FsyncDir` | `Fsync` (`blocking=true`, `SYNC_TRIGGER_CLIENT_REQUEST`) | Yes, until WAL durability + pending `local` pack uploads | Always |
| `close(2)` | Application via FUSE `Flush` | `WriteFile` (if locally dirty; no `Fsync`) | Yes, until `WriteFile` commits metadata (no S3/GCS wait under `local`/`none`) | Always |
| Pre-op flush | Node daemon before `SetAttr`/`Truncate`/`Fallocate`/`PunchHole`/`Rename`/`Link`/`SetXAttr`/`RemoveXAttr` | `WriteFile` (only if inode is locally dirty; no `Fsync`) | Yes, until `WriteFile` commits | Always |
| Client cache budget | Node daemon on `Write` when `WouldDirtyOverflow` | `WriteFile` via `FlushDirty` (plus `Fsync` if retained unstable chunks still exceed the active-window budget) | Yes; the write that overflows waits for dirty/unstable buffers to drain | Always (`--cache-size-mb=128`) |
| Unmount (`NodeUnpublishVolume`) | Node daemon | `FlushDirty` (`WriteFile`) before unmounting | Yes, bounded by `--controller-sync-timeout` | Always |
| Background timer | Node daemon, per volume | `FlushDirty` (`WriteFile`, no `Fsync`) | No | On (`--background-sync-interval=30s`) |

- **Local Pack Buffering (`blob-durability: local` and `none`):** On `local` and `none` volumes, chunk payloads written via `WriteFile` append to an open version-2 packfile under `<metadata-dir>/<volume-id>/staging/` (fsynced locally on `local`). On `local` volumes, `FileChunk`/`Inode` WAL commits are held in memory until the pack uploads; the open pack seals eagerly when it reaches the slot cap (1024 entries) or byte cap (64 MiB), after `--sync-coalesce-window` (default 1 s) of idle writes, or on an explicit `Fsync`, `CreateSnapshot`, `FlushToBackend`, or `Stop`, and uploads to object storage in the background with exponential retry backoff.
- **Unuploaded Pack Budgets & Local Pack Cache Eviction:**
  - Per-volume unuploaded `blob-durability: local` pack bytes are bounded by `--max-staging-bytes` (default 64 MB); writes exceeding this limit return `ENOSPC` (FUSE responds by issuing a blocking `Fsync` with `SYNC_TRIGGER_CLIENT_REQUEST` to wait for pending local pack uploads to complete, then retries once).
  - Controller-wide unuploaded `blob-durability: local` pack bytes across all volumes are bounded by `--max-local-staging-bytes` (default 16 GiB, 0 disables). This ceiling is a soft bound: concurrent writers that each pass capacity checks when space is available can proceed simultaneously and add on top of each other, exceeding the ceiling by up to the sum of in-flight touched chunk writes (or by up to one write's touched chunks, `numChunks * chunkSize`, for sequential writes). If writes reach the ceiling, incoming writes apply backpressure and wait on a condition variable while sealing open local packs and waking retrying upload loops across volumes holding unuploaded bytes, ordered largest first, until space is available. The wait ends 500 ms before the write call's deadline (or after a 30 s timeout if the context has no deadline) so the reply can be delivered before the client times out with `DeadlineExceeded`. If the wait times out, the write returns `ENOSPC` and emits a rate-limited log line; if cancelled, it returns the context error without logging. Writes that individually exceed the ceiling refuse immediately with `ENOSPC`.
  - Controller-wide uploaded pack cache bytes across all volumes are evicted by a single background evictor targeting `--local-pack-cache-target-bytes` (default 1 GiB, 0 disables), evicting uploaded packs globally least recently read first. Un-uploaded `local` packs and `none` packs (`packLocalOnly`) are never evicted.
  - **Startup Disk Space Check:** On controller startup, the free space of the filesystem holding `--metadata-dir` (`statfs`) plus the size of regular files already present under `--metadata-dir` (so restarts with existing staged or cached packs on a properly sized volume do not crash-loop) is checked against the sum of `--max-local-staging-bytes`, `--local-pack-cache-target-bytes`, and a 1 GiB margin. If both caps are `0` (disabled), the disk space check is skipped. Otherwise, if available space is insufficient, the controller refuses to start with an error reporting the required and available bytes and naming `--max-local-staging-bytes` and `--local-pack-cache-target-bytes` to lower.
- **Crash Recovery & FUSE Active-Window Replay:**
  - Because `blob-durability: local` holds chunked `WriteFile` WAL commits until pack upload succeeds, a controller crash (`kill -9`) or local PVC loss never leaves dangling blob references in the WAL. On restart, the controller emits a fresh `write_verifier`; live FUSE clients detect the verifier change on their next `WriteFile`, `Fsync`, or `WatchVolume` reconnect and replay all unacknowledged chunks from their bounded active window (`NodeCache`) before resuming. Sealed local packs already on controller disk are recovered for local reads and idempotent background upload; `blob-durability: none` local packs are removed on open and close.
- **Graceful Shutdown (`SIGTERM`):** On `SIGTERM`, the controller drains every volume in a loop until all open local packs are sealed, pending `blob-durability: local` pack uploads finish, and metadata WAL durability is reached (retrying failed volumes every 1 s, with `--shutdown-timeout`, default 20 s, bounding how long each drain attempt waits before logging and retrying) and only then closes and exits.

---

## Protocol Specification

The gRPC contract between `objectfs-node-daemon` and `objectfs-controller` is defined in [`proto/objectfs.proto`](../proto/objectfs.proto):

| Category | RPC Method | Description |
| :--- | :--- | :--- |
| **Metadata Operations** | `GetAttr` | Fetches inode attributes for a path. |
| | `Lookup` | Finds a named child entry inside a parent directory. |
| | `ReadDir` | Lists entries within a directory. |
| | `Mkdir` | Creates a new directory. |
| | `Unlink` | Removes a file entry. |
| | `Rmdir` | Removes an empty directory. |
| | `Rename` | Atomically renames or moves a file or directory. |
| | `WatchVolume` | Server-streaming RPC pushing real-time filesystem change events to nodes. |
| **Data Operations** | `CreateFile` | Creates a new regular file with optional initial content. |
| | `ReadFile` | Reads byte slices or obtains direct download redirect URLs. |
| | `WriteFile` | Writes byte slices at specified offsets. |
| | `TruncateFile` | Resizes a file to a specified length. |
| | `Fsync` | Enforces the durability barrier: commits pending writes and waits for configured WAL durability and object-store blob uploads (for `local` and `object-store` blob durability). |
| **Blob & Snapshot APIs**| `ListBlobs` | Enumerates available content-addressable blob SHAs. |
| | `GetBlob` | Server-streaming download of raw or packed blob payloads. |
| | `ListVolumes` | Discovers available volumes across the cluster. |
| | `ListSnapshots` | Lists point-in-time EROFS snapshots for a volume. |
| | `CreateSnapshot` | Manually triggers an immediate EROFS snapshot compilation. |
| | `RestoreSnapshot` | Restores a volume to a prior snapshot in-place and publishes a new snapshot reflecting the restore. |
| | `Checkpoint` | Triggers an explicit checkpoint commit on an exclusive-local volume and waits for acknowledgement. |
| | `AckCheckpoint` | Acknowledges completion of an explicit checkpoint commit by a node daemon. |
| | `RepairVolume` | Moves volume's degraded segment files aside and reopens stream from witness watermark. |

---

## Kubernetes VolumeSnapshots

ObjectFS implements the CSI snapshot RPCs (`CreateSnapshot`, `DeleteSnapshot`, `ListSnapshots`) and `CreateVolume` from a `VolumeContentSource.Snapshot`. `k8s/objectfs.yaml` deploys the `csi-snapshotter` sidecar alongside `objectfs-controller` and defines the `objectfs` `VolumeSnapshotClass` with `deletionPolicy: Delete`. Your cluster must have the Kubernetes `VolumeSnapshot` CRDs and `snapshot-controller` installed.

CSI snapshot IDs take the form `<volume id>/<snapshot name>`. Snapshot name idempotency is scoped per source volume: calling `CreateSnapshot` with the same name and source volume returns the existing snapshot, whereas reusing a name across different source volumes creates distinct `<volume id>/<snapshot name>` snapshots rather than returning `AlreadyExists` (Kubernetes `csi-snapshotter` generates globally unique `snapshot-<uid>` names).

### Snapshot a PVC

```yaml
apiVersion: snapshot.storage.k8s.io/v1
kind: VolumeSnapshot
metadata:
  name: my-data-snap
spec:
  volumeSnapshotClassName: objectfs
  source:
    persistentVolumeClaimName: my-data-pvc
```

Wait until `status.readyToUse` is `true` before provisioning from the snapshot (`kubectl get volumesnapshot my-data-snap`).

### Create a PVC from a VolumeSnapshot

```yaml
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: my-restored-pvc
spec:
  accessModes:
    - ReadWriteOnce
  storageClassName: objectfs-standard
  resources:
    requests:
      storage: 10Gi
  dataSource:
    apiGroup: snapshot.storage.k8s.io
    kind: VolumeSnapshot
    name: my-data-snap
```

The new volume starts with the point-in-time state of the snapshot and shares content-addressed blobs without copying payload data; subsequent writes to the clone and source volumes remain isolated.

### Snapshot Retention (`SnapshotPolicy` and `--snapshot-policy`)

Unnamed/automatic snapshots published during flushes or unnamed `CreateSnapshot` calls can be pruned automatically using a structured `SnapshotPolicy` (stored per volume on `VolumeInfo.snapshot_policy`, with a controller-wide default via `--snapshot-policy`, defaulting to empty = keep all):

- **`keep_last`:** Always retain at least the `N` newest unnamed snapshots (`0` = no count floor).
- **`tiers`:** Composable calendar-aligned rules `{period, multiple, keep_count}` where `period` is one of `HOURLY`, `DAILY`, `WEEKLY`, `MONTHLY`, or `YEARLY`, `multiple` optionally groups multiples of that period (default `1`, e.g. `multiple: 2` with `WEEKLY` for biweekly), and `keep_count` retains the `N` most recent non-empty UTC calendar buckets (unset = retain forever). Buckets align to UTC calendar boundaries (hour start, midnight `00:00` daily, Monday `00:00` weekly, 1st of month `00:00` monthly, Jan 1st `00:00` yearly) and keep the **oldest** unnamed snapshot in each retained bucket (midnight, 1st of month, Jan 1st).
- **Union & safety invariants:** An unnamed snapshot is kept if any rule or tier retains it. Explicit named catalogue snapshots (such as Kubernetes `VolumeSnapshot`s), the single newest snapshot, and any snapshot required by live WAL recovery are never pruned. If both `keep_last == 0` and `tiers` is empty, all snapshots are kept.
- **`--snapshot-policy` syntax:** Encoded as `protojson` (JSON), for example:
  `--snapshot-policy='{"keep_last":5,"tiers":[{"period":"HOURLY","keep_count":168},{"period":"DAILY","keep_count":30},{"period":"MONTHLY","keep_count":12},{"period":"YEARLY"}]}'`.

---

## Degraded Volumes & Recovery Runbook

When a volume's underlying write-ahead log (WAL) stream encounters an unrecoverable local storage error (such as a read-only filesystem, out-of-space condition, or permission denial during stream divergence reconciliation), the stream marks itself as **degraded** (`DegradedError`) and stops replication.

### Operational Characteristics

1. **Read Availability:** The controller keeps the degraded volume fully readable. Workloads can continue reading existing cached and persistent metadata and object data.
2. **Write Safety:** To prevent uncommitted mutations from accumulating on a divergent local filesystem, all stream-mutating operations fail fast with `EIO` upon `fsync`.
3. **Data Durability Guarantee:** Records above the WAL buffer's witness watermark represent local unacknowledged records that have diverged from authoritative history; records at or below the witness watermark are already durable in the WAL buffer. Consequently, the local segment store holds no records that cannot be recovered from the buffer.

### Identifying Degraded Volumes

Operators can check volume health using `objectfsctl`:

```bash
# List volumes and inspect status (degraded volumes display the reason and since timestamp)
objectfsctl --server <controller-addr> volumes list

# Detailed volume stats and degraded information
objectfsctl --server <controller-addr> volumes describe <volume-id>
```

When degraded, `volumes list` outputs:
```
my-volume	(degraded: failed to truncate local segment store to 42: read-only file system, since: 2026-10-21T18:00:00Z)
```

### Automatic Recovery

The WAL client background loop automatically retries the failed truncate operation with exponential backoff (starting at 1 second, capped at 1 minute, continuing indefinitely). If the underlying cause is transient (for example, the filesystem is remounted read-write or disk space is freed), the truncate succeeds automatically.

Upon successful truncate:
- The stream clears its degraded state.
- A recovery log is emitted at info level noting the stream ID and duration of degradation.
- The stream re-enters the replication loop and re-resolves divergence during the buffer handshake.
- Blocked sync waiters are unblocked, and new mutating operations proceed normally.

### Controller Restart Behavior

If the controller is restarted:
- **With the underlying fault cleared:** The controller detects stream divergence during volume open, successfully truncates obsolete local segments to the buffer's witness watermark, and resumes healthy operation automatically.
- **With the fault still present:** The controller starts up cleanly without crashlooping. The volume initializes in degraded state, remaining readable while failing fsyncs with `EIO` until repaired or until automatic retry succeeds.

### Manual Operator Repair (`objectfsctl volumes repair`)

If automatic retry cannot resolve the issue (e.g. persistent local disk corruption), an operator can repair the volume using `objectfsctl`:

```bash
objectfsctl --server <controller-addr> volumes repair <volume-id>
```

This is backed by the `RepairVolume` RPC:
1. Closes the volume's active WAL stream and segment store.
2. Moves the volume's local segment files aside into `<dir>/stream-<id>.<unix-ts>.degraded/` (never deletes files).
3. Reopens the stream, resuming sequence numbering from the buffer's authoritative witness watermark.
4. Clears the degraded state and restores full read-write availability.
5. Leaves all other volumes on the controller untouched.

If the volume is healthy, `repair` is refused unless `--force` is specified:
```bash
objectfsctl --server <controller-addr> volumes repair <volume-id> --force
```

---

## Compatibility

### Format Versioning Policy
Every durable artifact written to cloud object storage or local disk contains an explicit magic identifier and format version header:
- **Readers accept current and previous versions:** Readers for all durable artifacts accept both the current format version ($V_N$) and the previous format version ($V_{N-1}$). Readers reject any artifact with a format version newer than the current supported version with an informative error. Note that change-stream readers validate the stream header when reading from the beginning of a stream (`seq == 1`); replay operations resuming from a post-snapshot position (`seq > 1`) rely on the snapshot metadata for version validation and do not expect a stream header at the resume offset.
- **Writers write current version:** Writers always write the current format version ($V_N$). When resuming an existing stream after a controller restart, writers do not re-emit duplicate stream headers mid-stream.
- **Upgrade flag (`--accept-unversioned-segments`):** Pre-versioning legacy artifacts (files created prior to the introduction of magic and format version headers) are rejected by default. They are accepted only when the `--accept-unversioned-segments` flag is explicitly passed to controllers, buffer daemons, or CLI tools. When an unversioned artifact is encountered with this flag enabled, a warning is logged and the data is read. For existing unversioned change-log streams created prior to this format version, record 1 remains an unversioned record. Therefore, the `--accept-unversioned-segments` flag is required when replaying legacy streams from sequence 1 until a snapshot advances the base position past sequence 1.

### API Compatibility
The gRPC APIs (`objectfs.v1alpha1`, `wal.v1alpha1`, and `sds.v1`) are in **Alpha**. During the alpha phase, APIs are strictly additive: new fields, RPC methods, and enum values may be added, but existing field numbers, message semantics, and wire formats remain backward-compatible without breaking existing serialized payloads. The API surface will be stabilized and pinned upon reaching `v1`.

### Artifact Classification: Derived vs. Only Copy

Artifacts in ObjectFS are categorized as either **Derived** or **Only Copy**:

| Artifact | Category | Storage Location | Recovery / Resilience Guarantee |
|---|---|---|---|
| **Data Blobs** (Loose & Packfiles) | **Only Copy** | Cloud Object Storage (`blobs/`, `packs/`) | Authoritative content-addressable file payload data. Cannot be re-derived if deleted. Versioned with `OBJB` magic and format versions `1` and `2`. |
| **Streams** (Log segments & sealed files) | **Only Copy** | Cloud Object Storage & Local WAL (`streams/`) | Authoritative change-log of metadata mutations and transaction events. Cannot be re-derived if deleted. Versioned with `OFWL` magic, format version `1`, and `StreamHeader` record. |
| **Snapshots past trim point** | **Only Copy** | Cloud Object Storage (`snapshots/`) | When change-log stream history has been trimmed or garbage-collected past the snapshot position, the snapshot is the sole authoritative copy of the base filesystem state. Format-versioned (`_meta` table in SQLite, `\x00format_version` in table snapshots). |
| **Snapshots with stream retained** | **Derived** | Cloud Object Storage (`snapshots/`) | Point-in-time index images that can be regenerated from scratch by replaying the change-log stream from sequence 1 (or a prior retained snapshot). |
| **Local Indexes** | **Derived** | Local Node & Controller Disk (`metadata-dir`) | SQLite databases and Pebble table indexes maintained on fast local storage for low-latency queries; rebuilt on restart or corruption from cloud snapshots and WAL replay. |
| **Local Caches** | **Derived** | Local Node Disk (`cache-dir`) & Memory | Temporary read caches (`NodeCache`) and dirty write staging buffers. Can be discarded or repopulated from authoritative storage on demand. |

---

## Client-Side Encryption at Rest

ObjectFS supports optional client-side AEAD encryption of all untrusted object-storage artifacts (`streams/`, `snapshots/`, and `packs/`) and WAL records replicated through `streamserver`. Encryption is enabled on `objectfs-controller` by passing `--encryption-key-file=<path>`. When `--encryption-key-file` is omitted, volumes operate in plaintext mode with no encryption overhead.

### Key File Format (`--encryption-key-file`)

`--encryption-key-file` points to a JSON file containing a Key Encryption Key (KEK) ring of 256-bit (32-byte) base64-encoded keys and the ID of the active primary key used to wrap newly created volume and metadata keys:

```json
{
  "primary_key_id": "kek-2026-q4",
  "keys": {
    "kek-2026-q3": "<base64-encoded 32-byte key>",
    "kek-2026-q4": "<base64-encoded 32-byte key>"
  }
}
```

- `objectfs-controller` validates the key file at startup and fails fast if the file is missing, unreadable, contains unknown JSON fields, has keys whose decoded length is not 32 bytes, or references an unknown `primary_key_id`.
- Mount the file from a Kubernetes `Secret` (or external secret manager) with `0600` permissions; never commit key files to source control.

### Three-Tier Key Hierarchy

1. **KEK (Key Encryption Key):** Loaded from `--encryption-key-file`. Wraps the cluster metadata key (`K_meta`) and each volume's independent 256-bit volume key (`K_vol`, persisted wrapped on `VolumeInfo`).
2. **Per-Volume Key (`K_vol`) & Metadata Key (`K_meta`):**
   - **WAL streams (`streams/`):** Derive per-stream keys via HKDF-SHA256 (`K_stream` from `K_vol`, and the meta WAL key from `K_meta`) and encrypt each WAL record independently with XChaCha20-Poly1305 authenticated with `(stream_id, sequence, epoch)` AAD. `streamserver` only ever sees opaque ciphertext.
   - **SDS snapshots (`snapshots/`):** Stream-encrypted with seekable 64 KiB-chunk AES-256-GCM (`OFEC` header) using `K_vol` (volume snapshots) or `K_meta` (cluster meta snapshots) bound to the logical object key as AAD.
3. **Per-Volume Rotating DEKs (`EncryptionKey` table):**
   - **Packfiles (`packs/<volume>/`):** Stream-encrypted on upload with seekable 64 KiB-chunk AES-256-GCM (`OFEC` header) under the volume's current active DEK, wrapped under `K_vol` in the volume's `EncryptionKey` SDS table.
   - Reads fetch only the 64-byte header (cached per pack) and the covering 64 KiB chunk(s) via ranged `GetObject` calls without buffering whole packfiles in memory.
   - Cloned volumes (`CreateVolumeFromSnapshot`) generate their own fresh `K_vol` and DEK and re-encrypt copied blobs so clones remain cryptographically isolated from their source volume.

### KEK and DEK Rotation

- **KEK rotation:** Add a new 32-byte key under a new key ID in `"keys"`, update `"primary_key_id"` to the new key ID, and restart `objectfs-controller`. Keep previous KEK IDs in `"keys"` as long as any existing `K_meta` or `VolumeInfo` wrapped under those IDs remains in the bucket. Newly created volumes are automatically wrapped under the new primary KEK.
- **DEK rotation:** Each encrypted volume automatically rotates its active packfile DEK after 24 hours or 1 GiB of encrypted pack bytes written (persisting the new wrapped DEK in its `EncryptionKey` table before use). Pack compaction (`CompactPacks`) and partial-pack garbage collection (`GarbageCollectVolume`) read each input pack using its header `key_id` and write the output pack using the volume's current active DEK, naturally migrating older packs onto fresh DEKs over time.

> **WARNING — Losing the KEK Makes the Bucket Permanently Unreadable:**
> All encryption happens strictly client-side in `objectfs-controller`, and ObjectFS stores no plaintext backup of the KEK anywhere in object storage or `streamserver`. If the KEK material in `--encryption-key-file` is lost or destroyed, all encrypted WAL streams, SDS snapshots, and packfiles in the bucket become **permanently unreadable and unrecoverable**. Back up and manage KEKs with the same durability and access controls as your most critical production credentials.

---

## Operations & Runbooks

- [Installation Guide](install.md) — Kubernetes deployment with GCS or S3, Workload Identity / IRSA, and controller restart persistence verification.
- [Upgrading ObjectFS](runbooks/upgrading.md) — pre-upgrade checks, rolling upgrade order (`streamserver`, `objectfs-controller`, `objectfs-node-daemon`, and node-drained `objectfs-fuse-holder`), and post-upgrade verification.
- [Disaster Recovery & Key Rotation Runbook](runbooks/disaster-recovery.md) — authoritative bucket state and RPO, cold-bucket cluster rebuild, and KEK rotation (`--encryption-key-file`).
- [Observability Guide](runbooks/observability.md) — OTLP export wiring, OpenTelemetry Collector `spanmetrics` and `signaltometrics` configuration, dashboard panels, and Prometheus alert rules.

---

## Roadmap & Next Steps (TODOs)

The following items represent the planned roadmap and architectural evolution for ObjectFS:

### 1. Integration with a Stream (Metadata Change-Log)
- [x] **Wire a Stream as Authoritative Change-Log:** Replace the current in-memory mutation log with a stream ([`docs/streams.md`](streams.md)). Every `mkdir`, `create`, `write`, `rename`, and `unlink` will be logged as an append-only stream record with configurable durability (`Local`, `Witness`, `Permanent`).
- [x] **Deterministic Crash Recovery:** Rebuild controller memory on startup by mounting the latest EROFS snapshot and replaying outstanding change-log records from the stream.
- [ ] **Multi-Writer Ordering:** Use the central Streams buffer sequence numbers to establish linearizable ordering across multiple concurrent node writers.
- [x] **Eliminate "latest" Snapshot Pointer Object:** Remove the `volumes/<volID>/meta/latest` pointer file; discover the most recent valid snapshot via lexicographical listing or timestamp markers to avoid single-object update contention.
- [x] **Tiered Metadata Caching (Hot in Memory, Cold on Disk):** Refactor the controller metadata engine so only "hot" active directories and inodes are kept in RAM, while the full metadata state resides on fast local disk (replicated from cloud EROFS snapshots) to scale to millions of files without unbounded memory usage.

### 2. Exclusive-Local Mount Mode (Kernel-Native OverlayFS)
- [x] **Bypass User-Space FUSE Overhead:** Instead of routing all node I/O through a user-space FUSE daemon, `mode: exclusive-local` materialises the volume into a local directory and mounts it into the pod with OverlayFS, running at local-disk speed with no FUSE overhead and no per-operation RPCs (#287). AgentFS is retired (#289).
- [ ] **Kernel-Level Lazy-Loading & EROFS Materialisation:** For very large volumes where eager download is measured to be too slow, evaluate on-demand lazy materialisation with an EROFS lower layer and chunk fetches (deferred until measured necessary).

### 3. Enlightened Applications & CAS Unix Domain Socket (UDS) API
- [ ] **In-Filesystem Control Socket:** Expose a Unix Domain Socket inside `.agentfs/` at the volume root (planned as part of `agentfs`; see [`docs/agentfs.md`](agentfs.md)).
- [ ] **Zero-Copy `SCM_RIGHTS` Blob Retrieval:** Allow enlightened applications (such as AI model runtimes, build systems, or data processors) to query cached blobs directly by SHA-256 over the socket. The node daemon transfers an open file descriptor (`SCM_RIGHTS`) of the locally cached blob directly to the application, enabling zero-copy `mmap`/`read` access without data copying through FUSE or user-space memory buffers.

### 4. Blob Storage, Caching & Write Handling
- [ ] **Local Scratch Storage & LRU Blob Caching:** Allocate a fixed-size local scratch disk volume on worker nodes and controller pods to cache downloaded loose blobs and packfile slices on an LRU basis, avoiding repeated network transfers from cloud storage.
- [ ] **Partial Write Strategies for Large Files:** Evaluate and design trade-offs for handling partial writes to large files: evaluate whether to perform full copy-on-write rewrites, introduce chunked blob index indirection (fixed-size chunks or Content-Defined Chunking / Rabin fingerprints), or record write deltas in the change-log.
- [ ] **Multipart Blob Uploading:** Implement parallel multipart uploads to S3 and GCS for large files (> 64MB) to maximize network bandwidth.
- [ ] **Signed Direct-Download Redirects:** Enhance `ReadFile` and `GetBlob` with presigned URLs for client-side direct parallel streaming from cloud object storage, bypassing controller network bottlenecks.
- [ ] **Packfile Compaction & Garbage Collection:** Periodically scan object storage packfiles to identify and purge unreferenced blobs from deleted files or pruned snapshots, rewriting active blobs into consolidated new packfiles.

### 5. Distributed Leasing & File Locking
- [ ] **File Locking Support (Advisory vs Mandatory):** Evaluate whether ObjectFS should support POSIX file locking (`fcntl(F_SETLK)` / `flock`). Explore trade-offs of centralized lock management in the controller (with heartbeat leases and failover cleanup) vs. client-side or distributed locking mechanisms.
- [ ] **Distributed Read/Write Leases:** Introduce delegation leases allowing node daemons to cache files locally for writes and reads with optimistic concurrency until invalidated by conflicting leases.

### 6. Extended Attributes (xattr) & POSIX ACLs
- [x] **Extended Attributes (xattr):** Support full `getxattr`, `setxattr`, `listxattr`, and `removexattr` operations in the FUSE driver and controller, preserving application metadata across SDS snapshots and controller restarts (#129).
  - **Supported Namespaces & Limits:** Custom and standard namespaces (e.g. `user.*`, `trusted.*`, `security.*`) are supported. Attributes in `trusted.*` and `security.*` are stored and returned as given (the kernel enforces caller capabilities such as `CAP_SYS_ADMIN`, and the controller does not filter them). Attribute names are limited to 255 bytes and values to 64 KiB (`XATTR_SIZE_MAX`). Setting or removing an extended attribute updates the target inode's `ctime` and tracks `xattr_count` on the inode.
  - **POSIX ACL Exclusion:** POSIX ACLs (`system.posix_acl_access` and `system.posix_acl_default`), as well as all other `system.*` attributes, are unsupported and return `ENOTSUP`.
  - **RPC Overhead & Cross-Node Visibility:** Extended attribute queries and modifications are not cached on node daemons except for zero-count shortcuts (`xattr_count == 0` on cached inodes avoids remote RPCs). When extended attributes exist, `getxattr` and `listxattr` issue RPCs to the controller. Cross-node visibility follows standard metadata durability: updates committed by a writer (via fsync, close, or periodic sync) are immediately readable by other nodes.
  - **Exclusive-Local Support:** On `mode: exclusive-local` volumes, extended attributes across all namespaces are served locally by OverlayFS while mounted and round-trip across checkpoints and volume materialisation (#378). OverlayFS-internal bookkeeping names (`trusted.overlay.*` and `user.overlay.*`) are excluded from checkpoint replay. Materialisation fails loudly if a destination node cannot apply an attribute (e.g. unsupported namespace or SELinux policy rejection).
