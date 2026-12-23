# Glossary

Canonical plain-English terminology for `in-cluster-storage` (streams, Structured Data Streams, and ObjectFS). Use these terms in documentation, issues, commit messages, and code comments so readers do not have to guess what ambiguous shorthand means.

For deeper architecture and wire-format details, see [`docs/streams.md`](streams.md), [`docs/sds-spec.md`](sds-spec.md), [`docs/sds-snapshot-format.md`](sds-snapshot-format.md), and [`docs/objectfs.md`](objectfs.md).

---

## Stream & Leadership Terms

### Leader / Superseded leader
At most one active writer (for example, an `objectfs-controller` serving a volume) is the **leader** for a stream at a given **writer epoch**. When another writer claims the stream (`Hello.epoch == 0`) and receives a higher epoch from the stream server (`streamserver`), the previous writer is **no longer the leader** (a **superseded leader**):
- `streamserver` closes its active session and refuses reconnects whose epoch does not match the stream's current accepted epoch.
- Its stream handle transitions to a terminal refused state and cannot append, flush, or wait on sequences that have not yet reached the requested durability watermark (waits on sequences already at or below that watermark still succeed).
- Its local un-witnessed segments belong to an older epoch and cannot be appended to the stream.
- A superseded `objectfs-controller` must drop its in-memory volume state and reload from authoritative stream state before serving further writes.

*Prefer **"leader"**, **"not the leader"**, and **"superseded leader"** in prose, issues, comments, and identifiers (for example `wal.v1alpha1.NotLeader`, `wal/client.ErrNotLeader`, and `wal/client.NotLeaderError`) instead of "fenced".*

### Stream
A named, append-only sequence of opaque byte records identified by a stream UUID (`stream_id`) and numbered by monotonically increasing per-stream sequence numbers (`stream_seq`), defined in `proto/wal.proto` and implemented across `pkg/wal/client` and `pkg/wal/streamserver`. In ObjectFS, each volume has one metadata stream.

### Streamserver log
The single multiplexed write-ahead log maintained by a `streamserver` process (`pkg/wal/streamserver`). Records from all streams are interleaved into one globally ordered sequence numbered by a monotonic 64-bit `position`, written in micro-batched group commits to an active local file under `<data-dir>/segments/`, and rolled on flush into immutable closed `<first_pos>-<last_pos>.wal` files uploaded byte-identically to object storage (`streams/wal/segments/<first_pos>-<last_pos>.wal`).

### Stream server (`streamserver`)
The central buffer service (`cmd/streamserver`, `pkg/wal/streamserver`) implementing the `wal.v1alpha1.StreamServer` gRPC service (`Append`, `Flush`, `Tail`). It manages stream leadership and writer epochs, writes records to the streamserver log on its witness disk, flushes streamserver log segments to object storage, and serves `Tail` readers across object storage, local disk, and live commits.

### Stream client (`pkg/wal/client`)
The client library embedded in a writer process (such as `objectfs-controller`). It appends records to local segment files, tracks `local`, `witness`, and `permanent` watermarks (`Watermarks()`), maintains the bidirectional `Append` session to `streamserver`, replays unacknowledged records across reconnects, and exposes `Tail` for reading authoritative stream history.

### Writer epoch
A monotonically increasing `uint64` issued and persisted per stream by `streamserver` (`Hello.epoch` / `HelloAck.epoch` in `proto/wal.proto`, persisted in `pkg/wal/streamserver/writer_lock.go`). A fresh claim sends `epoch == 0`, causing `streamserver` to advance the stream's epoch (incrementing the persisted value, or seeding from `now.UnixNano()` when none was persisted so a wiped data directory cannot collide with earlier epochs). Reconnects on an existing handle present that issued epoch to confirm leadership; any mismatch is refused terminally.

### Witness watermark (`witnessSeq`)
The highest per-stream `stream_seq` committed and fsynced to local disk on `streamserver` (`witness_acked_stream_seq` in `HelloAck` and `Ack`). It defines the authoritative head for **witness** durability. Alongside it, the stream client tracks `localSeq` (fsynced to the writer's own local segments) and `s3Seq` (flushed to object storage).

### Flushed watermark (`s3Seq` / `last_flushed_position`)
The durable object-storage boundary, tracked at two granularities:
- **Per-stream (`s3Seq`):** the highest `stream_seq` flushed to permanent object storage (`s3_acked_stream_seq` in `HelloAck` and `Ack`), after which the stream client may garbage-collect older local segments (`DeleteSegmentsBeforeS3Ack`).
- **Streamserver log global (`last_flushed_position`):** the highest global streamserver log `position` flushed to permanent object storage (`Server.LastFlushedPosition()` in `pkg/wal/streamserver`). Streamserver log positions above `last_flushed_position` are provisional and may be reassigned across a `streamserver` restart, so `StreamServer.Tail` clamps requests above it back to `last_flushed_position + 1`.

### Local segments
On-disk WAL segment files stored locally before object-storage flush and cleanup:
- **Client local segments** (`ClientSegmentStore` in `pkg/wal/client`): per-stream files (`stream-<stream_id>-*.wal`) under the writer's local WAL directory (`--wal-dir`) holding appended records until acknowledged as permanent in object storage.
- **Streamserver log local segments** (`LogSegmentStore` in `pkg/wal/streamserver`): multiplexed segment files under `<data-dir>/segments/` (one active `log-*.wal` append file plus closed `<first_pos>-<last_pos>.wal` files matching their uploaded objects until deleted by segment GC).

### Degraded stream / volume
- **Degraded stream:** a `pkg/wal/client` stream that encountered an unrecoverable local storage error (such as failing to truncate local segments during divergence reconciliation due to a read-only filesystem, `ENOSPC`, or permissions) and records a `*walclient.DegradedError`. While degraded, `Append`, `Wait`, and `Flush` fail immediately while a background loop retries truncation with exponential backoff.
- **Degraded volume:** an ObjectFS volume reporting a structured `Degraded` status (`GetVolumeStats` / `ListVolumes` in `proto/objectfs.proto`) with code `WAL_STREAM_DEGRADED` (its WAL stream is degraded). A degraded volume stays readable while failing mutating/fsync operations with `EIO`, and can recover automatically once the local fault clears or manually via `objectfsctl volumes repair` (`RepairVolume`), which moves local segment files aside into `*.degraded/` and reopens from the witness watermark.

---

## Structured Data Streams (SDS) Terms

### Structured Data Stream (SDS)
The record-framing and relational change-log layer in `pkg/sds` (`proto/sds.proto`) carried inside opaque stream payloads. Each payload is framed as `varint(type_id) || body`: type ID `0` is invalid, `1`–`15` are reserved for framework records (`TypeDefinition`, `TxCommit`, `SnapshotPointer`, `Padding`, `OpRecord`), and `16+` are application-defined Protobuf types. The stream server never interprets SDS payloads.

### Projection / Snapshot
A materialized, point-in-time view derived from an SDS stream at a consistent transaction boundary (stream sequence position `P`), self-describing by embedding both `P` and the **type registry** in force at `P`, and announced on the stream via `sds.v1.SnapshotPointer`. Three projection/snapshot formats exist in the codebase:
- **SQLite** (`pkg/sds/projection/sqlite`): relational SQLite database index and published `.sqlite` snapshots.
- **EROFS** (`pkg/erofs`, `pkg/objectfs/controller`): immutable read-only Linux filesystem image projection storing directory hierarchy, inode metadata, content digests (`user.digest` / `user.sha256`), and root xattrs (`trusted.sds.position`, `trusted.sds.registry`, `trusted.sds.snapshot_time`).
- **Pebble table** (`pkg/sds/projection/table`, `docs/sds-snapshot-format.md`): standalone compacted block-based SSTable (`TableFormatPebblev4`) storing `varint(type_id) || canonical_key -> non_key_proto` along with reserved type-0 metadata keys (`\x00position`, `\x00registry`, `\x00stream_id`).

### Type registry
The in-band schema map (`sds.v1.Registry`, `pkg/sds/record/registry.go`) mapping numeric `type_id`s to `sds.v1.TypeDefinition` records (fully-qualified Protobuf message name, SHA-256 canonical descriptor fingerprint, transitive `FileDescriptorSet`, and `key_fields` primary-key field numbers). Types are registered in-band with `TypeDefinition` records (type ID `1`) and embedded into every snapshot so streams and snapshots remain self-describing.

### OpRecord / TxCommit
- **`OpRecord`** (`sds.v1.OpRecord`, type ID `5`): a relational row mutation (`CREATE`, `UPDATE`, or `DELETE`) for a registered `type_id`, carrying canonical primary `key` bytes, non-key `value` bytes, and a `tx_id`. When `tx_id == 0`, the operation autocommits immediately; non-zero `tx_id` buffers the mutation as part of a multi-record transaction.
- **`TxCommit`** (`sds.v1.TxCommit`, type ID `2`): commits all buffered `OpRecord`s sharing the same non-zero `tx_id` atomically at that stream position, with a `commit_time` timestamp.

---

## ObjectFS & Durability Terms

### Controller (`objectfs-controller`)
The central cluster service (`cmd/objectfs-controller`, `pkg/objectfs/controller`), typically deployed as a `StatefulSet`. It owns each volume's authoritative metadata (SDS stream, local metadata index, and snapshots), holds cloud object-storage credentials, packs file chunks into packfiles and loose blobs, coordinates exclusive-local holds, and broadcasts live filesystem change events over `WatchVolume`.

### Node daemon (`objectfs-node-daemon`)
The per-node `DaemonSet` (`cmd/objectfs-node-daemon`, `pkg/objectfs/fuse`) implementing the Kubernetes CSI node service (`NodePublishVolume`, `NodeUnpublishVolume`). It serves standard FUSE mounts (receiving `/dev/fuse` descriptors from `objectfs-fuse-holder`) backed by local read/write caches (`NodeCache`, `DiskBlobCache`) and `WatchVolume` invalidations, and manages `exclusive-local` OverlayFS mounts and checkpoints.

### Flush
Pushing locally buffered dirty writes from the node daemon's `NodeCache` to `objectfs-controller` via `WriteFile` RPCs—for example on FUSE `Flush` during `close(2)`, before conflicting controller metadata mutations (`SetAttr`, `Truncate`, `Fallocate`, `Rename`, `Link`, `SetXAttr`, `RemoveXAttr`), under dirty-cache pressure, or on unmount. Under default `blob-durability: local`, `WriteFile` appends chunks to a local packfile and holds the `FileChunk`/`Inode` WAL commit in memory until background pack upload completes, while `NodeCache` retains the unacknowledged chunks in its bounded active window for automatic replay across controller crashes until `durable_write_token` advances. **Flush is distinct from `fsync`:** it does not wait for background object-storage pack uploads (under `local` or `none`). *(In `pkg/wal`, `StreamServer.Flush` / `Stream.Flush` is a separate WAL operation that asks `streamserver` to flush the streamserver log to permanent object storage.)*

### Fsync
An explicit durability barrier (`fsync(2)` / `fdatasync(2)` issuing a blocking `Fsync` RPC with `SYNC_TRIGGER_CLIENT_REQUEST`, or `FsyncDir` for a directory/volume barrier). FUSE flushes any remaining locally buffered dirty writes via `WriteFile`, and the controller seals any open local pack, waits for pending `blob-durability: local` pack uploads to finish in object storage, commits held metadata to the WAL, and waits until the volume's WAL sequence reaches its configured **WAL durability** level.

### Blob durability
Per-volume policy (`BlobDurability` in `proto/objectfs.proto`, StorageClass parameter `blob-durability`) controlling where file data blobs must be stored before metadata rows may reference them:
- **`local`** *(default, `BLOB_DURABILITY_LOCAL`)*: chunks are appended to an open local packfile fsynced to controller local disk while `FileChunk`/`Inode` WAL commits are held in memory until background pack upload completes (strict blob-before-metadata ordering); FUSE retains unacknowledged writes in a bounded active window and replays them automatically on controller crash. Explicit client `Fsync`, snapshot publication (`CreateSnapshot`), and graceful `Volume.Stop` wait for pending local pack uploads and WAL commits to finish.
- **`object-store`** *(opt-in, `BLOB_DURABILITY_OBJECT_STORE`)*: blobs and packfiles are uploaded synchronously to cloud object storage in `WriteFile` before metadata rows commit to WAL and before `WriteFile`/`close(2)` returns (available via `objectfs-sync-on-close` StorageClass or `blob-durability: object-store`).
- **`none`** (`BLOB_DURABILITY_NONE`): blobs stay on the controller's local disk during normal writes and `Fsync`, and periodic snapshot publishing (`FlushToBackend`) is skipped; explicit `CreateSnapshot` seals any open local pack and uploads pending local packs to object storage so the published snapshot is self-contained.

### Metadata durability
Per-volume policy (`MetadataDurability` in `proto/objectfs.proto`, StorageClass parameter `metadata-durability`) controlling whether individual mutating metadata RPCs wait for WAL durability:
- **`operation`** *(default, `OPERATION`)*: each mutating metadata RPC waits for the volume's configured WAL durability level before returning.
- **`barrier`** (`BARRIER`): mutating metadata RPCs return after appending without waiting on WAL durability; durability is collected at explicit barriers (`Fsync` / `FsyncDir`) and on graceful controller shutdown.

### WAL durability
The replication acknowledgement level (`WalDurability` in `proto/objectfs.proto`, `DurabilityLevel` in `proto/wal.proto`, controller `--wal-durability`) required before a WAL write is considered durable:
- **`local`**: appended and fsynced to the writer's local WAL segment files on host disk (`localSeq`).
- **`witness`** *(default in `k8s/objectfs.yaml`)*: replicated to `streamserver` and fsynced to the streamserver log on disk (`witnessSeq`).
- **`permanent`**: flushed by `streamserver` into an immutable streamserver log segment in permanent cloud object storage (`s3Seq`).

### Packfile / Loose blob
The two Git-inspired content-addressed blob storage formats (`pkg/objectfs/blob`, `OBJB` binary format) keyed by SHA-256 digest:
- **Loose blob:** a standalone object stored at `blobs/<sha256>`, used for large payloads (> 64 MiB).
- **Packfile:** a consolidated `.pack` object (`packs/<volume>/<time>-<time>-<hash>.pack`, `OBJB` v1/v2) batching many small and medium blobs (<= 64 MiB) with a sorted SHA-256 index table for $O(\log N)$ lookup and byte-range reads, avoiding small-object API overhead in cloud object storage.

### Exclusive-local mode
The `mode: exclusive-local` CSI mount mode (requiring `ReadWriteOncePod`), where `objectfs-node-daemon` eagerly materialises the volume into a node-local `lower/` directory and mounts a kernel **OverlayFS** (`lower/`, `upper/`, `work/`) into the pod for local-disk speed with no FUSE overhead. Two mechanisms provide durability and single-writer hand-off:
- **Checkpoint:** scanning OverlayFS `upper/` and committing changes back to `objectfs-controller` via normal filesystem RPCs followed by a blocking `Fsync`. Runs automatically at unmount (`NodeUnpublishVolume`), optionally on a periodic timer (`checkpointInterval`), or on demand via `objectfsctl checkpoint <volume>` (`Checkpoint` / `AckCheckpoint`).
- **Volume lease (`lease_id`) / Exclusive hold:** a durable controller-managed lease stored as a `VolumeLease` row in the shared `"meta"` SDS stream (`AcquireLease`, `RenewLease`, `ReleaseLease`, `GetLease`; exposed on the volume service as `AcquireExclusive`, `RenewExclusive`, `ReleaseExclusive`, `GetExclusiveHold`, default 30 s TTL, renewed every 10 s). Each acquisition or takeover after expiry is identified by a fresh opaque controller-issued `lease_id` (a UUID string) and the row is deleted from the `"meta"` stream on release, ensuring at most one node owns an exclusive-local mount at a time and preventing another node from mounting before the previous node's final unmount checkpoint commits (or its lease expires after node loss).

---

## Terms to Avoid

Use concrete, plain-English phrasing in documentation, issues, commit messages, and code comments:

| Avoid | Prefer | Why |
| :--- | :--- | :--- |
| **fenced** | **not the leader**, **superseded leader** (or *epoch refused*, *lost leadership*) | "Fenced" is storage jargon that hides what actually happened: another writer became leader at a higher epoch, so this writer can no longer append and must drop and reload state. |
| **gated** | **blocked on**, **requires**, **serialized by**, **waits for** | "Gated" is vague about whether an operation waits on an I/O barrier, depends on a prerequisite feature, or holds a lock. State the concrete relationship instead. |
