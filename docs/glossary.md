# Glossary

This page fixes the nouns and verbs used in code, comments, span and attribute names, logs and documents in this repository. One name per concept: use the term given here, and add a term to this page in the same change that introduces it.

## Layers and processes

- **object store**: Layer 1: S3, GCS, or a `file://` or `memory://` stand-in, reached through `objectstore.Backend`. Not: object storage, cloud storage, bucket.
- **shared log**: Layer 2: the one log a stream server keeps, with the records of all streams interleaved in position order, written to its local disk first and then flushed to the object store.
- **stream**: Layer 3: a sequence of opaque records identified by a UUID and numbered by sequence number, with one writer at a time. Not: WAL, log.
- **structured data stream**: Layer 4: a stream whose record payloads follow the `pkg/sds` convention (a type id and a protobuf body), giving a change log and snapshots; abbreviated SDS.
- **application**: Layer 5: a program that keeps its state in structured data streams; today the controller, with one metadata stream per volume.
- **structured-data-streams**, **objectfs**, **agentfs**: The three projects in this repository: layers 1 to 4; the file system and CSI driver built on them; and the planned `.agentfs/` directory inside a mounted volume.
- **stream client**: The library in the application's process (`pkg/wal/client`) that appends records to a stream and keeps a local buffer of them.
- **stream server**: The process that serves streams and implements the shared log (`pkg/wal/buffer`); its binary, image and Kubernetes objects are named `wal-buffer` and its gRPC service `WalBuffer`. Not: WAL buffer, buffer service, witness buffer.
- **controller**: The `objectfs-controller` process: it holds each volume's metadata, stages and syncs file data, and is the only objectfs process with object store credentials.
- **node daemon**: The `objectfs-node-daemon` process on each node: the CSI node plugin, which serves FUSE mounts and runs exclusive-local mounts. Not: node driver, FUSE client.
- **holder**: The `objectfs-fuse-holder` process: it opens `/dev/fuse`, performs the mount and passes the descriptor to the node daemon, so that a FUSE mount survives a node daemon restart.
- **volume**: One objectfs file system, identified by a volume ID, whose metadata is one structured data stream.
- **mount mode**: How a volume is mounted: `fuse` (served by the node daemon) or `exclusive-local` (materialised to local disk and mounted with OverlayFS for one pod).

## Object store

- **object**: A value stored in the object store under a key. Not: document, file.
- **key**: The name of an object; a **prefix** is the leading part of a key shared by a group of objects (`packs/<volume>/`).
- **catalogue object**: An object under `volumes/<id>/` that records a fact about a volume outside its stream: `volumeinfo.json` holds a `VolumeInfo` (settings, deletion time) and `snapshots/<name>.json` names a volume snapshot. Not: catalogue document.

## Streams

- **record**: One opaque payload appended to a stream, framed with the stream ID, a sequence number and a CRC32C.
- **sequence number**: The number of a record within its stream (`stream_seq`), assigned by the stream client, strictly increasing and never changed afterwards. Not: offset.
- **position**: The number the stream server assigns to a record in the shared log (`position` in `proto/wal.proto`), across all streams; positions above the last flushed one may be reassigned after a stream server restart.
- **stream position**: In `pkg/sds` and objectfs, the sequence number of the last record that an index, a snapshot or a response reflects (`LocalIndex.Position`, `SnapshotPointer.position`, `stream_position`); it is a sequence number, not a shared log position.
- **segment**: A file of consecutive records: a shared log segment (`streams/wal/segments/<first>-<last>.wal`, named by position), or a file of the stream client's local buffer.
- **per-stream file**: A file holding the records of one stream, written by the stream server from the shared log and uploaded when sealed (`streams/<uuid>/from<from>-to<to>.wal`, named by sequence number). Not: stream file, per-stream WAL file.
- **local buffer**: The stream client's own copy of its records, in memory and in segment files, kept until they are permanent.
- **session**: One `Append` call from a stream client to the stream server for one stream, opened with `Hello`.
- **writer lock**: The stream server's per-stream lock that lets one client (by client ID) append; it is stored on the stream server's disk and stays reserved for its holder for a grace period after a disconnect.
- **epoch**: The number a writer presents in `Hello`; the stream server remembers the highest epoch accepted for each stream. Not to be confused with the staging epoch.
- **watermark**: The highest sequence number of a stream that has reached a durability level.
- **degraded**: The state of a stream, and of its volume, after the stream client hits a local storage error it cannot recover from: reads continue and writes fail until it is repaired.

## Structured data streams

- **type registry**: The type definitions in force at a stream position, mapping each type id to a protobuf message; it is carried in the stream and in every snapshot. Not: schema registry.
- **table**: A registered message type that has key fields; its name is the message's full name.
- **row**: One message in a table, identified by its primary key; a record is what a stream carries, a row is what a table holds.
- **row change**: A create, update or delete of one row, carried in an `OpRecord`.
- **change log**: The sequence of row changes and transactions in a structured data stream. Not: change-log, changelog, mutation log.
- **transaction**: The row changes that share a non-zero `tx_id`, applied together when the matching `TxCommit` record arrives; a row change with `tx_id` 0 is its own transaction.
- **safe position**: A stream position at which no transaction is pending; snapshots are taken only there.
- **snapshot**: An immutable copy of a stream's state (rows and type registry) at a safe position, stored in the object store under `streams/<uuid>/snapshots/<format>/` and named by position.
- **snapshot pointer**: The record (`SnapshotPointer`) that announces a snapshot's position, format and location in the stream it was taken from.
- **projection**: A format a stream's state is written out in: SQLite, table, EROFS.
- **local index**: A queryable copy of a stream's rows on local disk at a known stream position (`sds.LocalIndex`), rebuilt from a snapshot plus replay.
- **view**: A local index wrapped with an overlay of changes not yet applied, a read cache and a write-behind applier (`pkg/sds/view`); it is what the application reads.

## objectfs volumes and files

- **chunk**: A fixed-size piece of a file's data, identified by inode and index (a `FileChunk` row).
- **blob**: A run of bytes addressed by its SHA-256; a chunk's bytes are a blob.
- **pack**: An object holding many blobs and a table of them, keyed `packs/<volume>/<first>-<last>-<hash>.pack`; packs written earlier live under `blobs/`. Not: packfile.
- **loose blob**: A blob stored as its own object at `blobs/<sha256>`, used for large blobs. Not: standalone blob.
- **pack time**: The controller's clock reading when it sealed a pack; `<first>` and `<last>` in a pack's key are pack times.
- **reference**: A place that names a blob by SHA-256, such as a chunk row or a manifest entry; a reference to a packed blob carries the pack time as a lookup hint.
- **manifest**: The list of a file's chunk SHA-256s and pack times that the controller returns to a node daemon (`GetManifest`).
- **inline data**: The content of a small file stored in its row instead of in a blob.
- **dirty**: Of a chunk in the node daemon's cache: written by the application and not yet acknowledged by a sync.
- **staged**: Of a chunk: received by the controller and written to its local staging area, acknowledged to the node daemon, but not yet uploaded or referenced by a row.
- **staging epoch**: A number the controller changes when it loses its staged chunks (a restart); a node daemon that sees it change pushes its dirty chunks again.
- **sync**: The controller operation that makes staged chunks durable: seal the open pack, upload packs, append the rows, wait for the commit; the `Fsync` call requests one. Not: flush.
- **hold**: The controller's record that one mount on one node owns an exclusive-local volume (`ExclusiveHold`); it has a lease that the node daemon renews. Not: lock.
- **checkpoint**: One commit of an exclusive-local volume's local changes (the OverlayFS upper layer) to the controller: at unmount, on a timer, or on request.
- **volume snapshot**: A snapshot of a volume's metadata stream that a user creates, lists, restores or deletes (`CreateSnapshot` and related calls), optionally named by a catalogue object; the code calls the object an index snapshot.
- **pending operation** (proposed, `docs/design/pending-operations.md`): An operation the controller has accepted but not yet committed, with the packs that must be uploaded and the operations that must commit before it.

## Durability

- **durability level**: How far a record has got: local, witness or permanent (`Level` in `pkg/wal/client`, `DurabilityLevel` in `proto/wal.proto`).
- **local**: The record is fsynced in the stream client's local buffer.
- **witness**: The record is fsynced on the stream server's disk, in the local part of the shared log.
- **permanent**: The record is in a shared log segment in the object store.
- **barrier**: A point at which the durability of earlier metadata operations is collected (an fsync, a shutdown); with `metadata-durability: barrier` an operation returns before it is durable, with `operation` each one waits.
- **open barrier**: On a close-to-open volume, the controller's wait inside `Open` until the file's staged chunks have been synced.

## Verbs

- **append**: Add a record at the end of a stream; in a sync, the step that writes the rows to the volume's stream.
- **commit**: Close a transaction so that its row changes take effect (`Tx.Commit`, `TxCommit`).
- **stage**: Of the controller: accept chunk bytes from `WriteFile` into the staging area and acknowledge them, without uploading or writing rows.
- **sync**: Run a sync (see above); `fsync(2)`, close, the periodic timer and a full cache trigger one.
- **seal**: Mark a pack, a per-stream file or a segment complete; nothing is added to it afterwards.
- **upload**: Write a sealed pack or a sealed per-stream file to the object store.
- **flush**: Of the stream server: write the shared log records that are not yet in the object store as a segment (`Flush`, span `wal.buffer.flush`). Not used for the controller's sync.
- **checkpoint**: Of the node daemon: perform a checkpoint (see above).
- **materialise**: Of the node daemon: download a volume's files into the local lower directory for an exclusive-local mount. Not: materialize.
- **publish**, **unpublish**: CSI `NodePublishVolume` and `NodeUnpublishVolume`: make a volume available at a pod's path, and remove it.
- **compact**: Write a smaller number of packs from a set of packs without changing any reference (`CompactPacks`).
- **trim**: Delete sealed per-stream files whose records are all at or below a sequence number that a snapshot covers (`TrimStreamHistory`).
- **recover**: At process start, rebuild in-memory state from local disk and the object store (span `wal.buffer.startup.recover`; the stream client scanning its segment files).
- **replay**: Apply the records of a stream after a snapshot's position to bring a local index up to date.
- **resend**: Send the same request again after a resend status (`grpcutil.ResendStatus`: `Unavailable` with a retry delay), which says the request was not applied. Not: retry.
- **fence**: Of the stream server: refuse or end a session whose epoch is lower than the highest accepted for the stream (`Fenced` status detail).
