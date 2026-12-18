# Design study: blob durability levels instead of "nothing visible before durable"

> Project: objectfs. Status: study for the maintainer; nothing here is decided except where "decided" is written.
> Line numbers are against main at e37653bf. `volume.go`, `service.go` are in `pkg/objectfs/controller`; `fs.go` in `pkg/objectfs/fuse`; `store.go` in `pkg/objectfs/blob`.

## 0. What was read and run

Read: `volume.go` (sync, write, read, open, staging, close), `pending_operations.go`, `service.go` (Open, GetBlob, WatchVolume), `fs.go` (Open, Read, Flush, watcher), `disk_cache.go`, `incremental_pack.go`, `store.go`, `pack_cache_evictor.go`, `proto/objectfs.proto`, `k8s/objectfs.yaml`, `docs/design/close-to-open.md`, `docs/design/blob-compaction.md`, `docs/objectfs.md` 440-510, the diff of #1431, titles and sizes of #921, #1209, #1252, and Linux NFS FAQ A8/B4-B6 (fetched, see 8). Run: `gh pr diff 1431`, `gh pr view` for the four pull requests, grep/sed. No code was built and no test was run; nothing was posted. Sizes are estimates from reading.

## 1. The rule (maintainer, 2026-12-18)

One invariant: **a metadata row never references a blob that has not reached the volume's blob durability level.** Visibility follows from the row being committed; there is no separate visibility rule. *Blob durability level* (new term): the per-volume answer to "where must a blob be before a row may name it":

- **none**: not replicated; the blob exists only in the controller's local staging directory, not fsynced, not kept across a restart (ephemeral volumes);
- **local**: fsynced in the controller's local staging directory ("the blob server" for now, decided): survives a controller restart on the same node, not the loss of that node or disk. The blob equivalent of the stream's `local` level;
- **object-store**: uploaded to the object store. Today's behaviour and the default.

A replicated blob service would be a fourth level between local and object-store; not designed here.

## 2. Today

**Sync order** (`executeSyncLocked`, volume.go:1696): seal the active pack (1714; the pack time is taken at seal, `sealedAt`, 1347), copy the staged files (1736-1748; #1431 moves them into a frozen set instead), release `stagingMu`, upload (`uploadPacks`, 1796), take `v.mu`, append rows carrying SHA-256 and pack time (`appendSyncRecordsLocked`, 1802), release, wait for stream durability (1814), then broadcast watch events (1817-1823).

**Read side.** `ReadFile` (4477), `GetManifest` (4715), `GetAttr` (3167) and `Open` (6583-6611) answer from committed rows only; the comments at 1971 and 4548 say staged chunks are deliberately not consulted. The node daemon reads through four tiers (fs.go:1775): its `NodeCache` (keyed by inode and chunk index), inline data from the manifest, its disk cache keyed by SHA-256, then the controller. Chunk bytes are fetched by SHA-256 plus pack time with the `GetBlob` RPC (disk_cache.go:269-292), served by `Server.GetBlob` (service.go:1726) from `Store.GetBlobByPackTime`; if that fails the daemon falls back to `ReadFile` (fs.go:1904-1917). The manifest is cached per inode for five minutes (fs.go:264). Attributes are cached by the kernel for `--attr-timeout` (60 s while the watcher is connected, fs.go:505). Other nodes learn of changes from `WatchVolume` events (`handleWatchEvent`, fs.go:2888), which invalidate clean chunks, the manifest and kernel pages; on a watcher reconnect the daemon drops all clean chunks and manifests and invalidates kernel attributes (fs.go:3077-3089).

**Open barrier.** Only in `CLOSE_TO_OPEN` mode, `Volume.Open` calls `openBarrier` (6548-6581), which runs `drainPendingInode` (6492-6546) under `--open-barrier-timeout`: it waits for a running sync or starts one for that inode, so it needs the object store and returns `EIO` when it cannot finish. `OpenResponse` carries attributes and the volume's last commit position (6606; volume-wide, not per inode). The daemon, in that mode only, purges the inode's chunks, manifest and kernel pages when the position is newer than the one it knows (fs.go:1422-1449); otherwise it answers `FOPEN_KEEP_CACHE`.

**Staged state.** `stagedFiles[ino]` holds chunk references into local incremental packs, a size and an mtime (volume.go:143-155). A staged chunk already knows its SHA-256 (`BlobEntry.SHA256`, blob.go:243). The write path reads newest first: staged size over the row's (5168-5172), staged chunk bytes via `readStagedChunkBytesLocked` (4799, 5280-5285), else the committed chunk; #1431 inserts the frozen set between the two (open, then frozen, then committed).

**"Nothing visible before durable" is not what the code enforces today:**

- Every commit is applied to the in-memory view at once (`commitTxLocked`, 2287-2292); the durability wait comes after, outside the lock. A `GetAttr`, `Lookup` or `ReadFile` from any node in that window sees the row before it is durable. This includes the rows of a data sync (applied at 1802, durable at 1814).
- With `metadata-durability: barrier`, metadata operations (truncate, rename, unlink, chmod) do not wait at all (`makeMetadataWaitFn`, 2567-2571) and are broadcast to other nodes straight away (for example `SetAttr`, 3251-3264).

What the code does enforce is the part the maintainer keeps: rows are appended only after the upload.

## 3. Design: what a sync does at each level

Write "reach the level" for the step between seal and row append:

- **object-store**: upload the pack (today).
- **local**: fsync the sealed pack file and its directory. Upload afterwards, in the background.
- **none**: nothing. Never uploaded.

Then append the rows, at every level. The row is the same row at every level.

**The reference needs no change.** A chunk row carries SHA-256 and `pack_time_unix_nano` (proto 791-799). The pack time is fixed at seal, before upload (1347, 1787-1789), and the pack key `packs/<volume>/<t>-<t>-<hash>.pack` (store.go:226, built at 4889) is derived from the pack time and the hash of the sealed file, both known once the file is sealed. So a row written before the upload is already the row that is correct after it: nothing is rewritten, which keeps the compaction note's rule. This works because a sync seals its pack; a row naming a chunk in an *open* pack would need the pack time fixed at creation instead. That would also let one pack span several syncs, but it is not needed for this design and is left out.

**Reading a blob that is only local.** `Store.PutPackFile` (store.go:237-258) uploads and then registers the pack: its entries, its time range (`recordPackRangeLocked`), and the local file as the preferred source (`localPacks`). `getBlobByPackRange` (825) and `readLocatedBlob` (621) already read from a registered local pack before the object store. The smallest change is to split `PutPackFile` into "register a sealed local pack" and "upload it", and at local/none register at seal. After that `Volume.ReadFile`, `GetManifest` and `Server.GetBlob` work unchanged, and so does the node daemon: the manifest lists SHA-256 and pack time as today and `GetBlob` returns the bytes from the controller's disk. Redirect URLs are a property of an inode (4496), not of synced chunks, and are not involved (where they are set was not traced). The evictor only considers packs in state uploaded (pack_cache_evictor.go:94, 144), so a pack that is not uploaded is already pinned.

**Reader caches.** Nothing new. Rows are committed, so watch events fire as today, and the daemon's disk cache is content-addressed. The first design studied (section 7) needed a new token in `OpenResponse` and a reader cache rule; this one does not, because there is one source of truth: the rows.

**Close-to-open.** `Flush` pushes dirty chunks and returns (fs.go:2660-2672); the close-triggered sync runs later on a timer path (`triggerCloseSync`, 1168). So even at local/none an open on another node can arrive before the rows exist. To promise close-to-open without a barrier, the push at close must end with the row append (seal, reach the level, append; not the stream durability wait). At local/none that is a local fsync and a commit under the lock; at object-store it is the upload, which is design-note option A, already rejected. So: **at local/none every volume gets close-to-open and the barrier is not needed; at object-store the barrier (or the wait at close) is still the only way to get it.**

## 4. Failure modes per level (this is the choice)

| Event | none | local | object-store |
|---|---|---|---|
| Controller process restarts, same node | Staging wiped (as today, 832). Only sound if the stream is also `none`: otherwise durable rows would name wiped blobs. Reject that pairing at volume creation. | Sealed packs are recovered (below); rows stay readable; upload resumes. | Rows readable from the store. Unsynced staged data is lost; the writer daemon still holds it dirty and pushes it again (epoch mismatch, fs.go:2405; `TestStageAndSync_ControllerCrashBeforeSyncRePush`). |
| Node or disk lost, or the volume served by a controller on another node | Volume contents gone by definition. | Rows that reached the stream (witness or permanent) survive; blobs sealed but not yet uploaded are gone. Reads of those chunks fail. Exposure = the upload lag. | Nothing lost that had rows. |
| Object store unavailable | No effect. | Writes, close, fsync and reads of local packs continue until the local ceiling is reached; uploads queue. | Sync, fsync and the open barrier fail or wait (today). |

**Reading a lost blob must fail, never return zeros.** `ReadFile` zero-fills only a chunk whose row has no SHA-256 (4592, 4645-4670); a row with a SHA whose blob is in neither a local pack nor the store gets `blob.ErrNotFound` from `getBlobFallback`, and `ReadFile` returns that error (4612-4618); `Server.GetBlob` returns `NotFound` (service.go:1752) and the daemon then tries `ReadFile`. The errno the application sees was not traced through `volErrToSyscall`; it should be `EIO`. It is a per-file error, not a degraded volume (a per-volume fault flag would stop all writes for a loss confined to some files). Finding all such files needs a scan over the pack-time column (compaction note section 6); not designed here.

**The file does not revert.** At object-store, an un-fsynced overwrite lost in a crash leaves the previous contents. At local, after node loss, the new rows are durable and the previous rows are superseded: the file is unreadable until rewritten or removed. Local file systems can also leave garbage in files that were not fsynced, so this is defensible, but it is harsher than today and it also applies to data that *was* fsynced (next point).

**What fsync promises:** the data has reached the volume's blob level and its row is durable at the stream's level. At local that is a local fsync plus the stream wait (milliseconds; no object store). Consequence to state in the docs: with stream `witness` and blobs `local`, an fsynced file survives a node loss as a row and not as data. The pairing that means something simple is blobs `local` with stream `local`; whether `local` + `witness` should be allowed, or should make fsync wait for the upload, is the maintainer's (question 2).

**Recovery at local.** Today the staging directory is removed at volume load (832), at `Close` (2515) and on restore (8130, 8254), and scratch files are named by a counter (`pack-<id>.pack`, 4786). At local: a sealed pack file is named by its pack key (time and hash in the name); at load, files with the sealed flag (incremental_pack.go:245-248) are re-hashed, and registered if the hash matches the name; a mismatch is logged and the file is left unregistered so reads fail loudly; unsealed files are deleted (no row can name them). A recovered pack whose key is not listed in the store is queued for upload. `Close` keeps sealed packs. The controller's data directory is a `hostPath` in `k8s/objectfs.yaml` (480-483), which matches "survives a restart on the same node".

## 5. Background upload (local level)

- **Who and in what order:** one uploader per volume, in seal order. `startPackUploadLocked` (4905) and `uploadWaitGroup` already upload packs sealed on the slot cap in the background; this reuses them. A failed upload is retried; the pack stays local and readable.
- **Upload watermark** (new term): the highest stream position such that every row at or below it names only uploaded blobs. Things that need object-store durability wait for it.
- **Crash between row and upload:** same node, recovery re-queues the pack; `PutObject` to a content-hashed key is idempotent. Another node: section 4.
- **Compaction:** works on objects listed in the store, so it never sees a pack that is not uploaded. Unchanged.
- **Staging ceiling:** `--max-staging-bytes` counts "unuploaded staged writes" (main.go:173). At local, sealed packs awaiting upload must keep counting until uploaded, so a long outage ends in the existing wait/`ENOSPC`, not a full disk. At none nothing is ever uploaded: the ceiling is the volume's capacity, which needs its own decision (question 5).
- **Snapshots:** a snapshot object lives in the store and outlives the node, so it must not capture rows above the upload watermark: publishing waits for the watermark. Restore then resets staging safely (the restored rows name uploaded blobs only).
- **Another controller taking over:** it finds rows naming packs that are in no listing and on no local disk; reads fail as in section 4. The single-owner direction (one controller per volume, assigned centrally) should treat "previous owner had blobs not uploaded" as a state the hand-over drains first when the old owner is alive.

## 6. Can object-store be "local plus a barrier"? (the unification)

**Not as the invariant is written.** If rows are appended before the upload, then for the length of the upload a durable row names a blob that is not in the object store; that is the local level, whatever fsync waits for. So the level decides *when rows are appended*, not only what fsync waits for.

What does hold: there is one sequence (seal, reach the level, append rows), and the pending-data machinery exists only because "reach the level" at object-store is long and runs with the locks released:

- the frozen set and fold-back on failure (#1431) exist because data is in flight between "taken by a sync" and "rows appended";
- `pendingOperations` and `beginPendingInodeOperation` (pending_operations.go, 120 lines) exist because a truncate must wait for that in-flight data (`TruncateFile`, 5315-5341), and the planned steps for punch hole, chmod and rename are the same wait;
- the open barrier is the same wait again, on open.

At local/none the step is a local fsync done under `stagingMu`: nothing is in flight un-appended, a metadata operation appends the inode's staged rows inline and then its own, and rows are in arrival order. None of the three is needed.

So the machinery is deleted **only if the object-store level stops being a way to append rows**, that is, if "object-store" is re-defined as two settings: rows at local, and fsync (plus snapshots) waiting for the upload watermark. That gives one write path, close-to-open everywhere, no barrier, and an fsync as strong as today's. Its price is exactly section 4's node-loss column for data that was *not* fsynced: unreadable instead of reverted. If the maintainer does not accept that for the default, the object-store path stays as it is, with all its machinery, and local/none are an added (short) path beside it: more code in total, not less.

## 7. The design studied first, for comparison: reads overlay staged data, rows unchanged

Rows keep waiting for the upload; `ReadFile`, `GetManifest` and attributes consult staged data first (open, frozen, committed: the write path's lookup, in one function). Findings:

- Serving is small: the manifest can leave a staged chunk's SHA empty and the daemon already falls back to `ReadFile` for an empty SHA (fs.go:1875-1917); prefetch already skips it (fs.go:377).
- The cost is on the reader: the newest state is not in the stream, so `OpenResponse` needs a second token (staging epoch plus a per-inode staged sequence; `stagingSeq` today is volume-wide) and the daemon must purge on any change of it. Kernel pages are not dropped on a watcher reconnect (only attributes, fs.go:619-634), so without the token a reader keeps bytes that vanished with the controller.
- A reader can see version B and then A again after a controller crash, until the writer's daemon pushes B again.
- It deletes the barrier and the mode but keeps all the pending machinery and adds about 180 lines plus tests; two places hold the newest state.

Compared with levels: it keeps "file reverts, never unreadable" after node loss, and pays with a second source of truth and a cache protocol. The levels design has one source of truth and no reader change, and pays with section 4.

NFS, for reference (Linux NFS FAQ, fetched): A8 defines close-to-open as the client writing back pending changes at close "so that the next opener can view the changes", and purging its cache at open when attributes differ. B4-B6 say the `async` export replies "before flushing data or metadata modifying operations to permanent storage ... breaking all guarantees about server reboot recovery", and that the resulting corruption "may not be detected". So NFS close-to-open is a visibility rule, and an async server gives visibility without durability, with a failure mode worse than the one in section 4 (silent, where ours is an error).

## 8. Where the level lives

`VolumeInfo` (proto 571-583) gains a `BlobDurability` enum (`UNSPECIFIED`, `NONE`, `LOCAL`, `OBJECT_STORE`), stored in the catalogue object like `wal_durability`; unset means object-store, so nothing changes until chosen. StorageClass parameter `blob-durability`, parsed and persisted where `consistency` is today (csi.go:92-119). Validation at creation: `none` only with stream `none`; unknown values are an error. The level is fixed at creation; changing it on an existing volume (raising it needs every local pack uploaded first) is not designed.

## 9. Deleted and added (rough)

Unconditional, small: nothing. Everything below depends on an answer in section 11.

- If close-to-open as a *mode* goes (possible once every level gives it, or once the maintainer accepts it only at local/none): `openBarrier` and the mode branch in `Open` (about 45 lines), `WithOpenBarrierTimeout`, the flag and its plumbing (about 30), `pkg/objectfs/consistency` (150 with tests), the `Volume` consistency methods (volume.go:2216-2286, about 70), the `WatchVolume` mismatch check (service.go:1582-1595), daemon and `objectfsctl` plumbing (about 60), the daemon's mode branch in `Open` (fs.go:1422-1452, replaced by one rule for all volumes), docs/objectfs.md 440-462 and the design note; tests: the `TestOpenBarrier_*` and close-to-open tests in `stage_sync_test.go` (about 780 lines, 1306-1950 and 2521-2709) and `TestObjectFSCloseToOpenE2E` is rewritten, not deleted. #921 is closed.
- If rows-wait-for-upload goes too (section 6): `pending_operations.go` and its test (230), the frozen set and fold-back of #1431 (389 added there), the retry loop in `TruncateFile`, and the planned punch-hole, chmod and rename steps are not written.
- Added in any case: split of `PutPackFile` (about 40), the setting and validation (about 60), the sync branch and local fsync (about 60), sealed-file naming and recovery at load (about 120), background upload queue and watermark (about 120), snapshot wait (about 30), flush-ends-with-append (about 40), tests and one e2e (about 400).

Net: with both deletions it is a real simplification of the write path. With the object-store path kept as is, it is an addition of roughly 450 lines of production code and a second path to test.

## 10. Steps (each one pull request, main correct after each)

1. Merge #1431 as it stands: it fixes a data-loss bug in the path that remains the default (its description names the inline-growth case). It is superseded only if section 6's re-definition is accepted later.
2. `blob`: split `Store.PutPackFile` into register and upload. No behaviour change.
3. `BlobDurability` setting with `NONE` implemented: rows after seal, no upload, pairing rule. **First step that delivers by itself:** an ephemeral volume that works with no object store for data. Check: two-node test, write and fsync on node 1, read on node 2 with the object store stopped.
4. Close ends with the row append at levels below object-store. Check: write and close on node 1, open and read on node 2 at once, no sleep, store stopped; identical bytes.
5. Sealed packs named by pack key, kept across `Close`, recovered and verified at load (useful at object-store too: a warm local copy after restart).
6. `LOCAL`: fsync before rows, background upload, ceiling counts sealed packs. Checks: kill the controller after close and before upload, restart on the same node: node 2 reads the data, the upload completes; delete the staging directory instead: reads of those chunks return an error, never zeros, other files unaffected.
7. Upload watermark; snapshot publish waits for it.
8. Per the answers in section 11: remove the mode and barrier; remove the pending machinery.

#921: close when step 8 removes the barrier; until then it is still a fix for the default level. #1209 and #1252 (held; only titles and sizes read): #1209 reconciles the copied sync snapshot, which #1431 replaces by moving; #1252 stages small files in memory, which cannot satisfy the local level (nothing on disk to fsync or recover). Both stay held; neither is needed by these steps.

## 11. Open questions (the maintainer's)

1. Is "rows at local, fsync and snapshots wait for the upload" acceptable as the meaning of the default (section 6)? It is what decides whether this is a simplification. The price: after node loss, un-fsynced data whose rows were committed is unreadable, not reverted.
2. Blobs `local` with stream `witness`: allowed as is (an fsynced file can survive as a row without data), or must fsync then wait for the upload?
3. After node loss at local, should the controller find and report the files with lost blobs (scan), or is an error on read enough for now? Should there be a way to drop such rows?
4. Close at levels below object-store waits for the row append (a local fsync and a commit) but not for stream durability: agreed? This is what replaces the open barrier.
5. `none`: is the volume's capacity the local staging ceiling, and is "never uploaded" right, or should it upload lazily when the store is reachable?
6. With the mode gone, should every open purge the reader's cache when the position moved? `Open` returns the volume-wide position (volume.go:6606), so on a busy volume that purges on almost every open; a per-inode position would be a separate issue.
7. Names: `none` / `local` / `object-store`, or the stream's words (`none` / `local` / `permanent`)?
