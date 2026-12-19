# Design Note: Pending Operations in the Controller

> **Project:** objectfs
> **Status:** direction decided (2026-12-15): a graph of pending operations with dependencies, per-key order, no volume-wide order; chmod does not skip. Details below are a proposal to be edited.

Read against main 21d55868. Line numbers are `pkg/objectfs/controller/volume.go` unless a file is named. Nothing here is implemented; one probe was run (the mtime row).

## Problem

A sync writes STATE captured before the upload after other operations have run. An inode's content and size therefore exist in three copies: the committed row, the live staged maps, and the in-flight sync's snapshot. Every operation that does not commute with a data write has to be applied to all three by its own rule, and each missing rule is a bug:

- truncate during an in-flight sync is undone (#1204; open fix #1209 edits the snapshot and re-uploads a cut chunk inside the append, under `v.mu`);
- a write that takes an inline file past the inline limit during its in-flight sync reads back as zeros (#1237; open fix #1252 uses pointer identity of an in-memory reference);
- utimes after a staged write is lost at the next sync, and ctime goes backwards (new; confirmed by a probe on main: write, `SetAttr(mtime=2001)`, `Fsync` gives mtime = write time);
- punch hole avoids the question: volume-wide blocking fsync, then "send it again" while any staged chunk overlaps; a steady writer starves it;
- unlink during upload needs the "deleted inode skip"; the sync's finish compares references to tell what a later write replaced; size is merged by "take the larger".

Most of the ordering is bought elsewhere: the node daemon runs a blocking fsync before every truncate, punch and fallocate under its per-inode lock (`fuse/fs.go:909`, `:1059`, `:1108`). The rules above cover what gets past that: a second node, controller timers, a failed pre-sync, and direct use of the API. The daemon sends no fsync before utimes, and it pushes writes at flush time, so the mtime case is probably reachable with `cp -p`; that was not verified end to end.

## Today's mechanism

- Staged state, under `stagingMu` (360-367): `stagedChunks[ino][index]` = reference {pack id, entry, length}; `stagedSizes[ino]`; `stagedMtimes[ino]`; `stagedBytes`; `lastSyncError[ino]`; `packs[id]` with live reference count and upload state; `currentSync` (at most one real sync).
- Write (5139-5305): each touched chunk is staged as a whole chunk (bytes from the staged copy, else from the committed row, then the new bytes), appended to the open pack; staged size = max(row, staged, end); staged mtime = now; acknowledged at once.
- Sync (`executeSyncLocked` 1668-1824): seal the open pack (1686); copy the references, sizes and mtimes of the chosen inodes (1707-1747); list every pack not yet uploaded and each pack's seal time (1765-1774); unlock; upload (1323); under `v.mu` write rows (`appendSyncRecordsLocked` 1416-1584); wait for durability (1800); `finishRealSync` (882).
- Row merge at append: size = max(snapshot, row) (1472-1475); Mtime and Ctime = snapshot mtime (1476, 1503, 1552); inline if size <= 4096 and at most one chunk, with the bytes read back out of the pack (1481-1509); otherwise chunk rows with SHA and pack time, and a manifest over the cached chunk map (1515-1560); an inode that no longer exists is skipped (1446).
- Finish: on success drop each snapshot reference only if the live reference is still equal (898); on failure keep everything and record the error per inode (891).
- Metadata-only operations write their rows on arrival. `makeMetadataWaitFn` (2550): barrier mode acknowledges after the append without waiting; operation mode waits for WAL durability. Data is acknowledged when staged; fsync acknowledges after upload, append and wait.
- Reads: `ReadFile` and `GetAttr` use committed rows only (4528, 1956). The writing node reads its own cache. The staged size is returned only in the write response.
- Restart or Close: the staging directory is wiped (801, 4809), the maps start empty and the epoch changes (776). The daemon's next fsync gets ESTALE (1187) and it pushes its dirty chunks and dirty size again (`fuse/fs.go:2401`, `:2158`).

### Rules today (S = staged, not in flight; F = the inode is in an in-flight sync)

| # | Operation, state | What happens | Where | Status |
|---|---|---|---|---|
| 1 | write, S | whole-chunk restage, size by max | 5139 | fine |
| 2 | write over a chunk, F | new reference; finish keeps it because references differ | 898 | fine; rests on reference inequality |
| 3 | write taking an inline file past the limit, F | chunk 0 is dropped at finish, the inline row stays, later chunks are unreadable | 5230, 1481 | BUG #1237; #1252 open |
| 4 | truncate down, S | rows at once; staged copy cut too, boundary chunk re-appended; committed boundary chunk uploaded under `v.mu` | 5330, 5063, 5509 | fine; network I/O under `v.mu` |
| 5 | truncate down, F | undone by the size max and by the snapshot's chunk rows | 1472 | BUG #1204; #1209 open |
| 6 | truncate up | row at once; staged size only if chunks are staged; sync takes max | 5352 | fine |
| 7 | punch or zero range | blocking volume fsync, then resend while a staged chunk overlaps; partial chunks uploaded under `v.mu`; size taken from the row only | 5578, 5662, 5720, 5812, 5639 | starvation known; suspicious |
| 8 | unlink of last link, not open | rows deleted; staged dropped after `v.mu` is released; F: skipped at append; dead chunks still uploaded | 5966, 6010, 1446 | patched recently; a failed sync leaves a `lastSyncError` entry for the dead inode |
| 9 | unlink while open | row and staged data kept, synced as usual, deleted at Release | 6655 | fine |
| 10 | rename, link, mkdir, chmod, chown, xattr | rows at once; staging is keyed by inode, so no rule; rename over a target is row 8 for the target | 3155, 6143, 6445 | WRONG ORDER: they commit ahead of the inode's pending data, so other nodes see the new mode or the new name over the old content |
| 11 | utimes, S or F | row at once, then the sync overwrites Mtime and Ctime with the write time | 3184, 1503, 1552 | BUG (new, probe) |
| 12 | close | inode added to a 75 ms batch; filtered snapshot; all pending packs uploaded | 1232, 1137, 1767 | fine |
| 13 | second fsync, F | blocking: waits for idle then syncs; non-blocking: waits on a sequence number | 1209, 1272 | fine |
| 14 | failed sync and retry | references stay; error returned once by the next blocking fsync without syncing; the timer retries; if the wait failed the rows are appended again | 1196, 981, 860 | the sticky error also fails the daemon's pre-truncate fsync |
| 15 | restart | staged data lost; daemon re-pushes after ESTALE; metadata-only operations are already in the stream | 776, 801 | fine |
| 16 | inline rule | decided at append from size and chunk count; write copies a committed inline row into staged chunk 0 | 1481, 5230 | source of row 3 |
| 17 | sealing and ceiling | seal at sync start or at the slot cap with background upload; ENOSPC at the ceiling; bytes released at finish or at overwrite | 1686, 4980, 5173 | fine |

## Recommendation

Adopt the maintainer's model: a graph of PENDING OPERATIONS, each with (a) the blobs that must be persisted and (b) the operations that must commit first. Patching the snapshot model keeps three copies and one rule per operation per copy; #1209 adds truncate's third application, and rows 10 and 11 show the list is not closed.

The form that fits this code is small, because the request that carries a metadata operation can itself be the queue entry: it waits for its predecessors and then runs today's code against committed state. Only data writes are acknowledged before they commit, so only data needs a stored entry.

### The model

    type pendingOperation struct {
        sequence uint64                    // arrival order, assigned under stagingMu
        keys     []operationKey            // inode id, or (parent inode, name)
        blobs    map[uint64]struct{}       // packs that must be uploaded first (data operations only)
        after    []*pendingOperation       // the tail of each key when this one arrived
        staged   *stagedFile               // data operations: chunk references, size, mtime (today's three maps, per inode)
        done     chan struct{}             // closed when committed, cancelled or failed
    }
    tails map[operationKey]*pendingOperation   // the newest pending operation per key

Invariant: an operation commits only after every operation in `after` has committed and every pack in `blobs` is uploaded. Two operations that share a key therefore commit in arrival order; operations that share no key are unordered. There is no volume-wide order.

- Edges and cycles. An operation's edges are, for each of its keys, the current tail of that key. Edges and the new tails are set in one step under `stagingMu`, so every edge points to a lower sequence number and a cycle cannot form. Arrival order is always one valid commit order; the graph only permits more.
- No pending predecessor (no key has a tail): the operation runs at once, as today. The cost is one map lookup per key.
- Data operation (write). Key: the inode. Acknowledged when staged, as today. Consecutive writes fold into the inode's data operation while it is the tail and not yet frozen by a sync, so a busy file still gives one set of rows per sync, and one sync commits the data operations of many inodes in one transaction. A write that arrives while the inode's data operation is frozen starts a second one that depends on it (base bytes come from the newer one, then the frozen one, then the row). A write whose tail is a waiting metadata operation waits for it.
- Every other operation with a pending predecessor registers as the tail of its keys, starts a sync of the predecessor data (the loop in `openBarrier`, 6503-6571, already does "sync this inode and wait until nothing is staged or in flight"), waits without holding a lock, then runs today's code. It never sees staged or in-flight data on its keys, so it needs no reconciliation. It is acknowledged as today: after its rows are appended in barrier mode, after the WAL wait in operation mode.
- Keys. Truncate, punch, zero range, chmod, chown, utimes, xattr: the inode. Create, mkdir, symlink: (parent, name) and the parent. Link: the inode, (new parent, name), the new parent. Rename: the moved inode, both entries, both parents, and the replaced inode if any. Unlink, rmdir: the entry, the parent, the inode. Depending on the moved inode is what makes "write a temporary file, rename it over the target" appear to other nodes as old content or new content, never the new name over missing data.
- One exception, kept from today: an operation that deletes an inode (last link gone, not open) does not wait for that inode's pending data. It cancels it (`dropStagedChunksLocked`, and the skip at 1446 for a frozen one). Removing a file exposes nothing.
- chmod does not skip. Other nodes see only committed state, so a chmod committed ahead of a pending overwrite shows the old bytes under the new mode. Skipping is a possible later optimisation for operations proven not to widen access; not proposed here.
- Fsync of an inode: the tail of its key has committed and the stream is durable to that point. Volume fsync: every tail present at the call.
- Failure. A failed upload leaves the data operation pending; the timer retries it, and successors keep waiting until their deadline, then fail with the existing resend status. A waiter whose context ends stays in the graph as a no-op that completes when its predecessors do, so order behind it holds.
- Crash. The graph is in memory. A waiting metadata operation was never acknowledged, so the client retries it (request ids already make create, unlink and rename idempotent). Data operations are lost as staged data is today; the daemon gets ESTALE and pushes its dirty chunks and size again. No acknowledged operation is lost that is not lost today.
- Reads, visibility, pack sealing, the staging ceiling, pack-time hints: unchanged. Small files held in memory (#1246) have an empty `blobs` set, so operations behind them wait for a row append and no upload.

### What POSIX says (checked against the Open Group text, Issue 7, for write, fsync, chmod, rename)

- write: after a successful write, any successful read of those bytes returns them; the rationale adds that a read proven to follow a write must reflect it "even if the calls are made by different processes" and that some networked file systems violate this. So on one system every completed operation is visible at once and in order.
- Nothing on those four pages orders write against chmod, says when data or attributes reach storage, or mentions other machines. fsync's transfer is "implementation-defined" and its rationale permits a null implementation. rename requires only that a link named new "remain visible to other threads throughout"; it says nothing about the data being stored first.
- So POSIX does not require ordered commit. But objectfs deliberately shows other nodes a delayed view, and a state that no POSIX system could ever have shown (new mode over old bytes, new name over missing data) is outside anything an application was written for. Keeping the delayed view a prefix of each inode's history is the conservative reading. Linux ext4 met the same rename case and added a flush before rename-over (`auto_da_alloc`); that is from memory, not checked here.

### Deleted and added (rough)

Deleted: `truncateStagedChunks` (29) and `rewriteStagedChunkLocked` (17); `hasStagedChunkInRange` (13) with punch's own fsync and resend (about 12); the size max (1472-1475); the sync's overwrite of times stops mattering (utimes now follows the data); the finish reference compare (898-900) and the snapshot copy loops (1707-1747, about 40) once data operations are explicit. Never merged: #1209's snapshot truncation and cut-chunk upload (about 35) and #1252's identity rule.

Added: the graph (type, tails, register, wait, complete, cancel) in its own file, about 120; a register-and-wait call in each mutating method, about 5 each over about 15 methods; `stagedFile` with the two-level lookup and a fold for a failed sync, about 100. Net is roughly even in lines; what goes is every rule that reads or edits another operation's staged state.

### What gets harder

- A metadata operation on a file with pending data waits for that data's upload. Today's close sync is batched and nothing waits for it; under this model `tar x` or `rsync` (write, close, utimes, chmod, rename) waits once per file. Small files avoid the upload, larger ones do not. `fuse/untar_bench_test.go` should be run before and after step 5.
- For the order to be the application's order, the daemon must push an inode's dirty chunks (no fsync) before it sends a metadata operation on that inode. Today it sends chmod, utimes and rename ahead of bytes still in its cache.
- A metadata operation on a file with pending data now needs the object store; during an outage it fails or times out. Operations on files with nothing pending are unaffected.
- Using the parent directory as a key serialises namespace operations in one directory behind a waiting one. It is the safe default (rmdir and link counts); relaxing it is a later step.
- One sync runs at a time, so a waiter may first sit behind an unrelated sync.

Considered and set aside: folding truncate and punch into the data operation as a cut mark and removed-chunk set, so they are acknowledged without waiting. It works but needs a fold over content operations and a view of pending state for the writer; it is the optimisation to reach for if the waits above measure badly.

## Migration (each step under about 200 lines, main correct after each)

1. The graph, used by truncate only: truncate registers on the inode, waits for its pending data, then runs; writes to that inode wait behind it. Deletes `truncateStagedChunks` and `rewriteStagedChunkLocked`; closes #1204. This first step already removes a special case.
2. Data operations explicit: (a) the three maps become one `stagedFile` per inode, no behaviour change; (b) a sync freezes by moving, writes look in the open one, then the frozen one, then the row, and a write that takes a file past the inline limit restages chunk 0 if it is not in the open one. Removes the reference compare; closes #1237.
3. Punch and zero range wait like truncate. Deletes the fsync-first, the resend and `hasStagedChunkInRange`.
4. chmod, chown, utimes, xattr. Closes the mtime bug (row 11) and the mode half of row 10.
5. Rename, link, unlink, rmdir, create, mkdir, with the cancel rule for deletion. Closes the rest of row 10.
6. #1246's in-memory small files, recut from #1252 without the identity rule and without #1209's code.
7. Daemon: push before each metadata operation; drop the blocking fsync before truncate and punch.

Decided: #1209 and #1252 are held and not merged. Step 1 makes #1209's code unreachable (truncate never runs beside a snapshot of its inode) and step 2 fixes #1237 without the identity rule, so both would be merged to be deleted. The cost is that #1204 stays open until step 1 and #1237 until step 2b (three small pull requests); #1237 is reachable from one node, so steps 1 to 2b should go first and close together.

Acceptance: the reviewers' tests use only the Volume and Server API and a byte-slice reference, so they do not depend on the mechanism. A randomised model test written during the reviews of #1209 and #1252 (not in the repository; `zz_scratch_property_test.go`) (random writes, truncates, punches, unlinks, failed and background syncs, restarts; checked after fsync and on a fresh controller) is the oracle; run with `SCRATCH_RACE_META=1 SCRATCH_PUNCH_EXTEND=1` so metadata operations race a held sync. `zz_scratch_matrix_test.go` (66 cases) gates step 1, `zz_scratch_seed74_test.go` step 2, `zz_scratch_punchretry_test.go` step 3. `scratchInvariant` reads the staged maps and is rewritten in step 2. To add: utimes and chmod with attributes in the reference (step 4), rename over a target and unlink while open (step 5), and a second reader that checks, while a sync is held, that committed state is a prefix of each file's history. In-repo: `stage_sync_test.go`, `staged_unlink_test.go`, `truncate_punch_lock_test.go`, `staging_ceiling_test.go`, `fsync_resend_test.go`, `sync_barrier_test.go`, `pack_upload_test.go`.

## Decisions and open questions

1. Decided: the per-file wait for tar and rsync workloads is accepted and measured with `fuse/untar_bench_test.go` before and after step 4; early acknowledgement (which needs a pending view for the writer) is built only if the numbers are bad.
2. Is the parent directory a key from the start (proposed), or only the entry and the child?
3. Decided: deletion cancels pending data instead of waiting, as today. It is the one exception.
4. During an object store outage, chmod or rename on a file with pending data fails after its deadline. Acceptable, given "paths that need the store may fail"?
5. Should the model test go into the repository (about 300 lines, over the size rule; section 10 prefers the torture suite, which cannot hold a sync open at a chosen point)?
6. Two nodes writing one inode: arrival order at the controller becomes the order. Is that the contract?
7. mtime: the controller stamps the push time, not the write time. Should the write request carry the daemon's time?
