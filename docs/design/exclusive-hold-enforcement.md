# Design Note: Enforcing the Exclusive Hold in the Controller

> **Project:** objectfs
> **Status:** proposal, to be edited. Read from the code, not run, except where a pull request's review is cited.

Line references are to main as of 2026-12-15 (`service.go` = `pkg/objectfs/controller/service.go`, `exclusive_local.go` and `checkpoint.go` = `cmd/objectfs-node-daemon/`). Sizes are estimates of hand-written lines, generated `.pb.go` excluded.

## Problem

The exclusive hold is advisory. Nothing in the controller checks it on a mutation, so a node that lost the hold can replay a stale upper layer into the volume. #1240 makes the node remember the loss (`hold_lost` file, read on five paths). That is a fifth per-mount file and a second judge of something only the controller knows. It also misses cases (below) because the node learns of the loss only from a refused renewal.

## Today's mechanism

**Hold.** `ExclusiveHold{VolumeID, NodeID, MountID, AcquiredAt, LeaseExpiry}` in `Server.exclusiveHolds`, a map in memory only (service.go:346-349, 369-378; the comment says a restart "simply forgets holds"). Lease 30 s (service.go:638), renewed every 10 s (exclusive_local.go:613). Mount id is the CSI target path (exclusive_local.go:163), which contains the pod UID.
- Acquire (service.go:2417-2465): refused `Aborted` only if another (node, mount) holds a live lease; same (node, mount) extends; otherwise the caller becomes holder.
- Renew (service.go:2469-2534): refused `FailedPrecondition` only if another holder's lease is live. If the entry is absent (2494-2507) or held by someone else but expired (2522-2533) the caller is silently made holder.
- Release (service.go:2537-2558): holder deletes; a non-holder deletes an expired entry (2552).
- Restart or failover: the map is empty; first Acquire or Renew wins. docs/objectfs.md:144 documents this window and says persisting holds in stream metadata is the planned fix.
- No mutating handler reads the map. All 14 go through `withVolume` (service.go:1165-1177), which takes only the volume id.
- Other nodes: a shared FUSE publish (main.go:653-760) never looks at the hold, so another node can mount and write a held volume today. Materialise only reads (GetAttr, ReadDir, Readlink, ListXAttr, GetManifest, ReadFile).

**Identity available.** The interceptor puts `AuthIdentity` in the context (auth.go:253), but every node daemon has the same certificate SAN, `objectfs://node-daemon/<ns>/objectfs-node-daemon` (certsigner/pkg/certsigner/signer.go:151), and insecure mode has none. The certificate cannot tell node A from node B. No request header message exists; each request carries `volume_id` and eight carry `request_id`.

**Replay.** `ReplayOperations` (checkpoint.go:938-1243), on the daemon's one controller client, calls Lookup (path resolution), Unlink, Rmdir, Mkdir, CreateFile, Symlink, TruncateFile, WriteFile, SetAttr, SetXAttr, RemoveXAttr, then one blocking Fsync per touched inode. Not Rename, Link or PunchHole. The WatchVolume path adds AckCheckpoint. Operations apply one by one; there is no checkpoint transaction.

| Replay path | Where | Call |
| --- | --- | --- |
| periodic checkpoint | exclusive_local.go:510-539 | `doCheckpoint` (474-507) -> ReplayOperations:496 |
| requested checkpoint (WatchVolume) | 542-606 | `doCheckpoint` -> :496, then AckCheckpoint |
| unpublish | 647-766 | ReplayOperations:725 |
| later publish, leftover upper | 231-248 | ReplayOperations:239, after acquiring a NEW hold at 193 |
| start-up re-adoption | 387-459 | Acquire, then restarts the two loops above |

| Per-mount file | Writer | Readers |
| --- | --- | --- |
| `mode` | publish :270 | `isExclusiveLocalDir` :53 (unpublish dispatch, main.go:777); re-adoption :406 |
| `volume_id` | publish :273 | none (the directory name is the id) |
| `checkpoint_interval` | publish :276 | re-adoption :369/:450 |
| `target_path` | publish :279 | re-adoption :409 |
| `checkpoint.json` | `doCheckpoint` :503 | `doCheckpoint` :482; unpublish :712 |
| `upper/` exists | publish | `isExclusiveLocalDir` :50 (second mode signal) |
| `hold_lost` (#1240) | renew loop; unpublish | publish, re-adoption, `doCheckpoint`, unpublish twice, `unpublishLostHold` |

**Cases #1240 does not cover** (read from the code, not run): (1) A is partitioned for more than 30 s, B acquires, checkpoints and releases; A reconnects and Renew makes it holder again (2494-2507), no renewal was ever refused, no marker, A replays over B's work. (2) Same with B's lease expired instead of released (2522-2533). (3) Controller restart, then the same. (4) Leftover recovery acquires a fresh hold and replays old data under it. (5) Marker write fails. (6) A FUSE writer on another node during the hold.

## Proposed rule and invariant

Each volume has a durable **hold generation**: a counter bumped whenever a new holder takes the volume, plus held/released. Invariant: *a mutation is applied only if the generation on the request equals the volume's current generation while held, or is 0 while not held.* An upper layer written under generation G can be committed only while G is still current, so "is this local data stale" is answered by the controller, on every request, with one comparison.

- Lease expiry no longer ends the hold. It only makes the volume acquirable by another node; the takeover bumps the generation. A holder whose lease lapsed with nobody else acquiring still presents the current generation and is accepted. This is safe because no one else could write in between: generation-0 writers are refused while held, and any other holder would have bumped the generation.
- Reads are never refused. A volume that has never been held (generation 0, shared FUSE) is unaffected.
- Refused: SetAttr, Mkdir, CreateFile, WriteFile, TruncateFile, PunchHole, Unlink, Rmdir, Rename, Fsync, Symlink, Link, SetXAttr, RemoveXAttr (14). FUSE writers send 0 and are refused while a volume is held. This is new behaviour, and it is the invariant the materialised lower copy already assumes.
- Renew: extends the lease iff the generation matches; otherwise the typed refusal. The two "re-establish" branches are deleted. Release requires the generation.
- Enforcement that keeps the hold in memory only is not worth doing: after a restart, or after B releases, the controller cannot tell A's stale generation from a valid one, which is cases 1-3. The durable generation is the price of the design.

## Identifying the caller

| Option | Lines | A forgotten call site | Verdict |
| --- | --- | --- | --- |
| Certificate identity | 0 proto | n/a | Not available: one shared SAN; and node identity is the wrong key (case 4 is the same node) |
| `node_id` + `mount_id` on each mutating request | 28 proto fields | sends empty, refused: closed | Accepts case 4: the new mount's identity replays the old mount's data |
| `uint64 hold_generation` on each of 14 requests, returned in `ExclusiveHold` | 14 proto fields, 11 request literals in the replay, 1 required parameter | sends 0, refused while held: closed | Recommended |

`ReplayOperations` gains a required `generation uint64` parameter (3 call sites, about 12 in tests; AGENTS.md section 6). The FUSE code builds its requests unchanged: 0 is the true statement "I claim no hold". No interceptor and no context value.

**Typed refusal.** New status detail `HoldLost{volume_id, presented_generation, current_generation, holder_node_id}` on `FailedPrecondition`, built like `fencedStatus` (pkg/wal/buffer/server.go:283-294). `wal.Fenced` is not reused: it is keyed by stream id and writer epoch and means "a newer controller owns the stream"; `RetryInfo` (pkg/grpcutil/resend.go) means "send again". The node has one detector, `holdLost(err) (*pb.HoldLost, bool)`, at the RPC boundary; no string or bare-code matching.

**Where the check lives.** In the `Volume`, as its own small type with a mutex: mutations hold it shared across apply, a takeover holds it exclusively, so a mutation cannot land after another node's acquire returned. The handlers pass `req.GetHoldGeneration()` through a variant of `withVolume`; 14 one-line changes that do not compile if one is missed.

**Where the generation is stored.** Recommended: one record in the volume's stream (a singleton row beside the types at volume.go:1849-1854). It is written on acquire, takeover and release only; renewals stay in memory. It is recovered with the volume, moves with volume ownership, and a stale controller cannot write it because the stream server fences by epoch. Alternative: a field in `volumes/<id>/volumeinfo.json` via `updateVolumeInfo` (service.go:2192); smaller, but an unconditional PutObject that a stale controller could overwrite.

## What each node path does

One function, `commitUpper(ctx, client, mount)`: scan, `ReplayOperations` with the mount's generation, manifest update; returns a typed hold-lost error. One function, `setAside(volumeDirectory)`, keeps #1240's `.lost-<timestamp>` rename.
- Periodic and requested checkpoint: on hold-lost, cancel the mount's loops and log once. The overlay is still mounted, so nothing is moved yet.
- Unpublish: stop loops, unmount, `commitUpper`; on hold-lost `setAside`, do not release, succeed.
- Later publish with leftover: `commitUpper` under the generation recorded on disk, before acquiring; success: release that generation; hold-lost: `setAside`. Then acquire fresh. This closes case 4.
- Re-adoption: Renew with the recorded generation; refused: do not adopt. Nothing else. The later unpublish is refused again and sets aside.
- Per-mount files collapse to one record (`mount.json`: target path, checkpoint interval, hold generation); `mode`, `volume_id`, `target_path`, `checkpoint_interval` go. No durable or in-memory "lost" state and no state enum: the only durable fact the node keeps is which generation its data belongs to. A missing or unreadable record means generation 0, which is refused while held: fails closed.

## Controller restart and failover

The generation and holder come back with the volume. Lease times are not persisted; after open, a held volume gets one full lease from now, so the holder has 30 s to renew before a takeover (today the first caller wins at once).
- A holds G5, restart, B acquires after the lease (G6), A replays with G5: refused.
- A replays before B acquires: accepted, correctly: G5 is still current, so nothing else was written since A materialised.
- B came and went before the restart: the generation is already G6 and released; A's G5 is refused. A memory-only table gets this wrong.

## Races

A replay in progress when another node takes over: operations before the takeover are applied, later ones refused, the volume holds a prefix of A's checkpoint. This is the state today when a daemon dies mid-replay and the next node acquires; it is not new. It needs A's renewals to fail for 30 s while its replay RPCs on the same connection succeed. A checkpoint transaction (all or nothing) would remove partial checkpoints in both cases; it is a separate idea and not needed here.

## Upgrade

Two releases, in PR order. Release 1: the controller issues and persists generations and returns them; the daemon records and sends them and understands `HoldLost`; nothing is refused. Mounts made by an older daemon get their generation at re-adoption when the daemon restarts. Release 2: the controller enforces. An older daemon against an enforcing controller sends 0 and is refused: checkpoints and unpublish fail and retry, the upper layer stays, nothing is accepted silently and nothing is lost; restarting the daemon on the new version clears it. A daemon that skips release 1 with live mounts has no recorded generation; its data would be set aside, not committed. That needs the maintainer's ruling.

## Deleted and added

| | Added | Deleted |
| --- | --- | --- |
| proto: 14 fields, generation on hold/renew/release, `HoldLost` | ~35 | 0 |
| controller: hold type in `Volume`, stream record, check, handlers, acquire/renew/release rewritten | ~200 | ~110 (map, two re-establish branches, expired-delete) |
| node: `commitUpper`, `setAside`, `holdLost`, `mount.json`, generation plumbing | ~150 | ~110 (four files and readers, duplicated scan/replay/manifest at three sites, code-matching on renew) |
| tests | ~150 | ~20 |

About +535/-240 over six PRs, against #1240's +189/-18 in one. It is more code in total and less on the node; it covers cases 1-6, which #1240 does not, and removes the documented restart window.

**Alternative: node-side record and one gate.** Fold the files into `mount.json` with a state enum (active, hold-lost) and route all replays through one function that reads it; about +150/-80. It fixes the shape the maintainer objected to (one record, one gate). It fixes none of cases 1-4 or 6: the node is still the judge and still learns only from a refused renewal, and the controller still accepts anything.

## Steps (each at most about 200 lines, main correct after each)

1. Node refactor, no behaviour change: `commitUpper` used by all three replay sites; `mount.json` replaces the four files (old files still read for mounts made before the change).
2. Proto and controller: durable generation issued on acquire and takeover, returned in `ExclusiveHold`, shown by `objectfsctl`. No enforcement.
3. `hold_generation` on the 14 requests; `ReplayOperations` takes it; the daemon records it and sends it on renew and release. Controller ignores it.
4. Controller enforces: `HoldLost`, check under the volume's hold lock, renew and release strict, re-establish branches deleted. Daemon: `holdLost`, `setAside`, publish-leftover reordered. Likely two PRs (controller, then daemon), daemon first.
5. Docs: replace docs/objectfs.md:138-145.

#1240 is closed when step 4 lands. Its 51-line test (`TestExclusiveLocal_HoldLostStopsCheckpointsAndKeepsUpperAside`) moves to step 4 unchanged in what it asserts. The container probe from its review (` (kept with that review, not in the repository)`) is the acceptance check with "marker present" replaced by "controller refuses" on each of the five paths; its "marker unreadable" column disappears. Add one test for case 1, which fails on main and on #1240.

## Open questions for the maintainer

1. Stream record or catalogue object for the generation? (The docs plan the stream; the catalogue is where "facts about a volume" were put.)
2. Is refusing shared-FUSE writes on a held volume wanted, or should mixing modes on one volume be refused earlier, at publish?
3. A hold whose node is gone and that nobody takes over blocks FUSE writers indefinitely. Is an admin release (`objectfsctl`) needed, and does it bump the generation?
4. Should RestoreSnapshot and DeleteVolume also be refused while held? Not checked today.
5. Two releases for the upgrade, or is "old daemons fail loudly until restarted" acceptable now, which merges steps 2-4 into one release?
6. Do nothing until this lands, or merge #1240 as a stopgap? It would be deleted by step 4, which argues against.
7. Moved-aside directories are never cleaned up (unchanged from #1240).
