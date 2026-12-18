# One writer per stream: who says a writer was superseded

Design study, 2026-12-18, against main e37653bf. Nothing posted, nothing changed in the repository.

Read: `proto/wal.proto`; `pkg/wal/buffer/server.go`, `writer_lock.go`, `stream_store.go`; `pkg/wal/client/client.go`; the controller's uses of `Degraded()`; PR #845 (diff, commit message, reviews); the commit messages of #857, #862, #861, #992; issues #649 (all comments) and #650. Run: on main, `go test ./pkg/wal/buffer -run` for the three epoch tests, `TestDecideGrant`, and the restart / expired-holder lock tests (7 pass). Greps for writers of `Hello.epoch` and readers of `HelloAck.resumed`. The proposal itself was not trialled.

## Problem

A stream must have one writer, and a writer that has been replaced must stop. Today the stream server enforces "one attached client id at a time" but never tells a replaced client that it was replaced; the client is granted again later and carries on.
#845 makes the client work it out (head comparison plus a read of the record at the head on every reconnect). The server is the
owner of the fact and can say it, if it keeps one durable number per stream.

## Today's mechanisms

1. Writer lock (`attachSession`, server.go:989; `decideGrant`, server.go:215). The server knows, per stream: holder client id, holder session count, records in flight, last session end (memory), and a holder file `<dataDir>/writer-locks/<stream>` holding only the hex client id (writer_lock.go:98; fsync, rename, directory fsync before the grant is acknowledged).
   - Another client id is refused at once with `Unavailable` + resend detail while the holder is attached, has records in flight, or is within 15 s of its last session end (server.go:225-232, 244-254).
   - A clean half-close clears the holder and removes the file (server.go:1145-1158). An unclean end starts the grace period.
   - The eviction pass (every tick, at most 1 s) removes the file and forgets the holder once grace has passed (server.go:889-906); the stream state is evicted only when the file names nobody (server.go:911). So about 16 s after a disconnect the server remembers nothing about who held the lock.
   - After a server restart the file is reloaded and grace counts from server start (server.go:1040-1043).
   - `HelloAck.resumed` is true only when the recorded holder equals the requester (server.go:222). It is false, although nobody else wrote, after any disconnect longer than grace, after a clean release, and after eviction. No production code reads it (the only non-test references are the two server lines that set it).
2. Writer epoch (`Hello.epoch`, wal.proto:57). The server refuses a Hello whose epoch is lower than the highest accepted (server.go:1080, `Fenced` detail, server.go:283), accepts equal, adopts higher and then ends attached lower sessions (server.go:1278-1297) and drops their queued records at commit (server.go:1708). The accepted epoch is memory only (server.go:165): forgotten on restart and eviction. Verified: no client or controller sets `Hello.epoch` (client.go:1217-1220 sends stream id and client id only); the only senders are buffer tests. The durable-epoch change was closed unmerged, and #649 (2026-11-21, order of work item 5) records the decision to remove the epoch.
3. Client reconciliation (`handleHelloAck`, client.go:1239), run identically on first connect and on every reconnect of a ready handle (the state only changes from connecting, client.go:1053):
   - server head beyond local head: adopt it and continue numbering (client.go:1246-1249), no error;
   - local head beyond server head and the record at the server head differs (one `Tail` read): truncate local records, fail their waiters with `ErrRecordDiscarded`, continue (client.go:1287-1331);
   - equal heads: nothing is compared; `Wait(Witness)` on the local record at the head succeeds. The first two are only ever correct on a handle's first connect (records recovered from an earlier process). On a handle that has been ready, each of the three means another writer wrote, and continuing leaves the application's in-memory state on a history that no longer exists. The server also drops a replayed record at or below its head as a duplicate without comparing content (server.go:1596).
4. Controller: nothing automatic. `Degraded()` is set only by a failed local truncate (client.go:825); it becomes `EIO` (service.go:62) and `WAL_STREAM_DEGRADED` in volume info (service.go:1927, 2325); `RepairVolume` is the manual way out and already moves the local segments aside (service.go:2603-2634).

| Situation (A held the lock) | Server knows | Server tells A today | A does today |
|---|---|---|---|
| Reconnect within grace | holder = A | granted, resumed | replays unacknowledged records. Correct |
| Reconnect after grace (about 16 s) | nothing (file removed) | granted, not resumed | same. Correct, by luck of nobody claiming |
| Server restart | holder = A from file; epoch lost | granted, resumed; watermark may be lower | replays. Correct |
| Idle eviction | nothing | granted, not resumed | replays. Correct |
| B was granted, wrote nothing, left | holder = B, or nothing | refused (resend) while B attached or in grace; then granted, not resumed | retries; then replays its records on top of what B loaded. Silent |
| B wrote | same; not that A was replaced | same | adopts B's head, or discards its own tail, or (equal heads) reports its record durable. Silent |
| B is attached now | holder = B, attached | refused (resend, 1 s), indefinitely | retries for ever; `Append` succeeds locally; stale reads served |
| A's process restarted | new client id (per process, client.go:86): a different client | refused for grace after a crash; at once after a clean close | first-connect path: adopt server head, replay or discard recovered records |

## Options

A. Server-issued number (lock generation). The server keeps one counter per stream in the holder file, increments it on every grant that is a claim, returns it in `HelloAck`; a reconnecting handle presents it. Different from the stored number: typed terminal refusal. Equal: resumed, whatever else the server has forgotten.
   - Persist: the counter beside the holder id; the file is kept (holder emptied) on release and expiry, never removed.
   - Restart and eviction: the file answers; no false loss, no missed loss.
   - Client: one stored number, one terminal state; no head comparison on a handle that has been ready.
B. Client-asserted epoch (today's unused path, as in #650). The number has to come from somewhere before a control plane exists: a counter in the volume's catalogue object under `volumes/<id>/`, incremented at every open with a conditional put. That is an object-store write on the open path and a second owner of the fact; the server would also need the durable epoch file that was closed unmerged. Two controllers that both increment fence each other in turn; the grace period is what stops that today, so the lock would stay as well. The epoch replaces the lock only once something above the stream decides takeover, which does not exist yet.
C. Server-side minimum: remember "granted to a different client id since" and say so in `HelloAck`. The holder file must then keep superseded ids, or a per-client marker, for ever; a counter is the compact form of exactly that. C done properly is A.

In all three the client's reaction and the controller's reaction are the same; they differ in who issues the number and what the server must keep.

## Recommendation: A, built from the epoch code that already exists

The server already has the comparison, the ending of attached superseded sessions, the dropping of their queued records and the typed `Fenced` detail. What is wrong is who issues the number (the client; nobody does) and that it is not durable. Change the issuer to the server and store it in the holder file. This is one mechanism: the epoch is the lock's grant number.

Invariant. Every grant of a stream's writer lock that is a claim gets a new epoch, issued by the stream server and durable before the grant is acknowledged. The server accepts records only from sessions presenting the current epoch; a handle presenting any other epoch is refused with `Fenced` and is finished for good. A handle that has been granted never compares histories: either the server confirms its epoch, and then nobody else was granted, or it is fenced.

Rules.
- `Hello.epoch` = 0 is a claim (a handle's first Hello). Granted under today's rules (holder attached, in flight, grace for other client ids), the epoch is incremented and saved, `HelloAck.epoch` returns it. A claim always increments, also for the holder's own client id; an older session of that id is ended by the existing superseded-session path.
- `Hello.epoch` = N, non-zero: if N is the stored epoch, granted with no file write and no grace check; otherwise `Fenced`, checked before `decideGrant`, so a replaced writer is told at once even while the new one is attached (the case #845 left out of scope).
- Client: keeps the epoch on the ready state; `Fenced` moves it to the terminal refused state with a typed error; a ready handle's reconnect only replays. A server head beyond the local head on a confirmed epoch is an invariant violation and is terminal too, not adopted.
- "Another client was granted and wrote nothing" is a loss under this rule (it is not under #845). That is intended: the other client loaded the volume without A's unacknowledged records and may have served that view.
- The grace period stays. It decides who may claim; the epoch says who was replaced. Under #650 the control plane's decision would become an input to the claim rule (permission to claim while a holder is attached); the fence does not change.

Is client-side inference needed anywhere? Not for a handle that has been granted. Two cases the server cannot answer:
- A new process with recovered local records (first connect) presents no epoch, so the server cannot say whether those records belong to a grant that still stands. Today's comparison stays for that state only. It predates #845. Storing the epoch beside the local segments would remove it as well (see open questions).
- The stream server's data directory is lost: the counter restarts and an old handle's number could match again. Seed the first epoch of a stream with no file from the clock, so it cannot.

Compatibility. Old client, new server: always sends 0, so every reconnect is a claim; it is granted or refused exactly as today and behaves as today (never two attached writers, never told it was replaced). New client, old server: `HelloAck.epoch` is 0; the client fails the handle with an error naming the server version. Controller and stream server ship from one tree.

## Deleted and added (rough)

Deleted: `HelloAck.resumed` and the `resumed` result of `decideGrant`; the client-asserted meaning of `Hello.epoch` (the "higher epoch is adopted" branch); holder-file removal (`remove`, `clearLocked`) in favour of a save with an empty holder; on the client, the ready handle's route into adopt-head and Tail-compare-discard. Not added: #845's two states, its eleven-row table, `releaseLostLock`, `ErrWriterLockLost` (152 production lines, 307 test lines). A fenced handle is never granted, so there is no grant to hand back. Added: epoch in the holder file and in `HelloAck`; the claim/confirm rule (server, about +70/-50); client epoch field, the `Fenced` classification, the zero-epoch check (about +50/-15, on top of #992's state); controller reaction (about 30).

## Open pull requests

- #845: close; replaced by steps 1 to 3. Its test scenarios carry over (below); its cuttable-connection fixture can be reused.
- #992: keep and merge first. Its terminal `stateRefused` is the one path for every terminal refusal; step 3 adds `Fenced` to its classification (it left fencing out on the grounds that the server forgets the epoch; step 1 removes that ground). Its sequence-gap refusal is classified by status code; a typed detail for it is a separate small change.
- #857: close and re-cut as step 4 (its 17 production lines stand: in the lookup, close the fenced volume without draining, drop it, load again by the first-open path; the check becomes the typed fenced error, not a degraded cause).
- #862: close. The half that is needed for correctness, moving the local stream segments aside so the reopened handle does not replay a fenced grant's records, is one call to the existing `MoveSegmentsAside` and goes into step 4. The staging directory half preserves data that was never acknowledged as durable and that nothing reads back.
- #861: hold; decide after step 4. It is independent of how the loss is detected, and under #650 a request to a replaced owner should go to the new owner, not be sent again to the old one.

## Steps (each leaves main correct)

1. wal/buffer: holder file carries the epoch and is kept on release and expiry (format `<epoch> <hex id>`; the old format reads as epoch 0). No behaviour change. About 100 lines with tests.
2. proto + wal/buffer: the server issues the epoch on a claim, returns it, refuses any other non-zero epoch with `Fenced`; `resumed` removed. Old clients behave as today. Rewrites the four epoch tests. About 180.
3. wal/client (after #992): present and keep the epoch; `Fenced` is terminal with a typed error; ready handles stop comparing; zero epoch from the server fails. About 200 with tests.
4. objectfs/controller: drop and reload a fenced volume, moving its local segments aside. About 180 with one two-controller test.

Acceptance checks, from #845's tests, against the real in-process server:
- lost with equal heads: A's `Wait` fails with the fenced error; the stream holds B's record;
- lost with the server head beyond: same, and A sends nothing;
- not lost across a server restart, and (new) not lost after grace expiry and eviction;
- lost after a dropped `HelloAck`: A presents its old epoch and is refused; no grant is made, so nothing depends on the ack;
- (new) A is fenced while B is still attached; (new) B granted, wrote nothing, released: A is fenced.

## Open questions for the maintainer

1. #649 (2026-11-21) says "there is no epoch; a client never asserts that it is the writer" and schedules its removal; #650 (2026-11-16) says the control plane assigns an epoch and the server fences by it. This note keeps the wire name `epoch` but makes it server-issued (a receipt, not an assertion). Is that the reconciliation, and is the name `epoch` or `lock generation`?
2. A claim by the holder's own client id: new epoch that ends its older session (proposed), or today's shared grant (`TestWriterLock_DefaultClientIDSharedInProcess`)?
3. Store the epoch beside the client's local segments, so a restarted process confirms its grant instead of claiming? That removes the last content comparison and the 15 s wait after a controller crash, but lets a new process resume a grant.
4. After a fence, should the controller reload at once (proposed, the only way back today) or stay unloaded until told?
5. Staged data of a fenced volume: deleted by `Close` as today (proposed), or moved aside as decided on 2026-11-24?
6. #861: keep, or leave "send it again" to the owner-record work in #650?
