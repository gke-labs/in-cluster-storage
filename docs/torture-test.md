# ObjectFS Torture Test

> **Project:** objectfs

The ObjectFS Torture Test (`TestObjectFSTortureE2E`) is a multi-node concurrency and chaos stress test designed to uncover failure modes and race conditions arising from interactions under disruption.

While presubmit gates validate components in isolation (e.g. running single-instance `fsx` or killing a single component once), the torture test exercises the full system under concurrent load and recurring disruptions, enforcing a hard "nothing may hang" bound.

---

## 1. Workload Architecture

The test spins up a 2-worker Kind cluster with a single ObjectFS volume mounted on both nodes via the CSI driver. The controller is deployed with `--debug-mutation-check` and node daemons with `--debug` to enable FUSE request tracing.

Three concurrent workloads run for a configurable duration (default: 10 minutes for nightly runs; 2 minutes for local smoke testing):

1. **Concurrent `fsx × K` per node (default K=4):**
   - Each `fsx` instance runs against its own dedicated file (e.g. `/data/fsx_n1_0.bin`), ensuring single-writer validity per file while stressing concurrent controller commits.
   - Operations use the full POSIX gate profile with mapped writes enabled (`-l 16777216 -o 65536 -p 200 -C -I -0 -B -J -E`).
   - Seeds for all instances are derived from a master run seed and printed in the test log for deterministic replay.

2. **Metadata Churn Generator (Node 1):**
   - Continuously performs `mkdir`, create, `rename`, `unlink`, and `symlink` operations across a nested tree in `/data/churn/`.
   - Files verified cross-node (`file1.bin`, `file2_renamed.bin`) are generated and hashed in container-local `/tmp` first, then copied to `/data` with `conv=fsync` and explicitly fsynced after rename (`sync`).
   - Synchronizes directory metadata via directory `sync` and records the pre-computed expected hashes strictly after `sync` returns.

3. **Cross-Node Readers (Node 2):**
   - A writer on Node 1 generates each checkpointed file in container-local `/tmp`, computes its expected SHA256 hash there, copies it to `/data` with `dd conv=fsync`, and records the expected hash in a durability manifest only after `fsync` returns.
   - Node 2 reads each checkpointed file back using `dd` and `sha256sum` (via plain `read(2)`, avoiding `splice`/`sendfile` stale EOF per #278) and compares against the manifest.
   - Cross-node churn verification: Node 2 verifies that the synced directories and files in `/data/churn` exist and match the SHA256 hashes recorded on Node 1. Cross-node content checks are made only on fsynced files; data closed without fsync becomes visible on other nodes asynchronously, once the sync-on-close pack is uploaded and the metadata is durable; the 30 s background interval is the fallback, not the bound.

---

## 2. Disruption Schedule

During the run, the test executes timed disruptions:
- **Controller Kill:** Force-kills `objectfs-controller-0` every ~90 seconds.
- **WAL Buffer Kill:** Force-kills `wal-buffer-0` every ~120 seconds (offset from controller kills).
- **Controller & Object Store Outages:** Scales `objectfs-controller` to 0 replicas for 10 seconds once per run and injects 15-second `fakes3` outages with a forced `wal-buffer-0` kill during each outage, staying within the 30-second RPC timeout so `fsx` survives both as pauses.
- **Mid-Run Snapshot:** Creates an online snapshot (`objectfsctl snapshots create`) midway through the workload.
- **Node Daemon Restart:** Deferred pending #132 (FUSE fd handoff is required for existing mounts to survive daemon restarts).
- **Watch Stream Kill:** Evaluated; watch streams share the primary gRPC port (50051) with controller RPCs, so stream-only disruption is skipped.

---

## 3. The Five Invariants

A violation of any invariant results in an immediate test failure and triggers a complete diagnostic log dump (controller, WAL buffer, both node daemons, and `fsx` operations):

1. **Invariant 1: Nothing Hangs:**
   Every step (workload iteration, reader verification, disruption recovery) executes under a hard deadline (default: 60 seconds). A timeout fails immediately naming the specific step rather than stalling until the global Go test timeout.
2. **Invariant 2: `fsx` Integrity:**
   Every `fsx` instance must run for the full load duration and exit 0. Any earlier exit, non-zero exit status, or hang fails the run with the instance's last log lines and `.fsxops` dump; all `fsx` logs and `.fsxops` files are uploaded as artifacts.
3. **Invariant 3: Durability:**
   Every file written and acknowledged after `fsync` must match its expected SHA256 hash when read on the other node (cross-node content checks are made only on fsynced files; data closed without fsync becomes visible on other nodes asynchronously, once the sync-on-close pack is uploaded and the metadata is durable; the 30 s background interval is the fallback, not the bound), and must persist byte-for-byte on a fresh cross-node mount of the live volume taken at the end of the run (at least one checkpointed file must be verified). (Note: Snapshot restore verification is pending an external restore RPC / CSI snapshot dataSource path, tracked in #320).
4. **Invariant 4: Bounded Outage Failure & Progress:**
   Shell workload operations may fail with `EIO` only during an injected outage window (plus the recovery bound from #299). Any error outside an outage window—and any non-`EIO` error at any time—is a hard failure. At the end of the run, each shell workload loop (metadata churn, checkpoint writer, cross-node reader) must have completed at least one successful step per minute of run time.
5. **Invariant 5: No Silent Divergence (and No Unexpected Container Restarts):**
   Every objectfs container (controller, stream server, node daemon, FUSE holder) must match its test-injected kill count with zero unexpected restarts, catching panics such as `--debug-mutation-check` and stats divergence checks and printing the previous container log on mismatch. At the conclusion of the test, recursive tree checksums across Node 1, Node 2, and the fresh mount verifier must be byte-identical. (Snapshot restore verification is tracked in #320).

---

## 4. Running the Test

### Local Smoke Run (2 minutes)
```bash
OBJECTFS_E2E_GROUP=torture RUN_E2E=1 OBJECTFS_TORTURE_DURATION=2m go test -v ./tests/e2e -timeout 40m
```

### Nightly Periodic Run (10 minutes)
Run via the periodic CI runner:
```bash
./dev/ci/periodics/ap-torture
```

### Bisect / Hang-Rate Measurement Mode
Run a loop with multiple iterations to measure hang frequency:
```bash
OBJECTFS_E2E_GROUP=torture RUN_E2E=1 OBJECTFS_TORTURE_DURATION=2m go test -v -count=10 ./tests/e2e -timeout 120m
```

---

## 5. Replaying a Seed

Every run prints the master seed and per-instance seeds:
```text
fsx Node 1 instance 2: seed=428938192847291 file=/data/fsx_n1_2.bin
```

To replay a specific failure locally:
1. Build the standalone `fsx` binary:
   ```bash
   ./dev/tasks/build-fsx
   ```
2. Start a local FUSE mount via `fuse-start`:
   ```bash
   ./dev/tasks/fuse-start -- .build/bin/fsx -N 1000 -S 428938192847291 -l 16777216 -o 65536 -p 200 -C -I -0 -B -J -E replay.bin
   ```

---

## 6. Resolved Failure Modes & Regression Tracking

- **WAL buffer restart recovery (previously #308 / #291):**
  When `wal-buffer-0` is force-killed, the controller's replication stream reconnects and pending `fsync` operations complete durably without stalling. Following the fix in #323, any hang or timeout following a forced WAL buffer restart is enforced as a hard Invariant 1 failure.
