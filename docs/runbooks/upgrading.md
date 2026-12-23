# Upgrading ObjectFS

> **Project:** objectfs

## Pre-Upgrade Checklist

1. **Verify cluster health:** Confirm all pods in `kube-objectfs-system` are `Ready` (`kubectl get pods -n kube-objectfs-system`) and check for degraded volumes (`objectfsctl --server <controller-addr> volumes list`).
2. **Verify critical volumes:** Run a read-only integrity check including retained snapshots before starting the rollout:
   ```bash
   objectfsctl --server <controller-addr> volumes verify <volume-id> --include-snapshots
   ```
3. **Confirm KEK backup:** If `--encryption-key-file` is enabled on `objectfs-controller`, confirm an up-to-date backup of the KEK ring `Secret` exists (see [Disaster Recovery & Key Rotation Runbook](disaster-recovery.md)).

## Rolling Upgrade Order & Behavior

Upgrade workloads in `kube-objectfs-system` in the following order, waiting for each rollout to become ready before advancing:

1. **`streamserver` (`StatefulSet`):**
   - Expect a brief write pause while `objectfs-controller` reconnects its WAL streams and reconciles stream epochs.
   - If upgrading from pre-versioned WAL segments, pass `--accept-unversioned-segments` per [Compatibility](../objectfs.md#compatibility).
2. **`objectfs-controller` (`StatefulSet`):**
   - On `SIGTERM`, the controller drains every volume in a loop—sealing open local packs, completing pending `blob-durability: local` uploads, committing held writeback metadata, and flushing metadata WAL durability—bounded per attempt by `--shutdown-timeout` (default `20s`) before closing and exiting. If the controller terminates abruptly (e.g., `kill -9` or OOM) before draining, live FUSE clients detect the new controller `write_verifier` and automatically replay their active window of unacknowledged writes on reconnect.
   - If upgrading across a format transition with legacy unversioned artifacts, pass `--accept-unversioned-segments` per [Compatibility](../objectfs.md#compatibility). For KEK rotation during maintenance, follow [Disaster Recovery & Key Rotation Runbook](disaster-recovery.md).
3. **`objectfs-node-daemon` (`DaemonSet`):**
   - Supports live rolling restarts while keeping FUSE mounts serving via `objectfs-fuse-holder`.
   - On `SIGTERM`, the daemon flushes dirty `NodeCache` buffers (bounded by its 20 s shutdown flush timeout) without unmounting. On startup, the new daemon re-attaches held `/dev/fuse` descriptors from `objectfs-fuse-holder`, re-seeds negotiated `FUSE_INIT` state, and sends `FUSE_NOTIFY_RESEND` on Linux >= 6.9 to replay in-flight kernel requests.
4. **`objectfs-fuse-holder` (`DaemonSet`):**
   - **Requires node drain:** Restarting `objectfs-fuse-holder` closes every held `/dev/fuse` descriptor and tears down active FUSE mounts on that node. Upgrade one node at a time by cordoning and draining workloads (`kubectl drain <node>`), restarting the holder pod on that node, and uncordoning once ready.

## Post-Upgrade Verification

```bash
kubectl rollout status statefulset/streamserver -n kube-objectfs-system
kubectl rollout status statefulset/objectfs-controller -n kube-objectfs-system
kubectl rollout status daemonset/objectfs-node-daemon -n kube-objectfs-system
```

Confirm `streamserver`, `objectfs-controller`, and `objectfs-node-daemon` pass `/readyz` on port `8081` and all pods in `kube-objectfs-system` are `Ready` (`kubectl get pods -n kube-objectfs-system`), then re-run `objectfsctl --server <controller-addr> volumes verify <volume-id> --include-snapshots` on critical volumes and inspect [Observability Guide](observability.md) dashboards for elevated errors.
