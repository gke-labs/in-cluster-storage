# Disaster Recovery & Key Rotation Runbook

> **Project:** objectfs

For the encryption key hierarchy and `--encryption-key-file` schema, see [Client-Side Encryption at Rest](../objectfs.md#client-side-encryption-at-rest).

## Authoritative State & RPO

Only two artifacts are required to rebuild an ObjectFS deployment from scratch:

1. **Remote object-storage bucket** containing `meta/encryption-key.json` (when encrypted), `streams/` (WAL segments and SDS snapshots), and `packs/` (file data packfiles).
2. **`--encryption-key-file` KEK ring** (when encryption is enabled) containing every KEK ID referenced by `meta/encryption-key.json` or any volume's `VolumeInfo`.

Local PVs (`streamserver` `--data-dir`, `objectfs-controller` `--wal-dir` and `--metadata-dir`) are derived caches and do not require backups. Under both the default `local` writeback mode (which holds `FileChunk`/`Inode` WAL commits until pack upload completes) and `object-store` mode, no WAL row ever references an un-uploaded pack. Recovery includes every write durable in object storage at the time of loss (uploaded packs whose metadata committed to WAL, snapshots, and WAL segments flushed via `--wal-durability=permanent`, periodic `--flush-interval`, or explicit `Flush`).

## Cold-Bucket Cluster Rebuild

1. **Fence the old deployment:** Confirm the previous `streamserver` and `objectfs-controller` instances are terminated and can no longer write to the bucket.
2. **Configure bucket and keys in the new cluster:** Point `ConfigMap/objectfs-config` (`STORAGE_BACKEND`) at the existing bucket. If the bucket is encrypted, recreate the Kubernetes `Secret` holding the backed-up KEK ring (`0600`) and pass `--encryption-key-file=<path>` to `objectfs-controller`.
3. **Start `streamserver` with an empty `--data-dir`:** Deploy `k8s/wal.yaml` and wait for `/readyz`. On startup, `streamserver` scans `streams/` in the bucket and recovers all stream positions and uncovered segments into its fresh PV.
4. **Start `objectfs-controller` with empty `--wal-dir` and `--metadata-dir`:** Deploy `k8s/objectfs.yaml` and wait for `/readyz`. On first request, the controller unwraps `K_meta` from `meta/encryption-key.json`, replays the meta stream, and rebuilds per-volume indexes on demand from each volume's latest snapshot and WAL stream.
5. **Verify recovery:** Run `objectfsctl volumes list` and `objectfsctl snapshots list <volume>`, confirm expected files and snapshots read back intact, and confirm new writes succeed before resuming production traffic.

## KEK Rotation (`--encryption-key-file`)

1. **Append the new KEK:** Generate a 32-byte key (`openssl rand -base64 32`) and add it under a new ID in `"keys"` while **retaining all previous KEK IDs** still referenced by `meta/encryption-key.json` or existing volumes.
2. **Promote `primary_key_id`:** Update `"primary_key_id"` in the key file to the new key ID and update the Kubernetes `Secret` mounted into `objectfs-controller`.
3. **Restart `objectfs-controller`:** Run `kubectl rollout restart statefulset/objectfs-controller -n kube-objectfs-system` and wait for `/readyz`. The controller validates the ring at startup, wraps newly created volumes with the new primary KEK, and continues unwrapping existing `K_meta` and volumes with the retained older KEKs.
4. **Retire old KEKs only when unreferenced:** Do not remove an older KEK ID from `"keys"` while `meta/encryption-key.json` or any retained `VolumeInfo` in the bucket still references it.
