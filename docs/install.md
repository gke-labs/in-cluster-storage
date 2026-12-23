# ObjectFS Persistent Deployment & Installation Guide

> **Project:** objectfs

This guide describes how to deploy **ObjectFS** in Kubernetes clusters with persistent cloud object storage (Google Cloud Storage or Amazon S3), a central Write-Ahead Log (WAL) buffer, and persistent local caches.

> **Important:** The `objectfs-controller` and `streamserver` pods will not start (they exit with a clear error) until you set `STORAGE_BACKEND` in the `objectfs-config` ConfigMap.

---

## Architecture Overview

Authoritative state lives in cloud object storage and the central `streamserver`. By default, `objectfs-controller` (`50Gi` RWO) and `streamserver` (`10Gi` RWO) provision local persistent caches via `volumeClaimTemplates` using the cluster's default `StorageClass` so state survives pod restarts; for clusters without dynamic volume provisioning, `k8s/objectfs.yaml` and `k8s/wal.yaml` document a `hostPath` fallback under `/var/lib/objectfs/...`.

```
+-----------------------------------------------------------------------------------------+
|                                  Kubernetes Cluster                                     |
|                                                                                         |
|  +---------------------------+               +---------------------------------------+  |
|  |   objectfs-node-daemon    |               |          objectfs-controller          |  |
|  | (DaemonSet on every node) |               |             (StatefulSet)             |  |
|  | - FUSE driver (go-fuse)   | ────────────> | - Metadata Engine (SQLite + RAM Cache)|  |
|  | - Node read/write cache   |  gRPC (50051) | - PVC: /var/lib/objectfs/controller   |  |
|  +---------------------------+               |   (50Gi; wal, metadata)               |  |
|                                              +---------------------------------------+  |
|                                                                  │                      |
|                                                                  │ WAL Replication      |
|                                                                  v                      |
|                                              +---------------------------------------+  |
|                                              |             streamserver              |  |
|                                              |      (StatefulSet, 1 replica)         |  |
|                                              | - Central in-memory WAL buffer        |  |
|                                              | - PVC: /var/lib/objectfs/streamserver |  |
|                                              |   (10Gi; segments cache)              |  |
|                                              +---------------------------------------+  |
|                                                                  │                      |
+------------------------------------------------------------------|----------------------+
                                                                   │ Flush / Commit
                                                                   v
+-----------------------------------------------------------------------------------------+
|                       Cloud Object Storage (GCS / S3 / MinIO)                           |
|  - Loose data blobs: blobs/<sha256>                                                     |
|  - Packed data blobs: packs/<volume>/<time>-<time>-<hash>.pack                          |
|  - Metadata snapshots: volumes/<volID>/meta/<stream_seq>.erofs                          |
|  - Durable WAL segment logs: streams/wal/segments/<first_pos>-<last_pos>.wal            |
+-----------------------------------------------------------------------------------------+
```

### Components

1. **`objectfs-node-daemon` (`DaemonSet`):** Runs on every node, mounting volumes via FUSE (`go-fuse`) and caching read/write data blocks.
2. **`objectfs-controller` (`StatefulSet`):** Central metadata server storing SQLite database files (`/var/lib/objectfs/controller/metadata/<volID>/metadata.sqlite`) and local WAL segment cache (`/var/lib/objectfs/controller/wal`) on a `50Gi` RWO PVC via `volumeClaimTemplates` (with a `hostPath` fallback documented in `k8s/objectfs.yaml` for clusters without a default `StorageClass`). On startup, the controller replays local WAL segments and restores published snapshots from object storage.
3. **`streamserver` (`StatefulSet`):** Central high-throughput stream buffer service backed by a `10Gi` RWO PVC via `volumeClaimTemplates` (`/var/lib/objectfs/streamserver`, with a `hostPath` fallback documented in `k8s/wal.yaml`) and background flushing to cloud object storage. Runs as a single replica.
4. **Cloud Object Storage Backend:** Google Cloud Storage (`gs://...`) or Amazon S3 / S3-compatible store (`s3://...`). New packfiles are written as `packs/<volume>/<time>-<time>-<hash>.pack` (zero-padded Unix-nanosecond seal timestamp and content SHA-256); older packs written under `blobs/` are still read when indexing the store.

---

## Prerequisites

- A Kubernetes cluster (v1.26+).
- `kubectl` configured with cluster administrator privileges.
- A Cloud Object Storage bucket (GCS or S3) with read/write access.

---

## 1. Configuring Cloud Object Storage

### Option A: Google Cloud Storage (GCS) with Workload Identity (GKE)

GKE Workload Identity allows Kubernetes workloads to securely access Google Cloud services without storing service account keys in cluster secrets.

#### Step 1: Create a GCS Bucket
```bash
export PROJECT_ID="your-gcp-project-id"
export BUCKET_NAME="your-objectfs-bucket"
export GSA_NAME="objectfs-storage-sa"
export NAMESPACE="kube-objectfs-system"

gcloud storage buckets create "gs://${BUCKET_NAME}" --project="${PROJECT_ID}" --location="us-central1"
```

#### Step 2: Create a Google Service Account (GSA) and Grant Bucket Permissions
```bash
gcloud iam service-accounts create "${GSA_NAME}" \
  --project="${PROJECT_ID}" \
  --description="Service account for ObjectFS controller and WAL buffer" \
  --display-name="ObjectFS Storage SA"

# Grant read/write access on the bucket
gcloud storage buckets add-iam-policy-binding "gs://${BUCKET_NAME}" \
  --member="serviceAccount:${GSA_NAME}@${PROJECT_ID}.iam.gserviceaccount.com" \
  --role="roles/storage.objectUser"
```

#### Step 3: Bind GSA to Kubernetes Service Accounts
Bind the Google Service Account to both `objectfs-controller` and `streamserver` Kubernetes ServiceAccounts:
```bash
gcloud iam service-accounts add-iam-policy-binding "${GSA_NAME}@${PROJECT_ID}.iam.gserviceaccount.com" \
  --project="${PROJECT_ID}" \
  --role="roles/iam.workloadIdentityUser" \
  --member="serviceAccount:${PROJECT_ID}.svc.id.goog[${NAMESPACE}/objectfs-controller]"

gcloud iam service-accounts add-iam-policy-binding "${GSA_NAME}@${PROJECT_ID}.iam.gserviceaccount.com" \
  --project="${PROJECT_ID}" \
  --role="roles/iam.workloadIdentityUser" \
  --member="serviceAccount:${PROJECT_ID}.svc.id.goog[${NAMESPACE}/streamserver]"
```

#### Step 4: Annotate Kubernetes ServiceAccounts
Annotate the ServiceAccounts in `k8s/objectfs.yaml` and `k8s/wal.yaml`:
```yaml
apiVersion: v1
kind: ServiceAccount
metadata:
  name: objectfs-controller
  namespace: kube-objectfs-system
  annotations:
    iam.gke.io/gcp-service-account: objectfs-storage-sa@your-gcp-project-id.iam.gserviceaccount.com
---
apiVersion: v1
kind: ServiceAccount
metadata:
  name: streamserver
  namespace: kube-objectfs-system
  annotations:
    iam.gke.io/gcp-service-account: objectfs-storage-sa@your-gcp-project-id.iam.gserviceaccount.com
```

---

### Option B: Amazon S3 or S3-Compatible Storage (MinIO, Ceph)

For Amazon S3 or S3-compatible object stores, configure backend URLs with query parameters:
```yaml
STORAGE_BACKEND: "s3://my-bucket/prefix?region=us-east-1&endpoint=http://minio:9000&use_path_style=true"
```

Credentials can be passed via AWS IAM Roles for Service Accounts (IRSA) or environment variables (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_REGION`) mapped to the StatefulSets.

---

## 2. Deploying ObjectFS

### Installing from a Release

Published releases attach digest-pinned manifests (`install.yaml` and `install-fuse-only.yaml`) and `objectfsctl` binaries to [GitHub Releases](https://github.com/gke-labs/in-cluster-storage/releases), and maintain a digest-pinned `release-X.Y` branch for Kustomize overlays:

```bash
# Apply the latest release directly (creates the kube-objectfs-system namespace):
kubectl apply -f https://github.com/gke-labs/in-cluster-storage/releases/latest/download/install.yaml

# Or apply via Kustomize from a release branch (also usable as a base in your own overlay):
kubectl apply -k "github.com/gke-labs/in-cluster-storage/k8s?ref=release-X.Y"
```

After applying, set `STORAGE_BACKEND` in the `objectfs-config` ConfigMap (for example with `kubectl -n kube-objectfs-system patch configmap objectfs-config --type merge -p '{"data":{"STORAGE_BACKEND":"gs://your-objectfs-bucket/data"}}'`) and restart `streamserver` and `objectfs-controller`, or compose a Kustomize overlay referencing `github.com/gke-labs/in-cluster-storage/k8s?ref=release-X.Y`.

### Deploying from a Local Checkout

#### Step 1: Configure the Object Storage Backend
Update the `objectfs-config` ConfigMap in `k8s/objectfs.yaml` (loaded via `envFrom` into `objectfs-controller`, `streamserver`, and `objectfs-node-daemon`):
```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: objectfs-config
  namespace: kube-objectfs-system
data:
  STORAGE_BACKEND: "gs://your-objectfs-bucket/data"
```

#### Step 2: Deploy WAL Buffer and ObjectFS Driver
`k8s/kustomization.yaml` includes `k8s/namespace.yaml`, `k8s/wal.yaml`, and `k8s/objectfs.yaml`:
```bash
# Deploy namespace, WAL streamserver, ObjectFS controller, CSI driver, and node daemon
kubectl apply -k k8s
```

#### Step 3: Verify Deployment
Check that all pods are running and the CSI driver is registered:
```bash
kubectl get pods -n kube-objectfs-system
kubectl get csidrivers
```

---

## 3. Storage Durability Levels & Write Modes

ObjectFS offers configurable durability levels and client write synchronization modes tailored to different workload performance and safety requirements.

### WAL Durability Levels (`--wal-durability` / `STORAGE_WAL_DURABILITY`)

For multi-node failure safety, durability should remain set to `witness` (default) or `permanent`:

| Durability Level | Acknowledgement Point | Failure Mode & Recovery Guarantee | Recommended Use Case |
| :--- | :--- | :--- | :--- |
| `local` | Acknowledged after appending to the controller's local WAL disk. | **Controller-bound:** If the controller's local disk is lost before flushing, local-only writes are lost. | Single-node testing and non-critical scratch workloads. |
| `witness` *(Default)* | Acknowledged after synchronous replication to the remote `streamserver` service. | **Crash Safe:** Survives controller restarts on the same node with local WAL cache intact. When the controller starts on a new node without local WAL history, recovery relies on published object storage snapshots; remote stream catch-up across node moves is tracked in [#185](https://github.com/gke-labs/in-cluster-storage/issues/185). | Standard production workloads requiring sub-millisecond latency and multi-pod crash safety. |
| `permanent` | Acknowledged after flushing and committing WAL segments to cloud object storage (GCS/S3). | **Disaster Safe:** Survives total cluster loss; all data is durably written to cloud object storage. | High-value data, archive outputs, and financial/audit logs. |

### Write, `close(2)`, and `fsync(2)` Durability Model (`blob-durability`)

By default (`objectfs-standard`, `blob-durability: local`, `metadata-durability: operation`):

1. **Namespace & inline operations** (`Create`, `Mkdir`, `Rename`, `Unlink`, small inline files) commit immediately to the WAL stream at the volume's `wal-durability` level (~1–2 ms with `witness`).
2. **File writes & `close(2)`** buffer in `NodeCache` on the node daemon and flush to the controller via `WriteFile` on `close(2)` (or cache pressure / periodic flush). The controller appends chunks to a locally fsynced packfile and holds the corresponding `FileChunk`/`Inode` WAL commit in memory until background pack upload to S3/GCS completes (strict **blob-before-metadata** ordering — zero dangling blobs even on controller PVC loss). Live FUSE clients retain unacknowledged chunks in a bounded active window and automatically replay them if the controller crashes and restarts.
3. **`fsync(2)` / `fdatasync(2)`** is the end-to-end durability barrier: FUSE flushes any remaining dirty buffers and the controller seals the open local pack, waits for S3/GCS upload completion, commits the held metadata to the WAL, and waits for `wal-durability`.
4. **Synchronous object-store opt-in (`objectfs-sync-on-close`):** Workloads that require every `WriteFile`/`close(2)` to upload blobs directly to S3/GCS before returning can use the `objectfs-sync-on-close` StorageClass (`parameters: blob-durability: object-store`). For full details, see [ObjectFS Durability Configuration](objectfs.md#4-durability-configuration-blob-durability-metadata-durability-wal-durability).

---

## 4. Verifying Installation & Controller Restart Persistence

To verify that ObjectFS is correctly configured and persistent across controller restarts:

### Step 1: Deploy a Test Workload
Create a test Pod using dynamic provisioning via the `objectfs-standard` StorageClass:

```yaml
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: verify-pvc
spec:
  accessModes:
    - ReadWriteMany
  storageClassName: objectfs-standard
  resources:
    requests:
      storage: 10Gi
---
apiVersion: v1
kind: Pod
metadata:
  name: verify-writer
spec:
  containers:
    - name: app
      image: alpine
      command:
        - /bin/sh
        - -c
        - |
          echo "objectfs-durability-test-data" > /data/persistence-check.txt
          sync
          echo "Wrote test data successfully"
          sleep 3600
      volumeMounts:
        - name: storage
          mountPath: /data
  volumes:
    - name: storage
      persistentVolumeClaim:
        claimName: verify-pvc
```

Apply the workload and check that the file was written:
```bash
kubectl apply -f verify.yaml
kubectl wait --for=condition=Ready pod/verify-writer --timeout=60s
kubectl exec verify-writer -- cat /data/persistence-check.txt
```

### Step 2: Delete the Writer Pod
```bash
kubectl delete pod verify-writer
```

### Step 3: Restart the ObjectFS Controller
Simulate controller crash or pod relocation by deleting the controller pod:
```bash
kubectl delete pod objectfs-controller-0 -n kube-objectfs-system
kubectl wait --for=condition=Ready pod/objectfs-controller-0 -n kube-objectfs-system --timeout=120s
```

### Step 4: Verify Data Read-Back
Launch a reader Pod to verify that the SQLite metadata index and WAL segments were restored from object storage and `streamserver`:

```yaml
apiVersion: v1
kind: Pod
metadata:
  name: verify-reader
spec:
  containers:
    - name: app
      image: alpine
      command:
        - /bin/sh
        - -c
        - |
          cat /data/persistence-check.txt
          sleep 3600
      volumeMounts:
        - name: storage
          mountPath: /data
  volumes:
    - name: storage
      persistentVolumeClaim:
        claimName: verify-pvc
```

```bash
kubectl apply -f verify-reader.yaml
kubectl wait --for=condition=Ready pod/verify-reader --timeout=60s
kubectl logs verify-reader
```

Expected output:
```
objectfs-durability-test-data
```

Clean up verification resources:
```bash
kubectl delete pod verify-reader
kubectl delete pvc verify-pvc
```
