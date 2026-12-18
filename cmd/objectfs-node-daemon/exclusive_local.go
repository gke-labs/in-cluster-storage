/*
Copyright 2026 Google LLC

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/errutil"
	"github.com/gke-labs/in-cluster-storage/pkg/grpcutil"
	"github.com/gke-labs/in-cluster-storage/pkg/scoped"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// requestedCheckpointTimeout bounds a controller-requested checkpoint replay
// to match the controller's 60s wait for AckCheckpoint.
const requestedCheckpointTimeout = 60 * time.Second

const (
	checkpointIntervalFile      = "checkpoint_interval"
	targetPathFile              = "target_path"
	holdLostMarkerFile          = "hold_lost"
	spanExclusiveLocalUnpublish = "objectfs.node_daemon.exclusive_local.unpublish"
	attributeVolume             = "objectfs.volume"
	attributePreservedPath      = "objectfs.exclusive_local.preserved_path"
)

func writeHoldLostMarker(ctx context.Context, volumeDirectory string, holdError error) {
	markerPath := filepath.Join(volumeDirectory, holdLostMarkerFile)
	if err := os.WriteFile(markerPath, []byte(holdError.Error()), 0644); err != nil {
		scoped.Error(ctx, err, "failed to write hold-lost marker", "path", markerPath)
	}
}

func readHoldLostMarker(volumeDirectory string) (string, bool, error) {
	data, err := os.ReadFile(filepath.Join(volumeDirectory, holdLostMarkerFile))
	if err != nil {
		if os.IsNotExist(err) {
			return "", false, nil
		}
		return "", false, err
	}
	reason := strings.TrimSpace(string(data))
	if reason == "" {
		reason = "exclusive hold lost to another node"
	}
	return reason, true, nil
}

func moveAsideLostVolumeDirectory(volumeDirectory string) (string, error) {
	asideDirectory := fmt.Sprintf("%s.lost-%s", volumeDirectory, time.Now().UTC().Format("20060102T150405.000000000Z"))
	if err := os.Rename(volumeDirectory, asideDirectory); err != nil {
		if os.IsNotExist(err) {
			return "", nil
		}
		return "", err
	}
	upperAside := filepath.Join(asideDirectory, "upper")
	if fileInfo, err := os.Stat(upperAside); err == nil && fileInfo.IsDir() {
		return upperAside, nil
	}
	return asideDirectory, nil
}

func isExclusiveLocalDir(volumeDir string) bool {
	if fi, err := os.Stat(filepath.Join(volumeDir, "upper")); err == nil && fi.IsDir() {
		return true
	}
	if b, err := os.ReadFile(filepath.Join(volumeDir, "mode")); err == nil && strings.TrimSpace(string(b)) == "exclusive-local" {
		return true
	}
	return false
}

func isUpperNonEmpty(upperPath string) (bool, error) {
	f, err := os.Open(upperPath)
	if err != nil {
		if os.IsNotExist(err) {
			return false, nil
		}
		return false, err
	}
	defer errutil.CloseAndLog(f, "upper directory")

	names, err := f.Readdirnames(1)
	if err != nil && err.Error() != "EOF" {
		return false, err
	}
	return len(names) > 0, nil
}

func isNotMountPoint(path string) (bool, error) {
	stat, err := os.Stat(path)
	if err != nil {
		if os.IsNotExist(err) {
			return true, nil
		}
		return false, err
	}
	parentPath := filepath.Dir(path)
	parentStat, err := os.Stat(parentPath)
	if err != nil {
		return false, err
	}
	return stat.Sys().(*syscall.Stat_t).Dev == parentStat.Sys().(*syscall.Stat_t).Dev, nil
}

func unmountTarget(ctx context.Context, targetPath string) error {
	if err := syscall.Unmount(targetPath, 0); err != nil {
		if err == syscall.EBUSY {
			scoped.Log(ctx).Info("target path busy, attempting lazy unmount (MNT_DETACH)", "target", targetPath, "err", err)
			if detachErr := syscall.Unmount(targetPath, syscall.MNT_DETACH); detachErr != nil && detachErr != syscall.EINVAL && detachErr != syscall.ENOENT {
				return fmt.Errorf("failed to lazy unmount %s: %w", targetPath, detachErr)
			}
		} else if err != syscall.EINVAL && err != syscall.ENOENT {
			return fmt.Errorf("failed to unmount %s: %w", targetPath, err)
		}
	}
	return nil
}

// parseMountGroup parses the volume mount group from capability.
// It returns the group ID and true if a valid group was specified, false if unspecified,
// or an InvalidArgument error if the group is not a valid 32-bit unsigned numeric group ID
// or is 4294967295 (which corresponds to -1 in chown).
func parseMountGroup(capability *csi.VolumeCapability) (groupID uint32, present bool, err error) {
	if capability == nil || capability.GetMount() == nil || capability.GetMount().GetVolumeMountGroup() == "" {
		return 0, false, nil
	}
	mountGroup := capability.GetMount().GetVolumeMountGroup()
	parsed, parseErr := strconv.ParseUint(mountGroup, 10, 32)
	if parseErr != nil || parsed == 4294967295 {
		return 0, false, status.Errorf(codes.InvalidArgument, "invalid volume mount group %q", mountGroup)
	}
	return uint32(parsed), true, nil
}

// applyMountGroup changes the group ownership of targetPath to groupID,
// and sets the group-write and setgid permission bits.
//
// CSI specification for VolumeCapability.MountVolume.volume_mount_group
// (https://github.com/container-storage-interface/spec/blob/master/spec.md):
//
//	"If SP has VOLUME_MOUNT_GROUP node capability and CO provides this field then
//	SP MUST ensure that the volume_mount_group parameter is passed as the group
//	identifier to the underlying operating system mount system call, with the
//	understanding that the set of available mount call parameters and/or mount
//	implementations may vary across operating systems. Additionally, new file
//	and/or directory entries written to the underlying filesystem SHOULD be
//	permission-labeled in such a manner, unless otherwise modified by a workload,
//	that they are both readable and writable by said mount group identifier."
//
// An overlay mount has no group option, so the group cannot be passed to the mount
// call. The setgid, group-writable root is how new entries come to be readable and
// writable by the group.
func applyMountGroup(targetPath string, groupID uint32) error {
	if err := os.Chown(targetPath, -1, int(groupID)); err != nil {
		return fmt.Errorf("failed to chown %s to group %d: %w", targetPath, groupID, err)
	}
	fileInfo, err := os.Stat(targetPath)
	if err != nil {
		return fmt.Errorf("failed to stat %s: %w", targetPath, err)
	}
	stat, ok := fileInfo.Sys().(*syscall.Stat_t)
	if !ok {
		return fmt.Errorf("stat %s: failed to get sys Stat_t", targetPath)
	}
	mode := (stat.Mode & 07777) | 0020 | 02000
	if err := unix.Chmod(targetPath, mode); err != nil {
		return fmt.Errorf("failed to chmod %s: %w", targetPath, err)
	}
	return nil
}

func (d *objectFSDriver) publishExclusiveLocal(ctx context.Context, req *csi.NodePublishVolumeRequest, volumeID string) (*csi.NodePublishVolumeResponse, error) {
	log := scoped.Log(ctx).WithValues("volume", volumeID)
	ctx = scoped.WithLog(ctx, log)
	targetPath := req.GetTargetPath()
	mountID := targetPath
	log.Info("publishing ObjectFS volume in exclusive-local mode", "target", targetPath)

	notMnt, err := isNotMountPoint(targetPath)
	if err != nil {
		return nil, fmt.Errorf("failed to check if %s is a mount point: %w", targetPath, err)
	}
	if !notMnt {
		log.Info("volume already mounted", "target", targetPath)
		return &csi.NodePublishVolumeResponse{}, nil
	}

	groupID, groupPresent, err := parseMountGroup(req.GetVolumeCapability())
	if err != nil {
		return nil, err
	}

	volumeDir := filepath.Join(d.cacheDir, volumeID)
	lowerPath := filepath.Join(volumeDir, "lower")
	upperPath := filepath.Join(volumeDir, "upper")
	workPath := filepath.Join(volumeDir, "work")

	client, err := d.getClient(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get controller client: %w", err)
	}

	// 1. Acquire exclusive hold from controller before touching local state or materialising.
	// If another node holds the lease, controller returns codes.Aborted, which we surface as
	// a retryable CSI error so kubelet retries publish with backoff.
	acquireRequest := &pb.AcquireExclusiveRequest{
		VolumeId: volumeID,
		NodeId:   d.nodeID,
		MountId:  mountID,
	}
	acqResp, err := grpcutil.Retry(ctx, func(ctx context.Context) (*pb.AcquireExclusiveResponse, error) {
		return client.AcquireExclusive(ctx, acquireRequest)
	})
	if err != nil {
		st, ok := status.FromError(err)
		if ok && st.Code() == codes.Aborted {
			log.Info("volume is held by another node, retrying publish", "err", err)
			return nil, err
		}
		return nil, fmt.Errorf("failed to acquire exclusive hold for volume %s: %w", volumeID, err)
	}
	log.Info("acquired exclusive hold",
		"node", d.nodeID, "mount", mountID, "leaseExpiry", acqResp.GetHold().GetLeaseExpiry().AsTime().Format(time.RFC3339))

	var publishSuccess bool
	defer func() {
		if !publishSuccess {
			relCtx, relCancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer relCancel()
			releaseRequest := &pb.ReleaseExclusiveRequest{
				VolumeId: volumeID,
				NodeId:   d.nodeID,
				MountId:  mountID,
			}
			if _, relErr := grpcutil.Retry(relCtx, func(ctx context.Context) (*pb.ReleaseExclusiveResponse, error) {
				return client.ReleaseExclusive(ctx, releaseRequest)
			}); relErr != nil {
				log.Info("failed to release hold on publish failure", "mount", mountID, "err", relErr)
			}
		}
	}()

	// Check if a previous session lost its exclusive hold or left an uncommitted upper layer.
	if reason, lost, err := readHoldLostMarker(volumeDir); err != nil {
		return nil, fmt.Errorf("failed to check hold-lost marker in %s: %w", volumeDir, err)
	} else if lost {
		preservedPath, moveError := moveAsideLostVolumeDirectory(volumeDir)
		if moveError != nil {
			return nil, fmt.Errorf("failed to move aside lost volume directory %s: %w", volumeDir, moveError)
		}
		scoped.Error(ctx, errors.New(reason), "previous session lost exclusive hold; moved local volume directory aside instead of replaying", "path", preservedPath)
	} else if hasLeftover, err := isUpperNonEmpty(upperPath); err != nil {
		return nil, fmt.Errorf("failed to inspect upper directory at %s: %w", upperPath, err)
	} else if hasLeftover {
		log.Info("found non-empty upper directory from previous uncommitted session, replaying checkpoint first", "path", upperPath)
		opList, scanErr := ScanUpperLayer(ctx, lowerPath, upperPath)
		if scanErr != nil {
			return nil, fmt.Errorf("failed to scan leftover upper layer at %s: %w", upperPath, scanErr)
		}
		if _, replayErr := ReplayOperations(ctx, client, volumeID, opList); replayErr != nil {
			// On failure, leave upper intact and fail publish naming upperPath
			return nil, fmt.Errorf("failed to recover and commit leftover upper layer from previous session at %s: %w", upperPath, replayErr)
		}
		log.Info("successfully recovered and committed leftover upper layer from previous session")
		// After successful recovery, wipe volumeDir clean to materialise fresh
		if err := os.RemoveAll(volumeDir); err != nil {
			return nil, fmt.Errorf("failed to cleanup volume directory %s after recovery: %w", volumeDir, err)
		}
	}

	if err := os.MkdirAll(lowerPath, 0755); err != nil {
		return nil, fmt.Errorf("failed to create lower path %s: %w", lowerPath, err)
	}
	if err := os.MkdirAll(upperPath, 0755); err != nil {
		return nil, fmt.Errorf("failed to create upper path %s: %w", upperPath, err)
	}
	if err := os.MkdirAll(workPath, 0755); err != nil {
		return nil, fmt.Errorf("failed to create work path %s: %w", workPath, err)
	}

	// Parse checkpointInterval from volume context (e.g. "10s", "1m"). Default off (0).
	var checkpointInterval time.Duration
	if intervalString, ok := req.GetVolumeContext()["checkpointInterval"]; ok && intervalString != "" {
		if parsed, parseErr := time.ParseDuration(intervalString); parseErr == nil && parsed > 0 {
			checkpointInterval = parsed
		} else if parseErr != nil {
			log.Info("invalid checkpointInterval", "checkpointInterval", intervalString, "err", parseErr)
		}
	}

	if err := os.WriteFile(filepath.Join(volumeDir, "mode"), []byte("exclusive-local"), 0644); err != nil {
		return nil, fmt.Errorf("failed to write mode file: %w", err)
	}
	if err := os.WriteFile(filepath.Join(volumeDir, "volume_id"), []byte(volumeID), 0644); err != nil {
		return nil, fmt.Errorf("failed to write volume_id file: %w", err)
	}
	if err := os.WriteFile(filepath.Join(volumeDir, checkpointIntervalFile), []byte(checkpointInterval.String()), 0644); err != nil {
		return nil, fmt.Errorf("failed to write checkpoint_interval file: %w", err)
	}
	if err := os.WriteFile(filepath.Join(volumeDir, targetPathFile), []byte(targetPath), 0644); err != nil {
		return nil, fmt.Errorf("failed to write target_path file: %w", err)
	}

	if err := d.materialiseVolume(ctx, client, volumeID, lowerPath); err != nil {
		return nil, fmt.Errorf("failed to materialise volume %s: %w", volumeID, err)
	}

	if err := os.MkdirAll(targetPath, 0755); err != nil {
		return nil, fmt.Errorf("failed to create target path %s: %w", targetPath, err)
	}

	opts := fmt.Sprintf("lowerdir=%s,upperdir=%s,workdir=%s", lowerPath, upperPath, workPath)
	if err := syscall.Mount("overlay", targetPath, "overlay", 0, opts); err != nil {
		return nil, fmt.Errorf("failed to mount overlayfs at %s: %w", targetPath, err)
	}

	if groupPresent {
		if err := applyMountGroup(targetPath, groupID); err != nil {
			if unmountErr := unmountTarget(ctx, targetPath); unmountErr != nil {
				log.Error(unmountErr, "failed to unmount target after mount group failure", "target", targetPath)
			}
			return nil, err
		}
	}

	d.registerExclusiveLocalMount(client, volumeID, targetPath, volumeDir, lowerPath, upperPath, mountID, checkpointInterval)
	publishSuccess = true

	log.Info("successfully mounted ObjectFS exclusive-local volume", "target", targetPath)
	return &csi.NodePublishVolumeResponse{}, nil
}

func (d *objectFSDriver) registerExclusiveLocalMount(
	client pb.ObjectFSControllerClient,
	volumeID, targetPath, volumeDir, lowerPath, upperPath, mountID string,
	checkpointInterval time.Duration,
) {
	var syncWg sync.WaitGroup
	mountLogger := scoped.Log(context.Background()).WithValues("volume", volumeID, "target", targetPath)
	watchCtx, cancel := context.WithCancel(scoped.WithLog(context.Background(), mountLogger))
	var renewWg sync.WaitGroup
	renewCtx, renewCancel := context.WithCancel(scoped.WithLog(context.Background(), mountLogger))
	d.startExclusiveLocalSync(watchCtx, &syncWg, renewCtx, &renewWg, client, volumeID, volumeDir, lowerPath, upperPath, mountID, checkpointInterval)

	d.mu.Lock()
	if old, ok := d.mounts[targetPath]; ok {
		if old.cancelFunc != nil {
			old.cancelFunc()
		}
		if old.syncWg != nil {
			old.syncWg.Wait()
		}
		if old.renewCancel != nil {
			old.renewCancel()
		}
		if old.renewWg != nil {
			old.renewWg.Wait()
		}
		if old.server != nil {
			if unmountErr := old.server.Unmount(); unmountErr != nil {
				mountLogger.Info("failed to unmount previous mount", "err", unmountErr)
			}
		}
	}
	d.mounts[targetPath] = &activeMount{
		volumeID:    volumeID,
		mode:        "exclusive-local",
		volumeDir:   volumeDir,
		mountID:     mountID,
		cancelFunc:  cancel,
		syncWg:      &syncWg,
		renewCancel: renewCancel,
		renewWg:     &renewWg,
	}
	d.mu.Unlock()
}

func readTrimmedFile(ctx context.Context, path string) string {
	data, err := os.ReadFile(path)
	if err != nil {
		if !os.IsNotExist(err) {
			scoped.Log(ctx).Info("failed to read volume metadata file", "path", path, "err", err)
		}
		return ""
	}
	return strings.TrimSpace(string(data))
}

func readCheckpointInterval(ctx context.Context, volumeDir string) time.Duration {
	raw := readTrimmedFile(ctx, filepath.Join(volumeDir, checkpointIntervalFile))
	if raw == "" {
		return 0
	}
	interval, err := time.ParseDuration(raw)
	if err != nil || interval < 0 {
		scoped.Log(ctx).Info("invalid persisted checkpoint_interval, defaulting to 0", "checkpointInterval", raw, "err", err)
		return 0
	}
	return interval
}

// readoptExclusiveLocalMounts walks the cache directory for exclusive-local
// volumes whose target path is still mounted, re-acquires each exclusive hold,
// and restarts the checkpoint and hold-renewal loops. Mounts whose hold is
// owned by another node (codes.Aborted) are not adopted; unpublish behaves as
// before this change. On transient errors the mount is still adopted so the
// renewal loop can re-establish the hold once the controller is reachable.
func (d *objectFSDriver) readoptExclusiveLocalMounts(ctx context.Context) (err error) {
	ctx, span := scoped.StartSpan(ctx, spanReadoptExclusiveLocal)
	defer scoped.EndSpan(span, &err)

	entries, err := os.ReadDir(d.cacheDir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("read cache dir %s: %w", d.cacheDir, err)
	}

	var client pb.ObjectFSControllerClient
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		volumeID := entry.Name()
		volumeDir := filepath.Join(d.cacheDir, volumeID)
		if readTrimmedFile(ctx, filepath.Join(volumeDir, "mode")) != "exclusive-local" {
			continue
		}
		if reason, lost, markerError := readHoldLostMarker(volumeDir); markerError != nil {
			scoped.Log(ctx).Error(markerError, "failed to check hold-lost marker during re-adoption; skipping mount", "volume", volumeID, "path", volumeDir)
			continue
		} else if lost {
			scoped.Log(ctx).Info("skipping re-adoption of exclusive-local mount: hold previously lost to another node", "volume", volumeID, "path", volumeDir, "reason", reason)
			continue
		}
		targetPath := readTrimmedFile(ctx, filepath.Join(volumeDir, targetPathFile))
		if targetPath == "" {
			continue
		}
		notMount, mountErr := isNotMountPoint(targetPath)
		if mountErr != nil {
			scoped.Log(ctx).Info("failed to check mount point during re-adoption", "volume", volumeID, "target", targetPath, "err", mountErr)
			continue
		}
		if notMount {
			continue
		}

		if client == nil {
			client, err = d.getClient(ctx)
			if err != nil {
				return fmt.Errorf("failed to get controller client: %w", err)
			}
		}

		mountLogger := scoped.Log(ctx).WithValues("volume", volumeID, "target", targetPath)
		mountCtx := scoped.WithLog(ctx, mountLogger)

		acquireCtx, acquireCancel := context.WithTimeout(mountCtx, d.rpcTimeout)
		acquireRequest := &pb.AcquireExclusiveRequest{
			VolumeId: volumeID,
			NodeId:   d.nodeID,
			MountId:  targetPath,
		}
		acquireResponse, acquireErr := grpcutil.Retry(acquireCtx, func(ctx context.Context) (*pb.AcquireExclusiveResponse, error) {
			return client.AcquireExclusive(ctx, acquireRequest)
		})
		acquireCancel()
		if acquireErr != nil {
			if status.Code(acquireErr) == codes.Aborted {
				mountLogger.Error(acquireErr, "skipping re-adoption of exclusive-local mount: hold is owned by another node")
				continue
			}
			mountLogger.Info("failed to re-acquire exclusive hold at startup; adopting mount so renewal loop can re-establish hold", "err", acquireErr)
		}

		checkpointInterval := readCheckpointInterval(mountCtx, volumeDir)
		d.registerExclusiveLocalMount(client, volumeID, targetPath, volumeDir, filepath.Join(volumeDir, "lower"), filepath.Join(volumeDir, "upper"), targetPath, checkpointInterval)
		if acquireErr == nil {
			mountLogger.Info("re-adopted exclusive-local mount",
				"checkpointInterval", checkpointInterval,
				"leaseExpiry", acquireResponse.GetHold().GetLeaseExpiry().AsTime().Format(time.RFC3339))
		}
	}
	return nil
}

func (d *objectFSDriver) startExclusiveLocalSync(
	ctx context.Context, wg *sync.WaitGroup,
	renewCtx context.Context, renewWg *sync.WaitGroup,
	client pb.ObjectFSControllerClient,
	volumeID, volumeDir, lowerPath, upperPath, mountID string,
	interval time.Duration,
) {
	if mountID == "" {
		mountID = filepath.Join(volumeDir, "mount")
	}
	ctx, cancelSync := context.WithCancel(ctx)
	var cpMu sync.Mutex
	manifestPath := filepath.Join(volumeDir, "checkpoint.json")

	doCheckpoint := func(checkpointCtx context.Context) (uint64, error) {
		cpMu.Lock()
		defer cpMu.Unlock()

		if checkpointCtx.Err() != nil {
			return 0, checkpointCtx.Err()
		}

		manifest, err := LoadCheckpointManifest(manifestPath)
		if err != nil {
			return 0, fmt.Errorf("load checkpoint manifest: %w", err)
		}

		opList, err := ScanUpperLayer(checkpointCtx, lowerPath, upperPath, manifest)
		if err != nil {
			return 0, fmt.Errorf("scan upper layer: %w", err)
		}

		if checkpointCtx.Err() != nil {
			return 0, checkpointCtx.Err()
		}
		if reason, lost, err := readHoldLostMarker(volumeDir); err != nil {
			return 0, fmt.Errorf("check hold-lost marker: %w", err)
		} else if lost {
			return 0, errors.New(reason)
		}

		commitSeq, err := ReplayOperations(checkpointCtx, client, volumeID, opList)
		if err != nil {
			return 0, fmt.Errorf("replay operations: %w", err)
		}
		if err := UpdateCheckpointManifest(manifest, upperPath, opList); err != nil {
			return 0, fmt.Errorf("update checkpoint manifest: %w", err)
		}
		if err := SaveCheckpointManifest(manifestPath, manifest); err != nil {
			scoped.Log(checkpointCtx).Info("failed to save checkpoint manifest", "err", err)
		}
		return commitSeq, nil
	}

	// 1. Periodic interval checkpoint
	if interval > 0 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			scoped.Log(ctx).Info("starting periodic checkpoint loop", "interval", interval)
			ticker := time.NewTicker(interval)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					if ctx.Err() != nil {
						return
					}
					checkpointCtx, checkpointCancel := context.WithTimeout(ctx, interval)
					_, err := doCheckpoint(checkpointCtx)
					checkpointCancel()
					if err != nil {
						if ctx.Err() != nil {
							return
						}
						scoped.Log(ctx).Info("periodic checkpoint failed", "err", err)
					} else {
						scoped.Log(ctx).V(4).Info("periodic checkpoint committed successfully")
					}
				}
			}
		}()
	}

	// 2. Explicit checkpoint requests over WatchVolume stream
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer cancelSync()
		for {
			select {
			case <-ctx.Done():
				return
			default:
			}

			stream, err := client.WatchVolume(ctx, &pb.WatchVolumeRequest{
				VolumeId: volumeID,
				NodeId:   d.nodeID,
			})
			if err != nil {
				select {
				case <-ctx.Done():
					return
				case <-time.After(1 * time.Second):
					continue
				}
			}

			for {
				ev, err := stream.Recv()
				if err != nil {
					break // reconnect loop or stream canceled
				}
				if ev.GetEventType() == pb.WatchEventType_EVENT_BOOKMARK {
					continue
				}
				if ev.GetEventType() == pb.WatchEventType_EVENT_CHECKPOINT_REQUEST {
					requestID := ev.GetCheckpointRequestId()
					scoped.Log(ctx).Info("received EVENT_CHECKPOINT_REQUEST, executing checkpoint", "requestID", requestID)
					checkpointCtx, checkpointCancel := context.WithTimeout(ctx, requestedCheckpointTimeout)
					commitSeq, cpErr := doCheckpoint(checkpointCtx)
					checkpointCancel()
					if cpErr != nil {
						if ctx.Err() != nil {
							return
						}
						scoped.Log(ctx).Error(cpErr, "checkpoint execution failed")
						continue
					}
					// Acknowledge checkpoint commit with stream_position
					_, ackErr := client.AckCheckpoint(ctx, &pb.AckCheckpointRequest{
						VolumeId:       volumeID,
						RequestId:      requestID,
						StreamPosition: commitSeq,
					})
					if ackErr != nil {
						scoped.Log(ctx).Error(ackErr, "failed to acknowledge checkpoint")
					} else {
						scoped.Log(ctx).Info("checkpoint acknowledged", "position", commitSeq)
					}
				}
			}

			select {
			case <-ctx.Done():
				return
			case <-time.After(1 * time.Second):
			}
		}
	}()

	// 3. Periodic lease renewal for exclusive-local hold (renew well inside 30s lease)
	if renewCtx != nil && renewWg != nil {
		renewWg.Add(1)
		go func() {
			defer renewWg.Done()
			ticker := time.NewTicker(10 * time.Second)
			defer ticker.Stop()
			for {
				select {
				case <-renewCtx.Done():
					return
				case <-ticker.C:
					ctxTimeout, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					renewRequest := &pb.RenewExclusiveRequest{
						VolumeId: volumeID,
						NodeId:   d.nodeID,
						MountId:  mountID,
					}
					resp, err := grpcutil.Retry(ctxTimeout, func(ctx context.Context) (*pb.RenewExclusiveResponse, error) {
						return client.RenewExclusive(ctx, renewRequest)
					})
					cancel()
					if err != nil {
						if status.Code(err) == codes.FailedPrecondition {
							writeHoldLostMarker(renewCtx, volumeDir, err)
							cancelSync()
							scoped.Error(renewCtx, err, "lost exclusive hold to another node while still mounted; stopping checkpoints")
							return
						}
						scoped.Log(renewCtx).Info("failed to renew exclusive hold", "err", err)
					} else if resp.GetHold() != nil {
						scoped.Log(renewCtx).V(4).Info("renewed exclusive hold",
							"leaseExpiry", resp.GetHold().GetLeaseExpiry().AsTime().Format(time.RFC3339))
					}
				}
			}
		}()
	}
}

func (d *objectFSDriver) unpublishLostHold(ctx context.Context, span trace.Span, targetPath, volumeDirectory string, mountInfo *activeMount, holdError error) (*csi.NodeUnpublishVolumeResponse, error) {
	if mountInfo != nil {
		if mountInfo.cancelFunc != nil {
			mountInfo.cancelFunc()
		}
		if mountInfo.syncWg != nil {
			mountInfo.syncWg.Wait()
		}
		if mountInfo.renewCancel != nil {
			mountInfo.renewCancel()
		}
		if mountInfo.renewWg != nil {
			mountInfo.renewWg.Wait()
		}
	}
	if err := unmountTarget(ctx, targetPath); err != nil {
		return nil, fmt.Errorf("failed to unmount overlay at %s: %w", targetPath, err)
	}
	preservedPath, moveError := moveAsideLostVolumeDirectory(volumeDirectory)
	if moveError != nil {
		scoped.Error(ctx, moveError, "failed to move aside local volume directory after hold loss", "path", volumeDirectory, "holdError", holdError.Error())
		if _, lost, markerError := readHoldLostMarker(volumeDirectory); markerError != nil || !lost {
			return nil, fmt.Errorf("failed to move aside lost volume directory %s: %w", volumeDirectory, errors.Join(moveError, markerError))
		}
		span.SetStatus(otelcodes.Error, holdError.Error())
		return &csi.NodeUnpublishVolumeResponse{}, nil
	}
	if preservedPath != "" {
		span.SetAttributes(attribute.String(attributePreservedPath, preservedPath))
		scoped.Error(ctx, holdError, "exclusive hold lost to another node; skipped final checkpoint and kept local upper layer aside", "path", preservedPath)
	} else {
		scoped.Error(ctx, holdError, "exclusive hold lost to another node; skipped final checkpoint")
	}
	span.SetStatus(otelcodes.Error, holdError.Error())
	return &csi.NodeUnpublishVolumeResponse{}, nil
}

func (d *objectFSDriver) unpublishExclusiveLocal(ctx context.Context, req *csi.NodeUnpublishVolumeRequest, volumeID, volumeDir string, mountInfo *activeMount) (response *csi.NodeUnpublishVolumeResponse, err error) {
	ctx = scoped.WithLog(ctx, scoped.Log(ctx).WithValues("volume", volumeID))
	ctx, span := scoped.StartSpan(ctx, spanExclusiveLocalUnpublish, attribute.String(attributeVolume, volumeID))
	defer scoped.EndSpan(span, &err)

	log := scoped.Log(ctx)
	targetPath := req.GetTargetPath()
	log.Info("unpublishing ObjectFS exclusive-local volume", "target", targetPath)

	if reason, lost, markerError := readHoldLostMarker(volumeDir); markerError != nil {
		return nil, fmt.Errorf("failed to check hold-lost marker in %s: %w", volumeDir, markerError)
	} else if lost {
		return d.unpublishLostHold(ctx, span, targetPath, volumeDir, mountInfo, errors.New(reason))
	}

	lowerPath := filepath.Join(volumeDir, "lower")
	upperPath := filepath.Join(volumeDir, "upper")
	manifestPath := filepath.Join(volumeDir, "checkpoint.json")

	mountID := targetPath
	if mountInfo != nil && mountInfo.mountID != "" {
		mountID = mountInfo.mountID
	}

	client, err := d.getClient(ctx)
	if err != nil {
		log.Error(err, "failed to connect to controller for checkpoint, leaving upper layer intact")
		return nil, fmt.Errorf("failed to get controller client: %w", err)
	}

	// Unpublish ordering:
	// The hold must be live for as long as there are uncommitted bytes in upper/;
	// it is released by a successful final checkpoint or by node death, never by time while the node is alive.
	//
	// Synchronously renew the hold at the top of unpublish so the lease is immediately fresh.
	renewCtx, renewCancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	renewRequest := &pb.RenewExclusiveRequest{
		VolumeId: volumeID,
		NodeId:   d.nodeID,
		MountId:  mountID,
	}
	if resp, renewErr := grpcutil.Retry(renewCtx, func(ctx context.Context) (*pb.RenewExclusiveResponse, error) {
		return client.RenewExclusive(ctx, renewRequest)
	}); renewErr != nil {
		if status.Code(renewErr) == codes.FailedPrecondition {
			renewCancel()
			writeHoldLostMarker(ctx, volumeDir, renewErr)
			return d.unpublishLostHold(ctx, span, targetPath, volumeDir, mountInfo, renewErr)
		}
		log.Info("failed to renew exclusive hold at start of unpublish", "err", renewErr)
	} else if resp.GetHold() != nil {
		log.V(4).Info("renewed exclusive hold for unpublish",
			"leaseExpiry", resp.GetHold().GetLeaseExpiry().AsTime().Format(time.RFC3339))
	}
	renewCancel()

	// 1. Cancel background watcher and checkpoint ticker.
	// NOTE: We do NOT cancel the background renew ticker here. It must keep renewing the hold
	// while unmount, scan, and replay are in progress, and while retries occur if replay fails.
	if mountInfo != nil && mountInfo.cancelFunc != nil {
		mountInfo.cancelFunc()
	}

	// 2. Wait for background watcher and checkpoint goroutines to finish cleanly
	if mountInfo != nil && mountInfo.syncWg != nil {
		mountInfo.syncWg.Wait()
	}

	// 3. Unmount overlay from targetPath
	if err := unmountTarget(ctx, targetPath); err != nil {
		return nil, fmt.Errorf("failed to unmount overlay at %s: %w", targetPath, err)
	}

	// 4. Scan upper layer against checkpoint manifest
	manifest, err := LoadCheckpointManifest(manifestPath)
	if err != nil {
		log.Info("failed to load checkpoint manifest", "err", err)
		manifest = nil
	}

	opList, err := ScanUpperLayer(ctx, lowerPath, upperPath, manifest)
	if err != nil {
		log.Error(err, "failed to scan upper layer, leaving upper layer intact")
		return nil, fmt.Errorf("checkpoint scan failed: %w", err)
	}

	if reason, lost, markerError := readHoldLostMarker(volumeDir); markerError != nil {
		return nil, fmt.Errorf("failed to check hold-lost marker in %s: %w", volumeDir, markerError)
	} else if lost {
		return d.unpublishLostHold(ctx, span, targetPath, volumeDir, mountInfo, errors.New(reason))
	}

	// 5. Connect to controller and replay operations (commits final unmount checkpoint)
	if _, err := ReplayOperations(ctx, client, volumeID, opList); err != nil {
		log.Error(err, "failed to replay checkpoint operations, leaving upper layer intact")
		return nil, fmt.Errorf("checkpoint replay failed: %w", err)
	}

	if err := UpdateCheckpointManifest(manifest, upperPath, opList); err != nil {
		log.Error(err, "failed to update checkpoint manifest, leaving upper layer intact")
		return nil, fmt.Errorf("checkpoint manifest update failed: %w", err)
	}

	// 6. On SUCCESS only, clean up volumeDir
	if err := os.RemoveAll(volumeDir); err != nil {
		log.Info("failed to cleanup volume directory after checkpoint", "path", volumeDir, "err", err)
	}

	// 7. Release exclusive hold AFTER the final checkpoint has committed, never before.
	relCtx, relCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer relCancel()
	releaseRequest := &pb.ReleaseExclusiveRequest{
		VolumeId: volumeID,
		NodeId:   d.nodeID,
		MountId:  mountID,
	}
	if _, relErr := grpcutil.Retry(relCtx, func(ctx context.Context) (*pb.ReleaseExclusiveResponse, error) {
		return client.ReleaseExclusive(ctx, releaseRequest)
	}); relErr != nil {
		log.Info("failed to release exclusive hold after checkpoint", "err", relErr)
	} else {
		log.Info("released exclusive hold", "node", d.nodeID, "mount", mountID)
	}

	// 8. Now that ReleaseExclusive has completed, stop the background renew ticker.
	if mountInfo != nil && mountInfo.renewCancel != nil {
		mountInfo.renewCancel()
		if mountInfo.renewWg != nil {
			mountInfo.renewWg.Wait()
		}
	}

	log.Info("successfully unpublished and checkpointed ObjectFS volume")
	return &csi.NodeUnpublishVolumeResponse{}, nil
}
