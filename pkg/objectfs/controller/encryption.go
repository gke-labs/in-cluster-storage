// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package controller

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/crypto/aead"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/blob"
	"github.com/gke-labs/in-cluster-storage/pkg/scoped"
	"github.com/gke-labs/in-cluster-storage/pkg/sds"
	walclient "github.com/gke-labs/in-cluster-storage/pkg/wal/client"
	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	defaultDEKMaxAge        = 24 * time.Hour
	defaultDEKMaxBytes      = int64(1 << 30)
	dekWrapKeyVersion       = uint16(1)
	walEncryptionKeyVersion = uint16(1)
	dekWrapAADPrefix        = "objectfs-v1-dek/"
	streamKeyHKDFPrefix     = "objectfs-v1-stream/"
	dekKeyIDPrefix          = "dek-"
	volumeSnapshotKeyID     = "volume-v1"
)

var errVolumeKeyRingClosed = errors.New("volume encryption key ring is closed")

// volumeKeyRing caches the unwrapped per-volume root key (K_vol) and per-volume DEKs.
// Lock order: rotateMu -> Volume.mu -> mu.
type volumeKeyRing struct {
	rotateMu sync.Mutex

	mu              sync.Mutex
	closed          bool
	volumeKey       [aead.KeySize]byte
	loaded          bool
	nextSequence    uint64
	activeKeyID     string
	activeDEK       [aead.KeySize]byte
	activeCreatedAt time.Time
	activeBytes     int64
	deks            map[string][aead.KeySize]byte
}

type rotatedDEK struct {
	keyID     string
	dek       [aead.KeySize]byte
	createdAt time.Time
	waitFn    func(context.Context) error
	rotated   bool
}

// WithVolumeKey enables per-volume encryption on a Volume with the unwrapped root key (K_vol).
func WithVolumeKey(volumeKey [aead.KeySize]byte) VolumeOption {
	return func(v *Volume) {
		v.keyRing = &volumeKeyRing{
			volumeKey:    volumeKey,
			nextSequence: 1,
			deks:         make(map[string][aead.KeySize]byte),
		}
	}
}

func (k *volumeKeyRing) close() {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.closed = true
	clear(k.volumeKey[:])
	clear(k.activeDEK[:])
	clear(k.deks)
}

func (k *volumeKeyRing) copyVolumeKey() ([aead.KeySize]byte, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.closed {
		return [aead.KeySize]byte{}, errVolumeKeyRingClosed
	}
	return k.volumeKey, nil
}

// EncryptionEnabled reports whether this volume has an unwrapped per-volume root key.
func (v *Volume) EncryptionEnabled() bool { return v.keyRing != nil }

func deriveStreamKey(rootKey [aead.KeySize]byte, streamID uuid.UUID) ([aead.KeySize]byte, error) {
	if streamID == uuid.Nil {
		return [aead.KeySize]byte{}, errors.New("stream id must not be nil")
	}
	return aead.DeriveKey(rootKey[:], nil, streamKeyHKDFPrefix+streamID.String())
}

func walEncryptionOption(streamKey [aead.KeySize]byte) walclient.Option {
	return walclient.WithEncryption(walclient.EncryptionConfig{
		KeyVersion: walEncryptionKeyVersion,
		ActiveKey:  streamKey,
		ResolveKey: func(keyVersion uint16) ([aead.KeySize]byte, bool) {
			if keyVersion != walEncryptionKeyVersion {
				return [aead.KeySize]byte{}, false
			}
			return streamKey, true
		},
	})
}

// snapshotBackend returns the backend used to publish and restore volume SDS snapshots.
// When volume encryption is enabled, snapshots are encrypted/decrypted under K_vol.
func (v *Volume) snapshotBackend() ObjectStorageBackend {
	if v.keyRing == nil {
		return v.backend
	}
	return sds.NewEncryptedSnapshotBackend(v.backend, volumeSnapshotKeyID, v.keyRing.copyVolumeKey)
}

// StreamKey derives K_stream from the volume's root key, or returns (zero, false, nil) when disabled.
func (v *Volume) StreamKey(streamID uuid.UUID) ([aead.KeySize]byte, bool, error) {
	if v.keyRing == nil {
		return [aead.KeySize]byte{}, false, nil
	}
	volumeKey, err := v.keyRing.copyVolumeKey()
	if err != nil {
		return [aead.KeySize]byte{}, false, err
	}
	defer clear(volumeKey[:])
	key, err := deriveStreamKey(volumeKey, streamID)
	return key, err == nil, err
}

// RecordDEKBytes accounts for bytes encrypted under the current active DEK.
func (v *Volume) RecordDEKBytes(written int64) {
	if v.keyRing == nil || written <= 0 {
		return
	}
	v.keyRing.mu.Lock()
	if !v.keyRing.closed {
		v.keyRing.activeBytes += written
	}
	v.keyRing.mu.Unlock()
}

// ActiveDEK returns the current active (keyID, DEK), generating, wrapping under K_vol,
// and persisting a new EncryptionKey row on first use or when rotation criteria are met.
// Returns ("", zero, nil) when encryption is disabled for the volume.
func (v *Volume) ActiveDEK(ctx context.Context) (string, [aead.KeySize]byte, error) {
	if v.keyRing == nil {
		return "", [aead.KeySize]byte{}, nil
	}
	if keyID, dek, ok, err := v.cachedActiveDEK(v.encryptionNow()); err != nil || ok {
		return keyID, dek, err
	}

	v.keyRing.rotateMu.Lock()
	defer v.keyRing.rotateMu.Unlock()

	now := v.encryptionNow()
	if keyID, dek, ok, err := v.cachedActiveDEK(now); err != nil || ok {
		return keyID, dek, err
	}
	result, err := v.loadOrRotateDEK(ctx, now)
	if err != nil {
		return "", [aead.KeySize]byte{}, err
	}
	if result.rotated {
		if result.waitFn != nil {
			if err := result.waitFn(ctx); err != nil {
				clear(result.dek[:])
				return "", [aead.KeySize]byte{}, fmt.Errorf("wait for encryption key %q durability: %w", result.keyID, err)
			}
		}
		v.keyRing.mu.Lock()
		if v.keyRing.closed {
			v.keyRing.mu.Unlock()
			clear(result.dek[:])
			return "", [aead.KeySize]byte{}, errVolumeKeyRingClosed
		}
		v.keyRing.loaded = true
		v.keyRing.activeKeyID = result.keyID
		v.keyRing.activeDEK = result.dek
		v.keyRing.activeCreatedAt = result.createdAt
		v.keyRing.activeBytes = 0
		v.keyRing.deks[result.keyID] = result.dek
		v.keyRing.mu.Unlock()
		scoped.Log(ctx).V(1).Info("activated volume data encryption key", "volume", v.volumeID, "keyID", result.keyID)
	}
	return result.keyID, result.dek, nil
}

// ResolveDEK returns the unwrapped 32-byte DEK for keyID from cache or the SDS EncryptionKey table.
func (v *Volume) ResolveDEK(ctx context.Context, keyID string) ([aead.KeySize]byte, error) {
	var zeroKey [aead.KeySize]byte
	if v.keyRing == nil {
		return zeroKey, fmt.Errorf("volume %q does not have encryption enabled", v.volumeID)
	}
	if keyID == "" {
		return zeroKey, errors.New("encryption key id must not be empty")
	}

	v.keyRing.mu.Lock()
	if v.keyRing.closed {
		v.keyRing.mu.Unlock()
		return zeroKey, errVolumeKeyRingClosed
	}
	if dek, cached := v.keyRing.deks[keyID]; cached {
		v.keyRing.mu.Unlock()
		return dek, nil
	}
	volumeKey := v.keyRing.volumeKey
	v.keyRing.mu.Unlock()
	defer clear(volumeKey[:])

	v.mu.RLock()
	message, ok, err := v.getSQLiteRowLocked(ctx, nil, EncryptionKeyTypeName, pb.EncryptionKeyKey(keyID))
	v.mu.RUnlock()
	if err != nil {
		return zeroKey, fmt.Errorf("lookup encryption key %q: %w", keyID, err)
	}
	if !ok || message == nil {
		return zeroKey, fmt.Errorf("encryption key %q not found on volume %q", keyID, v.volumeID)
	}

	dek, err := unwrapDEK(volumeKey, keyID, message.(*pb.EncryptionKey).GetWrappedDek())
	if err != nil {
		return zeroKey, err
	}
	v.keyRing.mu.Lock()
	if v.keyRing.closed {
		v.keyRing.mu.Unlock()
		clear(dek[:])
		return zeroKey, errVolumeKeyRingClosed
	}
	v.keyRing.deks[keyID] = dek
	v.keyRing.mu.Unlock()
	return dek, nil
}

func (v *Volume) encryptionNow() time.Time {
	if v.server != nil && v.server.clock != nil {
		return v.server.clock.Now()
	}
	return time.Now()
}

func (v *Volume) cachedActiveDEK(now time.Time) (string, [aead.KeySize]byte, bool, error) {
	v.keyRing.mu.Lock()
	defer v.keyRing.mu.Unlock()
	if v.keyRing.closed {
		return "", [aead.KeySize]byte{}, false, errVolumeKeyRingClosed
	}
	expiredByAge := now.Sub(v.keyRing.activeCreatedAt) >= defaultDEKMaxAge
	expiredByBytes := v.keyRing.activeBytes >= defaultDEKMaxBytes
	if !v.keyRing.loaded || v.keyRing.activeKeyID == "" || expiredByAge || expiredByBytes {
		return "", [aead.KeySize]byte{}, false, nil
	}
	return v.keyRing.activeKeyID, v.keyRing.activeDEK, true, nil
}

func (v *Volume) loadOrRotateDEK(ctx context.Context, now time.Time) (rotatedDEK, error) {
	v.mu.Lock()
	defer v.mu.Unlock()

	v.keyRing.mu.Lock()
	loaded := v.keyRing.loaded
	closed := v.keyRing.closed
	v.keyRing.mu.Unlock()
	if closed {
		return rotatedDEK{}, errVolumeKeyRingClosed
	}
	if !loaded {
		if err := v.loadLatestDEKLocked(ctx); err != nil {
			return rotatedDEK{}, err
		}
	}
	if keyID, dek, ok, err := v.cachedActiveDEK(now); err != nil || ok {
		return rotatedDEK{keyID: keyID, dek: dek}, err
	}
	if err := v.rejectMutation(); err != nil {
		return rotatedDEK{}, err
	}
	if err := v.checkBackpressureLocked(ctx); err != nil {
		return rotatedDEK{}, err
	}
	return v.persistRotatedDEKLocked(ctx, now)
}

func (v *Volume) persistRotatedDEKLocked(ctx context.Context, now time.Time) (rotatedDEK, error) {
	v.keyRing.mu.Lock()
	if v.keyRing.closed {
		v.keyRing.mu.Unlock()
		return rotatedDEK{}, errVolumeKeyRingClosed
	}
	volumeKey := v.keyRing.volumeKey
	sequence := v.keyRing.nextSequence
	v.keyRing.mu.Unlock()
	defer clear(volumeKey[:])

	var dek [aead.KeySize]byte
	if _, err := rand.Read(dek[:]); err != nil {
		return rotatedDEK{}, fmt.Errorf("generate data encryption key: %w", err)
	}
	keyID, err := newEncryptionKeyID(sequence)
	if err != nil {
		clear(dek[:])
		return rotatedDEK{}, err
	}
	wrappedDEK, err := aead.SealRecord(volumeKey, dekWrapKeyVersion, []byte(dekWrapAADPrefix+keyID), dek[:])
	if err != nil {
		clear(dek[:])
		return rotatedDEK{}, fmt.Errorf("wrap data encryption key %q: %w", keyID, err)
	}

	createdAt := now.UTC()
	tx := v.beginTxLocked("RotateEncryptionKey")
	// Soundness: keyID combines a strictly monotonic sequence with 32 random bits, so the row is absent.
	v.recordReadLocked(tx, EncryptionKeyTypeName, pb.EncryptionKeyKey(keyID), nil)
	if _, err := tx.Insert(ctx, &pb.EncryptionKey{
		KeyId:      keyID,
		WrappedDek: wrappedDEK,
		CreatedAt:  timestamppb.New(createdAt),
	}); err != nil {
		clear(dek[:])
		return rotatedDEK{}, fmt.Errorf("log encryption key insert: %w", err)
	}
	commitSequence, err := v.commitTxLocked(ctx, tx)
	if err != nil {
		clear(dek[:])
		return rotatedDEK{}, fmt.Errorf("commit encryption key %q: %w", keyID, err)
	}

	v.keyRing.mu.Lock()
	v.keyRing.nextSequence = sequence + 1
	v.keyRing.mu.Unlock()

	return rotatedDEK{
		keyID:     keyID,
		dek:       dek,
		createdAt: createdAt,
		waitFn:    v.makeWaitFn(commitSequence, v.effective.walDurability),
		rotated:   true,
	}, nil
}

func (v *Volume) loadLatestDEKLocked(ctx context.Context) error {
	volumeKey, err := v.keyRing.copyVolumeKey()
	if err != nil {
		return err
	}
	defer clear(volumeKey[:])

	messages, err := v.scanSQLiteRowsLocked(ctx, nil, EncryptionKeyTypeName, nil)
	if err != nil {
		return fmt.Errorf("scan encryption keys: %w", err)
	}
	var latest *pb.EncryptionKey
	var maxSequence uint64
	for _, message := range messages {
		row := message.(*pb.EncryptionKey)
		if sequence, ok := parseEncryptionKeySequence(row.GetKeyId()); ok && sequence > maxSequence {
			maxSequence = sequence
		}
		if latest == nil || isNewerEncryptionKey(row, latest) {
			latest = row
		}
	}

	var latestDEK [aead.KeySize]byte
	if latest != nil {
		latestDEK, err = unwrapDEK(volumeKey, latest.GetKeyId(), latest.GetWrappedDek())
		if err != nil {
			return err
		}
	}

	v.keyRing.mu.Lock()
	defer v.keyRing.mu.Unlock()
	if v.keyRing.closed {
		clear(latestDEK[:])
		return errVolumeKeyRingClosed
	}
	v.keyRing.loaded = true
	if maxSequence+1 > v.keyRing.nextSequence {
		v.keyRing.nextSequence = maxSequence + 1
	}
	if latest != nil {
		v.keyRing.activeKeyID = latest.GetKeyId()
		v.keyRing.activeDEK = latestDEK
		v.keyRing.activeCreatedAt = latest.GetCreatedAt().AsTime()
		v.keyRing.activeBytes = 0
		v.keyRing.deks[latest.GetKeyId()] = latestDEK
	}
	return nil
}

func newEncryptionKeyID(sequence uint64) (string, error) {
	var suffix [4]byte
	if _, err := rand.Read(suffix[:]); err != nil {
		return "", fmt.Errorf("generate encryption key id suffix: %w", err)
	}
	// Fixed 21-byte format ("dek-00000001-a1b2c3d4") fits within aead.MaxKeyIDLength (22 bytes).
	return fmt.Sprintf("%s%08d-%s", dekKeyIDPrefix, sequence, hex.EncodeToString(suffix[:])), nil
}

func parseEncryptionKeySequence(keyID string) (uint64, bool) {
	trimmed, ok := strings.CutPrefix(keyID, dekKeyIDPrefix)
	if !ok {
		return 0, false
	}
	sequencePart, _, _ := strings.Cut(trimmed, "-")
	sequence, err := strconv.ParseUint(sequencePart, 10, 64)
	return sequence, err == nil
}

func isNewerEncryptionKey(candidate, current *pb.EncryptionKey) bool {
	candidateSequence, candidateHasSequence := parseEncryptionKeySequence(candidate.GetKeyId())
	currentSequence, currentHasSequence := parseEncryptionKeySequence(current.GetKeyId())
	if candidateHasSequence && currentHasSequence && candidateSequence != currentSequence {
		return candidateSequence > currentSequence
	}
	candidateTime, currentTime := candidate.GetCreatedAt().AsTime(), current.GetCreatedAt().AsTime()
	if !candidateTime.Equal(currentTime) {
		return candidateTime.After(currentTime)
	}
	return candidate.GetKeyId() > current.GetKeyId()
}

func unwrapDEK(volumeKey [aead.KeySize]byte, keyID string, wrapped []byte) ([aead.KeySize]byte, error) {
	var dek [aead.KeySize]byte
	opened, err := aead.OpenRecord(func(version uint16) ([aead.KeySize]byte, bool) {
		return volumeKey, version == dekWrapKeyVersion
	}, []byte(dekWrapAADPrefix+keyID), wrapped)
	if err != nil {
		return dek, fmt.Errorf("unwrap data encryption key %q: %w", keyID, err)
	}
	defer clear(opened)
	if len(opened) != aead.KeySize {
		return dek, fmt.Errorf("unwrapped data encryption key %q has length %d, want %d", keyID, len(opened), aead.KeySize)
	}
	copy(dek[:], opened)
	return dek, nil
}

type pinnedPackDEKContextKey struct{}

type pinnedPackDEK struct {
	volumeID string
	volume   *Volume
	keyID    string
	dek      [aead.KeySize]byte
}

func withPinnedPackDEK(ctx context.Context, volume *Volume, keyID string, dek [aead.KeySize]byte) (context.Context, func()) {
	pinned := &pinnedPackDEK{
		volumeID: volume.volumeID,
		volume:   volume,
		keyID:    keyID,
		dek:      dek,
	}
	return context.WithValue(ctx, pinnedPackDEKContextKey{}, pinned), func() {
		clear(pinned.dek[:])
	}
}

func pinnedPackDEKFromContext(ctx context.Context, volumeID string) (*pinnedPackDEK, bool) {
	pinned, ok := ctx.Value(pinnedPackDEKContextKey{}).(*pinnedPackDEK)
	if !ok || pinned == nil || pinned.volumeID != volumeID {
		return nil, false
	}
	return pinned, true
}

type pinnedReadDEKsContextKey struct{}

type pinnedReadDEKs struct {
	volumeID string
	keys     map[string][aead.KeySize]byte
}

func clearDEKMap(keys map[string][aead.KeySize]byte) {
	for keyID, dek := range keys {
		clear(dek[:])
		keys[keyID] = dek
		delete(keys, keyID)
	}
}

func withPinnedReadDEKs(ctx context.Context, volumeID string, keys map[string][aead.KeySize]byte) (context.Context, func()) {
	pinned := &pinnedReadDEKs{volumeID: volumeID, keys: keys}
	return context.WithValue(ctx, pinnedReadDEKsContextKey{}, pinned), func() {
		clearDEKMap(pinned.keys)
	}
}

func pinnedReadDEKFromContext(ctx context.Context, volumeID, keyID string) ([aead.KeySize]byte, bool) {
	pinned, ok := ctx.Value(pinnedReadDEKsContextKey{}).(*pinnedReadDEKs)
	if !ok || pinned == nil || pinned.volumeID != volumeID {
		return [aead.KeySize]byte{}, false
	}
	dek, found := pinned.keys[keyID]
	return dek, found
}

func (v *Volume) loadedDurableDEK() (string, [aead.KeySize]byte, bool, error) {
	v.keyRing.mu.Lock()
	defer v.keyRing.mu.Unlock()
	if v.keyRing.closed {
		return "", [aead.KeySize]byte{}, false, errVolumeKeyRingClosed
	}
	if !v.keyRing.loaded || v.keyRing.activeKeyID == "" {
		return "", [aead.KeySize]byte{}, false, nil
	}
	return v.keyRing.activeKeyID, v.keyRing.activeDEK, true, nil
}

// preparePackDEK resolves the volume's active DEK outside v.mu and pins it
// (together with v for byte accounting, or an empty keyID when unencrypted) on
// ctx so pack uploads performed while holding v.mu (CreateFile, TruncateFile,
// PunchHole) or during startup recovery never re-enter v.mu or acquire Server.mu.
func (v *Volume) preparePackDEK(ctx context.Context) (context.Context, func(), error) {
	if v.keyRing == nil {
		pinnedCtx, release := withPinnedPackDEK(ctx, v, "", [aead.KeySize]byte{})
		return pinnedCtx, release, nil
	}
	keyID, dek, err := v.ActiveDEK(ctx)
	if err != nil {
		return ctx, func() {}, err
	}
	defer clear(dek[:])
	pinnedCtx, release := withPinnedPackDEK(ctx, v, keyID, dek)
	return pinnedCtx, release, nil
}

// preparePackDEKForUpload resolves the DEK used to upload a sealed local pack.
// When the WAL gate has pending records blocked on local pack uploads and a
// durable DEK is already loaded, it reuses that durable DEK without entering
// ActiveDEK rotation (which would wait on the WAL gate behind this pack and
// deadlock).
func (v *Volume) preparePackDEKForUpload(ctx context.Context) (context.Context, func(), error) {
	if v.keyRing == nil {
		pinnedCtx, release := withPinnedPackDEK(ctx, v, "", [aead.KeySize]byte{})
		return pinnedCtx, release, nil
	}
	if gate := v.walGate.Load(); gate != nil && gate.HasPending() {
		keyID, dek, ok, err := v.loadedDurableDEK()
		if err != nil {
			return ctx, func() {}, err
		}
		if ok {
			defer clear(dek[:])
			pinnedCtx, release := withPinnedPackDEK(ctx, v, keyID, dek)
			return pinnedCtx, release, nil
		}
	}
	return v.preparePackDEK(ctx)
}

// seedInitialDEKLocked creates a fresh DEK for a cloned volume inside restoredIndex
// before InitFromSnapshot copies blobs into the clone's pack prefix. Requires v.mu held.
func (v *Volume) seedInitialDEKLocked(ctx context.Context, restoredIndex sds.LocalIndex) (context.Context, func(), error) {
	if v.keyRing == nil {
		pinnedCtx, release := withPinnedPackDEK(ctx, v, "", [aead.KeySize]byte{})
		return pinnedCtx, release, nil
	}
	volumeKey, err := v.keyRing.copyVolumeKey()
	if err != nil {
		return ctx, func() {}, err
	}
	defer clear(volumeKey[:])

	var dek [aead.KeySize]byte
	if _, err := rand.Read(dek[:]); err != nil {
		return ctx, func() {}, fmt.Errorf("generate cloned volume data encryption key: %w", err)
	}
	defer clear(dek[:])

	keyID, err := newEncryptionKeyID(1)
	if err != nil {
		return ctx, func() {}, err
	}
	wrappedDEK, err := aead.SealRecord(volumeKey, dekWrapKeyVersion, []byte(dekWrapAADPrefix+keyID), dek[:])
	if err != nil {
		return ctx, func() {}, fmt.Errorf("wrap cloned volume data encryption key %q: %w", keyID, err)
	}

	createdAt := v.encryptionNow().UTC()
	change, err := buildClonedIndexChange(restoredIndex.Registry(), EncryptionKeyTypeName, sds.OpCreate, &pb.EncryptionKey{
		KeyId:      keyID,
		WrappedDek: wrappedDEK,
		CreatedAt:  timestamppb.New(createdAt),
	})
	if err != nil {
		return ctx, func() {}, fmt.Errorf("build cloned encryption key change: %w", err)
	}
	if err := restoredIndex.ApplyBatch(ctx, []sds.Change{change}); err != nil {
		return ctx, func() {}, fmt.Errorf("apply cloned encryption key %q: %w", keyID, err)
	}

	v.keyRing.mu.Lock()
	if v.keyRing.closed {
		v.keyRing.mu.Unlock()
		return ctx, func() {}, errVolumeKeyRingClosed
	}
	v.keyRing.loaded = true
	v.keyRing.activeKeyID = keyID
	v.keyRing.activeDEK = dek
	v.keyRing.activeCreatedAt = createdAt
	v.keyRing.activeBytes = 0
	v.keyRing.nextSequence = 2
	v.keyRing.deks[keyID] = dek
	v.keyRing.mu.Unlock()

	pinnedCtx, release := withPinnedPackDEK(ctx, v, keyID, dek)
	return pinnedCtx, release, nil
}

type serverPackKeyResolver struct {
	server *Server
}

func (r serverPackKeyResolver) ActiveDEK(ctx context.Context, volumeID string) (string, [aead.KeySize]byte, error) {
	if pinned, ok := pinnedPackDEKFromContext(ctx, volumeID); ok {
		return pinned.keyID, pinned.dek, nil
	}
	volume, release, loaded := r.server.borrowLoadedVolume(volumeID, false)
	if !loaded {
		return "", [aead.KeySize]byte{}, fmt.Errorf("volume %s: %w", volumeID, blob.ErrKeyUnavailable)
	}
	defer release()
	return volume.ActiveDEK(ctx)
}

func (r serverPackKeyResolver) ResolveDEK(ctx context.Context, volumeID, keyID string) ([aead.KeySize]byte, error) {
	if dek, ok := pinnedReadDEKFromContext(ctx, volumeID, keyID); ok {
		return dek, nil
	}
	volume, release, loaded := r.server.borrowLoadedVolume(volumeID, false)
	if !loaded {
		return [aead.KeySize]byte{}, fmt.Errorf("volume %s: %w", volumeID, blob.ErrKeyUnavailable)
	}
	defer release()
	return volume.ResolveDEK(ctx, keyID)
}

func (r serverPackKeyResolver) RecordDEKBytes(ctx context.Context, volumeID string, written int64) {
	if pinned, ok := pinnedPackDEKFromContext(ctx, volumeID); ok {
		if pinned.volume != nil {
			pinned.volume.RecordDEKBytes(written)
		}
		return
	}
	volume, release, loaded := r.server.borrowLoadedVolume(volumeID, false)
	if !loaded {
		return
	}
	defer release()
	volume.RecordDEKBytes(written)
}
