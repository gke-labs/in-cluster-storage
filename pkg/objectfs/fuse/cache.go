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

package fuse

import (
	"sync"
	"time"
)

const DefaultChunkSize uint32 = 64 * 1024

// Generation represents a monotonically increasing per-inode sequence number
// used to order local file mutations and asynchronous completions.
//
// The node cache has to support concurrent reads, writes and truncates on one
// file, plus asynchronous completions (read replies, flush acknowledgements,
// truncate acknowledgements, watch invalidations) whose arrival order does not
// match the order in which the operations took effect. We therefore linearise
// on a per-inode monotonic Generation: every local mutation on an inode takes
// that inode's next value, every in-flight operation records the generation it
// was issued against, and a completion is applied only if nothing newer has
// happened to that inode's state. Generations live per inode on NodeCache so
// they survive entry eviction without mutations to one inode invalidating reads
// of another.
// Locally-mutated state that has not yet been acknowledged by the controller is
// authoritative over anything the controller reports in the meantime.
type Generation uint64

type unstableChunk struct {
	verifier   uint64
	token      uint64
	generation Generation
}

type CachedEntry struct {
	Inode          uint64
	Path           string
	Data           []byte
	Size           int64
	ModTime        time.Time
	LastRead       time.Time
	Sha256         string
	ChunkSize      uint32
	Chunks         map[int][]byte
	DirtyChunks    map[int]Generation
	UnstableChunks map[int]unstableChunk
}

// Dirty reports whether the entry holds locally-buffered dirty chunks that
// have not yet been flushed to the controller. Derived, so it cannot drift from the data.
func (e *CachedEntry) Dirty() bool {
	if e == nil {
		return false
	}
	return len(e.DirtyChunks) > 0
}

// HasUnstable reports whether the entry holds flushed chunks that the controller
// has not yet confirmed durable.
func (e *CachedEntry) HasUnstable() bool {
	if e == nil {
		return false
	}
	return len(e.UnstableChunks) > 0
}

func (e *CachedEntry) pinned() bool {
	return e.Dirty() || e.HasUnstable()
}

type NodeCache struct {
	mu               sync.RWMutex
	entries          map[uint64]*CachedEntry
	generations      map[uint64]Generation
	knownPositions   map[uint64]uint64
	maxBytes         int64
	curBytes         int64
	dirtyBytes       int64
	unstableBytes    int64
	lastVerifier     uint64
	lastDurableToken uint64
	verifierEpoch    uint64
}

func NewNodeCache(maxBytes int64) *NodeCache {
	if maxBytes <= 0 {
		maxBytes = 128 * 1024 * 1024 // 128MB default cache
	}
	return &NodeCache{
		entries:        make(map[uint64]*CachedEntry),
		generations:    make(map[uint64]Generation),
		knownPositions: make(map[uint64]uint64),
		maxBytes:       maxBytes,
	}
}

func (c *NodeCache) nextGenerationLocked(inode uint64) Generation {
	c.generations[inode]++
	return c.generations[inode]
}

// KnownPosition returns the highest known position for the given inode.
func (c *NodeCache) KnownPosition(inode uint64) uint64 {
	if c == nil || inode == 0 {
		return 0
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.knownPositions[inode]
}

// RecordPosition updates the known position for the given inode if pos is higher than the current value.
func (c *NodeCache) RecordPosition(inode uint64, pos uint64) {
	if c == nil || inode == 0 || pos == 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.knownPositions == nil {
		c.knownPositions = make(map[uint64]uint64)
	}
	if pos > c.knownPositions[inode] {
		c.knownPositions[inode] = pos
	}
}

// ResetKnownPositions clears all tracked known positions.
func (c *NodeCache) ResetKnownPositions() {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.knownPositions = make(map[uint64]uint64)
}

func (c *NodeCache) Get(inode uint64) (*CachedEntry, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	entry, ok := c.entries[inode]
	if !ok {
		return nil, false
	}
	entry.LastRead = time.Now()
	copyEntry := *entry
	if len(copyEntry.Data) == 0 && copyEntry.Size > 0 && len(entry.Chunks) > 0 && copyEntry.Size <= 16*1024*1024 {
		data := make([]byte, copyEntry.Size)
		cs := int64(entry.ChunkSize)
		if cs == 0 {
			cs = int64(DefaultChunkSize)
		}
		for idx, chunk := range entry.Chunks {
			off := int64(idx) * cs
			if off < copyEntry.Size {
				cLen := int64(len(chunk))
				if off+cLen > copyEntry.Size {
					cLen = copyEntry.Size - off
				}
				copy(data[off:off+cLen], chunk[:cLen])
			}
		}
		copyEntry.Data = data
	}
	return &copyEntry, true
}

func (c *NodeCache) GetRange(inode uint64, offset, length int64) ([]byte, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	entry, ok := c.entries[inode]
	if !ok {
		return nil, false
	}
	entry.LastRead = time.Now()

	if offset >= entry.Size {
		return []byte{}, true
	}

	end := offset + length
	if length <= 0 || end > entry.Size {
		end = entry.Size
	}

	if len(entry.Chunks) == 0 && len(entry.Data) > 0 {
		if end <= int64(len(entry.Data)) {
			res := make([]byte, end-offset)
			copy(res, entry.Data[offset:end])
			return res, true
		}
		return nil, false
	}

	cs := int64(entry.ChunkSize)
	if cs == 0 {
		cs = int64(DefaultChunkSize)
	}

	startChunk := int(offset / cs)
	endChunk := int((end - 1) / cs)

	var res []byte
	for i := startChunk; i <= endChunk; i++ {
		chunk, ok := entry.Chunks[i]
		if !ok {
			return nil, false
		}
		chunkLen := cs
		if int64(i+1)*cs > entry.Size {
			chunkLen = entry.Size - int64(i)*cs
		}
		chunkStart := int64(i) * cs
		rStart := offset - chunkStart
		if rStart < 0 {
			rStart = 0
		}
		rEnd := end - chunkStart
		if rEnd > chunkLen {
			rEnd = chunkLen
		}
		if rEnd > rStart {
			for b := rStart; b < rEnd; b++ {
				if b < int64(len(chunk)) {
					res = append(res, chunk[b])
				} else {
					res = append(res, 0)
				}
			}
		}
	}
	return res, true
}

func (c *NodeCache) GetGeneration(inode uint64) Generation {
	c.mu.RLock()
	defer c.mu.RUnlock()

	return c.generations[inode]
}

func (c *NodeCache) PutChunk(inode uint64, chunkIdx int, chunkSize uint32, totalSize int64, data []byte, modTime time.Time, gen Generation) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if chunkSize == 0 {
		chunkSize = DefaultChunkSize
	}

	if gen < c.generations[inode] {
		return
	}

	entry, ok := c.entries[inode]
	if !ok {
		entry = &CachedEntry{
			Inode:       inode,
			Size:        totalSize,
			ModTime:     modTime,
			LastRead:    time.Now(),
			ChunkSize:   chunkSize,
			Chunks:      make(map[int][]byte),
			DirtyChunks: make(map[int]Generation),
		}
		c.entries[inode] = entry
	}
	if entry.Chunks == nil {
		entry.Chunks = make(map[int][]byte)
	}
	if entry.DirtyChunks == nil {
		entry.DirtyChunks = make(map[int]Generation)
	}

	// Don't overwrite dirty or unstable chunk with data from remote
	if _, isDirty := entry.DirtyChunks[chunkIdx]; isDirty {
		return
	}
	if _, isUnstable := entry.UnstableChunks[chunkIdx]; isUnstable {
		return
	}

	isLocalDirty := ok && entry.Dirty()
	chunkStart := int64(chunkIdx) * int64(chunkSize)

	// If entry has uncommitted local modifications (e.g. locally dirty or truncated),
	// do not let a read racing before controller sync resurrect chunks past local EOF
	// or expand the entry size. For clean entries, trust remote totalSize.
	if isLocalDirty && chunkStart >= entry.Size {
		return
	}

	if oldChunk, exists := entry.Chunks[chunkIdx]; exists {
		c.curBytes -= int64(len(oldChunk))
	}

	dataLen := int64(len(data))
	if isLocalDirty && chunkStart+dataLen > entry.Size {
		dataLen = entry.Size - chunkStart
		if dataLen < 0 {
			dataLen = 0
		}
		data = data[:dataLen]
	}
	c.evictIfNeededLocked(dataLen)

	buf := make([]byte, len(data))
	copy(buf, data)
	entry.Chunks[chunkIdx] = buf
	c.curBytes += dataLen
	if !isLocalDirty && totalSize > entry.Size {
		entry.Size = totalSize
	}
	entry.ChunkSize = chunkSize
	entry.ModTime = modTime
	entry.LastRead = time.Now()
}

func (c *NodeCache) GetChunk(inode uint64, chunkIdx int) ([]byte, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	entry, ok := c.entries[inode]
	if !ok || entry.Chunks == nil {
		return nil, false
	}
	chunk, ok := entry.Chunks[chunkIdx]
	if !ok {
		return nil, false
	}
	entry.LastRead = time.Now()
	res := make([]byte, len(chunk))
	copy(res, chunk)
	return res, true
}

func (c *NodeCache) GetDirty(inode uint64) (*CachedEntry, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	entry, ok := c.entries[inode]
	if !ok || !entry.Dirty() {
		return nil, false
	}
	entry.LastRead = time.Now()
	copyEntry := *entry
	if len(copyEntry.Data) == 0 && copyEntry.Size > 0 && len(entry.Chunks) > 0 && copyEntry.Size <= 16*1024*1024 {
		data := make([]byte, copyEntry.Size)
		cs := int64(entry.ChunkSize)
		if cs == 0 {
			cs = int64(DefaultChunkSize)
		}
		for idx, chunk := range entry.Chunks {
			off := int64(idx) * cs
			if off < copyEntry.Size {
				cLen := int64(len(chunk))
				if off+cLen > copyEntry.Size {
					cLen = copyEntry.Size - off
				}
				copy(data[off:off+cLen], chunk[:cLen])
			}
		}
		copyEntry.Data = data
	}
	return &copyEntry, true
}

// GetDirtyAttr returns the size and modification time for inode when it holds
// uncommitted local mutations, without copying or assembling chunk payloads.
func (c *NodeCache) GetDirtyAttr(inode uint64) (int64, time.Time, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	entry, ok := c.entries[inode]
	if !ok || !entry.Dirty() {
		return 0, time.Time{}, false
	}
	return entry.Size, entry.ModTime, true
}

func (c *NodeCache) GetDirtyChunks(inode uint64) (map[int][]byte, map[int]Generation, uint32, int64, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	entry, ok := c.entries[inode]
	if !ok || len(entry.DirtyChunks) == 0 {
		return nil, nil, 0, 0, false
	}

	chunkSize := entry.ChunkSize
	if chunkSize == 0 {
		chunkSize = DefaultChunkSize
	}

	res := make(map[int][]byte, len(entry.DirtyChunks))
	gens := make(map[int]Generation, len(entry.DirtyChunks))
	for idx, gen := range entry.DirtyChunks {
		if chunk, ok := entry.Chunks[idx]; ok {
			cCopy := make([]byte, len(chunk))
			copy(cCopy, chunk)
			res[idx] = cCopy
			gens[idx] = gen
		}
	}
	return res, gens, chunkSize, entry.Size, true
}

func (c *NodeCache) MarkChunkClean(inode uint64, chunkIdx int, gen Generation) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if entry, ok := c.entries[inode]; ok {
		if entry.DirtyChunks != nil {
			if dirtyGen, ok := entry.DirtyChunks[chunkIdx]; ok && dirtyGen <= gen {
				delete(entry.DirtyChunks, chunkIdx)
				if chunk, ok := entry.Chunks[chunkIdx]; ok {
					c.dirtyBytes -= int64(len(chunk))
				}
			}
		}
	}
}

// WriteVerifierEpoch returns a monotonic epoch that advances whenever
// NodeCache adopts a new controller write_verifier. Callers capture it before
// WriteFile so CompleteFlushRun can detect delayed responses from a superseded
// controller instance without regressing lastVerifier.
func (c *NodeCache) WriteVerifierEpoch() uint64 {
	if c == nil {
		return 0
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.verifierEpoch
}

// CompleteFlushRun atomically records streamPosition, reconciles
// (verifier, durableToken), and transitions the flushed chunk run from Dirty
// to Unstable (when verifier != 0 && writeToken > 0) or Clean (when writeToken == 0).
// If another goroutine already advanced lastVerifier to a different verifier
// since observedEpoch, lastVerifier is not regressed and an unstable run stays
// Dirty for replay to the current controller.
func (c *NodeCache) CompleteFlushRun(
	inode uint64,
	position uint64,
	run []int,
	generations map[int]Generation,
	observedEpoch uint64,
	verifier uint64,
	writeToken uint64,
	durableToken uint64,
) (bool, []uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if position > 0 && len(run) > 0 {
		if c.knownPositions == nil {
			c.knownPositions = make(map[uint64]uint64)
		}
		if position > c.knownPositions[inode] {
			c.knownPositions[inode] = position
		}
	}

	var promoted bool
	var confirmedInodes []uint64
	if verifier != 0 {
		if c.verifierEpoch != observedEpoch && c.lastVerifier != 0 && verifier != c.lastVerifier {
			if writeToken > 0 {
				return true, nil
			}
		} else {
			promoted, confirmedInodes = c.observeWriteVerifierLocked(verifier, durableToken)
		}
	}

	entry, ok := c.entries[inode]
	if !ok || entry.DirtyChunks == nil {
		return promoted, confirmedInodes
	}
	markUnstable := verifier != 0 && writeToken > 0 && !(verifier == c.lastVerifier && writeToken <= c.lastDurableToken)
	for _, chunkIndex := range run {
		dirtyGeneration, isDirty := entry.DirtyChunks[chunkIndex]
		if !isDirty || dirtyGeneration > generations[chunkIndex] {
			continue
		}
		delete(entry.DirtyChunks, chunkIndex)
		chunk, exists := entry.Chunks[chunkIndex]
		if !exists {
			continue
		}
		chunkLength := int64(len(chunk))
		c.dirtyBytes -= chunkLength
		if markUnstable {
			if entry.UnstableChunks == nil {
				entry.UnstableChunks = make(map[int]unstableChunk)
			}
			entry.UnstableChunks[chunkIndex] = unstableChunk{
				verifier:   verifier,
				token:      writeToken,
				generation: dirtyGeneration,
			}
			c.unstableBytes += chunkLength
		}
	}
	return promoted, confirmedInodes
}

// ObserveWriteVerifier reconciles unstable chunks against a controller
// (write_verifier, durable_write_token) report. Matching unstable chunks with
// token <= durableToken become Clean; unstable chunks from a different verifier
// are promoted back to Dirty for replay. Returns whether any chunk was promoted
// and the inodes that became completely clean.
func (c *NodeCache) ObserveWriteVerifier(verifier, durableToken uint64) (bool, []uint64) {
	if c == nil || verifier == 0 {
		return false, nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.observeWriteVerifierLocked(verifier, durableToken)
}

func (c *NodeCache) observeWriteVerifierLocked(verifier, durableToken uint64) (bool, []uint64) {
	if verifier == c.lastVerifier {
		if durableToken > c.lastDurableToken {
			c.lastDurableToken = durableToken
		}
		durableToken = c.lastDurableToken
	} else {
		c.lastVerifier = verifier
		c.lastDurableToken = durableToken
		c.verifierEpoch++
	}

	var promoted bool
	var confirmedInodes []uint64
	for inode, entry := range c.entries {
		if len(entry.UnstableChunks) == 0 {
			continue
		}
		confirmedAny := false
		for chunkIndex, unstable := range entry.UnstableChunks {
			if unstable.verifier != verifier {
				delete(entry.UnstableChunks, chunkIndex)
				if chunk, ok := entry.Chunks[chunkIndex]; ok {
					chunkLength := int64(len(chunk))
					c.unstableBytes -= chunkLength
					if entry.DirtyChunks == nil {
						entry.DirtyChunks = make(map[int]Generation)
					}
					if _, alreadyDirty := entry.DirtyChunks[chunkIndex]; !alreadyDirty {
						entry.DirtyChunks[chunkIndex] = c.nextGenerationLocked(inode)
						c.dirtyBytes += chunkLength
					}
					promoted = true
				}
				continue
			}
			if unstable.token <= durableToken {
				delete(entry.UnstableChunks, chunkIndex)
				if chunk, ok := entry.Chunks[chunkIndex]; ok {
					c.unstableBytes -= int64(len(chunk))
				}
				confirmedAny = true
			}
		}
		if confirmedAny && !entry.pinned() {
			confirmedInodes = append(confirmedInodes, inode)
		}
	}
	return promoted, confirmedInodes
}

func (c *NodeCache) GetDirtyEntries() []*CachedEntry {
	c.mu.Lock()
	defer c.mu.Unlock()

	var dirty []*CachedEntry
	for _, entry := range c.entries {
		if entry.Dirty() {
			copyEntry := *entry
			dirty = append(dirty, &copyEntry)
		}
	}
	return dirty
}

func (c *NodeCache) IsInodeDirty(inode uint64) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()

	entry, ok := c.entries[inode]
	return ok && entry.Dirty()
}

func (c *NodeCache) HasUnstableChunks(inode uint64) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()

	entry, ok := c.entries[inode]
	return ok && entry.HasUnstable()
}

func (c *NodeCache) GetDirtyBytes() int64 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.dirtyBytes
}

func (c *NodeCache) GetUnstableBytes() int64 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.unstableBytes
}

func (c *NodeCache) WouldDirtyOverflow(addedBytes int64) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.dirtyBytes+c.unstableBytes+addedBytes > c.maxBytes
}

func (c *NodeCache) MaxBytes() int64 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.maxBytes
}

func entryBytes(e *CachedEntry) int64 {
	if e == nil {
		return 0
	}
	if len(e.Chunks) > 0 {
		var total int64
		for _, chunk := range e.Chunks {
			total += int64(len(chunk))
		}
		return total
	}
	return int64(len(e.Data))
}

func (c *NodeCache) Put(inode uint64, data []byte, modTime time.Time, sha256 string) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if old, ok := c.entries[inode]; ok {
		// If existing entry is dirty or unstable, don't overwrite unconfirmed data with stale data
		if old.pinned() {
			return
		}
		c.curBytes -= entryBytes(old)
		delete(c.entries, inode)
	}

	dataLen := int64(len(data))
	c.evictIfNeededLocked(dataLen)

	buf := make([]byte, len(data))
	copy(buf, data)

	entry := &CachedEntry{
		Inode:       inode,
		Data:        buf,
		Size:        dataLen,
		ModTime:     modTime,
		LastRead:    time.Now(),
		Sha256:      sha256,
		ChunkSize:   DefaultChunkSize,
		Chunks:      make(map[int][]byte),
		DirtyChunks: make(map[int]Generation),
	}

	cs := int64(DefaultChunkSize)
	numChunks := int((dataLen + cs - 1) / cs)
	for i := 0; i < numChunks; i++ {
		cStart := int64(i) * cs
		cEnd := cStart + cs
		if cEnd > dataLen {
			cEnd = dataLen
		}
		cBuf := make([]byte, cEnd-cStart)
		copy(cBuf, data[cStart:cEnd])
		entry.Chunks[i] = cBuf
	}

	c.entries[inode] = entry
	c.curBytes += dataLen
}

func (c *NodeCache) GetSize(inode uint64) (int64, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	entry, ok := c.entries[inode]
	if !ok {
		return 0, false
	}
	return entry.Size, true
}

// ChunkBase holds existing chunk contents fetched for a write together with
// the inode generation observed before fetching them.
type ChunkBase struct {
	Chunks     map[int][]byte
	Generation Generation
}

// chunkNeedsBase reports whether writing [offset, offset+dataLength) touches part of
// an existing chunk without overwriting all existing bytes in that chunk.
func chunkNeedsBase(chunkStart, chunkSize, existingSize, offset, dataLength int64) (existingChunkLength int64, needsBase bool) {
	if chunkStart >= existingSize {
		return 0, false
	}
	existingChunkLength = min(chunkSize, existingSize-chunkStart)
	writeStart := max(offset-chunkStart, 0)
	writeEnd := min(offset+dataLength-chunkStart, chunkSize)
	return existingChunkLength, writeStart > 0 || writeEnd < existingChunkLength
}

// WriteAt writes data at offset into the cached entry for inode and marks touched chunks dirty.
// If no cache entry exists yet, knownSize seeds its initial size so writes inside an uncached
// file cannot shrink the cached size below the file's actual size.
// For any partly overwritten chunk inside the existing file that is not currently cached,
// WriteAt uses base.Chunks[chunkIndex] when base.Generation still matches the inode's current
// generation; otherwise it leaves the cache unchanged and returns (0, false) so the caller can
// fetch fresh bases and retry.
func (c *NodeCache) WriteAt(inode uint64, offset int64, data []byte, knownSize int64, base ChunkBase, modTime time.Time) (int64, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	entry, hasEntry := c.entries[inode]
	existingSize := knownSize
	chunkSize := int64(DefaultChunkSize)
	if hasEntry {
		existingSize = entry.Size
		if entry.ChunkSize != 0 {
			chunkSize = int64(entry.ChunkSize)
		}
	}

	dataLength := int64(len(data))
	if dataLength == 0 {
		return existingSize, true
	}

	currentGeneration := c.generations[inode]
	if !hasEntry && base.Generation != currentGeneration {
		return 0, false
	}

	newSize := max(offset+dataLength, existingSize)
	startChunk := int(offset / chunkSize)
	endChunk := int((offset + dataLength - 1) / chunkSize)

	for i := startChunk; i <= endChunk; i++ {
		_, needsBase := chunkNeedsBase(int64(i)*chunkSize, chunkSize, existingSize, offset, dataLength)
		if !needsBase {
			continue
		}
		if hasEntry && entry.Chunks != nil {
			if _, cached := entry.Chunks[i]; cached {
				continue
			}
		}
		if base.Generation != currentGeneration {
			return 0, false
		}
		if _, ok := base.Chunks[i]; !ok {
			return 0, false
		}
	}

	generation := c.nextGenerationLocked(inode)

	if !hasEntry {
		entry = &CachedEntry{
			Inode:       inode,
			Size:        knownSize,
			ModTime:     modTime,
			LastRead:    time.Now(),
			ChunkSize:   DefaultChunkSize,
			Chunks:      make(map[int][]byte),
			DirtyChunks: make(map[int]Generation),
		}
		c.entries[inode] = entry
	}
	if entry.Chunks == nil {
		entry.Chunks = make(map[int][]byte)
	}
	if entry.DirtyChunks == nil {
		entry.DirtyChunks = make(map[int]Generation)
	}
	if entry.ChunkSize == 0 {
		entry.ChunkSize = DefaultChunkSize
	}

	for i := startChunk; i <= endChunk; i++ {
		chunkStart := int64(i) * chunkSize
		chunkEnd := chunkStart + chunkSize
		writeStart := max(offset-chunkStart, 0)
		writeEnd := min(offset+dataLength-chunkStart, chunkSize)
		dataStart := max(chunkStart-offset, 0)
		dataEnd := min(chunkEnd-offset, dataLength)
		expectedChunkLength := min(chunkSize, newSize-chunkStart)

		chunkBuffer, cached := entry.Chunks[i]
		var oldChunkLength, oldDirtyLength int64
		if cached {
			oldChunkLength = int64(len(chunkBuffer))
			if _, wasDirty := entry.DirtyChunks[i]; wasDirty {
				oldDirtyLength = oldChunkLength
			}
			if _, wasUnstable := entry.UnstableChunks[i]; wasUnstable {
				c.unstableBytes -= oldChunkLength
				delete(entry.UnstableChunks, i)
			}
		}

		if !cached {
			chunkBuffer = make([]byte, expectedChunkLength)
			if existingChunkLength, needsBase := chunkNeedsBase(chunkStart, chunkSize, existingSize, offset, dataLength); needsBase {
				baseChunk := base.Chunks[i]
				if int64(len(baseChunk)) > existingChunkLength {
					baseChunk = baseChunk[:existingChunkLength]
				}
				copy(chunkBuffer, baseChunk)
			}
			c.curBytes += expectedChunkLength
		} else if int64(len(chunkBuffer)) < expectedChunkLength {
			grownBuffer := make([]byte, expectedChunkLength)
			copy(grownBuffer, chunkBuffer)
			chunkBuffer = grownBuffer
			c.curBytes += expectedChunkLength - oldChunkLength
		}

		copy(chunkBuffer[writeStart:writeEnd], data[dataStart:dataEnd])
		entry.Chunks[i] = chunkBuffer
		entry.DirtyChunks[i] = generation
		c.dirtyBytes += int64(len(chunkBuffer)) - oldDirtyLength
	}

	entry.Size = newSize
	entry.ModTime = modTime
	entry.LastRead = time.Now()
	entry.Data = nil

	c.evictIfNeededLocked(0)
	return entry.Size, true
}

func (c *NodeCache) Truncate(inode uint64, size int64, modTime time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.nextGenerationLocked(inode)

	entry, ok := c.entries[inode]
	if !ok {
		entry = &CachedEntry{
			Inode:       inode,
			Size:        size,
			ModTime:     modTime,
			LastRead:    time.Now(),
			ChunkSize:   DefaultChunkSize,
			Chunks:      make(map[int][]byte),
			DirtyChunks: make(map[int]Generation),
		}
		c.entries[inode] = entry
		return
	}

	cs := int64(entry.ChunkSize)
	if cs == 0 {
		cs = int64(DefaultChunkSize)
	}

	numChunks := int((size + cs - 1) / cs)
	for idx, chunk := range entry.Chunks {
		if idx >= numChunks {
			c.curBytes -= int64(len(chunk))
			delete(entry.Chunks, idx)
			if _, wasDirty := entry.DirtyChunks[idx]; wasDirty {
				c.dirtyBytes -= int64(len(chunk))
				delete(entry.DirtyChunks, idx)
			}
			if _, wasUnstable := entry.UnstableChunks[idx]; wasUnstable {
				c.unstableBytes -= int64(len(chunk))
				delete(entry.UnstableChunks, idx)
			}
		} else if idx == numChunks-1 && numChunks > 0 {
			lastChunkLen := size - int64(idx)*cs
			if int64(len(chunk)) > lastChunkLen {
				delta := int64(len(chunk)) - lastChunkLen
				c.curBytes -= delta
				if _, wasDirty := entry.DirtyChunks[idx]; wasDirty {
					c.dirtyBytes -= delta
				}
				if _, wasUnstable := entry.UnstableChunks[idx]; wasUnstable {
					c.unstableBytes -= delta
				}
				entry.Chunks[idx] = chunk[:lastChunkLen]
			}
		}
	}
	for idx := range entry.DirtyChunks {
		if idx >= numChunks {
			delete(entry.DirtyChunks, idx)
		}
	}
	for idx := range entry.UnstableChunks {
		if idx >= numChunks {
			delete(entry.UnstableChunks, idx)
		}
	}

	if len(entry.Data) > 0 {
		if size < int64(len(entry.Data)) {
			c.curBytes -= (int64(len(entry.Data)) - size)
			entry.Data = entry.Data[:size]
		}
	}

	entry.Size = size
	entry.ModTime = modTime
	entry.LastRead = time.Now()
}

// SyncSize updates the cached file size from an authoritative controller response
// without marking the entry dirty. When a clean entry's cached size differs from
// size, its cached chunks are dropped so subsequent reads fetch authoritative
// bytes from the controller rather than serving stale or zero-padded bytes. If
// the entry has concurrent uncommitted local mutations, its size is only raised
// and dirty/unstable chunks are preserved. If no entry is cached, it only advances
// the inode generation so disk-cache eviction stays bounded and racing reads cannot
// install pre-resize bytes.
func (c *NodeCache) SyncSize(inode uint64, size int64, modifiedTime time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()

	entry, ok := c.entries[inode]
	if !ok {
		c.nextGenerationLocked(inode)
		return
	}

	if entry.pinned() {
		if size > entry.Size {
			c.nextGenerationLocked(inode)
			oldBytes := entryBytes(entry)
			for index := range entry.Chunks {
				if _, isDirty := entry.DirtyChunks[index]; !isDirty {
					if _, isUnstable := entry.UnstableChunks[index]; !isUnstable {
						delete(entry.Chunks, index)
					}
				}
			}
			entry.Data = nil
			c.curBytes += entryBytes(entry) - oldBytes
			entry.Size = size
			entry.ModTime = modifiedTime
			entry.LastRead = time.Now()
		}
		return
	}

	if entry.Size != size {
		c.nextGenerationLocked(inode)
		c.curBytes -= entryBytes(entry)
		entry.Chunks = make(map[int][]byte)
		entry.Data = nil
		entry.Size = size
		entry.ModTime = modifiedTime
		entry.LastRead = time.Now()
	}
}

func (c *NodeCache) PunchHole(inode uint64, offset, length int64, keepSize bool, modTime time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.nextGenerationLocked(inode)

	entry, ok := c.entries[inode]
	if !ok {
		return
	}

	cs := int64(entry.ChunkSize)
	if cs == 0 {
		cs = int64(DefaultChunkSize)
	}

	if !keepSize && offset+length > entry.Size {
		entry.Size = offset + length
	}

	punchStart := offset
	punchEnd := offset + length
	if keepSize && punchEnd > entry.Size {
		punchEnd = entry.Size
	}

	if punchEnd > punchStart {
		if len(entry.Data) > 0 {
			zEnd := punchEnd
			if zEnd > int64(len(entry.Data)) {
				zEnd = int64(len(entry.Data))
			}
			if zEnd > punchStart {
				for b := punchStart; b < zEnd; b++ {
					entry.Data[b] = 0
				}
			}
		}

		for idx, chunk := range entry.Chunks {
			cStart := int64(idx) * cs
			cEnd := cStart + cs
			fullyCovered := punchStart <= cStart && punchEnd >= cEnd

			_, isDirty := entry.DirtyChunks[idx]
			_, isUnstable := entry.UnstableChunks[idx]

			if fullyCovered {
				c.curBytes -= int64(len(chunk))
				delete(entry.Chunks, idx)
				if isDirty {
					c.dirtyBytes -= int64(len(chunk))
					delete(entry.DirtyChunks, idx)
				}
				if isUnstable {
					c.unstableBytes -= int64(len(chunk))
					delete(entry.UnstableChunks, idx)
				}
			} else if punchStart < cEnd && punchEnd > cStart {
				if !isDirty && !isUnstable {
					// Drop clean chunk in the punched range so it re-fetches from controller
					c.curBytes -= int64(len(chunk))
					delete(entry.Chunks, idx)
				} else {
					// Zero dirty or unstable chunk in place
					zStart := punchStart - cStart
					if zStart < 0 {
						zStart = 0
					}
					zEnd := punchEnd - cStart
					if zEnd > int64(len(chunk)) {
						zEnd = int64(len(chunk))
					}
					if zEnd > zStart {
						for b := zStart; b < zEnd; b++ {
							chunk[b] = 0
						}
					}
				}
			}
		}
	}

	entry.ModTime = modTime
	entry.LastRead = time.Now()
}

func (c *NodeCache) evictIfNeededLocked(neededBytes int64) {
	for c.curBytes+neededBytes > c.maxBytes && len(c.entries) > 0 {
		var oldestInode uint64
		var oldestTime time.Time
		foundClean := false

		// Prefer evicting non-dirty, non-unstable entries first
		for ino, e := range c.entries {
			if !e.pinned() {
				if !foundClean || e.LastRead.Before(oldestTime) {
					oldestInode = ino
					oldestTime = e.LastRead
					foundClean = true
				}
			}
		}

		if !foundClean {
			// Never evict dirty or unstable data to prevent unconfirmed data loss
			break
		}

		if oldestInode != 0 {
			c.curBytes -= entryBytes(c.entries[oldestInode])
			delete(c.entries, oldestInode)
		} else {
			break
		}
	}
}

func (c *NodeCache) Invalidate(inode uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if old, ok := c.entries[inode]; ok {
		c.curBytes -= entryBytes(old)
		for idx := range old.DirtyChunks {
			if chunk, ok := old.Chunks[idx]; ok {
				c.dirtyBytes -= int64(len(chunk))
			}
		}
		for idx := range old.UnstableChunks {
			if chunk, ok := old.Chunks[idx]; ok {
				c.unstableBytes -= int64(len(chunk))
			}
		}
		delete(c.entries, inode)
	}
	c.nextGenerationLocked(inode)
}

// InvalidateIfNotDirty evicts clean cached state for inode while preserving
// dirty and unstable chunks, and advances the inode generation so in-flight
// reads and write base fetches cannot install or apply pre-invalidation bytes.
func (c *NodeCache) InvalidateIfNotDirty(inode uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if old, ok := c.entries[inode]; ok {
		if old.Dirty() {
			return
		}
		if old.HasUnstable() {
			oldBytes := entryBytes(old)
			for chunkIndex := range old.Chunks {
				if _, isUnstable := old.UnstableChunks[chunkIndex]; !isUnstable {
					delete(old.Chunks, chunkIndex)
				}
			}
			old.Data = nil
			c.curBytes += entryBytes(old) - oldBytes
		} else {
			c.curBytes -= entryBytes(old)
			delete(c.entries, inode)
		}
	}
	c.nextGenerationLocked(inode)
}

// EvictIfClean drops inode from cache if it has no dirty or unstable chunks.
// Unlike InvalidateIfNotDirty, it does not advance the inode generation because
// it is used for RAM reclamation after a local sync rather than remote
// invalidation.
func (c *NodeCache) EvictIfClean(inode uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if entry, ok := c.entries[inode]; ok && !entry.pinned() {
		c.curBytes -= entryBytes(entry)
		delete(c.entries, inode)
	}
}

// DiscardAllUnstable drops all retained unstable chunks across all inodes,
// e.g. when a volume is restored in-place to a snapshot and the controller has
// discarded pre-restore unstable writes.
func (c *NodeCache) DiscardAllUnstable() {
	c.mu.Lock()
	defer c.mu.Unlock()

	for ino, entry := range c.entries {
		if len(entry.UnstableChunks) == 0 {
			continue
		}
		for idx := range entry.UnstableChunks {
			if chunk, ok := entry.Chunks[idx]; ok {
				c.unstableBytes -= int64(len(chunk))
			}
		}
		entry.UnstableChunks = nil
		c.nextGenerationLocked(ino)
	}
}

func (c *NodeCache) InvalidateAllClean() {
	c.mu.Lock()
	defer c.mu.Unlock()

	for ino, entry := range c.entries {
		if !entry.pinned() {
			c.curBytes -= entryBytes(entry)
			delete(c.entries, ino)
		}
	}
}

func (c *NodeCache) Clear() {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.entries = make(map[uint64]*CachedEntry)
	c.curBytes = 0
	c.dirtyBytes = 0
	c.unstableBytes = 0
	c.lastVerifier = 0
	c.lastDurableToken = 0
	c.verifierEpoch = 0
}
