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

package controller

import (
	"bytes"
	"context"
	"fmt"
	"sync"

	walclient "github.com/gke-labs/in-cluster-storage/pkg/wal/client"
)

const defaultMaxGatedWALBytes int64 = 64 * 1024 * 1024

type gatedWALRecord struct {
	seq        uint64
	payload    []byte
	blockPacks []uint64
}

// gatedWALAppender wraps a walclient.Stream as a record.Appender that enforces
// strict blob-before-metadata ordering for BLOB_DURABILITY_LOCAL writes.
//
// When no local packs gate an append and the FIFO queue is idle, Append passes
// straight through to the underlying stream (leaving OBJECT_STORE and NONE
// volumes completely unchanged). Once any transaction registers blocking local
// pack IDs via AddPendingPacks, that transaction's WAL records and all
// subsequent WAL records are buffered in memory in strict FIFO order and
// drained asynchronously by a single background goroutine only after each
// record's blocking pack(s) reach packUploaded in object storage.
//
// Lock ordering: g.mu is a leaf lock and is NEVER held across pack waits,
// stream.Append, onBackpressure callbacks, or drainerWG.Wait.
type gatedWALAppender struct {
	stream         walclient.Stream
	waitPack       func(ctx context.Context, packID uint64) error
	onBackpressure func()
	maxQueuedBytes int64

	mu             sync.Mutex
	cond           *sync.Cond
	assignedSeq    uint64
	appendedSeq    uint64
	pendingPacks   []uint64
	queue          []gatedWALRecord
	queuedBytes    int64
	draining       bool
	drainingRec    gatedWALRecord
	directInFlight bool
	closed         bool
	terminalErr    error

	drainCtx    context.Context
	drainCancel context.CancelFunc
	drainerWG   sync.WaitGroup
}

func newGatedWALAppender(
	stream walclient.Stream,
	waitPack func(ctx context.Context, packID uint64) error,
	onBackpressure func(),
	maxQueuedBytes int64,
) *gatedWALAppender {
	if maxQueuedBytes <= 0 {
		maxQueuedBytes = defaultMaxGatedWALBytes
	}
	var initialSeq uint64
	if stream != nil {
		initialSeq, _, _ = stream.Watermarks()
	}
	drainCtx, drainCancel := context.WithCancel(context.Background())
	g := &gatedWALAppender{
		stream:         stream,
		waitPack:       waitPack,
		onBackpressure: onBackpressure,
		maxQueuedBytes: maxQueuedBytes,
		assignedSeq:    initialSeq,
		appendedSeq:    initialSeq,
		drainCtx:       drainCtx,
		drainCancel:    drainCancel,
	}
	g.cond = sync.NewCond(&g.mu)
	return g
}

// AddPendingPacks registers local pack IDs that must reach packUploaded before
// the next WAL record (and all subsequent records) may be appended to stream.
func (g *gatedWALAppender) AddPendingPacks(packIDs ...uint64) {
	if len(packIDs) == 0 {
		return
	}
	g.mu.Lock()
	for _, id := range packIDs {
		if id != 0 {
			g.pendingPacks = append(g.pendingPacks, id)
		}
	}
	g.mu.Unlock()
}

// ClearPendingPacks discards any unconsumed pending pack IDs at transaction start.
func (g *gatedWALAppender) ClearPendingPacks() {
	g.mu.Lock()
	g.pendingPacks = nil
	g.mu.Unlock()
}

// Append implements record.Appender.
func (g *gatedWALAppender) Append(ctx context.Context, payload []byte) (uint64, error) {
	g.mu.Lock()
	for g.directInFlight && !g.closed {
		g.cond.Wait()
	}
	if g.closed {
		g.mu.Unlock()
		return 0, walclient.ErrClosed
	}
	if g.terminalErr != nil {
		err := g.terminalErr
		g.mu.Unlock()
		return 0, err
	}
	blockPacks := g.pendingPacks
	g.pendingPacks = nil

	// Fast path: no blocking packs and nothing queued or draining.
	if len(blockPacks) == 0 && len(g.queue) == 0 && !g.draining {
		g.directInFlight = true
		g.mu.Unlock()
		seq, err := g.stream.Append(ctx, payload)
		g.mu.Lock()
		g.directInFlight = false
		if err == nil {
			if seq > g.appendedSeq {
				g.appendedSeq = seq
			}
			if seq > g.assignedSeq {
				g.assignedSeq = seq
			}
		}
		g.cond.Broadcast()
		g.mu.Unlock()
		return seq, err
	}

	if err := g.stream.LostLeadership(); err != nil {
		g.terminalErr = err
		g.cond.Broadcast()
		g.mu.Unlock()
		return 0, err
	}
	if err := g.stream.Degraded(); err != nil {
		g.terminalErr = err
		g.cond.Broadcast()
		g.mu.Unlock()
		return 0, err
	}

	// Sync sequence counter with the stream's local watermark when transitioning
	// from idle to queued so logical sequence numbers match stream.Append exactly.
	if len(g.queue) == 0 && !g.draining {
		local, _, _ := g.stream.Watermarks()
		if local > g.assignedSeq {
			g.assignedSeq = local
		}
		if local > g.appendedSeq {
			g.appendedSeq = local
		}
	}

	g.assignedSeq++
	seq := g.assignedSeq
	payloadCopy := bytes.Clone(payload)
	g.queue = append(g.queue, gatedWALRecord{
		seq:        seq,
		payload:    payloadCopy,
		blockPacks: blockPacks,
	})
	g.queuedBytes += int64(len(payloadCopy))
	if !g.draining {
		g.draining = true
		g.drainerWG.Add(1)
		go g.drainLoop(g.drainCtx)
	}
	g.cond.Broadcast()
	g.mu.Unlock()
	return seq, nil
}

func (g *gatedWALAppender) drainLoop(drainCtx context.Context) {
	defer g.drainerWG.Done()

	for {
		g.mu.Lock()
		if g.closed || drainCtx.Err() != nil || g.terminalErr != nil || len(g.queue) == 0 {
			g.drainingRec = gatedWALRecord{}
			g.draining = false
			g.cond.Broadcast()
			g.mu.Unlock()
			return
		}
		rec := g.queue[0]
		g.queue[0] = gatedWALRecord{}
		g.queue = g.queue[1:]
		if len(g.queue) == 0 {
			g.queue = nil
		}
		g.drainingRec = rec
		g.mu.Unlock()

		for _, packID := range rec.blockPacks {
			if err := g.waitPack(drainCtx, packID); err != nil {
				g.finishDrainWithError(drainCtx, err)
				return
			}
		}

		actualSeq, err := g.stream.Append(drainCtx, rec.payload)
		if err != nil {
			g.finishDrainWithError(drainCtx, err)
			return
		}
		if actualSeq != rec.seq {
			g.finishDrainWithError(drainCtx, fmt.Errorf("gated WAL sequence mismatch: expected %d, got %d", rec.seq, actualSeq))
			return
		}

		g.mu.Lock()
		g.queuedBytes -= int64(len(rec.payload))
		if g.queuedBytes < 0 {
			g.queuedBytes = 0
		}
		g.appendedSeq = actualSeq
		g.drainingRec = gatedWALRecord{}
		g.cond.Broadcast()
		g.mu.Unlock()
	}
}

func (g *gatedWALAppender) finishDrainWithError(drainCtx context.Context, err error) {
	g.mu.Lock()
	if g.closed || drainCtx.Err() != nil {
		if g.closed && g.terminalErr == nil {
			g.terminalErr = walclient.ErrClosed
		}
	} else if g.terminalErr == nil {
		g.terminalErr = err
	}
	g.queue = nil
	g.queuedBytes = 0
	g.drainingRec = gatedWALRecord{}
	g.draining = false
	g.cond.Broadcast()
	g.mu.Unlock()
}

// BlockingPacksUpTo returns the deduplicated local pack IDs blocking any queued
// or currently draining WAL record with sequence <= targetSeq.
func (g *gatedWALAppender) BlockingPacksUpTo(targetSeq uint64) ([]uint64, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.terminalErr != nil {
		return nil, g.terminalErr
	}
	if g.closed {
		return nil, walclient.ErrClosed
	}
	if g.appendedSeq >= targetSeq {
		return nil, nil
	}
	var packs []uint64
	seen := make(map[uint64]struct{})
	addPacks := func(ids []uint64) {
		for _, id := range ids {
			if id == 0 {
				continue
			}
			if _, ok := seen[id]; !ok {
				seen[id] = struct{}{}
				packs = append(packs, id)
			}
		}
	}
	if g.draining && g.drainingRec.seq > 0 && g.drainingRec.seq <= targetSeq {
		addPacks(g.drainingRec.blockPacks)
	}
	for _, rec := range g.queue {
		if rec.seq > targetSeq {
			break
		}
		addPacks(rec.blockPacks)
	}
	return packs, nil
}

// WaitAppended blocks until targetSeq has been appended to the underlying WAL
// stream, a terminal stream/close error occurs, or ctx expires.
func (g *gatedWALAppender) WaitAppended(ctx context.Context, targetSeq uint64) error {
	if targetSeq == 0 {
		return nil
	}
	stop := context.AfterFunc(ctx, func() {
		g.mu.Lock()
		g.cond.Broadcast()
		g.mu.Unlock()
	})
	defer stop()

	g.mu.Lock()
	defer g.mu.Unlock()
	for {
		if g.appendedSeq >= targetSeq {
			return nil
		}
		if g.terminalErr != nil {
			return g.terminalErr
		}
		if g.closed {
			return walclient.ErrClosed
		}
		if !g.draining && len(g.queue) == 0 {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		g.cond.Wait()
	}
}

// WaitBackpressure blocks while buffered un-appended WAL bytes exceed the configured bound.
func (g *gatedWALAppender) WaitBackpressure(ctx context.Context) error {
	g.mu.Lock()
	limit := g.maxQueuedBytes
	if limit <= 0 {
		g.mu.Unlock()
		return nil
	}
	if g.terminalErr != nil {
		err := g.terminalErr
		g.mu.Unlock()
		return err
	}
	if g.closed {
		g.mu.Unlock()
		return walclient.ErrClosed
	}
	if g.queuedBytes <= limit {
		g.mu.Unlock()
		return nil
	}
	g.mu.Unlock()

	if g.onBackpressure != nil {
		g.onBackpressure()
	}

	stop := context.AfterFunc(ctx, func() {
		g.mu.Lock()
		g.cond.Broadcast()
		g.mu.Unlock()
	})
	defer stop()

	g.mu.Lock()
	defer g.mu.Unlock()
	for g.queuedBytes > g.maxQueuedBytes {
		if g.terminalErr != nil {
			return g.terminalErr
		}
		if g.closed {
			return walclient.ErrClosed
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		g.cond.Wait()
	}
	return nil
}

// HasPending reports whether any WAL records are queued or actively draining.
func (g *gatedWALAppender) HasPending() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.draining || len(g.queue) > 0
}

// HasUnappended reports whether the gate has pending records or terminated
// with un-appended state (so callers must clamp snapshot positions to AppendedSeq).
func (g *gatedWALAppender) HasUnappended() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.draining || len(g.queue) > 0 || g.terminalErr != nil || g.closed || g.assignedSeq > g.appendedSeq
}

// AppendedSeq returns the highest sequence actually appended to the underlying WAL stream.
func (g *gatedWALAppender) AppendedSeq() uint64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.appendedSeq
}

// AssignedSeq returns the highest sequence assigned to callers.
func (g *gatedWALAppender) AssignedSeq() uint64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.assignedSeq
}

// IsAppended reports whether targetSeq has already been appended to the underlying WAL stream.
func (g *gatedWALAppender) IsAppended(targetSeq uint64) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.terminalErr != nil || g.closed {
		return false
	}
	if g.appendedSeq >= targetSeq {
		return true
	}
	return !g.draining && len(g.queue) == 0
}

// SetMaxQueuedBytes overrides the queued-byte backpressure threshold (for tests).
func (g *gatedWALAppender) SetMaxQueuedBytes(limit int64) {
	g.mu.Lock()
	g.maxQueuedBytes = limit
	g.cond.Broadcast()
	g.mu.Unlock()
}

// DiscardPending stops any active drainer and drops all queued un-appended records,
// resynchronizing assignedSeq to appendedSeq (used by RestoreSnapshot before
// discarding staged local packs).
func (g *gatedWALAppender) DiscardPending() {
	g.mu.Lock()
	if g.closed {
		g.mu.Unlock()
		return
	}
	g.pendingPacks = nil
	g.queue = nil
	g.queuedBytes = 0
	cancel := g.drainCancel
	g.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	g.drainerWG.Wait()

	g.mu.Lock()
	if !g.closed {
		g.drainCtx, g.drainCancel = context.WithCancel(context.Background())
		g.assignedSeq = g.appendedSeq
		g.drainingRec = gatedWALRecord{}
		g.draining = false
		g.cond.Broadcast()
	}
	g.mu.Unlock()
}

// Close terminates the gate, wakes all blocked waiters with walclient.ErrClosed,
// cancels any in-flight drain, and waits for the drainer goroutine to exit.
func (g *gatedWALAppender) Close() {
	g.mu.Lock()
	if g.closed {
		g.mu.Unlock()
		return
	}
	g.closed = true
	g.pendingPacks = nil
	g.queue = nil
	g.queuedBytes = 0
	cancel := g.drainCancel
	g.cond.Broadcast()
	g.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	g.drainerWG.Wait()
}
