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

package buffer

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/wal/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/blob"
	"github.com/gke-labs/in-cluster-storage/pkg/objectstore"
	"github.com/gke-labs/in-cluster-storage/pkg/objectstore/inmemorystorage"
	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

type flushFaultBackend struct {
	objectstore.Backend
	failPuts     atomic.Bool
	mu           sync.Mutex
	failedPuts   int
	successTimes []time.Time
}

func (b *flushFaultBackend) PutObject(ctx context.Context, volumeID, key string, data blob.ByteStream) (string, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.failPuts.Load() {
		b.failedPuts++
		return "", fmt.Errorf("put %s: %w", key, objectstore.ErrUnavailable)
	}
	etag, err := b.Backend.PutObject(ctx, volumeID, key, data)
	if err == nil {
		b.successTimes = append(b.successTimes, time.Now())
	}
	return etag, err
}

func (b *flushFaultBackend) stats() (failedPuts int, successTimes []time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.failedPuts, slices.Clone(b.successTimes)
}

func TestFlushRetry_OutageRecoveryLatency(t *testing.T) {
	const retryInterval = 5 * time.Second

	spanExporter := tracetest.NewInMemoryExporter()
	tracerProvider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(spanExporter))
	previousTracerProvider := otel.GetTracerProvider()
	otel.SetTracerProvider(tracerProvider)
	t.Cleanup(func() {
		otel.SetTracerProvider(previousTracerProvider)
		if err := tracerProvider.Shutdown(context.WithoutCancel(t.Context())); err != nil {
			t.Errorf("failed to shut down tracer provider: %v", err)
		}
	})

	flushTriggers := func() []string {
		var triggers []string
		for _, span := range spanExporter.GetSpans() {
			for _, field := range span.Attributes {
				if span.Name == spanFlush && field.Key == attributeFlushTrigger {
					triggers = append(triggers, field.Value.AsString())
				}
			}
		}
		return triggers
	}
	newServer := func(t *testing.T, backend objectstore.Backend, dataDir string, interval time.Duration) *Server {
		t.Helper()
		server, err := NewServer(t.Context(), ServerConfig{
			Backend: backend, DataDir: dataDir, FlushInterval: interval, BatchMaxSize: 1, NoFsync: true,
		})
		if err != nil {
			t.Fatalf("NewServer failed: %v", err)
		}
		return server
	}
	closeServer := func(t *testing.T, server *Server) {
		if err := server.Close(); err != nil {
			t.Errorf("server.Close failed: %v", err)
		}
	}
	runCase := func(name string, interval time.Duration, body func(t *testing.T, server *Server, backend *flushFaultBackend)) {
		t.Run(name, func(t *testing.T) {
			spanExporter.Reset()
			dataDir := t.TempDir()
			synctest.Test(t, func(t *testing.T) {
				backend := &flushFaultBackend{Backend: inmemorystorage.New()}
				server := newServer(t, backend, dataDir, interval)
				defer closeServer(t, server)
				body(t, server, backend)
			})
		})
	}
	failFlush := func(t *testing.T, server *Server) {
		t.Helper()
		if _, err := server.Flush(t.Context(), &pb.FlushRequest{}); err == nil {
			t.Fatal("expected Flush RPC to fail during outage")
		}
	}
	recoverAndWait := func(t *testing.T, server *Server, backend *flushFaultBackend, want uint64) time.Time {
		t.Helper()
		recoveredAt := time.Now()
		backend.failPuts.Store(false)
		for deadline := recoveredAt.Add(DefaultFlushInterval + retryInterval); time.Now().Before(deadline) && server.LastFlushedPosition() < want; {
			time.Sleep(100 * time.Millisecond)
		}
		synctest.Wait()
		if got := server.LastFlushedPosition(); got < want {
			t.Fatalf("flushed position = %d, want >= %d after recovery", got, want)
		}
		_, successTimes := backend.stats()
		lastSuccess := successTimes[len(successTimes)-1]
		if delay := lastSuccess.Sub(recoveredAt); delay > retryInterval {
			t.Fatalf("post-recovery flush took %v, want <= %v", delay, retryInterval)
		}
		return lastSuccess
	}
	outageAndRecover := func(t *testing.T, server *Server, backend *flushFaultBackend, duration time.Duration, want uint64) time.Time {
		t.Helper()
		backend.failPuts.Store(true)
		failFlush(t, server)
		time.Sleep(duration)
		if got := server.LastFlushedPosition(); got >= want {
			t.Fatalf("flushed position reached %d during outage, want < %d", got, want)
		}
		return recoverAndWait(t, server, backend, want)
	}
	assertFlushTimes := func(t *testing.T, origin time.Time, got []time.Time, wantOffsets ...time.Duration) {
		t.Helper()
		if len(got) != len(wantOffsets) {
			t.Fatalf("got %d successful flushes, want %d (times=%v)", len(got), len(wantOffsets), got)
		}
		for i, wantOffset := range wantOffsets {
			if gotOffset := got[i].Sub(origin); gotOffset != wantOffset {
				t.Fatalf("flush %d occurred at +%v, want +%v", i, gotOffset, wantOffset)
			}
		}
	}

	runCase("between ticks, re-arm, and retry trigger", DefaultFlushInterval, func(t *testing.T, server *Server, backend *flushFaultBackend) {
		streamID := uuid.New()
		time.Sleep(10 * time.Second)
		appendDirectRecord(t, server, streamID, 1, []byte("record"))
		// Outage [10s, 22s] requires two failed retries (+15s, +20s) to re-arm before recovering at +25s.
		outageAndRecover(t, server, backend, 12*time.Second, 1)
		if got, want := flushTriggers(), []string{"explicit", "retry", "retry", "retry"}; !slices.Equal(got, want) {
			t.Fatalf("flush triggers = %v, want %v", got, want)
		}
		appendDirectRecord(t, server, streamID, 2, []byte("record"))
		time.Sleep(2 * retryInterval)
		if got := server.LastFlushedPosition(); got >= 2 {
			t.Fatalf("record 2 flushed early after recovery (pos=%d)", got)
		}
		outageAndRecover(t, server, backend, 6*time.Second, 2)
	})

	runCase("retry after explicit Flush success is a no-op", DefaultFlushInterval, func(t *testing.T, server *Server, backend *flushFaultBackend) {
		streamID := uuid.New()
		time.Sleep(10 * time.Second)
		appendDirectRecord(t, server, streamID, 1, []byte("record"))
		backend.failPuts.Store(true)
		failFlush(t, server)
		time.Sleep(2 * time.Second)
		backend.failPuts.Store(false)
		if _, err := server.Flush(t.Context(), &pb.FlushRequest{}); err != nil {
			t.Fatalf("explicit Flush failed after recovery: %v", err)
		}
		appendDirectRecord(t, server, streamID, 2, []byte("record"))
		time.Sleep(2 * retryInterval)
		if _, successes := backend.stats(); server.LastFlushedPosition() >= 2 || len(successes) != 1 {
			t.Fatalf("armed retry flushed after success: pos=%d successes=%d", server.LastFlushedPosition(), len(successes))
		}
	})

	runCase("repeated failures do not postpone armed retry", DefaultFlushInterval, func(t *testing.T, server *Server, backend *flushFaultBackend) {
		time.Sleep(10 * time.Second)
		appendDirectRecord(t, server, uuid.New(), 1, []byte("record"))
		backend.failPuts.Store(true)
		firstFailure := time.Now()
		failFlush(t, server)
		for range 4 {
			time.Sleep(time.Second)
			failFlush(t, server)
		}
		time.Sleep(500 * time.Millisecond)
		if got := recoverAndWait(t, server, backend, 1).Sub(firstFailure); got != retryInterval {
			t.Fatalf("retry fired %v after first failure, want %v", got, retryInterval)
		}
	})

	runCase("spanning periodic tick", DefaultFlushInterval, func(t *testing.T, server *Server, backend *flushFaultBackend) {
		time.Sleep(41 * time.Second)
		appendDirectRecord(t, server, uuid.New(), 1, []byte("record"))
		outageAndRecover(t, server, backend, 30*time.Second, 1)
		if failedPuts, _ := backend.stats(); failedPuts < 5 || failedPuts > 8 {
			t.Fatalf("expected 5..8 failed PutObject attempts during 30s outage, got %d", failedPuts)
		}
	})

	t.Run("failed startup flush", func(t *testing.T) {
		dataDir := t.TempDir()
		synctest.Test(t, func(t *testing.T) {
			backend := &flushFaultBackend{Backend: inmemorystorage.New()}
			backend.failPuts.Store(true)
			seedServer := newServer(t, backend, dataDir, DefaultFlushInterval)
			appendDirectRecord(t, seedServer, uuid.New(), 1, []byte("record"))
			if err := seedServer.Close(); err == nil {
				t.Fatal("expected seed server shutdown flush to fail during outage")
			}
			server := newServer(t, backend, dataDir, DefaultFlushInterval)
			defer closeServer(t, server)
			time.Sleep(10 * time.Second)
			if got := server.LastFlushedPosition(); got != 0 {
				t.Fatalf("flushed position advanced to %d during startup outage, want 0", got)
			}
			recoverAndWait(t, server, backend, 1)
		})
	})

	for _, interval := range []time.Duration{DefaultFlushInterval, 7 * time.Second} {
		runCase(fmt.Sprintf("healthy cadence %v", interval), interval, func(t *testing.T, server *Server, backend *flushFaultBackend) {
			streamID := uuid.New()
			origin := time.Now()
			step := min(interval/3, retryInterval)
			var sequence uint64
			writeUntil := func(until time.Time) {
				for nextWrite := time.Now().Add(time.Second); nextWrite.Before(until); nextWrite = nextWrite.Add(step) {
					time.Sleep(time.Until(nextWrite))
					sequence++
					appendDirectRecord(t, server, streamID, sequence, []byte("record"))
				}
				time.Sleep(time.Until(until.Add(500 * time.Millisecond)))
			}
			writeUntil(origin.Add(2 * interval))
			_, beforeOutage := backend.stats()
			assertFlushTimes(t, origin, beforeOutage, interval, 2*interval)

			sequence++
			appendDirectRecord(t, server, streamID, sequence, []byte("record"))
			outageAndRecover(t, server, backend, 500*time.Millisecond, sequence)
			_, atRecovery := backend.stats()

			writeUntil(origin.Add(4 * interval))
			_, afterOutage := backend.stats()
			assertFlushTimes(t, origin, afterOutage[len(atRecovery):], 3*interval, 4*interval)
		})
	}
}
