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
	"context"
	"os"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/wal/buffer/buffertest"
	walclient "github.com/gke-labs/in-cluster-storage/pkg/wal/client"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

// mustCreateVolume explicitly creates volumeID on server and fails the test on error.
func mustCreateVolume(t testing.TB, server *Server, volumeID string) *Volume {
	t.Helper()
	volume, err := server.CreateVolume(t.Context(), volumeID)
	if err != nil {
		t.Fatalf("CreateVolume(%q) failed: %v", volumeID, err)
	}
	return volume
}

// NewTestServer constructs a Server configured for testing with an in-process WAL buffer over bufconn,
// skipping per-record WAL fsync.
// The production controller binary uses NewServer, which always retains per-record fsync.
func NewTestServer(t testing.TB, backend ObjectStorageBackend, opts ...ServerOption) *Server {
	server := newTestServerWithoutCleanup(t, backend, opts...)
	t.Cleanup(func() {
		if err := server.Close(); err != nil {
			t.Errorf("server.Close failed on test cleanup: %v", err)
		}
	})
	return server
}

// newTestServerWithoutCleanup constructs and starts a test Server without registering
// server.Close in t.Cleanup, for tests that must skip Close after detecting a deadlock.
func newTestServerWithoutCleanup(t testing.TB, backend ObjectStorageBackend, opts ...ServerOption) *Server {
	var server *Server
	if target := InspectServerTarget(opts...); target != "" {
		metadataDir := t.TempDir()
		opts = append([]ServerOption{
			WithServerWithoutFsync(),
			WithServerMetadataDir(metadataDir),
		}, opts...)
		server = NewServer(backend, opts...)
	} else {
		ctx := t.Context()
		bt, cleanup := buffertest.Start(ctx, t, buffertest.WithBackend(backend))
		walDir, err := os.MkdirTemp("", "controllertest-wal-*")
		if err != nil {
			panic(err)
		}
		t.Cleanup(func() {
			if err := os.RemoveAll(walDir); err != nil {
				t.Errorf("failed to remove test walDir %s: %v", walDir, err)
			}
		})

		metadataDir := t.TempDir()

		testOpts := []ServerOption{
			WithServerWAL(walDir, bt.Target, walclient.Witness),
			WithServerWALClient(bt.Client),
			WithServerWALDialOptions(bt.DialOpts...),
			WithServerWithoutFsync(),
			WithServerMetadataDir(metadataDir),
			WithServerTestCleanup(cleanup),
		}
		testOpts = append(testOpts, opts...)
		server = NewServer(backend, testOpts...)
	}

	if err := server.Start(t.Context()); err != nil {
		t.Fatalf("server.Start failed: %v", err)
	}
	return server
}

func TestNewTestServer_CleanupWaitsForBufferLoops(t *testing.T) {
	t.Run("subtest_without_explicit_close", func(t *testing.T) {
		backend := NewMemoryBackend()
		_ = NewTestServer(t, backend)
	})

	// After subtest completion, its t.Cleanup must have stopped the WAL buffer.
	buf := make([]byte, 1<<20)
	n := runtime.Stack(buf, true)
	stacks := string(buf[:n])

	if strings.Contains(stacks, "periodicFlushLoop") {
		t.Fatalf("periodicFlushLoop still running after test return:\n%s", stacks)
	}
	if strings.Contains(stacks, "groupCommitLoop") {
		t.Fatalf("groupCommitLoop still running after test return:\n%s", stacks)
	}
}

func TestNewTestServer_CleanupClosesWALClientStreams(t *testing.T) {
	stackBuffer := make([]byte, 1<<20)
	stackLength := runtime.Stack(stackBuffer, true)
	before := strings.Count(string(stackBuffer[:stackLength]), "backgroundReplicationLoop")

	t.Run("subtest_without_explicit_close", func(t *testing.T) {
		ctx := t.Context()
		backend := NewMemoryBackend()
		server := NewTestServer(t, backend)
		mustCreateVolume(t, server, "test-leak-vol")
		response, err := server.CreateFile(ctx, &pb.CreateFileRequest{
			VolumeId:    "test-leak-vol",
			ParentInode: 1,
			Name:        "leak.txt",
			Mode:        0644,
		})
		if err != nil || response.GetError() != 0 {
			t.Fatalf("CreateFile failed: %v (code %d)", err, response.GetError())
		}
	})

	stackLength = runtime.Stack(stackBuffer, true)
	stacks := string(stackBuffer[:stackLength])

	if before == 0 {
		if strings.Contains(stacks, "backgroundReplicationLoop") {
			t.Fatalf("backgroundReplicationLoop still running after test return:\n%s", stacks)
		}
	} else if strings.Count(stacks, "backgroundReplicationLoop") > before {
		t.Fatalf("backgroundReplicationLoop still running after test return:\n%s", stacks)
	}
}

func (v *Volume) evictAllUploadedPacksForTest() {
	if v.server == nil {
		v.stagingMu.Lock()
		for packID, packInfo := range v.packs {
			if packInfo.state == packUploaded && packInfo.liveReferences <= 0 {
				v.deletePackLocked(context.Background(), packID)
			}
		}
		v.stagingMu.Unlock()
		return
	}

	server := v.server
	server.diskLimits.mu.Lock()
	originalTarget := server.diskLimits.packCacheTargetBytes
	server.diskLimits.mu.Unlock()
	defer func() {
		server.diskLimits.mu.Lock()
		server.diskLimits.packCacheTargetBytes = originalTarget
		server.diskLimits.mu.Unlock()
	}()

	for {
		server.diskLimits.mu.Lock()
		currentTotal := server.diskLimits.packCacheBytes
		if currentTotal <= 0 {
			server.diskLimits.mu.Unlock()
			break
		}
		server.diskLimits.packCacheTargetBytes = currentTotal - 1
		server.diskLimits.mu.Unlock()

		candidates := server.collectEvictablePackCandidates(context.Background())
		var candidate *evictablePackCandidate
		for i := range candidates {
			if candidates[i].volume == v {
				candidate = &candidates[i]
				break
			}
		}
		if candidate == nil {
			break
		}
		evicted, _, _ := server.evictCandidatePack(context.Background(), *candidate)
		if !evicted {
			break
		}
	}
}

// spanWatcher is a test-only OpenTelemetry SpanProcessor that records ended spans
// and notifies waiters via a broadcast channel on every OnEnd without polling.
type spanWatcher struct {
	mu      sync.Mutex
	spans   []sdktrace.ReadOnlySpan
	changed chan struct{}
}

// watchSpans installs a TracerProvider with a spanWatcher as the global TracerProvider
// and restores the previous provider on cleanup (call before NewTestServer so servers stop first).
// Must not be used from parallel tests.
func watchSpans(t *testing.T) *spanWatcher {
	t.Helper()
	watcher := &spanWatcher{
		changed: make(chan struct{}),
	}
	tracerProvider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(watcher))
	previousProvider := otel.GetTracerProvider()
	otel.SetTracerProvider(tracerProvider)
	t.Cleanup(func() {
		otel.SetTracerProvider(previousProvider)
		if err := tracerProvider.Shutdown(context.WithoutCancel(t.Context())); err != nil {
			t.Errorf("failed to shut down tracer provider: %v", err)
		}
	})
	return watcher
}

func (w *spanWatcher) OnStart(context.Context, sdktrace.ReadWriteSpan) {}

func (w *spanWatcher) OnEnd(span sdktrace.ReadOnlySpan) {
	w.mu.Lock()
	w.spans = append(w.spans, span)
	close(w.changed)
	w.changed = make(chan struct{})
	w.mu.Unlock()
}

func (w *spanWatcher) Shutdown(context.Context) error   { return nil }
func (w *spanWatcher) ForceFlush(context.Context) error { return nil }

func (w *spanWatcher) spansNamed(name string) []sdktrace.ReadOnlySpan {
	w.mu.Lock()
	defer w.mu.Unlock()
	var matched []sdktrace.ReadOnlySpan
	for _, span := range w.spans {
		if span.Name() == name {
			matched = append(matched, span)
		}
	}
	return matched
}

func (w *spanWatcher) waitForSpans(t *testing.T, name string, target int) []sdktrace.ReadOnlySpan {
	t.Helper()
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	for {
		w.mu.Lock()
		var matched []sdktrace.ReadOnlySpan
		for _, span := range w.spans {
			if span.Name() == name {
				matched = append(matched, span)
			}
		}
		changed := w.changed
		w.mu.Unlock()
		if len(matched) >= target {
			return matched
		}
		select {
		case <-changed:
		case <-timer.C:
			t.Fatalf("timed out waiting for %d %s spans (current: %d)", target, name, len(matched))
		}
	}
}
