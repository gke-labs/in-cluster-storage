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
	"testing"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/blob"
	"github.com/gke-labs/in-cluster-storage/pkg/objectstore/inmemorystorage"
	"github.com/gke-labs/in-cluster-storage/pkg/scoped"
	"github.com/gke-labs/in-cluster-storage/pkg/wal/buffer/buffertest"
	walclient "github.com/gke-labs/in-cluster-storage/pkg/wal/client"
	"go.opentelemetry.io/otel"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func TestVolumeOpenTracing(t *testing.T) {
	exporter := tracetest.NewInMemoryExporter()
	tracerProvider := trace.NewTracerProvider(trace.WithSyncer(exporter))
	previousProvider := otel.GetTracerProvider()
	otel.SetTracerProvider(tracerProvider)
	t.Cleanup(func() {
		otel.SetTracerProvider(previousProvider)
		if err := tracerProvider.Shutdown(context.WithoutCancel(t.Context())); err != nil {
			t.Errorf("failed to shut down tracer provider: %v", err)
		}
	})

	ctx := t.Context()
	backend := &snapshotFaultBackend{Backend: inmemorystorage.New()}
	bufferTest, cleanup := buffertest.Start(ctx, t, buffertest.WithBackend(backend))
	t.Cleanup(cleanup)

	server := NewServer(backend,
		WithServerWAL(t.TempDir(), bufferTest.Target, walclient.Witness),
		WithServerWALDialOptions(bufferTest.DialOpts...),
		WithServerMetadataDir(t.TempDir()),
	)
	t.Cleanup(func() {
		if err := server.Close(); err != nil {
			t.Errorf("server.Close failed: %v", err)
		}
	})

	const volumeID = "test-open-trace-volume"
	mustCreateVolume(t, server, volumeID)
	if _, err := server.GetAttr(ctx, &pb.GetAttrRequest{VolumeId: volumeID, Inode: 1}); err != nil {
		t.Fatalf("first GetAttr failed: %v", err)
	}
	if _, err := server.GetAttr(ctx, &pb.GetAttrRequest{VolumeId: volumeID, Inode: 1}); err != nil {
		t.Fatalf("second GetAttr failed: %v", err)
	}

	wantStreamID := StreamIDForVolume(volumeID).String()
	var openSpans []tracetest.SpanStub
	var helloSpans []tracetest.SpanStub
	for _, span := range exporter.GetSpans() {
		switch span.Name {
		case spanVolumeOpen:
			if volumeAttr, ok := findSpanAttribute(span.Attributes, scoped.VolumeIDKey); ok && volumeAttr.AsString() == volumeID {
				openSpans = append(openSpans, span)
			}
		case "wal.client.hello":
			if streamAttr, ok := findSpanAttribute(span.Attributes, "wal.stream"); ok && streamAttr.AsString() == wantStreamID {
				helloSpans = append(helloSpans, span)
			}
		}
	}
	if len(openSpans) != 1 {
		t.Fatalf("got %d %s spans, want 1", len(openSpans), spanVolumeOpen)
	}
	openSpan := openSpans[0]
	if openSpan.Status.Code != otelcodes.Unset {
		t.Fatalf("open span status = %v (%q), want Unset", openSpan.Status.Code, openSpan.Status.Description)
	}
	if len(helloSpans) != 1 {
		t.Fatalf("got %d wal.client.hello spans, want 1", len(helloSpans))
	}
	if helloSpans[0].StartTime.Before(openSpan.StartTime) || helloSpans[0].EndTime.After(openSpan.EndTime) {
		t.Fatalf("wal.client.hello [%v, %v] is outside %s [%v, %v]",
			helloSpans[0].StartTime, helloSpans[0].EndTime,
			spanVolumeOpen, openSpan.StartTime, openSpan.EndTime)
	}
	children := make(map[string]tracetest.SpanStub)
	for _, span := range exporter.GetSpans() {
		if span.Parent.SpanID() == openSpan.SpanContext.SpanID() && span.SpanContext.TraceID() == openSpan.SpanContext.TraceID() {
			children[span.Name] = span
		}
	}
	for _, name := range []string{spanVolumeOpenCatalogue, spanVolumeOpenStream, spanVolumeOpenSnapshot, spanVolumeOpenReplay, spanVolumeOpenCleanOrphans} {
		if child, ok := children[name]; !ok || child.Status.Code != otelcodes.Unset {
			t.Fatalf("child span %s: present=%v status=%v, want Unset child of %s", name, ok, child.Status.Code, spanVolumeOpen)
		}
	}

	// Failure path: backend failure records error status once on objectfs.volume.open.
	exporter.Reset()
	const failedVolumeID = "test-open-fail-volume"
	if _, err := backend.PutObject(ctx, "", volumeInfoObjectKey(failedVolumeID), blob.NewByteStreamFromBytes([]byte("{}"))); err != nil {
		t.Fatalf("PutObject(%s) failed: %v", failedVolumeID, err)
	}
	backend.failList.Store(true)
	t.Cleanup(func() { backend.failList.Store(false) })
	if _, err := server.GetAttr(ctx, &pb.GetAttrRequest{VolumeId: failedVolumeID, Inode: 1}); err == nil {
		t.Fatal("expected GetAttr to fail when backend ListObjects fails")
	}
	var failedOpen []tracetest.SpanStub
	for _, span := range exporter.GetSpans() {
		if span.Name == spanVolumeOpen {
			if volumeAttr, ok := findSpanAttribute(span.Attributes, scoped.VolumeIDKey); ok && volumeAttr.AsString() == failedVolumeID {
				failedOpen = append(failedOpen, span)
			}
		}
	}
	if len(failedOpen) != 1 {
		t.Fatalf("got %d failed %s spans, want 1", len(failedOpen), spanVolumeOpen)
	}
	if failedOpen[0].Status.Code != otelcodes.Error || failedOpen[0].Status.Description == "" {
		t.Fatalf("failed open span status = %v (%q), want Error with message", failedOpen[0].Status.Code, failedOpen[0].Status.Description)
	}
}
