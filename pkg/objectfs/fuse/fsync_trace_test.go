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
	"context"
	"errors"
	"net"
	"strings"
	"testing"
	"time"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/grpcutil"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/controller"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/controller/controllertest"
	"github.com/hanwen/go-fuse/v2/fuse"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/otel"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func TestFUSEFsyncTracing(t *testing.T) {
	exporter := tracetest.NewInMemoryExporter()
	tracerProvider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter))
	previousTracerProvider := otel.GetTracerProvider()
	otel.SetTracerProvider(tracerProvider)
	t.Cleanup(func() {
		otel.SetTracerProvider(previousTracerProvider)
		if err := tracerProvider.Shutdown(context.WithoutCancel(t.Context())); err != nil {
			t.Errorf("failed to shut down tracer provider: %v", err)
		}
	})

	previousPropagator := otel.GetTextMapPropagator()
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() {
		otel.SetTextMapPropagator(previousPropagator)
	})

	metricReader := sdkmetric.NewManualReader()
	meterProvider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(metricReader))
	previousMeterProvider := otel.GetMeterProvider()
	otel.SetMeterProvider(meterProvider)
	t.Cleanup(func() {
		otel.SetMeterProvider(previousMeterProvider)
		if err := meterProvider.Shutdown(context.WithoutCancel(t.Context())); err != nil {
			t.Errorf("failed to shut down meter provider: %v", err)
		}
	})

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen failed: %v", err)
	}
	t.Cleanup(func() {
		if err := listener.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			t.Errorf("close listener: %v", err)
		}
	})

	grpcServer := grpc.NewServer(
		grpc.StatsHandler(otelgrpc.NewServerHandler(otelgrpc.WithMeterProvider(noop.NewMeterProvider()))),
		grpc.UnaryInterceptor(grpcutil.UnaryServerInterceptor()),
	)
	wrapper := newRetryFaultControllerServer(controllertest.NewTestServer(controller.NewMemoryBackend()))
	pb.RegisterObjectFSControllerServer(grpcServer, wrapper)

	serveDone := make(chan error, 1)
	go func() {
		serveDone <- grpcServer.Serve(listener)
	}()
	t.Cleanup(func() {
		grpcServer.Stop()
		if err := <-serveDone; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Errorf("grpcServer.Serve: %v", err)
		}
	})

	connection, err := grpc.NewClient(
		listener.Addr().String(),
		grpcutil.DialOptions(
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithStatsHandler(otelgrpc.NewClientHandler(otelgrpc.WithMeterProvider(noop.NewMeterProvider()))),
		)...,
	)
	if err != nil {
		t.Fatalf("grpc.NewClient failed: %v", err)
	}
	t.Cleanup(func() {
		if err := connection.Close(); err != nil {
			t.Errorf("close connection: %v", err)
		}
	})

	const volumeID = "vol-trace-fsync"
	objectFS := NewObjectFS(pb.NewObjectFSControllerClient(connection), volumeID, pb.WriteMode_FSYNC, NewNodeCache(1024*1024))

	var createOut fuse.CreateOut
	if status := objectFS.Create(nil, &fuse.CreateIn{
		InHeader: fuse.InHeader{NodeId: fuse.FUSE_ROOT_ID},
		Mode:     0644,
	}, "trace.txt", &createOut); status != fuse.OK {
		t.Fatalf("Create failed: %v", status)
	}
	fileInode := createOut.EntryOut.NodeId
	if _, status := objectFS.Write(nil, &fuse.WriteIn{
		InHeader: fuse.InHeader{NodeId: fileInode},
	}, []byte("payload")); status != fuse.OK {
		t.Fatalf("Write failed: %v", status)
	}

	exporter.Reset()
	wrapper.setFailFirst("Fsync", 1)
	if status := objectFS.Fsync(nil, &fuse.FsyncIn{InHeader: fuse.InHeader{NodeId: fileInode}}); status != fuse.OK {
		t.Fatalf("Fsync failed: %v", status)
	}

	fsyncMethod := strings.TrimPrefix(pb.ObjectFSController_Fsync_FullMethodName, "/")
	var clientSpans []tracetest.SpanStub
	var serverSpans []tracetest.SpanStub
	var syncSpans []tracetest.SpanStub
	deadline := time.Now().Add(2 * time.Second)
	for {
		clientSpans = nil
		serverSpans = nil
		syncSpans = nil
		for _, span := range exporter.GetSpans() {
			switch {
			case span.Name == fsyncMethod && span.SpanKind == trace.SpanKindClient:
				clientSpans = append(clientSpans, span)
			case span.Name == fsyncMethod && span.SpanKind == trace.SpanKindServer:
				serverSpans = append(serverSpans, span)
			case span.Name == "objectfs.volume.sync":
				syncSpans = append(syncSpans, span)
			}
		}
		if len(clientSpans) == 2 && len(serverSpans) == 2 && len(syncSpans) == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for fsync spans: client=%d server=%d sync=%d",
				len(clientSpans), len(serverSpans), len(syncSpans))
		}
		time.Sleep(5 * time.Millisecond)
	}

	serverByTrace := make(map[trace.TraceID]tracetest.SpanStub, len(serverSpans))
	for _, span := range serverSpans {
		serverByTrace[span.SpanContext.TraceID()] = span
	}

	if clientSpans[0].SpanContext.TraceID() == clientSpans[1].SpanContext.TraceID() {
		t.Fatalf("expected separate traces for retry attempts, both used trace %s", clientSpans[0].SpanContext.TraceID())
	}

	var failedClient, succeededClient *tracetest.SpanStub
	for index := range clientSpans {
		span := &clientSpans[index]
		if span.Status.Code == otelcodes.Error {
			failedClient = span
		} else {
			succeededClient = span
		}
	}
	if failedClient == nil || succeededClient == nil {
		t.Fatalf("expected one failed and one succeeded client span, got statuses (%v, %v)",
			clientSpans[0].Status, clientSpans[1].Status)
	}

	if !strings.Contains(failedClient.Status.Description, "transient fsync unavailable") {
		t.Fatalf("failed client span status = %v (%q), want transient fsync unavailable",
			failedClient.Status.Code, failedClient.Status.Description)
	}
	failedServer, ok := serverByTrace[failedClient.SpanContext.TraceID()]
	if !ok {
		t.Fatalf("no server span found in failed trace %s", failedClient.SpanContext.TraceID())
	}
	if failedServer.Parent.SpanID() != failedClient.SpanContext.SpanID() {
		t.Fatalf("failed server span parent = %s, want client span %s",
			failedServer.Parent.SpanID(), failedClient.SpanContext.SpanID())
	}
	if failedServer.Status.Code != otelcodes.Error || !strings.Contains(failedServer.Status.Description, "transient fsync unavailable") {
		t.Fatalf("failed server span status = %v (%q), want Error with transient fsync unavailable",
			failedServer.Status.Code, failedServer.Status.Description)
	}

	if succeededClient.Status.Code != otelcodes.Unset {
		t.Fatalf("succeeded client span status = %v (%q), want Unset",
			succeededClient.Status.Code, succeededClient.Status.Description)
	}
	succeededServer, ok := serverByTrace[succeededClient.SpanContext.TraceID()]
	if !ok {
		t.Fatalf("no server span found in succeeded trace %s", succeededClient.SpanContext.TraceID())
	}
	if succeededServer.Parent.SpanID() != succeededClient.SpanContext.SpanID() {
		t.Fatalf("succeeded server span parent = %s, want client span %s",
			succeededServer.Parent.SpanID(), succeededClient.SpanContext.SpanID())
	}
	if succeededServer.Status.Code != otelcodes.Unset {
		t.Fatalf("succeeded server span status = %v (%q), want Unset",
			succeededServer.Status.Code, succeededServer.Status.Description)
	}

	syncSpan := syncSpans[0]
	if syncSpan.SpanContext.TraceID() != succeededClient.SpanContext.TraceID() ||
		syncSpan.Parent.SpanID() != succeededServer.SpanContext.SpanID() {
		t.Fatalf("objectfs.volume.sync parent = (%s, %s), want server span (%s, %s)",
			syncSpan.SpanContext.TraceID(), syncSpan.Parent.SpanID(),
			succeededClient.SpanContext.TraceID(), succeededServer.SpanContext.SpanID())
	}

	var collectedMetrics metricdata.ResourceMetrics
	if err := metricReader.Collect(t.Context(), &collectedMetrics); err != nil {
		t.Fatalf("metricReader.Collect failed: %v", err)
	}
	if len(collectedMetrics.ScopeMetrics) != 0 {
		t.Fatalf("expected no metrics recorded on global meter provider, got %d scopes", len(collectedMetrics.ScopeMetrics))
	}
}
