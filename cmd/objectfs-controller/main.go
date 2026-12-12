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
	"crypto/x509"
	"encoding/pem"
	"flag"
	"fmt"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/cockroachdb/pebble/v2"
	"github.com/container-storage-interface/spec/lib/go/csi"
	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/grpcutil"
	"github.com/gke-labs/in-cluster-storage/pkg/healthz"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/controller"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/metadatadurability"
	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/waldurability"
	"github.com/gke-labs/in-cluster-storage/pkg/objectstore"
	"github.com/gke-labs/in-cluster-storage/pkg/scoped"
	"github.com/gke-labs/in-cluster-storage/pkg/scoped/otlp"
	"github.com/gke-labs/in-cluster-storage/pkg/sds"
	"github.com/gke-labs/in-cluster-storage/pkg/sds/projection/sqlite"
	"github.com/gke-labs/in-cluster-storage/pkg/sds/projection/table"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	"google.golang.org/grpc"
	"k8s.io/klog/v2"
)

const (
	// grpcGracefulStopTimeout bounds how long GracefulStop waits for in-flight
	// RPCs on SIGTERM before Stop closes connections and cancels their contexts.
	// Handlers whose context is cancelled return so shutdown reaches
	// Server.Shutdown; a handler that ignores cancellation (for example a volume
	// open, which loads with a non-cancellable context) still blocks Stop.
	grpcGracefulStopTimeout = 2 * time.Second
	// shutdownRetryInterval is the delay between drain retry attempts on SIGTERM.
	shutdownRetryInterval = 1 * time.Second
	spanStartup           = "objectfs.controller.startup"
)

// Options holds configuration for the ObjectFS controller.
type Options struct {
	Port                      int
	HealthAddress             string
	ServerCertDir             string
	Insecure                  bool
	Namespace                 string
	CSIEndpoint               string
	Backend                   string
	MetadataDir               string
	FlushInterval             time.Duration
	WALDir                    string
	WALTarget                 string
	WALDurability             pb.WalDurability
	MetadataDurability        pb.MetadataDurability
	MetadataIndex             string
	MetadataIndexCacheMB      int
	MetadataCacheEntries      int
	MetadataCacheBytes        int64
	MetadataOverlayMaxBytes   int64
	MetadataApplierBatchSize  int
	DebugMutationCheck        bool
	DebugStatsCheck           bool
	SyncCoalesceWindow        time.Duration
	MaxStagingBytes           int64
	MaxLocalStagingBytes      int64
	LocalPackCacheTargetBytes int64
	ControllerSyncTimeout     time.Duration
	OpenBarrierTimeout        time.Duration
	ShutdownTimeout           time.Duration
	AcceptUnversionedSegments bool
}

// NewOptions returns an Options struct populated with defaults.
func NewOptions() *Options {
	return &Options{
		Port:                      50051,
		ServerCertDir:             "/etc/objectfs/certs/server",
		FlushInterval:             1 * time.Hour,
		WALDurability:             pb.WalDurability_LOCAL,
		MetadataDurability:        pb.MetadataDurability_OPERATION,
		MetadataIndex:             "sqlite",
		MetadataIndexCacheMB:      64,
		MetadataCacheBytes:        64 * 1024 * 1024,
		MetadataOverlayMaxBytes:   64 * 1024 * 1024,
		MetadataApplierBatchSize:  100,
		SyncCoalesceWindow:        1 * time.Second,
		MaxStagingBytes:           64 * 1024 * 1024,
		MaxLocalStagingBytes:      16 * 1024 * 1024 * 1024,
		LocalPackCacheTargetBytes: controller.DefaultLocalPackCacheTargetBytes,
		ControllerSyncTimeout:     10 * time.Minute,
		OpenBarrierTimeout:        30 * time.Second,
		ShutdownTimeout:           20 * time.Second,
	}
}

func validateMetadataIndex(value string) error {
	if value != "sqlite" && value != "table" {
		return fmt.Errorf("invalid metadata index %q; accepted values: sqlite, table", value)
	}
	return nil
}

type metadataIndexValue struct {
	target *string
}

func (v *metadataIndexValue) String() string {
	if v == nil || v.target == nil {
		return ""
	}
	return *v.target
}

func (v *metadataIndexValue) Set(value string) error {
	if err := validateMetadataIndex(value); err != nil {
		return err
	}
	*v.target = value
	return nil
}

// AddFlags registers flags into the provided FlagSet.
func (o *Options) AddFlags(flagSet *flag.FlagSet) {
	flagSet.IntVar(&o.Port, "port", o.Port, "The server port")
	flagSet.StringVar(&o.HealthAddress, "health-address", o.HealthAddress, "HTTP address for /healthz and /readyz probes (e.g. :8081; empty disables)")
	flagSet.StringVar(&o.ServerCertDir, "server-cert-dir", o.ServerCertDir, "Directory containing tls.key, tls.crt, and trust/*.crt for mTLS")
	flagSet.BoolVar(&o.Insecure, "insecure", o.Insecure, "Disable TLS and client certificate authentication (dev only)")
	flagSet.StringVar(&o.Namespace, "namespace", o.Namespace, "Kubernetes namespace for caller authorization (default from POD_NAMESPACE)")
	flagSet.StringVar(&o.CSIEndpoint, "csi-endpoint", o.CSIEndpoint, "CSI endpoint (e.g. unix:///csi/csi.sock)")
	flagSet.StringVar(&o.Backend, "backend", o.Backend, "Object storage backend URL (e.g. gs://bucket/prefix, s3://bucket/prefix, memory://)")
	flagSet.StringVar(&o.MetadataDir, "metadata-dir", o.MetadataDir, "Local directory for persistent metadata indices (e.g. SQLite databases)")
	flagSet.DurationVar(&o.FlushInterval, "flush-interval", o.FlushInterval, "Periodic flush interval to backend object storage")
	flagSet.StringVar(&o.WALDir, "wal-dir", o.WALDir, "Local directory for caching WAL segments (enables Streams metadata change-log if set)")
	flagSet.StringVar(&o.WALTarget, "wal-target", o.WALTarget, "Target gRPC address for central WAL buffer (e.g. wal-buffer-client:50051)")
	flagSet.Var(waldurability.NewValue(&o.WALDurability), waldurability.ParameterName, "Default WAL durability level (local, witness, permanent)")
	flagSet.Var(metadatadurability.NewValue(&o.MetadataDurability), "metadata-durability", "Default metadata durability mode (barrier mode returns before the change is durable, durability is collected by fsync and at shutdown; operation mode waits for WAL durability per operation)")
	flagSet.Var(&metadataIndexValue{target: &o.MetadataIndex}, "metadata-index", "Metadata local index type (sqlite, table)")
	flagSet.IntVar(&o.MetadataIndexCacheMB, "metadata-index-cache-mb", o.MetadataIndexCacheMB, "Pebble shared block cache size in megabytes for table metadata index")
	flagSet.IntVar(&o.MetadataCacheEntries, "metadata-cache-entries", o.MetadataCacheEntries, "Maximum number of entries in metadata read cache (0 for unconstrained, governed by --metadata-cache-bytes)")
	flagSet.Int64Var(&o.MetadataCacheBytes, "metadata-cache-bytes", o.MetadataCacheBytes, "Maximum byte size of metadata read cache")
	flagSet.Int64Var(&o.MetadataOverlayMaxBytes, "metadata-overlay-max-bytes", o.MetadataOverlayMaxBytes, "Maximum byte size of unapplied metadata overlay before applying backpressure")
	flagSet.IntVar(&o.MetadataApplierBatchSize, "metadata-applier-batch-size", o.MetadataApplierBatchSize, "Maximum batch size for SQLite background applier")
	flagSet.BoolVar(&o.DebugMutationCheck, "debug-mutation-check", o.DebugMutationCheck, "Enable debug mutation checking on metadata view (for test/CI gates)")
	flagSet.BoolVar(&o.DebugStatsCheck, "debug-stats-check", o.DebugStatsCheck, "Enable debug volume stats checking (for test/CI gates)")
	flagSet.DurationVar(&o.SyncCoalesceWindow, "sync-coalesce-window", o.SyncCoalesceWindow, "Coalescing window for non-blocking sync requests")
	flagSet.Int64Var(&o.MaxStagingBytes, "max-staging-bytes", o.MaxStagingBytes, "Maximum byte size of unuploaded staged writes per volume before rejection")
	flagSet.Int64Var(&o.MaxLocalStagingBytes, "max-local-staging-bytes", o.MaxLocalStagingBytes, "Maximum byte size of unuploaded staged writes across all volumes before backpressure (0 disables)")
	flagSet.Int64Var(&o.LocalPackCacheTargetBytes, "local-pack-cache-target-bytes", o.LocalPackCacheTargetBytes, "Target byte size for local pack cache across all volumes before background eviction (default 1 GiB, 0 disables)")
	flagSet.DurationVar(&o.ControllerSyncTimeout, "controller-sync-timeout", o.ControllerSyncTimeout, "Timeout for controller coalesced background sync operations")
	flagSet.DurationVar(&o.OpenBarrierTimeout, "open-barrier-timeout", o.OpenBarrierTimeout, "Timeout for open-side barrier waiting on in-flight or staged syncs on close-to-open volumes")
	flagSet.DurationVar(&o.ShutdownTimeout, "shutdown-timeout", o.ShutdownTimeout, "Timeout for each volume drain attempt during controller shutdown before logging and retrying")
	flagSet.BoolVar(&o.AcceptUnversionedSegments, "accept-unversioned-segments", o.AcceptUnversionedSegments, "Accept unversioned WAL segments, streams and snapshots for one-time upgrade")
}

// Validate validates that the configured options are valid.
func (o *Options) Validate() error {
	if o.Backend == "" {
		return fmt.Errorf("missing required flag: --backend (e.g. gs://bucket/prefix, s3://bucket/prefix, memory://)")
	}
	if o.MetadataDir == "" {
		return fmt.Errorf("missing required flag: --metadata-dir (local directory required for persistent metadata and write staging)")
	}
	if o.WALDir == "" {
		return fmt.Errorf("invalid configuration: --wal-dir is required")
	}
	if o.WALTarget == "" {
		return fmt.Errorf("invalid configuration: --wal-target is required")
	}
	if o.ShutdownTimeout <= 0 {
		return fmt.Errorf("invalid configuration: --shutdown-timeout must be positive, got %v", o.ShutdownTimeout)
	}
	if err := validateMetadataIndex(o.MetadataIndex); err != nil {
		return err
	}
	if o.CSIEndpoint != "" {
		if _, _, err := parseEndpoint(o.CSIEndpoint); err != nil {
			return fmt.Errorf("failed to parse csi-endpoint %s: %w", o.CSIEndpoint, err)
		}
	}
	return nil
}

func evaluateLeafExpiry(ctx context.Context, cert *x509.Certificate, now time.Time) {
	if cert == nil {
		return
	}
	remaining := cert.NotAfter.Sub(now)
	if remaining <= 0 {
		scoped.Log(ctx).Error(nil, "TLS leaf certificate expired. Rotate secret and rollout restart controller and node daemons immediately!", "notAfter", cert.NotAfter.Format(time.RFC3339), "expiredAgo", (-remaining).Round(time.Second))
	} else if remaining <= 30*24*time.Hour {
		days := int(remaining.Hours() / 24)
		scoped.Log(ctx).Info("TLS leaf certificate will expire soon. Rotate secret and rollout restart controller and node daemons to avoid outage!", "days", days, "notAfter", cert.NotAfter.Format(time.RFC3339))
	}
}

func checkLeafExpiry(ctx context.Context, certFile string, now time.Time) {
	data, err := os.ReadFile(certFile)
	if err != nil {
		scoped.Log(ctx).Info("could not read leaf cert for expiry check", "path", certFile, "err", err)
		return
	}
	block, _ := pem.Decode(data)
	if block == nil {
		scoped.Log(ctx).Info("could not decode PEM in leaf cert", "path", certFile)
		return
	}
	cert, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		scoped.Log(ctx).Info("could not parse leaf cert", "path", certFile, "err", err)
		return
	}
	evaluateLeafExpiry(ctx, cert, now)
}

func parseEndpoint(endpoint string) (string, string, error) {
	parts := strings.SplitN(endpoint, "://", 2)
	if len(parts) != 2 {
		return "", "", fmt.Errorf("invalid endpoint: %s", endpoint)
	}
	scheme, addr := parts[0], parts[1]
	if scheme != "unix" && scheme != "tcp" {
		return "", "", fmt.Errorf("invalid endpoint: %s", endpoint)
	}
	return scheme, addr, nil
}

func main() {
	ctx := scoped.WithLog(context.Background(), klog.Background())
	scoped.Log(ctx).Info("process starting", "binary", "objectfs-controller", "startTime", scoped.ProcessStartTime().UTC().Format(time.RFC3339Nano))

	klog.InitFlags(nil)
	options := NewOptions()
	options.AddFlags(flag.CommandLine)
	flag.Parse()

	if err := options.Validate(); err != nil {
		klog.Fatalf("%v", err)
	}

	if err := run(ctx, *options); err != nil {
		klog.Fatalf("%v", err)
	}
}

type startedController struct {
	listener    net.Listener
	grpcServer  *grpc.Server
	csiListener net.Listener
	csiServer   *grpc.Server
	server      *controller.Server
	tableCache  *pebble.Cache
}

func startup(ctx context.Context, options Options) (started *startedController, err error) {
	startupCtx, span := scoped.StartStartupSpan(ctx, spanStartup)
	defer scoped.EndSpan(span, &err)

	// Controller registration uses explicit options: WithDisableWAL(true)
	// (stream is the source of truth, position and rows move in one batch),
	// and one process-wide pebble.Cache shared by all volumes. Memtable size
	// keeps Pebble's ramp default (starts at min(256KB, MemTableSize) and doubles up to 4MB).
	var tableOptions []table.Option
	tableOptions = append(tableOptions, table.WithDisableWAL(true)) // stream is the source of truth, position and rows move in one batch
	var tableCache *pebble.Cache
	if options.MetadataIndexCacheMB > 0 {
		tableCache = pebble.NewCache(int64(options.MetadataIndexCacheMB) * 1024 * 1024)
		tableOptions = append(tableOptions, table.WithCache(tableCache))
	}
	if options.AcceptUnversionedSegments {
		tableOptions = append(tableOptions, table.WithAcceptUnversioned(true))
		sds.RegisterIndexFactory(sqlite.NewFactory(sqlite.WithAcceptUnversioned(true)))
	}
	sds.RegisterIndexFactory(table.NewFactory(tableOptions...))

	backend, err := objectstore.Open(startupCtx, options.Backend)
	if err != nil {
		return nil, fmt.Errorf("failed to initialize backend %q: %w", options.Backend, err)
	}
	scoped.Log(startupCtx).Info("startup step complete", "step", "objectstore.open", "elapsed", time.Since(scoped.ProcessStartTime()))

	var serverOptions []controller.ServerOption
	if options.MetadataIndex != "" {
		serverOptions = append(serverOptions, controller.WithServerMetadataIndex(options.MetadataIndex))
	}
	if options.MetadataDir != "" {
		serverOptions = append(serverOptions, controller.WithServerMetadataDir(options.MetadataDir))
	}
	if options.MetadataCacheEntries > 0 || options.MetadataCacheBytes > 0 {
		serverOptions = append(serverOptions, controller.WithServerMetadataCacheLimits(options.MetadataCacheEntries, options.MetadataCacheBytes))
	}
	if options.MetadataOverlayMaxBytes > 0 {
		serverOptions = append(serverOptions, controller.WithServerMetadataOverlayMaxBytes(options.MetadataOverlayMaxBytes))
	}
	if options.MetadataApplierBatchSize > 0 {
		serverOptions = append(serverOptions, controller.WithServerMetadataApplierBatchSize(options.MetadataApplierBatchSize))
	}
	if options.DebugMutationCheck {
		serverOptions = append(serverOptions, controller.WithServerMutationCheck(), controller.WithServerStatsCheck())
	}
	if options.DebugStatsCheck && !options.DebugMutationCheck {
		serverOptions = append(serverOptions, controller.WithServerStatsCheck())
	}
	if options.SyncCoalesceWindow > 0 {
		serverOptions = append(serverOptions, controller.WithServerSyncCoalesceWindow(options.SyncCoalesceWindow))
	}
	if options.MaxStagingBytes > 0 {
		serverOptions = append(serverOptions, controller.WithServerMaxStagingBytes(options.MaxStagingBytes))
	}
	serverOptions = append(serverOptions, controller.WithServerMaxLocalStagingBytes(options.MaxLocalStagingBytes))
	serverOptions = append(serverOptions, controller.WithServerLocalPackCacheTargetBytes(options.LocalPackCacheTargetBytes))
	if options.ControllerSyncTimeout > 0 {
		serverOptions = append(serverOptions, controller.WithServerSyncTimeout(options.ControllerSyncTimeout))
	}
	if options.OpenBarrierTimeout > 0 {
		serverOptions = append(serverOptions, controller.WithServerOpenBarrierTimeout(options.OpenBarrierTimeout))
	}
	if options.AcceptUnversionedSegments {
		serverOptions = append(serverOptions, controller.WithServerAcceptUnversioned(true))
	}
	serverOptions = append(serverOptions, controller.WithServerMetadataDurability(options.MetadataDurability))
	walDurabilityLevel, err := waldurability.ToLevel(options.WALDurability)
	if err != nil {
		return nil, fmt.Errorf("invalid WAL durability: %w", err)
	}
	serverOptions = append(serverOptions, controller.WithServerWAL(options.WALDir, options.WALTarget, walDurabilityLevel))

	statsHandler := otelgrpc.NewServerHandler(otelgrpc.WithMeterProvider(metricnoop.NewMeterProvider()))
	var grpcServer *grpc.Server
	if options.Insecure {
		scoped.Log(ctx).Info("Serving plaintext gRPC without TLS or authentication (--insecure is set)")
		grpcServer = newGRPCServer(
			grpc.StatsHandler(statsHandler),
			grpc.UnaryInterceptor(grpcutil.UnaryServerInterceptor()),
			grpc.StreamInterceptor(grpcutil.StreamServerInterceptor()),
		)
	} else {
		if !grpcutil.DirExists(options.ServerCertDir) {
			return nil, fmt.Errorf("server certificate directory %s does not exist; pass --insecure for plaintext local dev", options.ServerCertDir)
		}

		checkLeafExpiry(ctx, filepath.Join(options.ServerCertDir, "tls.crt"), time.Now())
		go func() {
			ticker := time.NewTicker(24 * time.Hour)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case t := <-ticker.C:
					checkLeafExpiry(ctx, filepath.Join(options.ServerCertDir, "tls.crt"), t)
				}
			}
		}()

		tlsCreds, err := grpcutil.NewServerTLSFromDir(startupCtx, options.ServerCertDir)
		if err != nil {
			return nil, fmt.Errorf("failed to load server TLS credentials from %s: %w", options.ServerCertDir, err)
		}
		scoped.Log(startupCtx).Info("startup step complete", "step", "grpcutil.tls.load", "elapsed", time.Since(scoped.ProcessStartTime()))

		ns := options.Namespace
		if ns == "" {
			ns = os.Getenv("POD_NAMESPACE")
		}
		if ns == "" {
			ns = "kube-objectfs-system"
		}

		authInterceptor := controller.NewServerAuthInterceptor(&controller.AuthConfig{
			Namespace: ns,
			Insecure:  false,
		})
		grpcServer = newGRPCServer(
			grpc.StatsHandler(statsHandler),
			grpc.Creds(tlsCreds),
			grpc.ChainUnaryInterceptor(grpcutil.UnaryServerInterceptor(), authInterceptor.UnaryServerInterceptor()),
			grpc.ChainStreamInterceptor(grpcutil.StreamServerInterceptor(), authInterceptor.StreamServerInterceptor()),
		)
	}
	server := controller.NewServer(backend, serverOptions...)
	if err := server.Start(ctx); err != nil {
		return nil, fmt.Errorf("failed to start server: %w", err)
	}
	csiController := controller.NewCSIController(server)

	if options.FlushInterval > 0 {
		server.StartPeriodicFlush(ctx, options.FlushInterval)
	}

	pb.RegisterObjectFSControllerServer(grpcServer, server)
	csi.RegisterIdentityServer(grpcServer, csiController)
	csi.RegisterControllerServer(grpcServer, csiController)

	var csiListener net.Listener
	var csiServer *grpc.Server
	if options.CSIEndpoint != "" {
		proto, addr, err := parseEndpoint(options.CSIEndpoint)
		if err != nil {
			return nil, fmt.Errorf("failed to parse csi-endpoint %s: %w", options.CSIEndpoint, err)
		}

		if proto == "unix" {
			addr = filepath.FromSlash(addr)
			if err := os.Remove(addr); err != nil && !os.IsNotExist(err) {
				return nil, fmt.Errorf("failed to remove %s: %w", addr, err)
			}
		}

		csiListener, err = net.Listen(proto, addr)
		if err != nil {
			return nil, fmt.Errorf("failed to listen on CSI endpoint %s: %w", options.CSIEndpoint, err)
		}

		csiServer = newGRPCServer(
			grpc.UnaryInterceptor(grpcutil.UnaryServerInterceptor()),
			grpc.StreamInterceptor(grpcutil.StreamServerInterceptor()),
		)
		csi.RegisterIdentityServer(csiServer, csiController)
		csi.RegisterControllerServer(csiServer, csiController)
		scoped.Log(startupCtx).Info("startup step complete", "step", "csi.listen", "elapsed", time.Since(scoped.ProcessStartTime()))
	}

	listener, err := net.Listen("tcp", fmt.Sprintf(":%d", options.Port))
	if err != nil {
		return nil, fmt.Errorf("failed to listen: %w", err)
	}

	return &startedController{
		listener:    listener,
		grpcServer:  grpcServer,
		csiListener: csiListener,
		csiServer:   csiServer,
		server:      server,
		tableCache:  tableCache,
	}, nil
}

// newGRPCServer constructs a gRPC server with WaitForHandlers enabled so Stop
// does not return or unblock Serve until all active RPC handlers have exited.
func newGRPCServer(options ...grpc.ServerOption) *grpc.Server {
	return grpc.NewServer(append([]grpc.ServerOption{grpc.WaitForHandlers(true)}, options...)...)
}

// stopGRPCServer attempts a graceful stop of server and falls back to Stop if
// graceful shutdown does not finish within timeout.
func stopGRPCServer(ctx context.Context, server *grpc.Server, name string, timeout time.Duration) {
	stopped := make(chan struct{})
	go func() {
		server.GracefulStop()
		close(stopped)
	}()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-stopped:
	case <-timer.C:
		scoped.Log(ctx).Info("gRPC GracefulStop timed out; forcing Stop", "server", name, "timeout", timeout)
		server.Stop()
		<-stopped
	}
}

// stopControllerServers marks server as shutting down and stops the CSI and
// ObjectFS gRPC servers concurrently so one grpcGracefulStopTimeout covers both
// and a stuck handler on one server cannot prevent the other from being stopped.
func stopControllerServers(ctx context.Context, server *controller.Server, grpcServer, csiServer *grpc.Server) {
	server.BeginShutdown()
	var wg sync.WaitGroup
	if csiServer != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			stopGRPCServer(ctx, csiServer, "csi", grpcGracefulStopTimeout)
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		stopGRPCServer(ctx, grpcServer, "objectfs", grpcGracefulStopTimeout)
	}()
	wg.Wait()
}

func run(ctx context.Context, options Options) error {
	healthServer, err := healthz.Start(ctx, options.HealthAddress)
	if err != nil {
		return fmt.Errorf("failed to start health server: %w", err)
	}
	defer func() {
		if closeErr := healthServer.Close(context.Background()); closeErr != nil {
			scoped.Log(ctx).Error(closeErr, "failed to close health server")
		}
	}()

	shutdownTelemetry, err := otlp.Setup(ctx, "objectfs-controller")
	if err != nil {
		return fmt.Errorf("failed to initialize telemetry: %w", err)
	}
	defer func() {
		if shutdownErr := shutdownTelemetry(context.Background()); shutdownErr != nil {
			scoped.Log(ctx).Error(shutdownErr, "failed to shut down telemetry")
		}
	}()

	started, err := startup(ctx, options)
	if err != nil {
		return err
	}
	if started.tableCache != nil {
		defer started.tableCache.Unref()
	}

	if started.csiServer != nil {
		go func() {
			scoped.Log(ctx).Info("ObjectFS CSI controller listening", "endpoint", options.CSIEndpoint)
			if err := started.csiServer.Serve(started.csiListener); err != nil {
				klog.Fatalf("failed to serve CSI controller: %v", err)
			}
		}()
	}

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)
	stopDone := make(chan struct{})
	var stopOnce sync.Once
	triggerShutdown := func() {
		stopOnce.Do(func() {
			go func() {
				stopControllerServers(ctx, started.server, started.grpcServer, started.csiServer)
				close(stopDone)
			}()
		})
	}
	go func() {
		<-sigChan
		scoped.Log(ctx).Info("Shutting down ObjectFS controller...")
		healthServer.SetReady(false)
		triggerShutdown()
	}()

	healthServer.SetReady(true)
	scoped.Log(ctx).Info("ObjectFS Controller listening", "port", options.Port, "flushInterval", options.FlushInterval, "elapsed", time.Since(scoped.ProcessStartTime()))
	serveErr := started.grpcServer.Serve(started.listener)
	healthServer.SetReady(false)
	triggerShutdown()
	<-stopDone
	if err := started.server.Shutdown(ctx, options.ShutdownTimeout, shutdownRetryInterval); err != nil {
		scoped.Log(ctx).Error(err, "failed to shutdown server")
		klog.Flush()
		os.Exit(1)
	}
	if serveErr != nil {
		return fmt.Errorf("failed to serve: %w", serveErr)
	}
	return nil
}
