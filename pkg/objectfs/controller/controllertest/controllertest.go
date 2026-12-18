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

package controllertest

import (
	"context"
	"os"
	"testing"

	"github.com/gke-labs/in-cluster-storage/pkg/objectfs/controller"
	"github.com/gke-labs/in-cluster-storage/pkg/wal/buffer/buffertest"
	walclient "github.com/gke-labs/in-cluster-storage/pkg/wal/client"
	"k8s.io/klog/v2"
)

// MustCreateVolume explicitly creates volumeID on server and fails the test on error.
func MustCreateVolume(t testing.TB, server *controller.Server, volumeID string) *controller.Volume {
	t.Helper()
	volume, err := server.CreateVolume(t.Context(), volumeID)
	if err != nil {
		t.Fatalf("CreateVolume(%q) failed: %v", volumeID, err)
	}
	return volume
}

// NewTestServer constructs a controller.Server backed by an in-process WAL buffer over bufconn,
// skipping per-record WAL fsync.
func NewTestServer(backend controller.ObjectStorageBackend, opts ...controller.ServerOption) *controller.Server {
	if target := controller.InspectServerTarget(opts...); target != "" {
		metadataDir, err := os.MkdirTemp("", "controllertest-meta-*")
		if err != nil {
			panic(err)
		}
		opts = append([]controller.ServerOption{
			controller.WithServerWithoutFsync(),
			controller.WithServerMetadataDir(metadataDir),
			controller.WithServerTestCleanup(func() {
				if err := os.RemoveAll(metadataDir); err != nil {
					klog.V(4).Infof("controllertest: remove metadataDir %s: %v", metadataDir, err)
				}
			}),
		}, opts...)
		server := controller.NewServer(backend, opts...)
		if err := server.Start(context.Background()); err != nil {
			panic(err)
		}
		return server
	}

	ctx := context.Background()
	bt, cleanup := buffertest.Start(ctx, nil, buffertest.WithBackend(backend))
	walDir, err := os.MkdirTemp("", "controllertest-wal-*")
	if err != nil {
		panic(err)
	}
	metadataDir, err := os.MkdirTemp("", "controllertest-meta-*")
	if err != nil {
		panic(err)
	}
	combinedCleanup := func() {
		cleanup()
		if err := os.RemoveAll(walDir); err != nil {
			klog.V(4).Infof("controllertest: remove walDir %s: %v", walDir, err)
		}
		if err := os.RemoveAll(metadataDir); err != nil {
			klog.V(4).Infof("controllertest: remove metadataDir %s: %v", metadataDir, err)
		}
	}

	testOpts := []controller.ServerOption{
		controller.WithServerWAL(walDir, bt.Target, walclient.Witness),
		controller.WithServerWALClient(bt.Client),
		controller.WithServerWALDialOptions(bt.DialOpts...),
		controller.WithServerWithoutFsync(),
		controller.WithServerMetadataDir(metadataDir),
		controller.WithServerTestCleanup(combinedCleanup),
	}
	testOpts = append(testOpts, opts...)
	server := controller.NewServer(backend, testOpts...)
	if err := server.Start(ctx); err != nil {
		panic(err)
	}
	return server
}
