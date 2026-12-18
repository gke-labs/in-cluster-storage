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
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/errutil"
	"github.com/gke-labs/in-cluster-storage/pkg/grpcutil"
	"github.com/spf13/cobra"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type options struct {
	serverAddr    string
	clientCertDir string
	insecure      bool
}

func dialConn(ctx context.Context, opts *options) (*grpc.ClientConn, error) {
	addr := opts.serverAddr
	if addr == "" {
		addr = os.Getenv("OBJECTFS_SERVER")
	}
	if addr == "" {
		return nil, fmt.Errorf("--server is required")
	}

	target := addr
	if strings.HasPrefix(target, "tcp://") {
		target = strings.TrimPrefix(target, "tcp://")
	}

	var dialOpts []grpc.DialOption
	if opts.insecure {
		dialOpts = append(dialOpts, grpc.WithTransportCredentials(insecure.NewCredentials()))
	} else {
		certDir := opts.clientCertDir
		if certDir == "" {
			certDir = os.Getenv("OBJECTFS_CLIENT_CERT_DIR")
		}
		if certDir == "" {
			if grpcutil.DirExists("/etc/objectfs/certs/client") {
				certDir = "/etc/objectfs/certs/client"
			}
		}
		if certDir == "" {
			return nil, fmt.Errorf("client certificate directory is required; set --client-cert-dir, OBJECTFS_CLIENT_CERT_DIR, or pass --insecure for local dev")
		}
		if !grpcutil.DirExists(certDir) {
			return nil, fmt.Errorf("client certificate directory %s does not exist; pass --insecure for plaintext local dev", certDir)
		}

		tlsCreds, err := grpcutil.NewClientTLSFromDir(ctx, certDir)
		if err != nil {
			return nil, fmt.Errorf("failed to load client TLS credentials from %s: %w", certDir, err)
		}
		dialOpts = append(dialOpts, grpc.WithTransportCredentials(tlsCreds))
	}

	conn, err := grpc.NewClient(target, grpcutil.DialOptions(dialOpts...)...)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to server at %s: %w", addr, err)
	}
	return conn, nil
}

func dialServer(ctx context.Context, opts *options) (pb.ObjectFSControllerClient, io.Closer, error) {
	conn, err := dialConn(ctx, opts)
	if err != nil {
		return nil, nil, err
	}

	client := pb.NewObjectFSControllerClient(conn)
	return client, conn, nil
}

func NewRootCommand() *cobra.Command {
	opts := &options{}

	rootCmd := &cobra.Command{
		Use:           "objectfsctl",
		Aliases:       []string{"objectfs"},
		Short:         "objectfs administrative CLI",
		SilenceUsage:  true,
		SilenceErrors: true,
	}

	rootCmd.PersistentFlags().StringVar(&opts.serverAddr, "server", "", "ObjectFS server address (e.g. localhost:50051 or unix:///path/to/socket)")
	rootCmd.PersistentFlags().StringVar(&opts.clientCertDir, "client-cert-dir", "", "Directory containing tls.key, tls.crt, and trust/*.crt for mTLS (or OBJECTFS_CLIENT_CERT_DIR)")
	rootCmd.PersistentFlags().BoolVar(&opts.insecure, "insecure", false, "Connect to ObjectFS using plaintext gRPC without TLS (dev only)")

	rootCmd.AddCommand(newBlobsCommand(opts))
	rootCmd.AddCommand(newVolumesCommand(opts))
	rootCmd.AddCommand(newSnapshotsCommand(opts))
	rootCmd.AddCommand(newMountCommand(opts))
	rootCmd.AddCommand(newCheckpointCommand(opts))

	return rootCmd
}

func newBlobsCommand(opts *options) *cobra.Command {
	blobsCmd := &cobra.Command{
		Use:     "blobs",
		Aliases: []string{"blob"},
		Short:   "Manage underlying objects/blobs in the store",
	}

	blobsCmd.AddCommand(newBlobsListCommand(opts))
	blobsCmd.AddCommand(newBlobsGetCommand(opts))
	blobsCmd.AddCommand(newBlobsCompactCommand(opts))

	return blobsCmd
}

type blobsListOptions struct {
	*options
	from   string
	limit  int32
	prefix string
}

func newBlobsListCommand(opts *options) *cobra.Command {
	listOpts := &blobsListOptions{options: opts}
	cmd := &cobra.Command{
		Use:     "list",
		Aliases: []string{"ls"},
		Short:   "List all blobs in the store",
		RunE: func(cmd *cobra.Command, args []string) error {
			if listOpts.serverAddr == "" {
				return fmt.Errorf("--server is required")
			}

			client, conn, err := dialServer(cmd.Context(), listOpts.options)
			if err != nil {
				return err
			}
			defer errutil.CloseAndLog(conn, "server connection")

			fromSHA := listOpts.from
			remainingLimit := listOpts.limit
			out := cmd.OutOrStdout()

			for {
				reqLimit := remainingLimit
				resp, err := client.ListBlobs(cmd.Context(), &pb.ListBlobsRequest{
					FromSha:   fromSHA,
					Limit:     reqLimit,
					ShaPrefix: listOpts.prefix,
				})
				if err != nil {
					return fmt.Errorf("failed to list blobs: %w", err)
				}

				for _, sha := range resp.GetSha256() {
					if _, err := fmt.Fprintln(out, sha); err != nil {
						return fmt.Errorf("failed writing to output: %w", err)
					}
					fromSHA = sha
					if remainingLimit > 0 {
						remainingLimit--
						if remainingLimit == 0 {
							return nil
						}
					}
				}

				if resp.GetEndOfData() || len(resp.GetSha256()) == 0 {
					break
				}
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&listOpts.from, "from", "", "List blobs starting after this SHA256")
	cmd.Flags().Int32Var(&listOpts.limit, "limit", 0, "Maximum number of blobs to list (0 = no limit)")
	cmd.Flags().StringVar(&listOpts.prefix, "prefix", "", "Filter blobs starting with this SHA256 prefix")
	return cmd
}

type blobsGetOptions struct {
	*options
	offset int64
	limit  int64
}

func newBlobsGetCommand(opts *options) *cobra.Command {
	getOpts := &blobsGetOptions{options: opts}
	cmd := &cobra.Command{
		Use:   "get <sha256>",
		Short: "Print the contents of a blob to stdout",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if getOpts.serverAddr == "" {
				return fmt.Errorf("--server is required")
			}

			sha := args[0]
			client, conn, err := dialServer(cmd.Context(), getOpts.options)
			if err != nil {
				return err
			}
			defer errutil.CloseAndLog(conn, "server connection")

			stream, err := client.GetBlob(cmd.Context(), &pb.GetBlobRequest{
				Sha256: sha,
				Offset: getOpts.offset,
				Limit:  getOpts.limit,
			})
			if err != nil {
				return fmt.Errorf("failed to get blob: %w", err)
			}

			out := cmd.OutOrStdout()
			for {
				chunk, err := stream.Recv()
				if err == io.EOF {
					break
				}
				if err != nil {
					return fmt.Errorf("failed receiving blob data: %w", err)
				}
				if len(chunk.GetData()) > 0 {
					if _, err := out.Write(chunk.GetData()); err != nil {
						return fmt.Errorf("failed writing to output: %w", err)
					}
				}
			}
			return nil
		},
	}
	cmd.Flags().Int64Var(&getOpts.offset, "offset", 0, "Offset in bytes to start reading from")
	cmd.Flags().Int64Var(&getOpts.limit, "limit", 0, "Maximum number of bytes to read (0 = no limit)")
	return cmd
}

type blobsCompactOptions struct {
	*options
	volumeID          string
	maxInputPackBytes int64
	targetPackBytes   int64
}

func newBlobsCompactCommand(opts *options) *cobra.Command {
	compactOptions := &blobsCompactOptions{options: opts}
	command := &cobra.Command{
		Use:   "compact",
		Short: "Compact small blob packs of a volume into one larger pack",
		Args:  cobra.NoArgs,
		RunE: func(command *cobra.Command, args []string) error {
			if compactOptions.volumeID == "" {
				return fmt.Errorf("--volume is required")
			}
			if !command.Flags().Changed("max-input-pack-bytes") {
				return fmt.Errorf("--max-input-pack-bytes is required")
			}
			if !command.Flags().Changed("target-pack-bytes") {
				return fmt.Errorf("--target-pack-bytes is required")
			}

			client, connection, err := dialServer(command.Context(), compactOptions.options)
			if err != nil {
				return err
			}
			defer errutil.CloseAndLog(connection, "server connection")

			response, err := client.CompactPacks(command.Context(), &pb.CompactPacksRequest{
				VolumeId:          compactOptions.volumeID,
				MaxInputPackBytes: compactOptions.maxInputPackBytes,
				TargetPackBytes:   compactOptions.targetPackBytes,
			})
			if err != nil {
				return fmt.Errorf("failed to compact packs: %w", err)
			}

			output := command.OutOrStdout()
			var printErr error
			printf := func(format string, values ...any) {
				if printErr != nil {
					return
				}
				if _, err := fmt.Fprintf(output, format, values...); err != nil {
					printErr = fmt.Errorf("failed writing to output: %w", err)
				}
			}

			if response.GetOutputPackKey() == "" {
				printf("No packs compacted (bytes read: %d)\n", response.GetBytesRead())
				return printErr
			}

			printf("Output pack:   %s\n", response.GetOutputPackKey())
			printf("Blobs copied:  %d\n", response.GetBlobsCopied())
			printf("Bytes read:    %d\n", response.GetBytesRead())
			printf("Bytes written: %d\n", response.GetBytesWritten())
			printf("Input packs (%d):\n", len(response.GetInputPackKeys()))
			for _, packKey := range response.GetInputPackKeys() {
				printf("  %s\n", packKey)
			}
			return printErr
		},
	}
	command.Flags().StringVar(&compactOptions.volumeID, "volume", "", "Volume ID whose packs under packs/<volume>/ should be compacted (required)")
	command.Flags().Int64Var(&compactOptions.maxInputPackBytes, "max-input-pack-bytes", 0, "Compact packs strictly smaller than this size in bytes (required)")
	command.Flags().Int64Var(&compactOptions.targetPackBytes, "target-pack-bytes", 0, "Target size in bytes of the compacted output pack (required)")
	return command
}

func newVolumesCommand(opts *options) *cobra.Command {
	volumesCmd := &cobra.Command{
		Use:     "volumes",
		Aliases: []string{"volume", "vol"},
		Short:   "Manage volumes in the store",
	}

	volumesCmd.AddCommand(newVolumesCreateCommand(opts))
	volumesCmd.AddCommand(newVolumesListCommand(opts))
	volumesCmd.AddCommand(newVolumesDescribeCommand(opts))
	volumesCmd.AddCommand(newVolumesRepairCommand(opts))
	volumesCmd.AddCommand(newVolumesDeleteCommand(opts))

	return volumesCmd
}

func newVolumesCreateCommand(opts *options) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "create <volume>",
		Short: "Create a volume",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			volumeID := args[0]
			conn, err := dialConn(cmd.Context(), opts)
			if err != nil {
				return err
			}
			defer errutil.CloseAndLog(conn, "server connection")

			csiClient := csi.NewControllerClient(conn)
			_, err = csiClient.CreateVolume(cmd.Context(), &csi.CreateVolumeRequest{
				Name: volumeID,
				VolumeCapabilities: []*csi.VolumeCapability{
					{
						AccessType: &csi.VolumeCapability_Mount{
							Mount: &csi.VolumeCapability_MountVolume{},
						},
						AccessMode: &csi.VolumeCapability_AccessMode{
							Mode: csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER,
						},
					},
				},
			})
			if err != nil {
				return fmt.Errorf("failed to create volume %s: %w", volumeID, err)
			}

			if _, err := fmt.Fprintf(cmd.OutOrStdout(), "Created volume %s\n", volumeID); err != nil {
				return fmt.Errorf("failed writing to output: %w", err)
			}
			return nil
		},
	}
	return cmd
}

func newVolumesDeleteCommand(opts *options) *cobra.Command {
	cmd := &cobra.Command{
		Use:     "delete <volume>",
		Aliases: []string{"del", "rm"},
		Short:   "Delete a volume",
		Args:    cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if opts.serverAddr == "" {
				return fmt.Errorf("--server is required")
			}

			volumeID := args[0]
			client, connection, err := dialServer(cmd.Context(), opts)
			if err != nil {
				return err
			}
			defer errutil.CloseAndLog(connection, "server connection")

			request := &pb.DeleteVolumeRequest{VolumeId: volumeID}
			if _, err := client.DeleteVolume(cmd.Context(), request); err != nil {
				return fmt.Errorf("failed to delete volume %s: %w", volumeID, err)
			}

			if _, err := fmt.Fprintf(cmd.OutOrStdout(), "Deleted volume %s\n", volumeID); err != nil {
				return fmt.Errorf("failed writing to output: %w", err)
			}
			return nil
		},
	}
	return cmd
}

func newVolumesDescribeCommand(opts *options) *cobra.Command {
	cmd := &cobra.Command{
		Use:     "describe <volume>",
		Aliases: []string{"desc", "show", "get"},
		Short:   "Describe a volume and its current exclusive-local hold",
		Args:    cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if opts.serverAddr == "" {
				return fmt.Errorf("--server is required")
			}
			volumeID := args[0]
			if volumeID == "" {
				return fmt.Errorf("volume ID is required")
			}

			client, conn, err := dialServer(cmd.Context(), opts)
			if err != nil {
				return err
			}
			defer errutil.CloseAndLog(conn, "server connection")

			out := cmd.OutOrStdout()
			var printErr error
			printf := func(format string, a ...any) {
				if printErr != nil {
					return
				}
				if _, err := fmt.Fprintf(out, format, a...); err != nil {
					printErr = fmt.Errorf("failed writing to output: %w", err)
				}
			}
			println := func(a ...any) {
				if printErr != nil {
					return
				}
				if _, err := fmt.Fprintln(out, a...); err != nil {
					printErr = fmt.Errorf("failed writing to output: %w", err)
				}
			}

			printf("Volume: %s\n", volumeID)

			holdResp, err := client.GetExclusiveHold(cmd.Context(), &pb.GetExclusiveHoldRequest{
				VolumeId: volumeID,
			})
			if err != nil {
				return fmt.Errorf("failed to get exclusive hold for volume %s: %w", volumeID, err)
			}

			hold := holdResp.GetHold()
			if hold != nil && hold.GetNodeId() != "" {
				println("Exclusive Hold:")
				printf("  Holder Node:  %s\n", hold.GetNodeId())
				printf("  Mount ID:     %s\n", hold.GetMountId())
				if hold.GetAcquiredAt() != nil {
					printf("  Acquired:     %s\n", hold.GetAcquiredAt().AsTime().Format(time.RFC3339))
				}
				if hold.GetLeaseExpiry() != nil {
					expiry := hold.GetLeaseExpiry().AsTime()
					remaining := time.Until(expiry).Round(time.Second)
					if remaining > 0 {
						printf("  Lease Expiry: %s (%s remaining)\n", expiry.Format(time.RFC3339), remaining)
					} else {
						printf("  Lease Expiry: %s (expired)\n", expiry.Format(time.RFC3339))
					}
				}
			} else {
				println("Exclusive Hold: none")
			}

			// Also display stats if volume exists in store
			statsResp, err := client.GetVolumeStats(cmd.Context(), &pb.GetVolumeStatsRequest{
				VolumeId: volumeID,
			})
			if err != nil {
				printf("Stats: unavailable (%v)\n", err)
			} else if statsResp.GetStats() != nil {
				s := statsResp.GetStats()
				println("Stats:")
				printf("  Files:         %d\n", s.GetInodesFile())
				printf("  Directories:   %d\n", s.GetInodesDir())
				printf("  Logical Bytes: %d\n", s.GetLogicalBytes())
			}
			if statsResp != nil && statsResp.GetDegraded() != nil {
				deg := statsResp.GetDegraded()
				println("Degraded:")
				printf("  Reason: %s\n", deg.GetMessage())
				if deg.GetSince() != nil {
					printf("  Since:  %s\n", deg.GetSince().AsTime().Format(time.RFC3339))
				}
			}

			return printErr
		},
	}
	return cmd
}

type volumesRepairOptions struct {
	*options
	force bool
}

func newVolumesRepairCommand(opts *options) *cobra.Command {
	repairOpts := &volumesRepairOptions{options: opts}
	cmd := &cobra.Command{
		Use:   "repair <volume>",
		Short: "Repair a degraded volume by moving its segment directory aside and resuming from buffer watermark",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if repairOpts.serverAddr == "" {
				return fmt.Errorf("--server is required")
			}
			volumeID := args[0]
			if volumeID == "" {
				return fmt.Errorf("volume ID is required")
			}

			client, conn, err := dialServer(cmd.Context(), repairOpts.options)
			if err != nil {
				return err
			}
			defer errutil.CloseAndLog(conn, "server connection")

			resp, err := client.RepairVolume(cmd.Context(), &pb.RepairVolumeRequest{
				VolumeId: volumeID,
				Force:    repairOpts.force,
			})
			if err != nil {
				return fmt.Errorf("failed to repair volume %s: %w", volumeID, err)
			}

			out := cmd.OutOrStdout()
			if _, err := fmt.Fprintf(out, "Repaired volume %s\n", volumeID); err != nil {
				return fmt.Errorf("failed writing to output: %w", err)
			}
			if resp.GetOldPath() != "" {
				if _, err := fmt.Fprintf(out, "  Old segment directory: %s\n", resp.GetOldPath()); err != nil {
					return fmt.Errorf("failed writing to output: %w", err)
				}
			}
			if _, err := fmt.Fprintf(out, "  New watermark:         %d\n", resp.GetNewWatermark()); err != nil {
				return fmt.Errorf("failed writing to output: %w", err)
			}
			return nil
		},
	}
	cmd.Flags().BoolVar(&repairOpts.force, "force", false, "Force repair even if volume is not currently reported as degraded (closes stream under in-flight operations, causing them to fail)")
	return cmd
}

type volumesListOptions struct {
	*options
	from  string
	limit int32
}

func newVolumesListCommand(opts *options) *cobra.Command {
	listOpts := &volumesListOptions{options: opts}
	cmd := &cobra.Command{
		Use:     "list",
		Aliases: []string{"ls"},
		Short:   "List all volumes in the store",
		RunE: func(cmd *cobra.Command, args []string) error {
			if listOpts.serverAddr == "" {
				return fmt.Errorf("--server is required")
			}

			client, conn, err := dialServer(cmd.Context(), listOpts.options)
			if err != nil {
				return err
			}
			defer errutil.CloseAndLog(conn, "server connection")

			fromVol := listOpts.from
			remainingLimit := listOpts.limit
			out := cmd.OutOrStdout()

			for {
				reqLimit := remainingLimit
				resp, err := client.ListVolumes(cmd.Context(), &pb.ListVolumesRequest{
					FromVolumeId: fromVol,
					Limit:        reqLimit,
				})
				if err != nil {
					return fmt.Errorf("failed to list volumes: %w", err)
				}

				for _, vol := range resp.GetVolumes() {
					if deg := vol.GetDegraded(); deg != nil {
						sinceStr := ""
						if deg.GetSince() != nil {
							sinceStr = deg.GetSince().AsTime().Format(time.RFC3339)
						}
						if sinceStr != "" {
							if _, err := fmt.Fprintf(out, "%s\t(degraded: %s, since: %s)\n", vol.GetVolumeId(), deg.GetMessage(), sinceStr); err != nil {
								return fmt.Errorf("failed writing to output: %w", err)
							}
						} else {
							if _, err := fmt.Fprintf(out, "%s\t(degraded: %s)\n", vol.GetVolumeId(), deg.GetMessage()); err != nil {
								return fmt.Errorf("failed writing to output: %w", err)
							}
						}
					} else {
						if _, err := fmt.Fprintln(out, vol.GetVolumeId()); err != nil {
							return fmt.Errorf("failed writing to output: %w", err)
						}
					}
					fromVol = vol.GetVolumeId()
					if remainingLimit > 0 {
						remainingLimit--
						if remainingLimit == 0 {
							return nil
						}
					}
				}

				if resp.GetEndOfData() || len(resp.GetVolumes()) == 0 {
					break
				}
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&listOpts.from, "from", "", "List volumes starting after this volume ID")
	cmd.Flags().Int32Var(&listOpts.limit, "limit", 0, "Maximum number of volumes to list (0 = no limit)")
	return cmd
}

func newSnapshotsCommand(opts *options) *cobra.Command {
	snapshotsCmd := &cobra.Command{
		Use:     "snapshots",
		Aliases: []string{"snapshot", "snap"},
		Short:   "Manage snapshots for volumes",
	}

	snapshotsCmd.AddCommand(newSnapshotsListCommand(opts))
	snapshotsCmd.AddCommand(newSnapshotCreateCommand(opts))
	snapshotsCmd.AddCommand(newSnapshotRestoreCommand(opts))
	snapshotsCmd.AddCommand(newSnapshotsDeleteCommand(opts))

	return snapshotsCmd
}

type snapshotsListOptions struct {
	*options
	volumeID string
	from     string
	fromTime string
	to       string
	toTime   string
	limit    int32
}

func parseTimeFlag(val string) (time.Time, error) {
	formats := []string{
		"2006-01-02T15:04:05.000000Z",
		"2006-01-02T15:04:05Z",
		"2006-01-02 15:04:05",
		"2006-01-02",
		"20060102T150405.000000Z",
		"20060102T150405Z",
	}
	var lastErr error
	for _, f := range formats {
		var t time.Time
		t, lastErr = time.Parse(f, val)
		if lastErr == nil {
			return t, nil
		}
	}
	return time.Time{}, fmt.Errorf("cannot parse %q as timestamp: %w", val, lastErr)
}

func newSnapshotsListCommand(opts *options) *cobra.Command {
	listOpts := &snapshotsListOptions{options: opts}
	cmd := &cobra.Command{
		Use:     "list [volume_id]",
		Aliases: []string{"ls"},
		Short:   "List snapshots for a volume, paginated by time",
		Args:    cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if listOpts.serverAddr == "" {
				return fmt.Errorf("--server is required")
			}

			volID := listOpts.volumeID
			if len(args) > 0 && args[0] != "" {
				volID = args[0]
			}
			if volID == "" {
				return fmt.Errorf("volume_id is required")
			}

			client, conn, err := dialServer(cmd.Context(), listOpts.options)
			if err != nil {
				return err
			}
			defer errutil.CloseAndLog(conn, "server connection")

			var fromTimePb, toTimePb *timestamppb.Timestamp
			fromSnapshot := ""

			if listOpts.fromTime != "" {
				t, err := parseTimeFlag(listOpts.fromTime)
				if err != nil {
					return fmt.Errorf("invalid --from-time %q: %w", listOpts.fromTime, err)
				}
				fromTimePb = timestamppb.New(t)
			}

			if listOpts.from != "" {
				// --from has dual meaning (documented in flag help as timestamp or snapshot name):
				// if it parses as a timestamp and --from-time is unset, use it as a time bound;
				// otherwise a parse failure legitimately means it is a snapshot name to resume listing after.
				if t, err := parseTimeFlag(listOpts.from); err == nil && listOpts.fromTime == "" {
					fromTimePb = timestamppb.New(t)
				} else {
					fromSnapshot = listOpts.from
				}
			}

			toVal := listOpts.to
			toFlag := "--to"
			if listOpts.toTime != "" {
				toVal = listOpts.toTime
				toFlag = "--to-time"
			}
			if toVal != "" {
				t, err := parseTimeFlag(toVal)
				if err != nil {
					return fmt.Errorf("invalid %s %q: %w", toFlag, toVal, err)
				}
				toTimePb = timestamppb.New(t)
			}

			remainingLimit := listOpts.limit
			out := cmd.OutOrStdout()

			for {
				reqLimit := remainingLimit
				resp, err := client.ListSnapshots(cmd.Context(), &pb.ListSnapshotsRequest{
					VolumeId:     volID,
					FromTime:     fromTimePb,
					ToTime:       toTimePb,
					Limit:        reqLimit,
					FromSnapshot: fromSnapshot,
				})
				if err != nil {
					return fmt.Errorf("failed to list snapshots: %w", err)
				}

				for _, snap := range resp.GetSnapshots() {
					if _, err := fmt.Fprintln(out, snap.GetName()); err != nil {
						return fmt.Errorf("failed writing to output: %w", err)
					}
					fromSnapshot = snap.GetName()
					if remainingLimit > 0 {
						remainingLimit--
						if remainingLimit == 0 {
							return nil
						}
					}
				}

				if resp.GetEndOfData() || len(resp.GetSnapshots()) == 0 {
					break
				}
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&listOpts.volumeID, "volume", "", "Volume ID")
	cmd.Flags().StringVar(&listOpts.from, "from", "", "List snapshots created at or after this time, or after this snapshot name")
	cmd.Flags().StringVar(&listOpts.fromTime, "from-time", "", "List snapshots created at or after this time")
	cmd.Flags().StringVar(&listOpts.to, "to", "", "List snapshots created at or before this time")
	cmd.Flags().StringVar(&listOpts.toTime, "to-time", "", "List snapshots created at or before this time")
	cmd.Flags().Int32Var(&listOpts.limit, "limit", 0, "Maximum number of snapshots to list (0 = no limit)")
	return cmd
}

type snapshotCreateOptions struct {
	*options
	volumeID string
	name     string
}

func newSnapshotCreateCommand(opts *options) *cobra.Command {
	createOpts := &snapshotCreateOptions{options: opts}
	cmd := &cobra.Command{
		Use:     "create <volume_id> [name]",
		Aliases: []string{"new", "add"},
		Short:   "Create a new snapshot for a volume",
		Args:    cobra.RangeArgs(0, 2),
		RunE: func(cmd *cobra.Command, args []string) error {
			if createOpts.serverAddr == "" {
				return fmt.Errorf("--server is required")
			}

			volID := createOpts.volumeID
			if len(args) > 0 && args[0] != "" {
				volID = args[0]
			}
			if volID == "" {
				return fmt.Errorf("volume_id is required")
			}

			snapName := createOpts.name
			if len(args) > 1 && args[1] != "" {
				snapName = args[1]
			}

			client, conn, err := dialServer(cmd.Context(), createOpts.options)
			if err != nil {
				return err
			}
			defer errutil.CloseAndLog(conn, "server connection")

			resp, err := client.CreateSnapshot(cmd.Context(), &pb.CreateSnapshotRequest{
				VolumeId: volID,
				Name:     snapName,
			})
			if err != nil {
				return fmt.Errorf("failed to create snapshot: %w", err)
			}

			out := cmd.OutOrStdout()
			if _, err := fmt.Fprintln(out, resp.GetSnapshotName()); err != nil {
				return fmt.Errorf("failed writing to output: %w", err)
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&createOpts.volumeID, "volume", "", "Volume ID")
	cmd.Flags().StringVar(&createOpts.name, "name", "", "Snapshot name (optional)")
	return cmd
}

func newSnapshotRestoreCommand(opts *options) *cobra.Command {
	cmd := &cobra.Command{
		Use:     "restore <volume> <snapshot>",
		Aliases: []string{"rollback"},
		Short:   "Restore a volume to a snapshot (in-place)",
		Args:    cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			if opts.serverAddr == "" {
				return fmt.Errorf("--server is required")
			}

			volumeID := args[0]
			snapshotName := args[1]
			client, connection, err := dialServer(cmd.Context(), opts)
			if err != nil {
				return err
			}
			defer errutil.CloseAndLog(connection, "server connection")

			request := &pb.RestoreSnapshotRequest{
				VolumeId:     volumeID,
				SnapshotName: snapshotName,
			}
			response, err := client.RestoreSnapshot(cmd.Context(), request)
			if err != nil {
				return fmt.Errorf("failed to restore snapshot %s on volume %s: %w", snapshotName, volumeID, err)
			}

			out := cmd.OutOrStdout()
			if _, err := fmt.Fprintln(out, response.GetSnapshot().GetName()); err != nil {
				return fmt.Errorf("failed writing to output: %w", err)
			}
			return nil
		},
	}
	return cmd
}

func newSnapshotsDeleteCommand(opts *options) *cobra.Command {
	cmd := &cobra.Command{
		Use:     "delete <volume> <snapshot>",
		Aliases: []string{"del", "rm"},
		Short:   "Delete a snapshot",
		Args:    cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			if opts.serverAddr == "" {
				return fmt.Errorf("--server is required")
			}

			volumeID := args[0]
			snapshotName := args[1]
			client, connection, err := dialServer(cmd.Context(), opts)
			if err != nil {
				return err
			}
			defer errutil.CloseAndLog(connection, "server connection")

			request := &pb.DeleteSnapshotRequest{
				VolumeId:     volumeID,
				SnapshotName: snapshotName,
			}
			if _, err := client.DeleteSnapshot(cmd.Context(), request); err != nil {
				return fmt.Errorf("failed to delete snapshot %s for volume %s: %w", snapshotName, volumeID, err)
			}

			if _, err := fmt.Fprintf(cmd.OutOrStdout(), "Deleted snapshot %s for volume %s\n", snapshotName, volumeID); err != nil {
				return fmt.Errorf("failed writing to output: %w", err)
			}
			return nil
		},
	}
	return cmd
}

func newCheckpointCommand(opts *options) *cobra.Command {
	var timeout time.Duration
	cmd := &cobra.Command{
		Use:     "checkpoint <volume>",
		Aliases: []string{"cp"},
		Short:   "Trigger an explicit checkpoint on an exclusive-local volume and wait for it",
		Args:    cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			volumeID := args[0]
			if volumeID == "" {
				return fmt.Errorf("volume ID is required")
			}

			client, conn, err := dialServer(cmd.Context(), opts)
			if err != nil {
				return err
			}
			defer errutil.CloseAndLog(conn, "server connection")

			ctx := cmd.Context()
			if timeout > 0 {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, timeout)
				defer cancel()
			}

			resp, err := client.Checkpoint(ctx, &pb.CheckpointRequest{
				VolumeId: volumeID,
			})
			if err != nil {
				return fmt.Errorf("checkpoint failed for volume %s: %w", volumeID, err)
			}

			out := cmd.OutOrStdout()
			if _, err := fmt.Fprintf(out, "Checkpoint completed for volume %s at stream position %d\n", volumeID, resp.GetStreamPosition()); err != nil {
				return fmt.Errorf("failed writing output: %w", err)
			}
			return nil
		},
	}
	cmd.Flags().DurationVar(&timeout, "timeout", 0, "Timeout for waiting for the checkpoint to complete (default no timeout)")
	return cmd
}

func main() {
	rootCmd := NewRootCommand()
	if err := rootCmd.ExecuteContext(context.Background()); err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}
}
