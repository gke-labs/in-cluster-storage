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

package v1alpha1_test

import (
	"bytes"
	"errors"
	"math"
	"strings"
	"testing"

	pb "github.com/gke-labs/in-cluster-storage/pkg/api/objectfs/v1alpha1"
	"github.com/gke-labs/in-cluster-storage/pkg/sds/sdskey"
	"google.golang.org/protobuf/proto"
)

func assertKeyMatchesExtract(t *testing.T, primaryKey *sdskey.PrimaryKey, message proto.Message, got sdskey.Key) {
	t.Helper()
	want, err := primaryKey.Extract(message)
	if err != nil {
		t.Fatalf("Extract(%v) failed: %v", message, err)
	}
	if !bytes.Equal(got.Bytes(), want.Bytes()) || got != want {
		t.Fatalf("key = %x, want %x", got.Bytes(), want.Bytes())
	}
	if err := sdskey.ValidateKeyBytes(message.ProtoReflect().Descriptor(), primaryKey.FieldNumbers(), got.Bytes()); err != nil {
		t.Fatalf("ValidateKeyBytes(%x) failed: %v", got.Bytes(), err)
	}
}

func TestGeneratedObjectFSKeysMatchExtract(t *testing.T) {
	uint64Values := []uint64{
		0, 1, 127, 128, 16383, 16384, (1 << 21) - 1, 1 << 21, (1 << 28) - 1, 1 << 28,
		math.MaxUint32, uint64(math.MaxUint32) + 1, (1 << 56) - 1, 1 << 56, (1 << 63) - 1, 1 << 63, math.MaxUint64,
	}
	uint32Values := []uint32{
		0, 1, 127, 128, 16383, 16384, (1 << 21) - 1, 1 << 21, (1 << 28) - 1, 1 << 28, math.MaxUint32 - 1, math.MaxUint32,
	}
	stringValues := []string{"", "a", "hello/world", "日本語/🚀", strings.Repeat("x", 127), strings.Repeat("x", 128)}

	t.Run("Inode", func(t *testing.T) {
		for _, ino := range uint64Values {
			assertKeyMatchesExtract(t, pb.InodePrimaryKey, &pb.Inode{Ino: proto.Uint64(ino)}, pb.InodeKey(ino))
		}
	})
	t.Run("DirEntry", func(t *testing.T) {
		for _, parentIno := range uint64Values {
			for _, name := range stringValues {
				assertKeyMatchesExtract(t, pb.DirEntryPrimaryKey, &pb.DirEntry{ParentIno: proto.Uint64(parentIno), Name: proto.String(name)}, pb.DirEntryKey(parentIno, name))
			}
		}
	})
	t.Run("FileChunk", func(t *testing.T) {
		for _, ino := range uint64Values {
			for _, index := range uint32Values {
				assertKeyMatchesExtract(t, pb.FileChunkPrimaryKey, &pb.FileChunk{Ino: proto.Uint64(ino), Index: proto.Uint32(index)}, pb.FileChunkKey(ino, index))
			}
		}
	})
	t.Run("XAttr", func(t *testing.T) {
		for _, ino := range uint64Values {
			for _, name := range stringValues {
				assertKeyMatchesExtract(t, pb.XAttrPrimaryKey, &pb.XAttr{Ino: proto.Uint64(ino), Name: proto.String(name)}, pb.XAttrKey(ino, name))
			}
		}
	})
	t.Run("VolumeInfo", func(t *testing.T) {
		for _, volumeID := range stringValues {
			if volumeID == "" {
				// VolumeInfo.volume_id is a proto3 implicit-presence string, so Extract rejects "".
				if _, err := pb.VolumeInfoPrimaryKey.Extract(&pb.VolumeInfo{VolumeId: ""}); !errors.Is(err, sdskey.ErrMissingPrimaryKey) {
					t.Fatalf("Extract(empty VolumeId) err = %v, want %v", err, sdskey.ErrMissingPrimaryKey)
				}
				if got := pb.VolumeInfoKey(""); !got.IsZero() {
					t.Fatalf("VolumeInfoKey(%q) = %x, want empty key", "", got.Bytes())
				}
				continue
			}
			assertKeyMatchesExtract(t, pb.VolumeInfoPrimaryKey, &pb.VolumeInfo{VolumeId: volumeID}, pb.VolumeInfoKey(volumeID))
		}
	})
}
