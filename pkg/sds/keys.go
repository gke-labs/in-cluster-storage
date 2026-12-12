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

package sds

import (
	"github.com/gke-labs/in-cluster-storage/pkg/sds/sdskey"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// ErrMissingPrimaryKey is returned when a row operation is missing one or more required primary key fields.
var ErrMissingPrimaryKey = sdskey.ErrMissingPrimaryKey

// ErrInvalidKeyBytes is returned when key bytes do not match the expected primary key definition.
var ErrInvalidKeyBytes = sdskey.ErrInvalidKeyBytes

// PrimaryKey encapsulates the primary key field numbers and provides methods
// for extracting and encoding primary keys as canonical binary protobuf bytes.
type PrimaryKey = sdskey.PrimaryKey

// Key represents a primary key extracted from a row.
type Key = sdskey.Key

// ValidateKeyBytes validates that keyBytes represents a valid canonical key for md and keyFields.
func ValidateKeyBytes(md protoreflect.MessageDescriptor, keyFields []int32, keyBytes []byte) error {
	return sdskey.ValidateKeyBytes(md, keyFields, keyBytes)
}

// NewPrimaryKey creates a PrimaryKey for the given key field numbers.
func NewPrimaryKey(keyFields ...int32) *PrimaryKey {
	return sdskey.NewPrimaryKey(keyFields...)
}

// NewKey creates a Key from a raw binary string representation.
func NewKey(repr string) Key {
	return sdskey.NewKey(repr)
}

// NewKeyFromBytes creates a Key from binary proto key bytes.
func NewKeyFromBytes(b []byte) Key {
	return sdskey.NewKeyFromBytes(b)
}

// ExtractKey is a convenience helper to extract a primary key from a proto.Message.
func ExtractKey(msg proto.Message, keyFields []int32) (Key, error) {
	return sdskey.ExtractKey(msg, keyFields)
}

// SplitKeyAndNonKey is a convenience helper that splits a proto message into key and value proto bytes.
func SplitKeyAndNonKey(msg proto.Message, keyFields []int32) ([]byte, []byte, error) {
	return sdskey.SplitKeyAndNonKey(msg, keyFields)
}

// MergeKeyAndNonKey unmarshals key and value proto bytes into target message.
func MergeKeyAndNonKey(target proto.Message, keyBytes, valBytes []byte) error {
	return sdskey.MergeKeyAndNonKey(target, keyBytes, valBytes)
}

// EncodeKeyPrefix extracts and marshals only the specified prefixKeyFields in sorted order.
func EncodeKeyPrefix(msg proto.Message, prefixKeyFields ...int32) ([]byte, error) {
	return sdskey.EncodeKeyPrefix(msg, prefixKeyFields...)
}
