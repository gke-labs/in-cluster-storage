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

package main

import (
	"strings"
	"testing"

	sdsv1 "github.com/gke-labs/in-cluster-storage/pkg/api/sds/v1"
	"google.golang.org/protobuf/compiler/protogen"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/pluginpb"
)

func fieldProto(name string, number int32, fieldType descriptorpb.FieldDescriptorProto_Type, repeated bool) *descriptorpb.FieldDescriptorProto {
	label := descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL
	if repeated {
		label = descriptorpb.FieldDescriptorProto_LABEL_REPEATED
	}
	return &descriptorpb.FieldDescriptorProto{
		Name: proto.String(name), Number: proto.Int32(number), Label: label.Enum(), Type: fieldType.Enum(),
	}
}

func runOnMessage(t *testing.T, fields []*descriptorpb.FieldDescriptorProto, keyFields []int32) (*pluginpb.CodeGeneratorResponse, error) {
	t.Helper()
	options := &descriptorpb.MessageOptions{}
	proto.SetExtension(options, sdsv1.E_PrimaryKey, &sdsv1.PrimaryKey{Fields: keyFields})
	request := &pluginpb.CodeGeneratorRequest{
		FileToGenerate: []string{"test.proto"},
		ProtoFile: []*descriptorpb.FileDescriptorProto{{
			Name: proto.String("test.proto"), Package: proto.String("test.v1"), Syntax: proto.String("proto3"),
			Options:     &descriptorpb.FileOptions{GoPackage: proto.String("example.com/test/v1;v1")},
			MessageType: []*descriptorpb.DescriptorProto{{Name: proto.String("Row"), Field: fields, Options: options}},
		}},
	}
	plugin, err := protogen.Options{}.New(request)
	if err != nil {
		t.Fatalf("protogen.New failed: %v", err)
	}
	if err := run(plugin); err != nil {
		return nil, err
	}
	return plugin.Response(), nil
}

func TestRunErrors(t *testing.T) {
	uint64Field := []*descriptorpb.FieldDescriptorProto{fieldProto("id", 1, descriptorpb.FieldDescriptorProto_TYPE_UINT64, false)}
	testCases := []struct {
		name      string
		fields    []*descriptorpb.FieldDescriptorProto
		keyFields []int32
		wantErr   string
	}{
		{"empty", uint64Field, nil, "must specify at least one field number"},
		{"missing field", uint64Field, []int32{99}, "field number 99 does not exist"},
		{"duplicate field", uint64Field, []int32{1, 1}, "duplicate primary_key field number 1"},
		{"unsupported type", []*descriptorpb.FieldDescriptorProto{fieldProto("id", 1, descriptorpb.FieldDescriptorProto_TYPE_INT64, false)}, []int32{1}, "unsupported primary_key field type int64"},
		{"repeated field", []*descriptorpb.FieldDescriptorProto{fieldProto("ids", 1, descriptorpb.FieldDescriptorProto_TYPE_UINT64, true)}, []int32{1}, "unsupported primary_key field cardinality"},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := runOnMessage(t, tc.fields, tc.keyFields); err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("run() err = %v, want substring %q", err, tc.wantErr)
			}
		})
	}
}

func TestRunKeyOrderVsWireOrder(t *testing.T) {
	fields := []*descriptorpb.FieldDescriptorProto{
		fieldProto("first", 1, descriptorpb.FieldDescriptorProto_TYPE_UINT64, false),
		fieldProto("second", 2, descriptorpb.FieldDescriptorProto_TYPE_UINT32, false),
	}
	response, err := runOnMessage(t, fields, []int32{2, 1})
	if err != nil {
		t.Fatalf("run failed: %v", err)
	}
	content := response.GetFile()[0].GetContent()
	if !strings.Contains(content, "func RowKey(second uint32, first uint64) sdskey.Key") {
		t.Fatalf("expected parameters in key order, got:\n%s", content)
	}
	if strings.Index(content, "AppendTag(encoded, 1,") > strings.Index(content, "AppendTag(encoded, 2,") {
		t.Fatalf("expected wire encoding in ascending field number order, got:\n%s", content)
	}
}
