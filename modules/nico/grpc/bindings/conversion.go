// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package bindings

import (
	"encoding/json"
	"fmt"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	gen "github.com/dsx-ai-factory/remediation-orchestrator/modules/nico/grpc/gen"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/starvalue"
)

// decodeMessageFields accepts seconds/nanos constructors despite their string protobuf JSON form.
func decodeMessageFields(encoded []byte, message proto.Message) error {
	switch message.ProtoReflect().Descriptor().FullName() {
	case "google.protobuf.Timestamp", "google.protobuf.Duration":
		if err := json.Unmarshal(encoded, message); err != nil {
			return err
		}
		_, err := protojson.Marshal(message)
		return err
	default:
		return protojson.Unmarshal(encoded, message)
	}
}

// messageFieldJSON converts containers and typed messages to protobuf JSON;
// protobuf decoding owns range checks and oneof exclusivity.
func messageFieldJSON(field protoreflect.FieldDescriptor, value starvalue.Value) (any, error) {
	if field.IsMap() {
		dict, ok := value.(*starvalue.Dict)
		if !ok {
			return nil, fmt.Errorf("expected a dictionary, got %s", value.Type())
		}
		converted := make(map[string]any, dict.Len())
		for _, item := range dict.Items() {
			key, err := scalarFieldJSON(field.MapKey(), item[0])
			if err != nil {
				return nil, err
			}
			entry, err := scalarFieldJSON(field.MapValue(), item[1])
			if err != nil {
				return nil, err
			}
			converted[fmt.Sprint(key)] = entry
		}
		return converted, nil
	}
	if field.IsList() {
		var values starvalue.Indexable
		switch list := value.(type) {
		case *starvalue.List:
			values = list
		case starvalue.Tuple:
			values = list
		default:
			return nil, fmt.Errorf("expected a list or tuple, got %s", value.Type())
		}
		converted := make([]any, 0, values.Len())
		for i := range values.Len() {
			item, err := scalarFieldJSON(field, values.Index(i))
			if err != nil {
				return nil, fmt.Errorf("item %d: %w", i, err)
			}
			converted = append(converted, item)
		}
		return converted, nil
	}
	return scalarFieldJSON(field, value)
}

func scalarFieldJSON(field protoreflect.FieldDescriptor, value starvalue.Value) (any, error) {
	if field.Message() != nil {
		converted, err := scriptrt.FromStarValue(value)
		if err != nil {
			return nil, err
		}
		message, ok := converted.(gen.Message)
		if !ok || message.ProtobufMessage().ProtoReflect().Descriptor().FullName() != field.Message().FullName() {
			return nil, fmt.Errorf("expected %s, got %s", field.Message().FullName(), value.Type())
		}
		encoded, err := protojson.Marshal(message.ProtobufMessage())
		return json.RawMessage(encoded), err
	}
	valid := false
	switch field.Kind() {
	case protoreflect.BoolKind:
		_, valid = value.(starvalue.Bool)
	case protoreflect.StringKind:
		_, valid = value.(starvalue.String)
	case protoreflect.BytesKind:
		bytes, ok := value.(starvalue.Bytes)
		if ok {
			return []byte(bytes), nil
		}
	case protoreflect.EnumKind:
		_, isString := value.(starvalue.String)
		_, isInt := value.(starvalue.Int)
		valid = isString || isInt
	case protoreflect.FloatKind, protoreflect.DoubleKind:
		_, isFloat := value.(starvalue.Float)
		_, isInt := value.(starvalue.Int)
		valid = isFloat || isInt
	default:
		_, valid = value.(starvalue.Int)
	}
	if !valid {
		return nil, fmt.Errorf("expected protobuf %s, got %s", field.Kind(), value.Type())
	}
	return scriptrt.FromStarValue(value)
}
