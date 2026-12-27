// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package bindings

import (
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	gen "github.com/dsx-ai-factory/remediation-orchestrator/modules/nico/grpc/gen"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

// Catalog preserves generated type identity and protobuf field semantics for Starlark.
type Catalog struct {
	specs  []gen.MessageSpec
	byName map[protoreflect.FullName]gen.MessageSpec
}

// NewCatalog limits constructors to messages reachable from the exposed RPCs.
func NewCatalog(methods []gen.MethodSpec) *Catalog {
	needed := make(map[protoreflect.FullName]bool)
	var visit func(protoreflect.MessageDescriptor)
	visit = func(message protoreflect.MessageDescriptor) {
		if needed[message.FullName()] {
			return
		}
		needed[message.FullName()] = true

		fields := message.Fields()
		for i := range fields.Len() {
			field := fields.Get(i)
			if field.Message() != nil {
				visit(field.Message())
			}
		}
	}

	for _, method := range methods {
		visit(method.NewRequest().ProtoReflect().Descriptor())
		visit(method.NewResponse().ProtoReflect().Descriptor())
	}

	catalog := &Catalog{byName: make(map[protoreflect.FullName]gen.MessageSpec)}
	for _, spec := range gen.MessageSpecs() {
		fullName := spec.NewMessage().ProtoReflect().Descriptor().FullName()
		if needed[fullName] {
			catalog.specs = append(catalog.specs, spec)
			catalog.byName[fullName] = spec
		}
	}

	return catalog
}

// Wrap retains the concrete generated type for request validation and REPL documentation.
func (c *Catalog) Wrap(message proto.Message) gen.Message {
	return c.byName[message.ProtoReflect().Descriptor().FullName()].Wrap(messageValue{catalog: c, message: message})
}

// StarTypes preserves the public Starlark names independently of Go package layout.
func (c *Catalog) StarTypes() []scriptrt.StarType {
	types := make([]scriptrt.StarType, 0, len(c.specs))
	for _, spec := range c.specs {
		types = append(types, scriptrt.MakeStarTypeWithName(spec.Documentation, c.Wrap(spec.NewMessage()), typeName(spec)))
	}

	return types
}

func typeName(spec gen.MessageSpec) string {
	return "nico.grpc." + spec.Name
}
