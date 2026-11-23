// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package nexusdiscovery publishes a service's registered methods to Nexus callers.
package nexusdiscovery

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/nexus-rpc/sdk-go/nexus"
)

const (
	// Operation is reserved for retrieving the registered service description.
	Operation = "__nro_describe"
	// ProtocolVersion identifies the description format understood by NRO.
	ProtocolVersion = 1
	// UnknownOperation bounds metric labels for names absent from a description.
	UnknownOperation = "unknown_operation"
)

// Registrar is the worker capability needed to publish a Nexus service.
type Registrar interface {
	RegisterNexusService(*nexus.Service)
}

// ServiceDescription pairs an endpoint with a service interface snapshot.
// It is runtime metadata, not tenant authorization or deployment inventory.
type ServiceDescription struct {
	Endpoint string
	Description
}

// Description is the discovery response for a service's registered interface.
// Methods lists its business operations and excludes the reserved discovery
// operation. Callers must Validate the response before using its method list.
type Description struct {
	ProtocolVersion int      `json:"protocol_version"`
	Service         string   `json:"service"`
	Methods         []string `json:"methods"`
}

// Validate rejects unsupported protocol versions, a mismatched service name,
// and empty, duplicate, oversized, or reserved method registrations.
func (d Description) Validate(service string) error {
	if d.ProtocolVersion != ProtocolVersion || d.Service != service || len(d.Methods) == 0 {
		return fmt.Errorf("invalid Nexus module description for service %q", service)
	}
	seen := map[string]bool{}
	for _, name := range d.Methods {
		if strings.TrimSpace(name) == "" || len(name) > 1000 || name == Operation || seen[name] {
			return fmt.Errorf("invalid or duplicate Nexus method %q in service %q", name, service)
		}
		seen[name] = true
	}
	return nil
}

// OperationLabel returns a registered method name or UnknownOperation for metrics.
// It does not authorize or prevent dispatch of an unregistered operation.
func (d Description) OperationLabel(operation string) string {
	if slices.Contains(d.Methods, operation) {
		return operation
	}
	return UnknownOperation
}

// RegisterService derives the description from the operation registrations,
// keeping the published method list tied to the installed handlers.
// It adds the reserved discovery operation and rejects invalid registrations
// before publishing the service to w.
func RegisterService(w Registrar, name string, operations ...nexus.RegisterableOperation) error {
	d := Description{ProtocolVersion: ProtocolVersion, Service: name}
	for _, op := range operations {
		if op == nil {
			return fmt.Errorf("nil Nexus operation in service %q", name)
		}
		d.Methods = append(d.Methods, op.Name())
	}
	if strings.TrimSpace(name) == "" || len(name) > 1000 {
		return fmt.Errorf("invalid Nexus service name %q", name)
	}
	if err := d.Validate(name); err != nil {
		return err
	}
	slices.Sort(d.Methods)
	service := nexus.NewService(name)
	if err := service.Register(operations...); err != nil {
		return err
	}
	describe := nexus.NewSyncOperation(Operation, func(context.Context, nexus.NoValue, nexus.StartOperationOptions) (Description, error) {
		result := d
		result.Methods = slices.Clone(d.Methods)
		return result, nil
	})
	if err := service.Register(describe); err != nil {
		return err
	}
	w.RegisterNexusService(service)
	return nil
}

// LookupRequest identifies a service observed by a workflow. Discovery is shared
// by endpoint/service; tenant access stays in TOML.
type LookupRequest struct {
	Endpoint string
	Service  string
}

// LookupResult records whether discovery had succeeded when a workflow called.
// A false Ready is a normal call error, allowing a later attempt to recover.
type LookupResult struct {
	Ready       bool
	Exhausted   bool
	Description Description
}
