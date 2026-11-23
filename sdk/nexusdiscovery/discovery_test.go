// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nexusdiscovery

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/nexus-rpc/sdk-go/nexus"
)

func TestConfigRejectsReservedTemporalNames(t *testing.T) {
	for _, service := range []Service{
		{Endpoint: "__temporal_endpoint", Name: "inventory"},
		{Endpoint: "satellite", Name: "__temporal_service"},
	} {
		t.Run(service.String(), func(t *testing.T) {
			err := (Config{Services: []Service{service}}).Validate()
			if err == nil || !strings.Contains(err.Error(), "reserved __temporal_ prefix") {
				t.Fatalf("expected reserved-name configuration error, got %v", err)
			}
		})
	}
	if err := (Config{Services: []Service{{Endpoint: "satellite", Name: "__nro_inventory"}}}).Validate(); err != nil {
		t.Fatalf("non-reserved name rejected: %v", err)
	}
}

type recordingRegistrar struct{ service *nexus.Service }

func (r *recordingRegistrar) RegisterNexusService(service *nexus.Service) { r.service = service }

func method(name string) nexus.RegisterableOperation {
	return nexus.NewSyncOperation(name, func(context.Context, nexus.NoValue, nexus.StartOperationOptions) (nexus.NoValue, error) {
		return nil, nil
	})
}

func TestDescriptionComesFromRegisteredMethods(t *testing.T) {
	var registrar recordingRegistrar
	if err := RegisterService(&registrar, "inventory", method("reserve"), method("get_stock")); err != nil {
		t.Fatal(err)
	}
	describe := registrar.service.Operation(Operation).(nexus.Operation[nexus.NoValue, Description])
	for _, tenant := range []string{"tenant-a", "tenant-b"} {
		result, err := describe.Start(t.Context(), nil, nexus.StartOperationOptions{Header: nexus.Header{"tenant": tenant}})
		if err != nil {
			t.Fatal(err)
		}
		description := result.(*nexus.HandlerStartOperationResultSync[Description]).Value
		if err := description.Validate("inventory"); err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(description.Methods, []string{"get_stock", "reserve"}) {
			t.Fatalf("tenant %s description=%+v", tenant, description)
		}
		for _, name := range description.Methods {
			if registrar.service.Operation(name) == nil || description.OperationLabel(name) != name {
				t.Fatalf("advertised method %q was not registered", name)
			}
		}
		if description.OperationLabel("arbitrary-script-name") != UnknownOperation {
			t.Fatal("unregistered operation became a metric label")
		}
		description.Methods[0] = "mutated reply"
	}
}

func TestInvalidRegistrationsDoNotPublishAService(t *testing.T) {
	for _, operations := range [][]nexus.RegisterableOperation{
		nil,
		{nil},
		{method("")},
		{method(Operation)},
		{method("duplicate"), method("duplicate")},
		{method(strings.Repeat("x", 1001))},
	} {
		var registrar recordingRegistrar
		if err := RegisterService(&registrar, "inventory", operations...); err == nil {
			t.Fatal("invalid registration succeeded")
		}
		if registrar.service != nil {
			t.Fatal("invalid registration published a partial service")
		}
	}
}
