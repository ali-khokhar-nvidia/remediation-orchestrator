// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nexusidentity

import (
	"testing"

	nexusrpc "github.com/nexus-rpc/sdk-go/nexus"
)

const tenantUUID = "6f1b9a1e-0000-4000-8000-000000000001"

// A handler distinguishes "the caller had no tenant id" from "the tenant id was
// empty", so empty values must not be sent at all.
func TestEmptyValuesAreNotSent(t *testing.T) {
	headers := nexusrpc.Header{}
	Write(headers, Caller{TenantUUID: tenantUUID})

	if _, ok := headers[KeyTenantID]; ok {
		t.Fatalf("expected no %s header when the tenant id is empty", KeyTenantID)
	}
	if got := Read(headers); got != (Caller{TenantUUID: tenantUUID}) {
		t.Fatalf("Read() = %+v, want only the tenant uuid", got)
	}
}

// Whatever a header already claims, Write leaves only the caller it was given:
// that is what keeps a forged identity from reaching a handler.
func TestWriteReplacesWhatWasThere(t *testing.T) {
	headers := nexusrpc.Header{KeyTenantID: "forged", KeyTenantUUID: "forged"}
	Write(headers, Caller{TenantUUID: tenantUUID})

	if got := Read(headers); got != (Caller{TenantUUID: tenantUUID}) {
		t.Fatalf("Read() = %+v, want the forged values gone", got)
	}
}
