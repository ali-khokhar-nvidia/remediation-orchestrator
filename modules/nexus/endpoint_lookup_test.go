// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nexus

import (
	"errors"
	"testing"

	nexuspb "go.temporal.io/api/nexus/v1"
	"go.temporal.io/api/operatorservice/v1"
	"go.temporal.io/sdk/temporal"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestLookupEndpointResults(t *testing.T) {
	for _, tt := range []struct {
		name     string
		response *operatorservice.ListNexusEndpointsResponse
		missing  bool
	}{
		{name: "found", response: &operatorservice.ListNexusEndpointsResponse{Endpoints: []*nexuspb.Endpoint{{}}}},
		{name: "missing", response: &operatorservice.ListNexusEndpointsResponse{}, missing: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			operator := &endpointOperatorStub{response: tt.response}
			result, err := lookupEndpoint(t.Context(), operator, checkEndpointArgs{Endpoint: testEndpoint})
			if err != nil {
				t.Fatalf("lookupEndpoint() failed: %v", err)
			}
			if result == nil || result.Missing != tt.missing {
				t.Fatalf("lookupEndpoint() = %+v, want Missing=%v", result, tt.missing)
			}
			if operator.calls != 1 {
				t.Fatalf("endpoint lookups = %d, want 1", operator.calls)
			}
		})
	}
}

// Only authorization and unsupported-API errors should lose retry eligibility.
// Every other failure must retain its original identity and retry behavior.
func TestLookupEndpointErrors(t *testing.T) {
	tests := []struct {
		name         string
		cause        error
		nonRetryable bool
	}{
		{name: "plain error", cause: errors.New("transport interrupted")},
	}
	for _, code := range []codes.Code{
		codes.Canceled, codes.Unknown, codes.InvalidArgument, codes.DeadlineExceeded,
		codes.NotFound, codes.AlreadyExists, codes.PermissionDenied, codes.ResourceExhausted,
		codes.FailedPrecondition, codes.Aborted, codes.OutOfRange, codes.Unimplemented,
		codes.Internal, codes.Unavailable, codes.DataLoss, codes.Unauthenticated,
	} {
		tests = append(tests, struct {
			name         string
			cause        error
			nonRetryable bool
		}{
			name:         code.String(),
			cause:        status.Error(code, "endpoint lookup failed"),
			nonRetryable: code == codes.PermissionDenied || code == codes.Unimplemented,
		})
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			operator := &endpointOperatorStub{err: tt.cause}
			result, err := lookupEndpoint(t.Context(), operator, checkEndpointArgs{Endpoint: testEndpoint})
			if result != nil {
				t.Fatalf("lookupEndpoint() returned %+v on an error; want no result", result)
			}
			if !errors.Is(err, tt.cause) {
				t.Fatalf("lookupEndpoint() error = %v, want original cause %v", err, tt.cause)
			}
			if tt.nonRetryable {
				appErr, ok := errors.AsType[*temporal.ApplicationError](err)
				if !ok || !appErr.NonRetryable() || appErr.Type() != "NexusEndpointCheckFailed" {
					t.Fatalf("lookupEndpoint() error = %v, want non-retryable NexusEndpointCheckFailed", err)
				}
			} else if err != tt.cause {
				t.Fatalf("lookupEndpoint() error = %v, want unchanged error %v", err, tt.cause)
			}
			if operator.calls != 1 {
				t.Fatalf("endpoint lookups = %d, want 1", operator.calls)
			}
		})
	}
}
