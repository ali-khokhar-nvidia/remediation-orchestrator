// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nexus

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/neilotoole/slogt"
	nexusrpc "github.com/nexus-rpc/sdk-go/nexus"
	"github.com/stretchr/testify/mock"
	"go.temporal.io/sdk/activity"
	temporallog "go.temporal.io/sdk/log"
	"go.temporal.io/sdk/testsuite"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/nexusdiscovery"
)

func TestDiscoveryRejectsMissingOrInaccessibleEndpoints(t *testing.T) {
	for _, inaccessible := range []bool{false, true} {
		t.Run(fmt.Sprint(inaccessible), func(t *testing.T) {
			var suite testsuite.WorkflowTestSuite
			env := suite.NewTestWorkflowEnvironment()
			env.RegisterActivityWithOptions(checkEndpoint, activity.RegisterOptions{Name: "nexus/check_endpoint"})
			if inaccessible {
				env.OnActivity("nexus/check_endpoint", mock.Anything, mock.Anything).Return((*checkEndpointResult)(nil), errors.New("operator unavailable"))
			} else {
				env.OnActivity("nexus/check_endpoint", mock.Anything, mock.Anything).Return(&checkEndpointResult{Missing: true}, nil)
			}
			env.ExecuteWorkflow(testModule.discoverService, "missing", "inventory")
			want := "does not exist"
			if inaccessible {
				want = "operator unavailable"
			}
			if err := env.GetWorkflowError(); err == nil || !strings.Contains(err.Error(), want) {
				t.Fatalf("discovery error=%v", err)
			}
			env.AssertExpectations(t)
		})
	}
}

func TestDiscoveryValidatesRepliesAndPropagatesServiceFailures(t *testing.T) {
	valid := nexusdiscovery.Description{ProtocolVersion: nexusdiscovery.ProtocolVersion, Service: "inventory", Methods: []string{"ping"}}
	for _, tc := range []struct {
		name        string
		description nexusdiscovery.Description
		failure     bool
		wantError   bool
	}{
		{name: "registered methods", description: valid},
		{name: "unreachable service", failure: true, wantError: true},
		{name: "invalid response", description: nexusdiscovery.Description{ProtocolVersion: 2, Service: "inventory", Methods: []string{"ping"}}, wantError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var suite testsuite.WorkflowTestSuite
			suite.SetLogger(temporallog.NewStructuredLogger(slogt.New(t)))
			env := suite.NewTestWorkflowEnvironment()
			service := nexusrpc.NewService("inventory")
			service.MustRegister(nexusrpc.NewSyncOperation(nexusdiscovery.Operation, func(context.Context, nexusrpc.NoValue, nexusrpc.StartOperationOptions) (nexusdiscovery.Description, error) {
				if tc.failure {
					return nexusdiscovery.Description{}, nexusrpc.NewHandlerErrorf(nexusrpc.HandlerErrorTypeNotFound, "service unavailable")
				}
				return tc.description, nil
			}))
			env.RegisterActivityWithOptions(checkEndpoint, activity.RegisterOptions{Name: "nexus/check_endpoint"})
			env.OnActivity("nexus/check_endpoint", mock.Anything, checkEndpointArgs{Endpoint: "modules"}).Return(&checkEndpointResult{}, nil)
			env.RegisterNexusService(service)
			env.ExecuteWorkflow(testModule.discoverService, "modules", "inventory")
			err := env.GetWorkflowError()
			if (err != nil) != tc.wantError {
				t.Fatalf("error=%v", err)
			}
			if !tc.wantError {
				var description nexusdiscovery.Description
				if err := env.GetWorkflowResult(&description); err != nil {
					t.Fatal(err)
				}
				if description.OperationLabel("ping") != "ping" {
					t.Fatalf("description=%+v", description)
				}
			}
		})
	}
}
