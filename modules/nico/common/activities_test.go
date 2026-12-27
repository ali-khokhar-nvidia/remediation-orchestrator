// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package common_test

import (
	"errors"
	"fmt"
	"testing"

	"github.com/neilotoole/slogt"
	temporallog "go.temporal.io/sdk/log"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/nico/common"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/starvalue"
)

type callRequest struct {
	Message string
}

type callResponse struct {
	Message string
}

func TestActivityFunctionPreservesTypesArgumentsAndErrors(t *testing.T) {
	callError := errors.New("request failed")
	for _, test := range []struct {
		name         string
		request      *callRequest
		executeError error
		wantError    string
	}{
		{name: "success", request: &callRequest{Message: "hello"}},
		{name: "execution error", request: &callRequest{}, executeError: callError, wantError: callError.Error()},
		{name: "None request", wantError: "nico.test.call: request cannot be None"},
	} {
		t.Run(test.name, func(t *testing.T) {
			called := false
			function := common.NewActivityFunctionForStarlark("nico.test.call", &callRequest{}, &callResponse{},
				func(ctx workflow.Context, request *callRequest, hall string, retry starvalue.Value) (*callResponse, error) {
					called = true
					if ctx == nil || request != test.request || hall != "test-hall" || retry != starvalue.True {
						t.Errorf("callback arguments = %v, %v, %q, %v", ctx, request, hall, retry)
					}
					if test.executeError != nil {
						return nil, test.executeError
					}
					return &callResponse{Message: request.Message}, nil
				},
			)
			call, ok := function.(func(workflow.Context, *callRequest, string, starvalue.Value) (*callResponse, error))
			if !ok {
				t.Fatalf("function type = %T, want concrete request and response types", function)
			}

			var suite testsuite.WorkflowTestSuite
			suite.SetLogger(temporallog.NewStructuredLogger(slogt.New(t)))
			env := suite.NewTestWorkflowEnvironment()
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				response, err := call(ctx, test.request, "test-hall", starvalue.True)
				if test.wantError != "" {
					if err == nil || err.Error() != test.wantError || response != nil {
						return fmt.Errorf("result = %v, %v; want nil and %q", response, err, test.wantError)
					}
					if test.executeError != nil && !errors.Is(err, test.executeError) {
						t.Errorf("error identity changed: %v", err)
					}
				} else if err != nil || response == nil || response.Message != test.request.Message {
					return fmt.Errorf("result = %v, %v; want successful response", response, err)
				}
				return nil
			})
			if err := env.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}
			if called != (test.request != nil) {
				t.Errorf("callback called = %v", called)
			}
		})
	}
}
