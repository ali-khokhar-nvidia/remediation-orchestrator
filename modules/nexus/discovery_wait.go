// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nexus

import (
	"context"
	"errors"
	"strings"
	"time"

	"go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/nexusdiscovery"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/nexuslifecycle"
)

func queryDiscovery(ctx context.Context, tc client.Client, in discoveryQuery) (discoveryReply, error) {
	var out discoveryReply
	for {
		value, err := tc.QueryWorkflowWithOptions(ctx, &client.QueryWorkflowWithOptionsRequest{WorkflowID: DiscoveryWorkflowID, QueryType: discoveryQueryName, Args: []any{in}, QueryRejectCondition: enums.QUERY_REJECT_CONDITION_NOT_OPEN})
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return out, ctxErr
			}
			// Dynamic dispatch loads tenant config before installing query handlers,
			// including after continue-as-new. Poll this initialization gap for all
			// callers; it does not mean a cached service has become undiscovered.
			var failed *serviceerror.QueryFailed
			if !errors.As(err, &failed) || !strings.HasPrefix(failed.Message, "unknown queryType "+discoveryQueryName+".") {
				return out, err
			}
			select {
			case <-ctx.Done():
				return out, ctx.Err()
			case <-time.After(10 * time.Millisecond):
				continue
			}
		}
		if value.QueryRejected != nil {
			if value.QueryRejected.Status == enums.WORKFLOW_EXECUTION_STATUS_FAILED {
				return out, errors.New("Nexus discovery workflow failed")
			}
			return out, serviceerror.NewNotFound("Nexus discovery workflow is not running")
		}

		err = value.QueryResult.Get(&out)
		return out, err
	}
}

// WaitForDiscovery waits for services registered by tenant maintenance.
// It observes shared discovery without starting it or registering services.
func WaitForDiscovery(ctx context.Context, tc client.Client, in nexusdiscovery.LookupRequest) (nexusdiscovery.ServiceDescription, error) {
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		out, err := queryDiscovery(ctx, tc, discoveryQuery{Service: nexuslifecycle.Service{Endpoint: in.Endpoint, Name: in.Service}})
		var missing *serviceerror.NotFound
		if err != nil && !errors.As(err, &missing) {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return nexusdiscovery.ServiceDescription{}, ctxErr
			}
			return nexusdiscovery.ServiceDescription{}, err
		}
		if err == nil && out.Result.Ready {
			return nexusdiscovery.ServiceDescription{Endpoint: in.Endpoint, Description: out.Result.Description}, nil
		}
		select {
		case <-ctx.Done():
			return nexusdiscovery.ServiceDescription{}, ctx.Err()
		case <-ticker.C:
		}
	}
}
