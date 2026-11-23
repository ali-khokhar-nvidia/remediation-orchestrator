// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nexuslifecycle

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

const (
	// ScheduleID is the logical ID of each tenant's reconciliation schedule.
	ScheduleID = "nexus_lifecycle_reconcile"
)

// AcquireArgs records the tenant and service requested by a workflow. Execution
// identifiers come from activity metadata so callers cannot select another run.
type AcquireArgs struct {
	Tenant  string
	Service Service
}

// AcquireResult is the empty successful dependency-admission result.
type AcquireResult struct{}

// Acquire is the admission activity implementation. Tenant mismatches and missing
// deployment service generations fail without retries; other store failures remain retryable.
func Acquire(ctx context.Context, s Store, in AcquireArgs) (*AcquireResult, error) {
	identity := tenantcontext.ExecutionTenantIdentityFromContext(ctx)
	if in.Tenant == "" || in.Tenant != identity.TenantUUID {
		return nil, temporal.NewNonRetryableApplicationError("Nexus dependency tenant does not match caller", "NexusTenantMismatch", nil)
	}
	info := activity.GetInfo(ctx)
	err := s.Acquire(ctx, in.Tenant, in.Service, Execution{Namespace: info.WorkflowNamespace, WorkflowID: info.WorkflowExecution.ID, RunID: info.WorkflowExecution.RunID})
	if errors.Is(err, ErrUnavailable) {
		return nil, temporal.NewNonRetryableApplicationError(err.Error(), "NexusDependencyUnavailable", err)
	}
	return &AcquireResult{}, err
}

// TemporalClient provides exact-run status and termination for reconciliation.
// The client must be bound to the namespace passed to Reconcile.
type TemporalClient interface {
	DescribeWorkflowExecution(context.Context, string, string) (*workflowservice.DescribeWorkflowExecutionResponse, error)
	TerminateWorkflow(context.Context, string, string, string, ...interface{}) error
}

// Reconcile processes only the specified tenant and Temporal namespace.
// It settles dependencies for closed runs even while their deployment
// services remain available. Running callers are terminated only for durable
// accepted retirements, using server-side termination even when a workflow task
// is permanently rejected.
// Discovery failures and service connectivity never trigger termination.
// It processes up to 1000 records, returning the number settled and any joined
// per-record errors; failed records remain eligible for a later attempt.
// Reconciliation already running can finish after tenant opt-out; it does not
// recheck current module configuration before each record.
func Reconcile(ctx context.Context, s Store, c TemporalClient, namespace, tenantUUID string) (int, error) {
	return reconcileBatch(ctx, s, c, namespace, tenantUUID, 1000)
}

func reconcileBatch(ctx context.Context, s Store, c TemporalClient, namespace, tenantUUID string, limit int) (int, error) {
	if tenantUUID == "" {
		return 0, fmt.Errorf("Nexus reconciliation requires a tenant identity")
	}
	pending, err := s.pending(ctx, namespace, tenantUUID, limit)
	if err != nil {
		return 0, err
	}
	count := 0
	var errs []error
	for _, p := range pending {
		if err := ctx.Err(); err != nil {
			return count, errors.Join(append(errs, err)...)
		}
		if err := s.checked(ctx, p); err != nil {
			errs = append(errs, err)
			continue
		}
		desc, err := c.DescribeWorkflowExecution(ctx, p.WorkflowID, p.RunID)
		if err == nil {
			if desc.GetWorkflowExecutionInfo() == nil {
				err = fmt.Errorf("empty workflow execution description")
			} else {
				switch desc.GetWorkflowExecutionInfo().GetStatus() {
				case enums.WORKFLOW_EXECUTION_STATUS_RUNNING, enums.WORKFLOW_EXECUTION_STATUS_PAUSED:
					if p.Reason == "" {
						continue
					}
					err = c.TerminateWorkflow(ctx, p.WorkflowID, p.RunID, p.Reason)
				case enums.WORKFLOW_EXECUTION_STATUS_COMPLETED, enums.WORKFLOW_EXECUTION_STATUS_FAILED, enums.WORKFLOW_EXECUTION_STATUS_CANCELED, enums.WORKFLOW_EXECUTION_STATUS_TERMINATED, enums.WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW, enums.WORKFLOW_EXECUTION_STATUS_TIMED_OUT:
				default:
					err = fmt.Errorf("unknown workflow execution status")
				}
			}
		}
		var missing *serviceerror.NotFound
		if err != nil && !errors.As(err, &missing) {
			errs = append(errs, fmt.Errorf("reconcile %s/%s: %w", p.WorkflowID, p.RunID, err))
			continue
		}
		if err := s.Settle(ctx, p); err != nil {
			errs = append(errs, err)
			continue
		}
		count++
	}
	return count, errors.Join(errs...)
}

// Register installs the tenant module's admission activity and returns its typed helper.
func Register(w worker.Worker, s Store) temporalutil.ExecuteActivityFunc[AcquireArgs, AcquireResult] {
	return temporalutil.RegisterActivity(w, "nexus", "acquire",
		func(ctx context.Context, in AcquireArgs) (*AcquireResult, error) { return Acquire(ctx, s, in) },
		temporalutil.Timeout{StartToClose: 10 * time.Second, ScheduleToClose: time.Minute},
		temporalutil.WithActivityRetryPolicy(nil))
}
