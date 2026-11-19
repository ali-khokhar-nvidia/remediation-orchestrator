// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"context"
	"fmt"
	"testing"
	"time"

	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/workflow"
	"golang.org/x/sync/errgroup"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

const coordinatorMemberTestWorkflowName = "integration-coordinator-member"

type coordinatorMemberTestWorkflowArgs struct {
	CoordinatorID           string
	ExpectedAcks            int
	MemberKey               string
	CoordinatorScriptName   string
	CoordinatorFunctionName string
	AckTimeout              time.Duration
	ProceedTimeout          time.Duration
}

func withCoordinatorMemberWorkflow() TestOption {
	return func(env *TestEnvironment) {
		env.Config.SetupEnvBeforeServerListenHook = func(env *TestEnvironment) {
			env.Maestro.Worker.RegisterWorkflow(coordinatorMemberTestWorkflowName, func(ctx workflow.Context, args coordinatorMemberTestWorkflowArgs) (*core.CoordinatorProceedSignal, error) {
				return env.Maestro.JoinCoordinator(ctx, args.CoordinatorID, args.ExpectedAcks, args.MemberKey,
					args.CoordinatorScriptName, args.CoordinatorFunctionName, args.AckTimeout, args.ProceedTimeout)
			})
		}
	}
}

// joinCoordinatorInParallel starts memberCount native workflows that each call JoinCoordinator on coordID
// (same expected_acks, optional coordinator Starlark). It returns nil only after every member workflow has
// finished successfully (quorum reached and each received coordinator-proceed).
func joinCoordinatorInParallel(env *TestEnvironment, coordID string, memberCount int, coordScript, coordFn string) error {
	ctx, cancel := context.WithTimeout(env.ctx, 60*time.Second)
	defer cancel()
	g, gctx := errgroup.WithContext(ctx)
	for i := range memberCount {
		i := i
		g.Go(func() error {
			run := env.RunDefaultTenantNativeWorkflow(coordinatorMemberTestWorkflowName, coordinatorMemberTestWorkflowArgs{
				CoordinatorID:           coordID,
				ExpectedAcks:            memberCount,
				MemberKey:               fmt.Sprintf("member-%d", i),
				CoordinatorScriptName:   coordScript,
				CoordinatorFunctionName: coordFn,
			})
			return run.Get(gctx, nil)
		})
	}
	return g.Wait()
}

func TestWorkflowCoordinatorJoinTwoMembers(t *testing.T) {
	env := NewTestEnvironment(t,
		WithMockDB(),
		WithModuleConfig("testing", ``),
		withCoordinatorMemberWorkflow(),
	)
	err := joinCoordinatorInParallel(env, fmt.Sprintf("it-coord-%d", time.Now().UnixNano()), 2, "", "")
	if err != nil {
		t.Fatalf("expected 2 members to join coordinator and receive proceed signal, got error: %v", err)
	}
}

func TestWorkflowCoordinatorAckTimeout(t *testing.T) {
	env := NewTestEnvironment(t,
		WithMockDB(),
		WithModuleConfig("testing", ``),
		withCoordinatorMemberWorkflow(),
	)
	coordID := fmt.Sprintf("it-coord-timeout-%d", time.Now().UnixNano())
	ctx, cancel := context.WithTimeout(env.ctx, 60*time.Second)
	defer cancel()

	// Expect 3 ACKs but only send 1, with a short ack timeout.
	// The coordinator should time out and proceed with the single member.
	run := env.RunDefaultTenantNativeWorkflow(coordinatorMemberTestWorkflowName, coordinatorMemberTestWorkflowArgs{
		CoordinatorID: coordID,
		ExpectedAcks:  3,
		MemberKey:     "only-member",
		AckTimeout:    2 * time.Second,
	})
	var result core.CoordinatorProceedSignal
	if err := run.Get(ctx, &result); err != nil {
		t.Fatalf("expected member to succeed after ack timeout, got error: %v", err)
	}
	if result.AckedCount != 1 {
		t.Errorf("expected acked_count=1, got %d", result.AckedCount)
	}
	if !result.TimedOut {
		t.Errorf("expected timed_out=true")
	}
}

func TestWorkflowCoordinatorJoinTwoMembersWithStarlark(t *testing.T) {
	const starlarkCoordinatorScript = `
def on_coordinator_event(event):
    """Runs for each workflow-coordinator phase (started, member_joined, quorum_reached, …).

    Args:
        event: dict[string:any], phase payload from the workflow coordinator.
    """
    # Proves coordinator Starlark ran: "started" runs once; "quorum_reached" runs after both members ack.
    if event["phase"] == "started":
        testing.assert(True, event["coordinator_workflow_id"] != "")
    if event["phase"] == "quorum_reached":
        testing.assert(len(event["members_ordered"]), 2)
    return None
`
	env := NewTestEnvironment(t,
		WithMockDB(),
		WithModuleConfig("testing", ``),
		WithScript("coordinator_events.star", starlarkCoordinatorScript),
		withCoordinatorMemberWorkflow(),
	)
	err := joinCoordinatorInParallel(env, fmt.Sprintf("it-coord-star-%d", time.Now().UnixNano()), 2,
		"coordinator_events.star", "on_coordinator_event")
	if err != nil {
		t.Fatalf("expected 2 members to join coordinator with Starlark script and receive proceed signal, got error: %v", err)
	}
}

func TestWorkflowCoordinatorUsesTenantRuntime(t *testing.T) {
	const scriptName = "tenant_coordinator.star"
	const script = `
def on_coordinator_event(event):
    """Validate the coordinator callback's tenant modules.

    Args:
        event: dict[string:any], coordinator phase payload.
    """
    testing.assert(True, hasattr(domains, "join_domain_coordinator"))
    if event["phase"] == "quorum_reached":
        testing.assert(2, len(event["members_ordered"]))

def member(member_key):
    """Join the tenant's coordinator and wait for its callback.

    Args:
        member_key: string, unique member identifier.
    """
    result = domains.join_domain_coordinator(
        "shared-domain", 2, member_key=member_key,
        coordinator_script_name="tenant_coordinator.star",
        coordinator_function_name="on_coordinator_event",
        proceed_timeout="20s",
    )
    testing.assert(False, result.timed_out)
    testing.assert(2, result.acked_count)

register_workflow(member)
`
	env := NewTestEnvironment(t,
		WithDynamicModuleLoading(),
		WithModuleConfig("testing", ``),
		WithModuleConfig("kubernetes", `
kube_config_path = "/tmp/unused-coordinator-kubeconfig"
sync_nodes_interval = "1h"
`),
	)
	if _, err := env.Runtime.LoadScript(&scriptrt.Script{Name: scriptName, Contents: script}); err == nil {
		t.Fatal("process runtime unexpectedly provides tenant modules")
	}
	var tenants []string
	for _, tenantName := range []string{"coordinator-a", "coordinator-b"} {
		tenantUUID := env.CreateTestTenant(tenantName).String()
		if err := env.AddScriptWithTenant(scriptName, script, tenantUUID); err != nil {
			t.Fatal(err)
		}
		tenants = append(tenants, tenantUUID)
	}
	var runs []client.WorkflowRun
	for _, member := range []string{"one", "two"} {
		for _, tenantUUID := range tenants {
			run := env.RunWorkflow(scriptName, "member", map[string]any{"member_key": member}, WithTenantUUID(tenantUUID))
			if run == nil {
				t.Fatal("member workflow was rejected")
			}
			runs = append(runs, run)
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	for _, run := range runs {
		if err := run.Get(ctx, nil); err != nil {
			t.Fatalf("member did not receive coordinator proceed: %v", err)
		}
	}
}
