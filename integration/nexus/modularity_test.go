// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nexus_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/moduleloader"
	"go.temporal.io/sdk/converter"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/nexus"
	"go.temporal.io/api/serviceerror"

	nexusrpc "github.com/nexus-rpc/sdk-go/nexus"
	"go.temporal.io/api/enums/v1"
	sdkworker "go.temporal.io/sdk/worker"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/nexusdiscovery"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/nexuslifecycle"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

func TestNonNexusTenantIsUnaffectedByNexusOutages(t *testing.T) {
	env := NewTestEnvironment(t, WithDynamicModuleLoading(), WithModuleConfig("testing", ""), WithModuleConfig("http", ""))
	plain := env.CreateTestTenant("ordinary")
	broken := env.CreateTestTenant("nexus-broken")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("ordinary")) }))
	t.Cleanup(server.Close)
	script := fmt.Sprintf(`def run():
    response = http.get(%q)
    testing.assert(response.status_code, 200)
    testing.assert(response.body, "ordinary")
    sleep("1ms")
register_workflow(run)
`, server.URL)
	ordinary := func(id, phase string) {
		name := "ordinary-" + phase + ".star"
		t.Helper()
		if err := env.AddScriptWithTenant(name, script, id); err != nil {
			t.Fatal(err)
		}
		run := env.RunWorkflow(name, "run", nil, WithTenantUUID(id))
		if err := run.Get(t.Context(), nil); err != nil {
			t.Fatalf("ordinary tenant %s: %v", id, err)
		}
		events := env.TemporalService.GetClient().GetWorkflowHistory(t.Context(), run.GetID(), run.GetRunID(), false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		var activity, timer bool
		for events.HasNext() {
			event, err := events.Next()
			if err != nil {
				t.Fatal(err)
			}
			if event.GetWorkflowTaskFailedEventAttributes() != nil || event.GetNexusOperationScheduledEventAttributes() != nil {
				t.Fatalf("Nexus affected ordinary history: %v", event)
			}
			if scheduled := event.GetActivityTaskScheduledEventAttributes(); scheduled != nil {
				if strings.HasPrefix(scheduled.ActivityType.GetName(), "nexus/") {
					t.Fatalf("ordinary workflow scheduled Nexus activity: %v", event)
				}
				if scheduled.ActivityType.GetName() == "http/get" {
					activity = true
				}
			}
			if started := event.GetTimerStartedEventAttributes(); started != nil && started.GetStartToFireTimeout().AsDuration() == time.Millisecond {
				timer = true
			}
		}
		if !activity || !timer {
			t.Fatalf("ordinary workflow did not exercise HTTP and timer: activity=%t timer=%t", activity, timer)
		}
	}
	ordinary(plain.String(), "initial")
	_, describeErr := env.TemporalService.GetClient().DescribeWorkflowExecution(t.Context(), nexus.DiscoveryWorkflowID, "")
	var absent *serviceerror.NotFound
	if !errors.As(describeErr, &absent) {
		t.Fatalf("a deployment without Nexus started discovery: %v", describeErr)
	}
	config, err := env.TenantManager.GetDynamicConfigSnapshot(t.Context(), plain.String())
	if err != nil {
		t.Fatal(err)
	}
	rt, err := env.RuntimeBuilder()(plain.String(), config.ConfigRef, config.ConfigTOML)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = rt.LoadScript(&scriptrt.Script{Name: "disabled.star", Contents: "value = nexus.call\n"}); err == nil {
		t.Fatal("a plain tenant acquired the Nexus namespace")
	}
	service := nexuslifecycle.Service{Endpoint: "missing-satellite", Name: "inventory"}
	env.upsertTestTenantWithConfig(broken, "nexus-broken", `[modules.nexus]
services=[{endpoint="missing-satellite",name="inventory"}]
`)
	if _, err := (nexuslifecycle.Store{Pool: env.Pool}).Apply(t.Context(), nexuslifecycle.Catalog{Revision: 1, Description: "outage", Services: []nexuslifecycle.Service{service}}, ""); err != nil {
		t.Fatal(err)
	}
	if err := env.AddScriptWithTenant("broken.star", `def run():
    result = nexus.call("missing-satellite", "inventory", "ping", maestro={"use_result":True})
    testing.assert(result.is_err(), True)
    if "misconfigured" not in result.error:
        fail(result.error)
register_workflow(run)
`, broken.String()); err != nil {
		t.Fatal(err)
	}
	if err := env.MaintainNexus(t.Context(), broken.String()); err != nil {
		t.Fatal(err)
	}
	run := env.RunWorkflow("broken.star", "run", nil, WithTenantUUID(broken.String()))
	if err := run.Get(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
	events := env.TemporalService.GetClient().GetWorkflowHistory(t.Context(), run.GetID(), run.GetRunID(), false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for events.HasNext() {
		event, err := events.Next()
		if err != nil {
			t.Fatal(err)
		}
		if event.GetWorkflowTaskFailedEventAttributes() != nil || event.GetNexusOperationScheduledEventAttributes() != nil {
			t.Fatalf("an undiscovered service reached Temporal scheduling: %v", event)
		}
	}
	// Stopping the coordinator must not affect a tenant without Nexus.
	if err := env.TemporalService.GetClient().TerminateWorkflow(t.Context(), nexus.DiscoveryWorkflowID, "", "simulate discovery outage"); err != nil {
		t.Fatal(err)
	}
	ordinary(plain.String(), "outage")
	ordinary(broken.String(), "nexus-enabled-outage")

	env.upsertTestTenantWithConfig(broken, "nexus-broken", "")
	nextConfig, nextErr := env.TenantManager.GetDynamicConfigSnapshot(t.Context(), broken.String())
	if nextErr != nil {
		t.Fatal(nextErr)
	}
	nextRuntime, nextErr := env.RuntimeBuilder()(broken.String(), nextConfig.ConfigRef, nextConfig.ConfigTOML)
	if nextErr != nil {
		t.Fatal(nextErr)
	}
	if _, nextErr = nextRuntime.LoadScript(&scriptrt.Script{Name: "disabled-again.star", Contents: "value = nexus.call\n"}); nextErr == nil {
		t.Fatal("removing Nexus retained its namespace")
	}
	ordinary(broken.String(), "opt-out")
}

func TestNexusResolvedConfigurationReachesDiscoveryAndCalls(t *testing.T) {
	env := NewTestEnvironment(t, WithDynamicModuleLoading())
	id := env.CreateTestTenant("placeholders")
	endpoint := serveNexus(t, env, "placeholder", func(w sdkworker.Worker) {
		if err := nexusdiscovery.RegisterService(w, "inventory", nexusrpc.NewSyncOperation("ping", func(context.Context, map[string]any, nexusrpc.StartOperationOptions) (string, error) {
			return "ok", nil
		})); err != nil {
			t.Fatal(err)
		}
	})
	t.Setenv("NRO_NEXUS_MODULE_ENDPOINT", endpoint)
	t.Setenv("NRO_NEXUS_MODULE_NAME", "inventory")
	env.upsertTestTenantWithConfig(id, "placeholders", `[modules.nexus]
services=[{endpoint="{env:NRO_NEXUS_MODULE_ENDPOINT}",name="{env:NRO_NEXUS_MODULE_NAME}"}]
`)
	service := nexuslifecycle.Service{Endpoint: endpoint, Name: "inventory"}
	if _, err := (nexuslifecycle.Store{Pool: env.Pool}).Apply(t.Context(), nexuslifecycle.Catalog{Revision: 1, Description: "placeholder", Services: []nexuslifecycle.Service{service}}, ""); err != nil {
		t.Fatal(err)
	}
	if _, err := env.WaitForNexusDiscovery(t.Context(), id.String(), endpoint, "inventory"); err != nil {
		t.Fatal(err)
	}
	if err := env.AddScriptWithTenant("placeholder.star", fmt.Sprintf("def run():\n    nexus.call(%q, \"inventory\", \"ping\")\nregister_workflow(run)\n", endpoint), id.String()); err != nil {
		t.Fatal(err)
	}
	if err := env.RunWorkflow("placeholder.star", "run", nil, WithTenantUUID(id.String())).Get(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
}

// TestNexusMaintenanceSharesAndRestartsDiscovery exercises ordinary tenant dispatch,
// including starting a fresh cache after the initiating tenant removes Nexus.
func TestNexusMaintenanceSharesAndRestartsDiscovery(t *testing.T) {
	env := NewTestEnvironment(t, WithDynamicModuleLoading())
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	a, b := env.CreateTestTenant("discovery-a"), env.CreateTestTenant("discovery-b")
	var describes atomic.Int32
	endpoint := serveNexus(t, env, "maintenance", func(w sdkworker.Worker) {
		service := nexusrpc.NewService("inventory")
		service.MustRegister(nexusrpc.NewSyncOperation(nexusdiscovery.Operation, func(context.Context, nexusrpc.NoValue, nexusrpc.StartOperationOptions) (nexusdiscovery.Description, error) {
			describes.Add(1)
			return nexusdiscovery.Description{ProtocolVersion: 1, Service: "inventory", Methods: []string{"ping"}}, nil
		}))
		w.RegisterNexusService(service)
	})
	cfg := fmt.Sprintf("[modules.nexus]\nservices=[{endpoint=%q,name=\"inventory\"}]\n", endpoint)
	env.upsertTestTenantWithConfig(a, "discovery-a", cfg)
	env.upsertTestTenantWithConfig(b, "discovery-b", cfg)
	tc := env.TemporalService.GetClient()
	wait := func(id string) string {
		t.Helper()
		if _, err := env.WaitForNexusDiscovery(ctx, id, endpoint, "inventory"); err != nil {
			t.Fatal(err)
		}
		desc, err := tc.DescribeWorkflowExecution(ctx, nexus.DiscoveryWorkflowID, "")
		if err != nil {
			t.Fatal(err)
		}
		return desc.WorkflowExecutionInfo.Execution.RunId
	}
	first := wait(a.String())
	if second := wait(b.String()); second != first || describes.Load() != 1 {
		t.Fatalf("discovery not shared: first=%s second=%s describes=%d", first, second, describes.Load())
	}
	env.upsertTestTenantWithConfig(a, "discovery-a", "")
	// Rediscovery must use ordinary activity dispatch and notice that the
	// initiating tenant no longer has a Nexus module. Maintenance can then
	// restart discovery from a tenant that still enables it.
	if err := tc.SignalWorkflow(ctx, nexus.DiscoveryWorkflowID, first, "flush", struct{}{}); err != nil {
		t.Fatal(err)
	}
	if err := tc.GetWorkflow(ctx, nexus.DiscoveryWorkflowID, first).Get(ctx, nil); err == nil || !strings.Contains(err.Error(), "DynamicActivityRouting") {
		t.Fatalf("discovery did not exit after its tenant removed Nexus: %v", err)
	}
	second := wait(b.String())
	if second == first || describes.Load() != 2 {
		t.Fatalf("discovery did not restart: run=%s describes=%d", second, describes.Load())
	}
	events := tc.GetWorkflowHistory(ctx, nexus.DiscoveryWorkflowID, second, false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	var loadedTenant string
	for events.HasNext() {
		event, err := events.Next()
		if err != nil {
			t.Fatal(err)
		}
		if event.GetWorkflowTaskFailedEventAttributes() != nil {
			t.Fatalf("discovery failed a workflow task: %v", event)
		}
		if scheduled := event.GetActivityTaskScheduledEventAttributes(); scheduled != nil && scheduled.ActivityType.Name == moduleloader.DynamicConfigActivityName {
			var input struct{ TenantID string }
			if err := converter.GetDefaultDataConverter().FromPayloads(scheduled.Input, &input); err != nil {
				t.Fatal(err)
			}
			loadedTenant = input.TenantID
		}
	}
	if loadedTenant != b.String() {
		t.Fatalf("discovery did not use ordinary tenant module loading: tenant=%q", loadedTenant)
	}
}
