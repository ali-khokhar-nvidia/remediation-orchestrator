// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runbooks

import (
	"context"
	"encoding/json"
	"reflect"
	"testing"
	"time"

	"github.com/neilotoole/slogt"
	"github.com/stretchr/testify/mock"
	"go.opentelemetry.io/otel/metric/noop"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/featureflags"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/metrics"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/ssh"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/shellquote"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker/workertest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

// Only registry and remote activities are substituted: device policy uses the real command
// dispatcher, host resolution, and SSH argument conversion.
func TestDeviceRealSSHBoundary(t *testing.T) {
	t.Parallel()
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	flags := featureflags.NewMockFeatureFlags(nil)
	w := workertest.NewRecordingWorker()
	nodes, err := noderegistry.NewModule(w, nil, metrics.NewModule(w, noop.NewMeterProvider(), "test", slogt.New(t)), nil, nil, nil, "", nil, workflowexec.NewTenantExecutor(workflowexec.ModeSingle))
	if err != nil {
		t.Fatal(err)
	}
	registry := func(context.Context, map[string]string) (map[string]any, error) { panic("registry mock not installed") }
	env.RegisterActivityWithOptions(registry, activity.RegisterOptions{Name: "noderegistry/get_node_by_id"})

	transport, err := ssh.NewModule(&ssh.ModuleConfig{User: "operator", AllowInsecureHostKey: true}, workertest.NewRecordingWorker(), nodes, flags, "test")
	if err != nil {
		t.Fatal(err)
	}
	dispatcher, err := command.NewModule(&command.ModuleConfig{ExecutionMethod: "ssh", DefaultTimeout: "30s"}, map[string]command.CommandExecutor{"ssh": transport}, flags)
	if err != nil {
		t.Fatal(err)
	}
	var trace []string
	calls := 0
	remote := func(context.Context, map[string]json.RawMessage) (map[string]any, error) {
		panic("activity mock not installed")
	}
	env.RegisterActivityWithOptions(remote, activity.RegisterOptions{Name: "ssh/bash"})
	env.OnActivity("noderegistry/get_node_by_id", mock.Anything, mock.Anything).Return(func(_ context.Context, args map[string]string) (map[string]any, error) {
		if args["DatacenterNodeID"] != "node-1" {
			t.Errorf("node lookup=%v", args)
		}
		return map[string]any{"DatacenterNode": &noderegistry.DatacenterNode{DatacenterNodeID: "node-1", Hostname: "host.example.test"}}, nil
	})
	env.OnActivity("ssh/bash", mock.Anything, mock.Anything).Return(func(_ context.Context, a map[string]json.RawMessage) (map[string]any, error) {
		calls++
		var host, script, handle string
		var timeout, grace time.Duration
		var descendants bool
		for key, target := range map[string]any{"host": &host, "script": &script, "execution_handle": &handle, "timeout": &timeout, "keep_descendants_alive": &descendants} {
			if err := json.Unmarshal(a[key], target); err != nil {
				t.Errorf("decode %s: %v", key, err)
			}
		}
		if raw := a["cancellation_grace_period"]; len(raw) > 0 {
			if err := json.Unmarshal(raw, &grace); err != nil {
				t.Error(err)
			}
		}
		if host != "host.example.test" || handle == "" || descendants {
			t.Errorf("SSH identity/cancellation host=%s handle=%s descendants=%v", host, handle, descendants)
		}
		switch calls {
		case 1:
			trace = append(trace, "gpu")
			if script != "sudo 'bash' '-c' "+shellquote.Quote(gpuResetScript(8, append(append([]string{}, gpuResetServiceOrder...), "operator"))) || timeout != 0 || grace != 5*time.Minute {
				t.Errorf("GPU script/timeout/cleanup differs: timeout=%v grace=%v", timeout, grace)
			}
		case 2:
			trace = append(trace, "journal")
			if script != "bash '-c' "+shellquote.Quote(mlxFirmwareJournalFilterScript) || timeout != 15*time.Minute || grace != 0 {
				t.Errorf("firmware script/timeout differs: timeout=%v grace=%v", timeout, grace)
			}
		default:
			t.Errorf("unexpected SSH call %d", calls)
		}
		return map[string]any{"exit_code": 0, "stdout": "", "stderr": ""}, nil
	})
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		m := &Module{
			command: dispatcher, ssh: transport,
			validateHostPresentImpl: func(workflow.Context, *Module, *validateHostPresentArgs) (*validateHostPresentResult, error) {
				trace = append(trace, "validate")
				return nil, nil
			},
			healthCheckImpl: func(workflow.Context, *Module, *HealthCheckArgs) (*HealthCheckResult, error) {
				trace = append(trace, "health")
				return &HealthCheckResult{Results: &ResultsReport{Result: "PASS"}}, nil
			},
			powerResetNodeImpl: func(workflow.Context, *Module, *PowerResetNodeArgs) (*PowerResetNodeResult, error) {
				trace = append(trace, "power")
				return nil, nil
			},
		}
		if _, err := GPUResetImpl(ctx, m, &GPUResetArgs{config: &ClusterConfig{GPUsPerNode: "8"}, nodeID: "node-1", additionalServices: []string{"operator"}}); err != nil {
			return err
		}
		result, err := triageMlxFwResetDirect(ctx, m, &TriageMlxFwResetArgs{config: &ClusterConfig{}, nodeID: "node-1"})
		if err == nil && !result.Success {
			t.Error("firmware false alarm did not confirm health")
		}
		return err
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	if want := []string{"gpu", "validate", "journal", "power", "health"}; !reflect.DeepEqual(trace, want) {
		t.Fatalf("trace=%v want=%v", trace, want)
	}
}
