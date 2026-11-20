// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package kubernetes

import (
	"context"
	"testing"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
)

func TestDiagnosticStarlarkBindings(t *testing.T) {
	t.Parallel()
	var logReads []readPodLogsArgs
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.RegisterActivityWithOptions(func(_ context.Context, args readPodLogsArgs) (*scriptrt.File, error) {
		logReads = append(logReads, args)
		return scriptrt.NewFile("pod-logs.txt", podLogFileSourceName, "metadata-only"), nil
	}, activity.RegisterOptions{Name: ModuleName + "/prepare_pod_logs"})
	module := &Module{
		config:           &ModuleConfig{ClusterNames: []string{"test"}},
		preparePodLogsFn: temporalutil.NewExecuteActivityFunc[readPodLogsArgs, scriptrt.File](ModuleName, "prepare_pod_logs", nil, temporalutil.DefaultFastTimeout),
	}
	runtime, session := nodeMutationScript(t, module, `
    for name in ["get_pod", "list_pod_resources", "list_daemonsets", "list_events"]:
        if hasattr(kubernetes, name):
            fail("obsolete full-resource dict API remains: " + name)
    for name in ["list_pods", "describe_pod", "get_node"]:
        if not hasattr(kubernetes, name):
            fail("existing summary API is missing: " + name)
    handle = kubernetes.tenant_pod_handle("default", "worker-pod")
    logs = kubernetes.get_pod_logs(handle, "worker", previous=True, since_time="2026-01-01T00:00:00Z", tail_lines=20, max_bytes=4096, timestamps=False)
    if logs.name != "pod-logs.txt" or logs.file_source != "kubernetes-pod-logs":
        fail("log contract")
    kubernetes.get_pod_logs(handle, "worker")
`)
	env.ExecuteWorkflow(func(ctx workflow.Context) error { return executeNodeMutationScript(ctx, runtime, session) })
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	if len(logReads) != 2 {
		t.Fatalf("log calls %#v", logReads)
	}
	logs := logReads[0]
	if logs.ClusterName != "test" || logs.PodName != "worker-pod" || logs.Namespace != "default" || logs.Container != "worker" || !logs.Previous || logs.SinceTime != "2026-01-01T00:00:00Z" || logs.TailLines != 20 || logs.MaxBytes != 4096 || logs.Timestamps {
		t.Fatalf("log args %#v", logs)
	}
	if logReads[1].MaxBytes != 0 || logReads[1].Previous || logReads[1].TailLines != 0 || logReads[1].SinceTime != "" || !logReads[1].Timestamps {
		t.Fatalf("default log args %#v", logReads[1])
	}
}
