// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package kubernetes

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
)

func TestDiagnosticLogFileActivityResultsExcludeContents(t *testing.T) {
	t.Parallel()
	const marker = "log-content-must-stay-out-of-history"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/log") {
			fmt.Fprint(w, marker)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, diagnosticLogPodJSON())
	}))
	defer server.Close()
	acts := &Activities{kubeConfigPath: writeTestKubeconfig(t, server.URL)}
	registry := scriptrt.NewFileSourceRegistry()
	for _, source := range (&Module{acts: acts}).FileSourceSpecs() {
		registry.Register(source.Name, source.Source)
	}
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.RegisterActivityWithOptions(acts.preparePodLogs, activity.RegisterOptions{Name: ModuleName + "/prepare_pod_logs"})
	env.RegisterActivityWithOptions(func(ctx context.Context, file *scriptrt.File) (int64, error) {
		reader, err := file.Open(scriptrt.WithFileSourceRegistry(ctx, registry))
		if err != nil {
			return 0, err
		}
		defer reader.Close()
		return io.Copy(io.Discard, reader)
	}, activity.RegisterOptions{Name: "consume_diagnostic_file"})
	results := 0
	env.SetOnActivityCompletedListener(func(_ *activity.Info, result converter.EncodedValue, activityErr error) {
		if activityErr != nil {
			t.Errorf("activity failed: %v", activityErr)
			return
		}
		var raw json.RawMessage
		if decodeErr := result.Get(&raw); decodeErr != nil {
			t.Errorf("decode recorded result: %v", decodeErr)
			return
		}
		if strings.Contains(string(raw), marker) {
			t.Error("log content entered an activity result")
		}
		results++
	})
	prepare := temporalutil.NewExecuteActivityFunc[readPodLogsArgs, scriptrt.File](ModuleName, "prepare_pod_logs", nil, temporalutil.DefaultFastTimeout)
	env.ExecuteWorkflow(func(ctx workflow.Context) (int64, error) {
		file, err := prepare(ctx, readPodLogsArgs{ClusterName: "test", Namespace: "default", PodName: "worker-pod", Container: "worker", MaxBytes: 1024}).Get(ctx)
		if err != nil {
			return 0, err
		}
		var size int64
		err = workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: temporalutil.DefaultFastTimeout.StartToClose}), "consume_diagnostic_file", file).Get(ctx, &size)
		return size, err
	})
	if workflowErr := env.GetWorkflowError(); workflowErr != nil {
		t.Fatal(workflowErr)
	}
	var size int64
	if resultErr := env.GetWorkflowResult(&size); resultErr != nil {
		t.Fatal(resultErr)
	}
	if size != int64(len(marker)) || results != 2 {
		t.Fatalf("consumed size %d; recorded results %d", size, results)
	}
}
