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
	"reflect"
	"strings"
	"sync/atomic"
	"testing"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

func TestResourceExportWorkflowKeepsContentsOutOfHistory(t *testing.T) {
	t.Parallel()
	const marker = "fixture-resource-content-must-not-enter-history"
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		kind, version := "Pod", "v1"
		if strings.Contains(r.URL.Path, "/daemonsets") {
			kind, version = "DaemonSet", "apps/v1"
		} else if strings.HasSuffix(r.URL.Path, "/events") {
			kind = "Event"
		} else if strings.Contains(r.URL.Path, "/nodes/") {
			kind = "Node"
		}
		object := map[string]any{"apiVersion": version, "kind": kind, "metadata": map[string]any{"name": "worker", "uid": "instance-1", "annotations": map[string]any{"example.test/data": marker + strings.Repeat("x", largeResourceFixtureBytes)}}}
		if strings.HasSuffix(r.URL.Path, "/pods") || strings.HasSuffix(r.URL.Path, "/daemonsets") || strings.HasSuffix(r.URL.Path, "/events") {
			json.NewEncoder(w).Encode(map[string]any{"apiVersion": version, "kind": kind + "List", "metadata": map[string]any{"resourceVersion": "42"}, "items": []any{object}})
		} else {
			json.NewEncoder(w).Encode(object)
		}
	}))
	defer server.Close()
	module := &Module{config: &ModuleConfig{ClusterNames: []string{"test"}}, acts: &Activities{kubeConfigPath: writeTestKubeconfig(t, server.URL)}}
	registry := scriptrt.NewFileSourceRegistry()
	for _, source := range module.FileSourceSpecs() {
		registry.Register(source.Name, source.Source)
	}
	runtime, session := nodeMutationScript(t, module, `
    return [
        kubernetes.export_pod(kubernetes.tenant_pod_handle("default", "worker")),
        kubernetes.export_node("test", "worker-1"),
        kubernetes.export_pods(namespace="default", node="worker-1", label_selector="app=worker"),
        kubernetes.export_daemonsets("agents", label_selector="app=agent"),
        kubernetes.export_pods(namespace="default"),
        kubernetes.export_pods(node="worker-1"),
        kubernetes.export_events(namespace="default", object_name="worker", object_kind="Pod", object_uid="instance-1"),
        kubernetes.export_events(object_kind="Node", object_uid="node-1"),
    ]
`)
	want := []resourceExportArgs{
		{ClusterName: "test", Resource: "pods", Namespace: "default", Name: "worker"},
		{ClusterName: "test", Resource: "nodes", Name: "worker-1"},
		{ClusterName: "test", Resource: "pods", Namespace: "default", NodeName: "worker-1", LabelSelector: "app=worker"},
		{ClusterName: "test", Resource: "daemonsets", Namespace: "agents", LabelSelector: "app=agent"},
		{ClusterName: "test", Resource: "pods", Namespace: "default"},
		{ClusterName: "test", Resource: "pods", NodeName: "worker-1"},
		{ClusterName: "test", Resource: "events", Namespace: "default", ObjectName: "worker", ObjectKind: "Pod", ObjectUID: "instance-1"},
		{ClusterName: "test", Resource: "events", ObjectKind: "Node", ObjectUID: "node-1"},
	}
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.RegisterActivityWithOptions(func(ctx context.Context, file *scriptrt.File) (int, error) {
		reader, err := file.Open(scriptrt.WithFileSourceRegistry(ctx, registry))
		if err != nil {
			return 0, err
		}
		defer reader.Close()
		contents, err := io.ReadAll(reader)
		if err != nil {
			return 0, err
		}
		if !json.Valid(contents) || !strings.Contains(string(contents), marker) || len(contents) <= largeResourceFixtureBytes {
			return 0, fmt.Errorf("export did not deliver the complete large resource")
		}
		return len(contents), nil
	}, activity.RegisterOptions{Name: "consume_resource_export"})
	completed := 0
	env.SetOnActivityStartedListener(func(_ *activity.Info, _ context.Context, args converter.EncodedValues) {
		var file scriptrt.File
		if err := args.Get(&file); err != nil {
			t.Errorf("decode activity input: %v", err)
			return
		}
		raw, err := json.Marshal(file)
		if err != nil {
			t.Errorf("encode File metadata: %v", err)
		}
		if strings.Contains(string(raw), marker) || len(raw) > 2048 {
			t.Error("resource contents entered recorded activity input")
		}
	})
	env.SetOnActivityCompletedListener(func(_ *activity.Info, result converter.EncodedValue, err error) {
		if err != nil {
			t.Errorf("File consumer failed: %v", err)
			return
		}
		var raw json.RawMessage
		if err := result.Get(&raw); err != nil {
			t.Errorf("decode activity output: %v", err)
		}
		if strings.Contains(string(raw), marker) {
			t.Error("resource contents entered recorded activity output")
		}
		completed++
	})
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		fn, err := session.GetGlobal("main")
		if err != nil {
			return err
		}
		handle, err := scriptrt.ExecuteFn(ctx, runtime, fn.(*starlark.Function), nil)
		if err != nil {
			return err
		}
		if calls.Load() != 0 {
			return fmt.Errorf("constructing export references performed Kubernetes reads")
		}
		values, ok := handle.Value().([]any)
		if !ok || len(values) != len(want) {
			return fmt.Errorf("unexpected export bindings result")
		}
		for i, value := range values {
			file, ok := value.(*scriptrt.File)
			if !ok || file.FileSource != resourceExportFileSourceName || !strings.HasSuffix(file.Name, ".json") {
				return fmt.Errorf("binding did not return a JSON resource File")
			}
			var args resourceExportArgs
			if err := json.Unmarshal([]byte(file.FileSourceInternalID), &args); err != nil {
				return err
			}
			if !reflect.DeepEqual(args, want[i]) {
				return fmt.Errorf("binding selection %#v, want %#v", args, want[i])
			}
			var size int
			if err := workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: temporalutil.DefaultFastTimeout.StartToClose}), "consume_resource_export", file).Get(ctx, &size); err != nil {
				return err
			}
		}
		return nil
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	if completed != len(want) || calls.Load() != int32(len(want)) {
		t.Errorf("completed %d activities, %d Kubernetes reads; want %d", completed, calls.Load(), len(want))
	}
}

func TestResourceExportBindingsRejectUnscopedCalls(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ name, call, message string }{
		{"Pods without filters", `kubernetes.export_pods()`, "Pod export requires a namespace or node"},
		{"Pods with labels only", `kubernetes.export_pods(label_selector="app=worker")`, "Pod export requires a namespace or node"},
		{"events without filters", `kubernetes.export_events()`, "event export requires a namespace or object_uid"},
		{"events with name and kind only", `kubernetes.export_events(object_name="worker", object_kind="Node")`, "event export requires a namespace or object_uid"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			module := &Module{config: &ModuleConfig{ClusterNames: []string{"test"}}}
			runtime, session := nodeMutationScript(t, module, "    "+tc.call)
			var suite testsuite.WorkflowTestSuite
			env := suite.NewTestWorkflowEnvironment()
			env.ExecuteWorkflow(func(ctx workflow.Context) error { return executeNodeMutationScript(ctx, runtime, session) })
			if err := env.GetWorkflowError(); err == nil || !strings.Contains(err.Error(), tc.message) {
				t.Errorf("expected scope rejection, got %v", err)
			}
		})
	}
}
