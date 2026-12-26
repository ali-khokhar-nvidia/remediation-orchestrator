// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package kubernetes

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/BurntSushi/toml"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
)

func TestAnnotationWriteGuard(t *testing.T) {
	const denied = "example.com/retired-check"
	for _, tc := range []struct {
		name        string
		policy      []string
		annotations map[string]string
		wantDenied  bool
	}{
		{name: "unconfigured", annotations: map[string]string{denied: "new"}},
		{name: "nonempty", policy: []string{denied}, annotations: map[string]string{denied: "new"}, wantDenied: true},
		{name: "unchanged value", policy: []string{denied}, annotations: map[string]string{denied: "old"}, wantDenied: true},
		{name: "whitespace", policy: []string{denied}, annotations: map[string]string{denied: " "}, wantDenied: true},
		{name: "uppercase prefix", policy: []string{"EXAMPLE.com/retired-check"}, annotations: map[string]string{"EXAMPLE.com/retired-check": "new"}, wantDenied: true},
		{name: "matching preserves case", policy: []string{"EXAMPLE.com/retired-check"}, annotations: map[string]string{denied: "new"}},
		{name: "mixed request is atomic", policy: []string{denied}, annotations: map[string]string{denied: "new", "example.com/context": "note"}, wantDenied: true},
		{name: "clear", policy: []string{denied}, annotations: map[string]string{denied: ""}},
		{name: "unrelated update preserves existing annotation", policy: []string{denied}, annotations: map[string]string{"example.com/context": "note"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			original := &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": "v1", "kind": "Node",
				"metadata": map[string]any{
					"name": "worker-1", "uid": "node-uid", "resourceVersion": "7",
					"annotations": map[string]any{denied: "old", "example.com/keep": "keep"},
					"labels":      map[string]any{"keep": "value"},
					"finalizers":  []any{"example.com/keep"},
				},
			}}
			requests := 0
			var submitted *unstructured.Unstructured
			a := externalRemediationTestServer(t, func(w http.ResponseWriter, r *http.Request) {
				requests++
				w.Header().Set("Content-Type", "application/json")
				if r.URL.Path != "/alpha/api/v1/nodes/worker-1" {
					t.Errorf("unexpected request path %s", r.URL.Path)
				}
				switch r.Method {
				case http.MethodGet:
					if err := json.NewEncoder(w).Encode(original); err != nil {
						t.Error(err)
					}
				case http.MethodPut:
					submitted = &unstructured.Unstructured{}
					if err := json.NewDecoder(r.Body).Decode(submitted); err != nil {
						t.Error(err)
					}
					if err := json.NewEncoder(w).Encode(submitted); err != nil {
						t.Error(err)
					}
				default:
					t.Errorf("unexpected method %s", r.Method)
				}
			})
			a.deniedAnnotationKeys = tc.policy
			result, err := a.updateCRMetadata(t.Context(), updateCRMetadataArgs{
				ClusterName: "alpha", CRName: "worker-1",
				GVR:         &GVR{GroupVersionResource: schema.GroupVersionResource{Version: "v1", Resource: "nodes"}},
				Annotations: tc.annotations,
				Labels:      map[string]string{"new": "label"},
			})
			if tc.wantDenied {
				var appErr *temporal.ApplicationError
				if result != nil || !errors.As(err, &appErr) || !appErr.NonRetryable() || appErr.Type() != "KubernetesAnnotationWriteDenied" {
					t.Fatalf("result = %+v, error = %v; want non-retryable denial", result, err)
				}
				if requests != 0 {
					t.Fatalf("denied request made %d Kubernetes calls", requests)
				}
				return
			}
			if err != nil || result == nil || !result.Success || submitted == nil {
				t.Fatalf("result = %+v, error = %v, submitted = %+v", result, err, submitted)
			}
			want := original.DeepCopy()
			annotations := want.GetAnnotations()
			for k, v := range tc.annotations {
				annotations[k] = v
			}
			want.SetAnnotations(annotations)
			want.SetLabels(map[string]string{"keep": "value", "new": "label"})
			if !reflect.DeepEqual(submitted.Object, want.Object) {
				t.Fatalf("submitted object = %#v, want %#v", submitted.Object, want.Object)
			}
		})
	}
}

func TestAnnotationWriteGuardStopsLegacyActivityWithoutRetry(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	a := &Activities{deniedAnnotationKeys: []string{"example.com/retired-check"}}
	attempts, continued := 0, false
	env.RegisterActivityWithOptions(func(ctx context.Context, args updateCRMetadataArgs) (*updateCRMetadataResult, error) {
		attempts++
		return a.updateCRMetadata(ctx, args)
	}, activity.RegisterOptions{Name: "kubernetes/update_cr_metadata"})
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: time.Minute, RetryPolicy: &temporal.RetryPolicy{MaximumAttempts: 3}})
		// A previously scheduled payload has no policy field or expected UID.
		legacyArgs := map[string]any{"cluster_name": "alpha", "cr_name": "worker-1", "gvr": map[string]string{"Version": "v1", "Resource": "nodes"}, "annotations": map[string]string{"example.com/retired-check": "unhealthy"}}
		if err := workflow.ExecuteActivity(ctx, "kubernetes/update_cr_metadata", legacyArgs).Get(ctx, nil); err != nil {
			return err
		}
		continued = true
		return nil
	})
	if err := env.GetWorkflowError(); err == nil || !strings.Contains(err.Error(), "KubernetesAnnotationWriteDenied") {
		t.Fatalf("workflow error = %v, want annotation policy denial", err)
	}
	if attempts != 1 || continued {
		t.Fatalf("activity attempts = %d, continued = %v; want one attempt and a stopped caller", attempts, continued)
	}
}

func TestDeniedAnnotationKeysConfig(t *testing.T) {
	const key = "example.com/retired-check"
	var cfg ModuleConfig
	if _, err := toml.Decode("kube_config_path = '/unused'\nsync_nodes_interval = '5m'\ndenied_annotation_keys = ['"+key+"']", &cfg); err != nil {
		t.Fatal(err)
	}
	if err := cfg.Validate(); err != nil || !reflect.DeepEqual(cfg.DeniedAnnotationKeys, []string{key}) {
		t.Fatalf("config = %+v, validation = %v", cfg, err)
	}
	var formConfig ModuleConfig
	if err := json.Unmarshal([]byte(`{"denied_annotation_keys":["example.com/retired-check"]}`), &formConfig); err != nil || !reflect.DeepEqual(formConfig.DeniedAnnotationKeys, cfg.DeniedAnnotationKeys) {
		t.Fatalf("form config = %+v, error = %v", formConfig, err)
	}
	found := false
	for _, group := range cfg.ConfigDescriptor().FieldGroups {
		for _, row := range group.Rows {
			for _, field := range row.Fields {
				if field.JSONPath == "denied_annotation_keys" {
					found = true
					if field.Type != "text_list" || !strings.Contains(field.HelpText, "Empty values remain allowed") {
						t.Fatalf("form field = %+v", field)
					}
				}
			}
		}
	}
	if !found {
		t.Fatal("annotation policy is missing from onboarding form")
	}
	for _, valid := range []string{"EXAMPLE.com/retired-check", "example.com/Retired-Check"} {
		cfg.DeniedAnnotationKeys = []string{valid}
		if err := cfg.Validate(); err != nil {
			t.Errorf("Validate() rejected annotation key %q: %v", valid, err)
		}
		if !reflect.DeepEqual(cfg.DeniedAnnotationKeys, []string{valid}) {
			t.Errorf("Validate() changed annotation key %q to %v", valid, cfg.DeniedAnnotationKeys)
		}
	}
	for _, invalid := range []string{"", "contains space", "example.com/"} {
		cfg.DeniedAnnotationKeys = []string{invalid}
		if err := cfg.Validate(); err == nil {
			t.Errorf("Validate() accepted annotation key %q", invalid)
		}
	}
}

func TestAnnotationWriteGuardReturnsVisibleStarlarkError(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	a := &Activities{deniedAnnotationKeys: []string{"example.com/retired-check"}}
	env.RegisterActivityWithOptions(a.updateCRMetadata, activity.RegisterOptions{Name: "kubernetes/update_cr_metadata"})
	module := &Module{
		updateCRMetadataFn: temporalutil.NewExecuteActivityFunc[updateCRMetadataArgs, updateCRMetadataResult](ModuleName, "update_cr_metadata", nil, temporalutil.DefaultFastTimeout),
	}
	session := nodeMutationScript(t, module, `
    result = kubernetes.update_cr_metadata("alpha", "worker-1", kubernetes.gvr("", "v1", "nodes"), annotations={"example.com/retired-check": "unhealthy"}, maestro={"use_result": True})
    if not result.error or "KubernetesAnnotationWriteDenied" not in str(result.error):
        fail("annotation denial must remain visible to error-handling callers")
`)
	env.ExecuteWorkflow(func(ctx workflow.Context) error { return executeNodeMutationScript(ctx, session) })
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
}
