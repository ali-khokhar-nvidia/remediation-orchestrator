// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package kubernetes

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
	coreV1 "k8s.io/api/core/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metaV1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
)

func bulkTaintActivities(clientset kubernetes.Interface) *Activities {
	return &Activities{
		allowedClusterNames: newAllowedClusterNames([]string{"alpha"}),
		clientsetFactory: func(string) (kubernetes.Interface, error) {
			return clientset, nil
		},
	}
}

func executeBulkAddTaint(t *testing.T, a *Activities, args bulkAddTaintArgs) (*bulkAddTaintResult, error) {
	t.Helper()
	env := (&testsuite.WorkflowTestSuite{}).NewTestActivityEnvironment()
	env.RegisterActivity(a.bulkAddTaint)
	val, err := env.ExecuteActivity(a.bulkAddTaint, args)
	if err != nil {
		return nil, err
	}
	result := &bulkAddTaintResult{}
	if err := val.Get(result); err != nil {
		t.Fatalf("decode bulkAddTaint result: %v", err)
	}
	return result, nil
}

func TestSetNodeTaint(t *testing.T) {
	t.Parallel()

	fence := coreV1.Taint{Key: "screentest.dgxc.nvidia.com/role", Effect: coreV1.TaintEffectNoSchedule}
	other := coreV1.Taint{Key: "nvidia.com/gpu", Value: "present", Effect: coreV1.TaintEffectNoSchedule}

	tests := []struct {
		name        string
		taints      []coreV1.Taint
		wantTaints  []coreV1.Taint
		wantUpdates int
	}{
		{
			name:        "appends and keeps other taints",
			taints:      []coreV1.Taint{other},
			wantTaints:  []coreV1.Taint{other, fence},
			wantUpdates: 1,
		},
		{
			name:        "exact taint writes nothing",
			taints:      []coreV1.Taint{other, fence},
			wantTaints:  []coreV1.Taint{other, fence},
			wantUpdates: 0,
		},
		{
			name:        "same key with another value is replaced",
			taints:      []coreV1.Taint{{Key: fence.Key, Value: "stale", Effect: fence.Effect}},
			wantTaints:  []coreV1.Taint{fence},
			wantUpdates: 1,
		},
		{
			name: "same key with another effect is replaced, one key is one fence",
			taints: []coreV1.Taint{
				{Key: fence.Key, Effect: coreV1.TaintEffectNoExecute},
				fence,
			},
			wantTaints:  []coreV1.Taint{fence},
			wantUpdates: 1,
		},
	}
	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			clientset := fake.NewSimpleClientset(&coreV1.Node{
				ObjectMeta: metaV1.ObjectMeta{Name: "worker-1"},
				Spec:       coreV1.NodeSpec{Taints: tt.taints},
			})
			updates := 0
			clientset.PrependReactor("update", "nodes", func(_ clienttesting.Action) (bool, runtime.Object, error) {
				updates++
				return false, nil, nil
			})

			if err := setNodeTaint(context.Background(), clientset, "worker-1", fence); err != nil {
				t.Fatalf("setNodeTaint() error = %v", err)
			}

			node, err := clientset.CoreV1().Nodes().Get(context.Background(), "worker-1", metaV1.GetOptions{})
			if err != nil {
				t.Fatalf("get updated node: %v", err)
			}
			if !slices.Equal(node.Spec.Taints, tt.wantTaints) {
				t.Fatalf("node taints = %+v, want %+v", node.Spec.Taints, tt.wantTaints)
			}
			if updates != tt.wantUpdates {
				t.Fatalf("updates = %d, want %d", updates, tt.wantUpdates)
			}
		})
	}
}

func TestBulkAddTaint(t *testing.T) {
	t.Parallel()

	fenceKey := "screentest.dgxc.nvidia.com/role"
	clientset := fake.NewSimpleClientset(
		&coreV1.Node{ObjectMeta: metaV1.ObjectMeta{Name: "worker-1"}},
		&coreV1.Node{ObjectMeta: metaV1.ObjectMeta{Name: "worker-2"}},
		&coreV1.Node{ObjectMeta: metaV1.ObjectMeta{Name: "worker-3"}},
	)
	activities := bulkTaintActivities(clientset)
	// worker-1 appears twice to cover the dedupe path end to end.
	args := bulkAddTaintArgs{
		ClusterName: "alpha",
		Nodes:       []string{"worker-1", "worker-2", "worker-3", "missing", "worker-1"},
		Key:         fenceKey,
		Effect:      "NoSchedule",
	}

	assertFenced := func(t *testing.T) {
		t.Helper()
		for _, name := range []string{"worker-1", "worker-2", "worker-3"} {
			node, err := clientset.CoreV1().Nodes().Get(context.Background(), name, metaV1.GetOptions{})
			if err != nil {
				t.Fatalf("get node %s: %v", name, err)
			}
			want := []coreV1.Taint{{Key: fenceKey, Effect: coreV1.TaintEffectNoSchedule}}
			if !slices.Equal(node.Spec.Taints, want) {
				t.Fatalf("node %s taints = %+v, want %+v", name, node.Spec.Taints, want)
			}
		}
	}

	// Fail-forward: the missing node fails alone, the others are tainted.
	result, err := executeBulkAddTaint(t, activities, args)
	if err != nil {
		t.Fatalf("bulkAddTaint() error = %v", err)
	}
	if len(result.Failures) != 1 || !strings.Contains(result.Failures["missing"], "not found") {
		t.Fatalf("failures = %v, want only a not-found entry for %q", result.Failures, "missing")
	}
	assertFenced(t)

	// Idempotent: the rerun changes nothing and fails the same node.
	result, err = executeBulkAddTaint(t, activities, args)
	if err != nil {
		t.Fatalf("bulkAddTaint() rerun error = %v", err)
	}
	if len(result.Failures) != 1 {
		t.Fatalf("rerun failures = %v, want only the missing node", result.Failures)
	}
	assertFenced(t)
}

func TestBulkAddTaintRejectsInvalidInput(t *testing.T) {
	t.Parallel()

	tooMany := make([]string, maxBulkNodes+1)
	for i := range tooMany {
		tooMany[i] = "worker"
	}

	tests := []struct {
		name    string
		args    bulkAddTaintArgs
		wantErr string
	}{
		{
			name:    "empty nodes rejected",
			args:    bulkAddTaintArgs{Key: "k", Effect: "NoSchedule"},
			wantErr: "nodes are required",
		},
		{
			name:    "too many nodes rejected",
			args:    bulkAddTaintArgs{Nodes: tooMany, Key: "k", Effect: "NoSchedule"},
			wantErr: "too many nodes",
		},
		{
			name:    "empty node name rejected",
			args:    bulkAddTaintArgs{Nodes: []string{"worker-1", ""}, Key: "k", Effect: "NoSchedule"},
			wantErr: "node names must not be empty",
		},
		{
			name:    "empty key rejected",
			args:    bulkAddTaintArgs{Nodes: []string{"worker-1"}, Effect: "NoSchedule"},
			wantErr: "taint key is required",
		},
		{
			name:    "invalid effect rejected",
			args:    bulkAddTaintArgs{Nodes: []string{"worker-1"}, Key: "k", Effect: "Sometimes"},
			wantErr: "invalid taint effect",
		},
		{
			name:    "malformed key rejected",
			args:    bulkAddTaintArgs{Nodes: []string{"worker-1"}, Key: "bad key!", Effect: "NoSchedule"},
			wantErr: "invalid taint key",
		},
		{
			name:    "malformed value rejected",
			args:    bulkAddTaintArgs{Nodes: []string{"worker-1"}, Key: "k", Value: "bad value!", Effect: "NoSchedule"},
			wantErr: "invalid taint value",
		},
	}
	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			activities := bulkTaintActivities(fake.NewSimpleClientset())
			_, err := executeBulkAddTaint(t, activities, tt.args)
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("bulkAddTaint() error = %v, want error containing %q", err, tt.wantErr)
			}
		})
	}
}

func TestTruncateFailureReason(t *testing.T) {
	t.Parallel()

	short := `nodes "missing" not found`
	if got := truncateFailureReason(short); got != short {
		t.Fatalf("truncateFailureReason(short) = %q, want unchanged", got)
	}

	long := strings.Repeat("x", 2*maxFailureReasonBytes)
	got := truncateFailureReason(long)
	if !strings.HasSuffix(got, " [truncated]") {
		t.Fatalf("truncateFailureReason(long) = %q, want a truncation marker", got)
	}
	if want := maxFailureReasonBytes + len(" [truncated]"); len(got) != want {
		t.Fatalf("len = %d, want %d", len(got), want)
	}
}

func TestForEachNodeConcurrently(t *testing.T) {
	t.Parallel()

	plainFailMsg := func(node string, err error) string {
		return fmt.Sprintf("op failed on %q: %v", node, err)
	}

	t.Run("retries a conflict and the predicate sees the raw error", func(t *testing.T) {
		t.Parallel()
		var mu sync.Mutex
		calls := 0
		failures, err := forEachNodeConcurrently(context.Background(), []string{"worker-1"}, "tainted",
			func(string) error {
				mu.Lock()
				defer mu.Unlock()
				calls++
				if calls == 1 {
					return k8serrors.NewConflict(schema.GroupResource{Resource: "nodes"}, "worker-1", errors.New("stale read"))
				}
				return nil
			}, plainFailMsg)
		if err != nil || len(failures) != 0 || calls != 2 {
			t.Fatalf("forEachNodeConcurrently() = %v, %v after %d calls, want success after a retry", failures, err, calls)
		}
	})

	t.Run("cancelled context returns the context error, no fabricated failures", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		calls := 0
		failures, err := forEachNodeConcurrently(ctx, []string{"worker-1", "worker-2"}, "tainted",
			func(string) error {
				calls++
				return nil
			}, plainFailMsg)
		if !errors.Is(err, context.Canceled) || failures != nil || calls != 0 {
			t.Fatalf("forEachNodeConcurrently() = %v, %v after %d calls, want nil map and context.Canceled", failures, err, calls)
		}
	})

	t.Run("runs every node while holding the concurrency bound", func(t *testing.T) {
		t.Parallel()
		nodes := make([]string, 3*bulkNodeConcurrency)
		for i := range nodes {
			nodes[i] = fmt.Sprintf("worker-%d", i)
		}
		var mu sync.Mutex
		inFlight, calls := 0, 0
		boundHeld := true
		failures, err := forEachNodeConcurrently(context.Background(), nodes, "tainted",
			func(string) error {
				mu.Lock()
				inFlight++
				calls++
				if inFlight > bulkNodeConcurrency {
					boundHeld = false
				}
				mu.Unlock()
				mu.Lock()
				inFlight--
				mu.Unlock()
				return nil
			}, plainFailMsg)
		if err != nil || len(failures) != 0 {
			t.Fatalf("forEachNodeConcurrently() = %v, %v, want full success", failures, err)
		}
		if calls != len(nodes) || !boundHeld {
			t.Fatalf("calls = %d (want %d), bound held = %v", calls, len(nodes), boundHeld)
		}
	})

	t.Run("long failure messages are truncated", func(t *testing.T) {
		t.Parallel()
		opErr := errors.New("boom")
		failures, err := forEachNodeConcurrently(context.Background(), []string{"worker-1"}, "tainted",
			func(string) error { return opErr },
			func(string, error) string { return strings.Repeat("x", 2*maxFailureReasonBytes) })
		if err != nil {
			t.Fatalf("forEachNodeConcurrently() error = %v", err)
		}
		want := maxFailureReasonBytes + len(" [truncated]")
		if got := failures["worker-1"]; len(got) != want {
			t.Fatalf("failure length = %d, want %d", len(got), want)
		}
	})
}

func TestRetryTransient(t *testing.T) {
	t.Parallel()

	t.Run("conflicts are retried", func(t *testing.T) {
		t.Parallel()
		calls := 0
		err := retryTransient(func() error {
			calls++
			if calls == 1 {
				return k8serrors.NewConflict(schema.GroupResource{Resource: "nodes"}, "worker-1", errors.New("stale read"))
			}
			return nil
		})
		if err != nil || calls != 2 {
			t.Fatalf("retryTransient() error = %v after %d calls, want nil after 2", err, calls)
		}
	})

	t.Run("context cancellation is never retried", func(t *testing.T) {
		t.Parallel()
		calls := 0
		err := retryTransient(func() error {
			calls++
			return context.Canceled
		})
		if !errors.Is(err, context.Canceled) || calls != 1 {
			t.Fatalf("retryTransient() error = %v after %d calls, want context.Canceled after 1", err, calls)
		}
	})

	t.Run("forbidden fails immediately", func(t *testing.T) {
		t.Parallel()
		calls := 0
		forbidden := k8serrors.NewForbidden(schema.GroupResource{Resource: "nodes"}, "worker-1", errors.New("denied"))
		err := retryTransient(func() error {
			calls++
			return forbidden
		})
		if !errors.Is(err, forbidden) || calls != 1 {
			t.Fatalf("retryTransient() error = %v after %d calls, want the forbidden error after 1", err, calls)
		}
	})
}

func TestBulkAddTaintStarlarkBinding(t *testing.T) {
	t.Parallel()

	gotArgs := make([]bulkAddTaintArgs, 0)

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.RegisterActivityWithOptions(
		func(_ context.Context, args bulkAddTaintArgs) (*bulkAddTaintResult, error) {
			gotArgs = append(gotArgs, args)
			failures := map[string]string{}
			if slices.Contains(args.Nodes, "missing") {
				failures["missing"] = "nodes \"missing\" not found"
			}
			return &bulkAddTaintResult{Failures: failures}, nil
		},
		activity.RegisterOptions{Name: ModuleName + "/bulk_add_taint"},
	)

	module := &Module{
		config: &ModuleConfig{ClusterNames: []string{"cluster-a"}},
		bulkAddTaintFn: temporalutil.NewExecuteActivityFunc[bulkAddTaintArgs, bulkAddTaintResult](
			ModuleName, "bulk_add_taint", nil, temporalutil.DefaultFastTimeout,
		),
	}
	session := nodeMutationScript(t, module, `
    result = kubernetes.bulk_add_taint(["worker-1", "worker-2"], "screentest.dgxc.nvidia.com/role")
    if len(result.failures) != 0:
        fail("expected no failures, got " + str(result.failures))
    result = kubernetes.bulk_add_taint(["missing"], "screentest.dgxc.nvidia.com/role", value="v", effect="NoExecute")
    if result.failures["missing"] != 'nodes "missing" not found':
        fail("expected the missing node's failure, got " + str(result.failures))
`)

	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		return executeNodeMutationScript(ctx, session)
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("bulk add taint workflow error = %v", err)
	}

	want := []bulkAddTaintArgs{
		{ClusterName: "cluster-a", Nodes: []string{"worker-1", "worker-2"}, Key: "screentest.dgxc.nvidia.com/role", Value: "", Effect: "NoSchedule"},
		{ClusterName: "cluster-a", Nodes: []string{"missing"}, Key: "screentest.dgxc.nvidia.com/role", Value: "v", Effect: "NoExecute"},
	}
	if len(gotArgs) != len(want) {
		t.Fatalf("bulk add taint args = %#v, want %#v", gotArgs, want)
	}
	for i := range want {
		if !slices.Equal(gotArgs[i].Nodes, want[i].Nodes) || gotArgs[i].Key != want[i].Key ||
			gotArgs[i].Value != want[i].Value || gotArgs[i].Effect != want[i].Effect {
			t.Fatalf("bulk add taint args[%d] = %#v, want %#v", i, gotArgs[i], want[i])
		}
	}
}

func executeBulkRemoveTaint(t *testing.T, a *Activities, args bulkRemoveTaintArgs) (*bulkRemoveTaintResult, error) {
	t.Helper()
	env := (&testsuite.WorkflowTestSuite{}).NewTestActivityEnvironment()
	env.RegisterActivity(a.bulkRemoveTaint)
	val, err := env.ExecuteActivity(a.bulkRemoveTaint, args)
	if err != nil {
		return nil, err
	}
	result := &bulkRemoveTaintResult{}
	if err := val.Get(result); err != nil {
		t.Fatalf("decode bulkRemoveTaint result: %v", err)
	}
	return result, nil
}

func TestRemoveNodeTaint(t *testing.T) {
	t.Parallel()

	fence := coreV1.Taint{Key: "screentest.dgxc.nvidia.com/role", Effect: coreV1.TaintEffectNoSchedule}
	other := coreV1.Taint{Key: "nvidia.com/gpu", Value: "present", Effect: coreV1.TaintEffectNoSchedule}

	tests := []struct {
		name        string
		taints      []coreV1.Taint
		wantTaints  []coreV1.Taint
		wantUpdates int
	}{
		{
			name:        "removes the key and keeps other taints",
			taints:      []coreV1.Taint{other, fence},
			wantTaints:  []coreV1.Taint{other},
			wantUpdates: 1,
		},
		{
			name: "removes every taint under the key regardless of effect",
			taints: []coreV1.Taint{
				fence,
				{Key: fence.Key, Effect: coreV1.TaintEffectNoExecute},
				other,
			},
			wantTaints:  []coreV1.Taint{other},
			wantUpdates: 1,
		},
		{
			name:        "absent key writes nothing",
			taints:      []coreV1.Taint{other},
			wantTaints:  []coreV1.Taint{other},
			wantUpdates: 0,
		},
	}
	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			clientset := fake.NewSimpleClientset(&coreV1.Node{
				ObjectMeta: metaV1.ObjectMeta{Name: "worker-1"},
				Spec:       coreV1.NodeSpec{Taints: tt.taints},
			})
			updates := 0
			clientset.PrependReactor("update", "nodes", func(_ clienttesting.Action) (bool, runtime.Object, error) {
				updates++
				return false, nil, nil
			})

			if err := removeNodeTaint(context.Background(), clientset, "worker-1", fence.Key); err != nil {
				t.Fatalf("removeNodeTaint() error = %v", err)
			}

			node, err := clientset.CoreV1().Nodes().Get(context.Background(), "worker-1", metaV1.GetOptions{})
			if err != nil {
				t.Fatalf("get updated node: %v", err)
			}
			if !slices.Equal(node.Spec.Taints, tt.wantTaints) {
				t.Errorf("node taints = %+v, want %+v", node.Spec.Taints, tt.wantTaints)
			}
			if updates != tt.wantUpdates {
				t.Errorf("update calls = %d, want %d", updates, tt.wantUpdates)
			}
		})
	}
}

func TestBulkRemoveTaint(t *testing.T) {
	t.Parallel()

	fence := coreV1.Taint{Key: "screentest.dgxc.nvidia.com/role", Effect: coreV1.TaintEffectNoSchedule}
	other := coreV1.Taint{Key: "nvidia.com/gpu", Value: "present", Effect: coreV1.TaintEffectNoExecute}

	clientset := fake.NewSimpleClientset(
		&coreV1.Node{
			ObjectMeta: metaV1.ObjectMeta{Name: "worker-1"},
			Spec:       coreV1.NodeSpec{Taints: []coreV1.Taint{fence, other}},
		},
		&coreV1.Node{
			ObjectMeta: metaV1.ObjectMeta{Name: "worker-2"},
			Spec:       coreV1.NodeSpec{Taints: []coreV1.Taint{fence}},
		},
	)

	// Duplicates collapse to one write per node, a missing node fails
	// forward, and the other nodes still succeed.
	result, err := executeBulkRemoveTaint(t, bulkTaintActivities(clientset), bulkRemoveTaintArgs{
		ClusterName: "alpha",
		Nodes:       []string{"worker-1", "worker-1", "missing", "worker-2"},
		Key:         fence.Key,
	})
	if err != nil {
		t.Fatalf("bulkRemoveTaint() error = %v", err)
	}
	if len(result.Failures) != 1 || !strings.Contains(result.Failures["missing"], "not found") {
		t.Fatalf("failures = %v, want only the missing node", result.Failures)
	}

	node, err := clientset.CoreV1().Nodes().Get(context.Background(), "worker-1", metaV1.GetOptions{})
	if err != nil {
		t.Fatalf("get updated node: %v", err)
	}
	if !slices.Equal(node.Spec.Taints, []coreV1.Taint{other}) {
		t.Errorf("worker-1 taints = %+v, want only the unrelated taint", node.Spec.Taints)
	}
	node, err = clientset.CoreV1().Nodes().Get(context.Background(), "worker-2", metaV1.GetOptions{})
	if err != nil {
		t.Fatalf("get updated node: %v", err)
	}
	if len(node.Spec.Taints) != 0 {
		t.Errorf("worker-2 taints = %+v, want none", node.Spec.Taints)
	}
}

func TestBulkRemoveTaintRejectsInvalidInput(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		args    bulkRemoveTaintArgs
		wantErr string
	}{
		{
			name:    "empty node list",
			args:    bulkRemoveTaintArgs{ClusterName: "alpha", Key: "k"},
			wantErr: "nodes are required",
		},
		{
			name:    "empty node name",
			args:    bulkRemoveTaintArgs{ClusterName: "alpha", Nodes: []string{"worker-1", ""}, Key: "k"},
			wantErr: "node names must not be empty",
		},
		{
			name:    "empty taint key",
			args:    bulkRemoveTaintArgs{ClusterName: "alpha", Nodes: []string{"worker-1"}},
			wantErr: "taint key is required",
		},
		{
			name:    "malformed taint key",
			args:    bulkRemoveTaintArgs{ClusterName: "alpha", Nodes: []string{"worker-1"}, Key: "bad key!"},
			wantErr: "invalid taint key",
		},
		{
			name: "too many nodes",
			args: bulkRemoveTaintArgs{
				ClusterName: "alpha",
				Nodes:       make([]string, maxBulkNodes+1),
				Key:         "k",
			},
			wantErr: "too many nodes",
		},
	}
	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, err := executeBulkRemoveTaint(t, bulkTaintActivities(fake.NewSimpleClientset()), tt.args)
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("bulkRemoveTaint() error = %v, want error containing %q", err, tt.wantErr)
			}
			var applicationErr *temporal.ApplicationError
			if !errors.As(err, &applicationErr) || !applicationErr.NonRetryable() {
				t.Fatalf("bulkRemoveTaint() error = %v, want non-retryable application error", err)
			}
		})
	}
}

func TestBulkRemoveTaintStarlarkBinding(t *testing.T) {
	t.Parallel()

	gotArgs := make([]bulkRemoveTaintArgs, 0)

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.RegisterActivityWithOptions(
		func(_ context.Context, args bulkRemoveTaintArgs) (*bulkRemoveTaintResult, error) {
			gotArgs = append(gotArgs, args)
			failures := map[string]string{}
			if slices.Contains(args.Nodes, "missing") {
				failures["missing"] = "nodes \"missing\" not found"
			}
			return &bulkRemoveTaintResult{Failures: failures}, nil
		},
		activity.RegisterOptions{Name: ModuleName + "/bulk_remove_taint"},
	)

	module := &Module{
		config: &ModuleConfig{ClusterNames: []string{"cluster-a"}},
		bulkRemoveTaintFn: temporalutil.NewExecuteActivityFunc[bulkRemoveTaintArgs, bulkRemoveTaintResult](
			ModuleName, "bulk_remove_taint", nil, temporalutil.DefaultFastTimeout,
		),
	}
	session := nodeMutationScript(t, module, `
    result = kubernetes.bulk_remove_taint(["worker-1", "worker-2"], "screentest.dgxc.nvidia.com/role")
    if len(result.failures) != 0:
        fail("expected no failures, got " + str(result.failures))
    result = kubernetes.bulk_remove_taint(["missing"], "screentest.dgxc.nvidia.com/role")
    if result.failures["missing"] != 'nodes "missing" not found':
        fail("expected the missing node's failure, got " + str(result.failures))
`)

	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		return executeNodeMutationScript(ctx, session)
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("bulk remove taint workflow error = %v", err)
	}

	want := []bulkRemoveTaintArgs{
		{ClusterName: "cluster-a", Nodes: []string{"worker-1", "worker-2"}, Key: "screentest.dgxc.nvidia.com/role"},
		{ClusterName: "cluster-a", Nodes: []string{"missing"}, Key: "screentest.dgxc.nvidia.com/role"},
	}
	if len(gotArgs) != len(want) {
		t.Fatalf("bulk remove taint args = %#v, want %#v", gotArgs, want)
	}
	for i := range want {
		if gotArgs[i].ClusterName != want[i].ClusterName || !slices.Equal(gotArgs[i].Nodes, want[i].Nodes) || gotArgs[i].Key != want[i].Key {
			t.Fatalf("bulk remove taint args[%d] = %#v, want %#v", i, gotArgs[i], want[i])
		}
	}
}

func executeBulkRemoveNodeLabels(t *testing.T, a *Activities, args bulkRemoveNodeLabelsArgs) (*bulkRemoveNodeLabelsResult, error) {
	t.Helper()
	env := (&testsuite.WorkflowTestSuite{}).NewTestActivityEnvironment()
	env.RegisterActivity(a.bulkRemoveNodeLabels)
	val, err := env.ExecuteActivity(a.bulkRemoveNodeLabels, args)
	if err != nil {
		return nil, err
	}
	result := &bulkRemoveNodeLabelsResult{}
	if err := val.Get(result); err != nil {
		t.Fatalf("decode bulkRemoveNodeLabels result: %v", err)
	}
	return result, nil
}

func TestRemoveNodeLabelKeys(t *testing.T) {
	t.Parallel()

	roleKey := "screentest.dgxc.nvidia.com/role"
	optOutKey := "nvsentinel.dgxc.nvidia.com/managed"

	tests := []struct {
		name       string
		labels     map[string]string
		keys       []string
		wantLabels map[string]string
	}{
		{
			name:       "removes only the requested keys",
			labels:     map[string]string{roleKey: "screening", optOutKey: "false", "pool": "gpu"},
			keys:       []string{roleKey, optOutKey},
			wantLabels: map[string]string{"pool": "gpu"},
		},
		{
			name:       "node without the keys is untouched",
			labels:     map[string]string{"pool": "gpu"},
			keys:       []string{roleKey},
			wantLabels: map[string]string{"pool": "gpu"},
		},
		{
			name:       "partial match removes what is present",
			labels:     map[string]string{roleKey: "screening"},
			keys:       []string{roleKey, optOutKey},
			wantLabels: map[string]string{},
		},
	}
	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			clientset := fake.NewSimpleClientset(&coreV1.Node{
				ObjectMeta: metaV1.ObjectMeta{Name: "worker-1", Labels: tt.labels},
			})
			var patches [][]byte
			clientset.PrependReactor("patch", "nodes", func(action clienttesting.Action) (bool, runtime.Object, error) {
				patches = append(patches, action.(clienttesting.PatchAction).GetPatch())
				return false, nil, nil
			})

			if err := removeNodeLabelKeys(context.Background(), clientset, "worker-1", tt.keys); err != nil {
				t.Fatalf("removeNodeLabelKeys() error = %v", err)
			}

			// The patch must name only the requested keys so a concurrent
			// edit to any other label can never be clobbered.
			if len(patches) != 1 {
				t.Fatalf("patches = %d, want exactly 1", len(patches))
			}
			var patch struct {
				Metadata struct {
					Labels map[string]*string `json:"labels"`
				} `json:"metadata"`
			}
			if err := json.Unmarshal(patches[0], &patch); err != nil {
				t.Fatalf("unmarshal label patch: %v", err)
			}
			if len(patch.Metadata.Labels) != len(tt.keys) {
				t.Fatalf("patch labels = %v, want only the requested keys %v", patch.Metadata.Labels, tt.keys)
			}
			for _, key := range tt.keys {
				if value, ok := patch.Metadata.Labels[key]; !ok || value != nil {
					t.Fatalf("patch labels = %v, want %q mapped to null", patch.Metadata.Labels, key)
				}
			}

			node, err := clientset.CoreV1().Nodes().Get(context.Background(), "worker-1", metaV1.GetOptions{})
			if err != nil {
				t.Fatalf("get updated node: %v", err)
			}
			if len(node.Labels) != len(tt.wantLabels) {
				t.Fatalf("node labels = %v, want %v", node.Labels, tt.wantLabels)
			}
			for key, value := range tt.wantLabels {
				if node.Labels[key] != value {
					t.Fatalf("node labels = %v, want %v", node.Labels, tt.wantLabels)
				}
			}
		})
	}
}

func TestBulkRemoveNodeLabelsFailForward(t *testing.T) {
	t.Parallel()

	roleKey := "screentest.dgxc.nvidia.com/role"
	clientset := fake.NewSimpleClientset(
		&coreV1.Node{ObjectMeta: metaV1.ObjectMeta{Name: "worker-1", Labels: map[string]string{roleKey: "screening", "pool": "gpu"}}},
		&coreV1.Node{ObjectMeta: metaV1.ObjectMeta{Name: "worker-2", Labels: map[string]string{roleKey: "multirack"}}},
	)
	activities := bulkTaintActivities(clientset)

	// Duplicates collapse, the missing node fails alone, the others are cleared.
	args := bulkRemoveNodeLabelsArgs{
		ClusterName: "alpha",
		Nodes:       []string{"worker-1", "worker-1", "worker-2", "missing"},
		Keys:        []string{roleKey},
	}
	assertCleared := func(t *testing.T) {
		t.Helper()
		for name, want := range map[string]map[string]string{
			"worker-1": {"pool": "gpu"},
			"worker-2": {},
		} {
			node, err := clientset.CoreV1().Nodes().Get(context.Background(), name, metaV1.GetOptions{})
			if err != nil {
				t.Fatalf("get node %s: %v", name, err)
			}
			if len(node.Labels) != len(want) {
				t.Fatalf("node %s labels = %v, want %v", name, node.Labels, want)
			}
		}
	}

	result, err := executeBulkRemoveNodeLabels(t, activities, args)
	if err != nil {
		t.Fatalf("bulkRemoveNodeLabels() error = %v", err)
	}
	if len(result.Failures) != 1 || !strings.Contains(result.Failures["missing"], "not found") {
		t.Fatalf("failures = %v, want only a not-found entry for %q", result.Failures, "missing")
	}
	assertCleared(t)

	// Idempotent: the rerun changes nothing and fails the same node.
	result, err = executeBulkRemoveNodeLabels(t, activities, args)
	if err != nil {
		t.Fatalf("bulkRemoveNodeLabels() rerun error = %v", err)
	}
	if len(result.Failures) != 1 {
		t.Fatalf("rerun failures = %v, want only the missing node", result.Failures)
	}
	assertCleared(t)
}

func TestBulkRemoveNodeLabelsRejectsInvalidInput(t *testing.T) {
	t.Parallel()

	tooManyNodes := make([]string, maxBulkNodes+1)
	for i := range tooManyNodes {
		tooManyNodes[i] = "worker"
	}
	tooManyKeys := make([]string, maxBulkLabelKeys+1)
	for i := range tooManyKeys {
		tooManyKeys[i] = fmt.Sprintf("key-%d", i)
	}

	tests := []struct {
		name    string
		args    bulkRemoveNodeLabelsArgs
		wantErr string
	}{
		{
			name:    "empty nodes rejected",
			args:    bulkRemoveNodeLabelsArgs{Keys: []string{"k"}},
			wantErr: "nodes are required",
		},
		{
			name:    "too many nodes rejected",
			args:    bulkRemoveNodeLabelsArgs{Nodes: tooManyNodes, Keys: []string{"k"}},
			wantErr: "too many nodes",
		},
		{
			name:    "empty node name rejected",
			args:    bulkRemoveNodeLabelsArgs{Nodes: []string{"worker-1", ""}, Keys: []string{"k"}},
			wantErr: "node names must not be empty",
		},
		{
			name:    "empty keys rejected",
			args:    bulkRemoveNodeLabelsArgs{Nodes: []string{"worker-1"}},
			wantErr: "label keys are required",
		},
		{
			name:    "too many keys rejected",
			args:    bulkRemoveNodeLabelsArgs{Nodes: []string{"worker-1"}, Keys: tooManyKeys},
			wantErr: "too many label keys",
		},
		{
			name:    "empty label key rejected",
			args:    bulkRemoveNodeLabelsArgs{Nodes: []string{"worker-1"}, Keys: []string{"k", ""}},
			wantErr: "invalid label key",
		},
		{
			name:    "malformed label key rejected",
			args:    bulkRemoveNodeLabelsArgs{Nodes: []string{"worker-1"}, Keys: []string{"bad key with spaces"}},
			wantErr: "invalid label key",
		},
		{
			// The second bad key proves every violation is reported at once,
			// not just the first.
			name:    "all key violations reported together",
			args:    bulkRemoveNodeLabelsArgs{Nodes: []string{"worker-1"}, Keys: []string{"bad key", "also/bad/key"}},
			wantErr: `"also/bad/key"`,
		},
	}
	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			activities := bulkTaintActivities(fake.NewSimpleClientset())
			_, err := executeBulkRemoveNodeLabels(t, activities, tt.args)
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("bulkRemoveNodeLabels() error = %v, want error containing %q", err, tt.wantErr)
			}
		})
	}
}

func TestBulkRemoveNodeLabelsStarlarkBinding(t *testing.T) {
	t.Parallel()

	gotArgs := make([]bulkRemoveNodeLabelsArgs, 0)

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.RegisterActivityWithOptions(
		func(_ context.Context, args bulkRemoveNodeLabelsArgs) (*bulkRemoveNodeLabelsResult, error) {
			gotArgs = append(gotArgs, args)
			failures := map[string]string{}
			if slices.Contains(args.Nodes, "missing") {
				failures["missing"] = "nodes \"missing\" not found"
			}
			return &bulkRemoveNodeLabelsResult{Failures: failures}, nil
		},
		activity.RegisterOptions{Name: ModuleName + "/bulk_remove_node_labels"},
	)

	module := &Module{
		config: &ModuleConfig{ClusterNames: []string{"cluster-a"}},
		bulkRemoveNodeLabelsFn: temporalutil.NewExecuteActivityFunc[bulkRemoveNodeLabelsArgs, bulkRemoveNodeLabelsResult](
			ModuleName, "bulk_remove_node_labels", nil, temporalutil.DefaultFastTimeout,
		),
	}
	session := nodeMutationScript(t, module, `
    result = kubernetes.bulk_remove_node_labels(["worker-1", "worker-2"], ["screentest.dgxc.nvidia.com/role"])
    if len(result.failures) != 0:
        fail("expected no failures, got " + str(result.failures))
    result = kubernetes.bulk_remove_node_labels(["missing"], ["screentest.dgxc.nvidia.com/role"])
    if result.failures["missing"] != 'nodes "missing" not found':
        fail("expected the missing node's failure, got " + str(result.failures))
`)

	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		return executeNodeMutationScript(ctx, session)
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("remove node labels workflow error = %v", err)
	}

	want := []bulkRemoveNodeLabelsArgs{
		{ClusterName: "cluster-a", Nodes: []string{"worker-1", "worker-2"}, Keys: []string{"screentest.dgxc.nvidia.com/role"}},
		{ClusterName: "cluster-a", Nodes: []string{"missing"}, Keys: []string{"screentest.dgxc.nvidia.com/role"}},
	}
	if len(gotArgs) != len(want) {
		t.Fatalf("remove node labels args = %#v, want %#v", gotArgs, want)
	}
	for i := range want {
		if gotArgs[i].ClusterName != want[i].ClusterName || !slices.Equal(gotArgs[i].Nodes, want[i].Nodes) ||
			!slices.Equal(gotArgs[i].Keys, want[i].Keys) {
			t.Fatalf("remove node labels args[%d] = %#v, want %#v", i, gotArgs[i], want[i])
		}
	}
}

func executeBulkSetNodeLabels(t *testing.T, a *Activities, args bulkSetNodeLabelsArgs) (*bulkSetNodeLabelsResult, error) {
	t.Helper()
	env := (&testsuite.WorkflowTestSuite{}).NewTestActivityEnvironment()
	env.RegisterActivity(a.bulkSetNodeLabels)
	val, err := env.ExecuteActivity(a.bulkSetNodeLabels, args)
	if err != nil {
		return nil, err
	}
	result := &bulkSetNodeLabelsResult{}
	if err := val.Get(result); err != nil {
		t.Fatalf("decode bulkSetNodeLabels result: %v", err)
	}
	return result, nil
}

func TestBulkSetNodeLabels(t *testing.T) {
	t.Parallel()

	roleKey := "screentest.dgxc.nvidia.com/role"
	clientset := fake.NewSimpleClientset(
		&coreV1.Node{ObjectMeta: metaV1.ObjectMeta{Name: "worker-1", Labels: map[string]string{"pool": "gpu"}}},
		&coreV1.Node{ObjectMeta: metaV1.ObjectMeta{Name: "worker-2"}},
		&coreV1.Node{ObjectMeta: metaV1.ObjectMeta{Name: "worker-3", Labels: map[string]string{roleKey: "screening"}}},
	)
	activities := bulkTaintActivities(clientset)
	// worker-3 covers a role move plus an empty label value, which must be
	// written, not dropped.
	args := bulkSetNodeLabelsArgs{ClusterName: "alpha", Entries: []BulkSetNodeLabelsEntry{
		{Nodes: []string{"worker-1", "worker-2", "missing"}, Labels: map[string]string{roleKey: "screening"}},
		{Nodes: []string{"worker-3"}, Labels: map[string]string{roleKey: "multirack", "empty-ok": ""}},
	}}

	assertLabeled := func(t *testing.T) {
		t.Helper()
		want := map[string]map[string]string{
			"worker-1": {"pool": "gpu", roleKey: "screening"},
			"worker-2": {roleKey: "screening"},
			"worker-3": {roleKey: "multirack", "empty-ok": ""},
		}
		for name, wantLabels := range want {
			node, err := clientset.CoreV1().Nodes().Get(context.Background(), name, metaV1.GetOptions{})
			if err != nil {
				t.Fatalf("get node %s: %v", name, err)
			}
			if !maps.Equal(node.Labels, wantLabels) {
				t.Fatalf("node %s labels = %v, want %v", name, node.Labels, wantLabels)
			}
		}
	}

	// Fail-forward: the missing node fails alone, each entry's labels land
	// on its own nodes.
	result, err := executeBulkSetNodeLabels(t, activities, args)
	if err != nil {
		t.Fatalf("bulkSetNodeLabels() error = %v", err)
	}
	if len(result.Failures) != 1 || !strings.Contains(result.Failures["missing"], "not found") {
		t.Fatalf("failures = %v, want only a not-found entry for %q", result.Failures, "missing")
	}
	assertLabeled(t)

	// Idempotent: the rerun changes nothing and fails the same node.
	result, err = executeBulkSetNodeLabels(t, activities, args)
	if err != nil {
		t.Fatalf("bulkSetNodeLabels() rerun error = %v", err)
	}
	if len(result.Failures) != 1 {
		t.Fatalf("rerun failures = %v, want only the missing node", result.Failures)
	}
	assertLabeled(t)
}

func TestBulkSetNodeLabelsRejectsInvalidInput(t *testing.T) {
	t.Parallel()

	roleKey := "screentest.dgxc.nvidia.com/role"
	entriesOverMax := make([]BulkSetNodeLabelsEntry, 2)
	for i := range entriesOverMax {
		nodes := make([]string, maxBulkNodes/2+1)
		for j := range nodes {
			nodes[j] = fmt.Sprintf("worker-%d-%d", i, j)
		}
		entriesOverMax[i] = BulkSetNodeLabelsEntry{Nodes: nodes, Labels: map[string]string{roleKey: "screening"}}
	}

	tests := []struct {
		name    string
		entries []BulkSetNodeLabelsEntry
		wantErr string
	}{
		{
			name:    "empty entries rejected",
			entries: nil,
			wantErr: "entries are required",
		},
		{
			name:    "entry without nodes rejected",
			entries: []BulkSetNodeLabelsEntry{{Labels: map[string]string{roleKey: "screening"}}},
			wantErr: "nodes are required",
		},
		{
			name:    "entry without labels rejected",
			entries: []BulkSetNodeLabelsEntry{{Nodes: []string{"worker-1"}}},
			wantErr: "entry 0 has no labels",
		},
		{
			name:    "invalid label key rejected",
			entries: []BulkSetNodeLabelsEntry{{Nodes: []string{"worker-1"}, Labels: map[string]string{"not a key": "x"}}},
			wantErr: `entry 0 has an invalid label key "not a key"`,
		},
		{
			name:    "invalid label value rejected",
			entries: []BulkSetNodeLabelsEntry{{Nodes: []string{"worker-1"}, Labels: map[string]string{roleKey: strings.Repeat("x", 64)}}},
			wantErr: "entry 0 has an invalid value for label",
		},
		{
			name: "too many label keys rejected",
			entries: func() []BulkSetNodeLabelsEntry {
				labels := make(map[string]string, maxBulkLabelKeys+1)
				for i := range maxBulkLabelKeys + 1 {
					labels[fmt.Sprintf("key-%d", i)] = "v"
				}
				return []BulkSetNodeLabelsEntry{{Nodes: []string{"worker-1"}, Labels: labels}}
			}(),
			wantErr: "label keys, max",
		},
		{
			name: "node in two entries rejected, never deduped",
			entries: []BulkSetNodeLabelsEntry{
				{Nodes: []string{"worker-1"}, Labels: map[string]string{roleKey: "screening"}},
				{Nodes: []string{"worker-1"}, Labels: map[string]string{roleKey: "multirack"}},
			},
			wantErr: `node "worker-1" appears more than once`,
		},
		{
			name:    "too many nodes across entries rejected",
			entries: entriesOverMax,
			wantErr: "too many nodes",
		},
	}
	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			activities := bulkTaintActivities(fake.NewSimpleClientset())
			_, err := executeBulkSetNodeLabels(t, activities, bulkSetNodeLabelsArgs{ClusterName: "alpha", Entries: tt.entries})
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("bulkSetNodeLabels() error = %v, want error containing %q", err, tt.wantErr)
			}
		})
	}
}

func TestBulkSetNodeLabelsStarlarkBinding(t *testing.T) {
	t.Parallel()

	var gotArgs bulkSetNodeLabelsArgs

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.RegisterActivityWithOptions(
		func(_ context.Context, args bulkSetNodeLabelsArgs) (*bulkSetNodeLabelsResult, error) {
			gotArgs = args
			return &bulkSetNodeLabelsResult{Failures: map[string]string{"missing": "not found"}}, nil
		},
		activity.RegisterOptions{Name: ModuleName + "/bulk_set_node_labels"},
	)

	module := &Module{
		config: &ModuleConfig{ClusterNames: []string{"cluster-a"}},
		bulkSetNodeLabelsFn: temporalutil.NewExecuteActivityFunc[bulkSetNodeLabelsArgs, bulkSetNodeLabelsResult](
			ModuleName, "bulk_set_node_labels", nil, temporalutil.DefaultFastTimeout,
		),
	}
	session := nodeMutationScript(t, module, `
    result = kubernetes.bulk_set_node_labels(["worker-1", "worker-2"], {"screentest.dgxc.nvidia.com/role": "screening"})
    if len(result.failures) != 1 or result.failures["missing"] != "not found":
        fail("expected the stubbed failure, got " + str(result.failures))
`)

	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		return executeNodeMutationScript(ctx, session)
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("set node labels workflow error = %v", err)
	}

	if gotArgs.ClusterName != "cluster-a" {
		t.Fatalf("ClusterName = %q, want the tenant's configured cluster", gotArgs.ClusterName)
	}
	if len(gotArgs.Entries) != 1 {
		t.Fatalf("entries = %#v, want one entry", gotArgs.Entries)
	}
	entry := gotArgs.Entries[0]
	if !slices.Equal(entry.Nodes, []string{"worker-1", "worker-2"}) ||
		!maps.Equal(entry.Labels, map[string]string{"screentest.dgxc.nvidia.com/role": "screening"}) {
		t.Fatalf("entry = %#v, want both workers with the role label", entry)
	}
}
