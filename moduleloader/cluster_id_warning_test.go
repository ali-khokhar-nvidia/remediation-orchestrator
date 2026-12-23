// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package moduleloader

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"

	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	_ "github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

// The modules of a tenant's runtime are built with a logger that writes nothing, so
// the warning has to come from the runtime.
func TestTenantRuntimeWarnsAboutClusterIDFilters(t *testing.T) {
	var output bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&output, nil))
	rt, err := ConstructRuntimeFromTOML(logger, "datacenter = \"dc-a\"\n[modules.metrics]\n[modules.noderegistry]\n", workflowexec.NewTenantExecutor(workflowexec.ModeMulti))
	if err != nil {
		t.Fatal(err)
	}

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		s, err := rt.LoadScript(&scriptrt.Script{Name: "repair.star", Contents: `
def run():
    noderegistry.list_nodes(hostname = "node-1")
    noderegistry.list_nodes(cluster_id = "cluster-1")
    noderegistry.list_nodes(exact_cluster_ids = ["cluster-2", "cluster-3"])
`}, scriptrt.WithWorkflowContext(ctx))
		if err != nil {
			return err
		}
		run, err := s.GetGlobal("run")
		if err != nil {
			return err
		}
		_, err = scriptrt.ExecuteFn(ctx, rt, run.(*starlark.Function), nil)
		return err
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}

	for _, want := range []string{
		"function=noderegistry.list_nodes.cluster_id_filter state=set cluster_id=cluster-1 ",
		"function=noderegistry.list_nodes.exact_cluster_ids_filter state=set cluster_id=cluster-2,cluster-3 ",
	} {
		if !strings.Contains(output.String(), want) {
			t.Errorf("output = %q, want a warning with %q", output.String(), want)
		}
	}
	if got := strings.Count(output.String(), "cluster_id received at starlark binding"); got != 2 {
		t.Errorf("got %d warnings, want 2", got)
	}
}
