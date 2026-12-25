// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package ocisr

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

type toolParams struct{ request any }

func (toolParams) Doc() string { return "The parameters of an agent's tool." }

func (p toolParams) Bindings() scriptrt.StarDict {
	return scriptrt.StarDict{"request": scriptrt.MakeStarValue("A support request.", p.request)}
}

func (toolParams) StarTypes() []scriptrt.StarType { return (&Module{}).StarTypes() }

// An agent runs its tools in another workflow and sends their parameters as DurableValues.
// A request loses its key on the way.
func TestRequestInAnAgentTool(t *testing.T) {
	scriptrt.RegisterDurableValueType[*supportRequest]()
	key := "INC-1"
	sent, err := json.Marshal(&scriptrt.DurableValue{Value: &supportRequest{key: &key}})
	if err != nil {
		t.Fatal(err)
	}
	var received scriptrt.DurableValue
	if unmarshalErr := json.Unmarshal(sent, &received); unmarshalErr != nil {
		t.Fatal(unmarshalErr)
	}

	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithModule("params", toolParams{request: received.Value})))
	session, err := rt.LoadScript(&scriptrt.Script{Name: "close.star", Contents: `
def main():
    if params.request.key != None:
        fail("key = %r" % params.request.key)
    params.request.close()
`})
	if err != nil {
		t.Fatal(err)
	}
	main, err := session.GetGlobal("main")
	if err != nil {
		t.Fatal(err)
	}

	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		_, runErr := session.Execute(main, &scriptrt.Args{}, scriptrt.WithTemporalThreadModifier(ctx))
		return runErr
	})
	if err := env.GetWorkflowError(); err == nil || !strings.Contains(err.Error(), "incident key is missing") {
		t.Fatalf("error = %v, want close to miss the key", err)
	}
}
