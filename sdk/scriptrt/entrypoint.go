// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptrt

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/log"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/wfutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

type Workflow struct {
	Name   string
	Script string

	MainFn     *starlark.Function
	IDFn       *starlark.Function
	OnErrorFn  *starlark.Function
	QueryFn    *starlark.Function
	OnCancelFn *starlark.Function

	MaxConcurrency int

	rt *Runtime
}

// ArgTypes returns the arguments the workflow documents.
func (w *Workflow) ArgTypes() (ArgTypes, error) {
	return NewArgTypes(w.rt, w.MainFn)
}

// CheckArgs reports whether args fit the arguments that the workflow documents. It does not look
// at the parameters of the function itself.
func (w *Workflow) CheckArgs(args map[string]any) error {
	_, err := NewArgsFromMap(w.rt, w.MainFn, args)
	return err
}

func (w *Workflow) Attrs() StarDict {
	return StarDict{
		"name":   MakeStarValue("the name of the workflow", w.Name),
		"script": MakeStarValue("the script of the workflow", w.Script),
	}
}

// ExecuteIDFn computes the ID of a new run from a workflow. Like a Callback, the
// function belongs to the script that registered w, even if a helper defines it.
func (w *Workflow) ExecuteIDFn(ctx workflow.Context, args map[string]any) (*ExecuteHandle, error) {
	idFn := &Callback{fn: w.IDFn, owner: callbackOwner{rt: w.rt, name: w.Script}}
	return idFn.Execute(ctx, args)
}

// ExecuteIDFnOutsideWorkflow is ExecuteIDFn for a start with a Go context, such as from an
// activity or a request. args are already built for the main function, so the ID function
// gets its argument types. The call stops when ctx ends.
func (w *Workflow) ExecuteIDFnOutsideWorkflow(ctx context.Context, args *Args) (*ExecuteHandle, error) {
	var logger log.Logger
	metrics := client.MetricsNopHandler
	if activity.IsActivity(ctx) {
		logger, metrics = activity.GetLogger(ctx), activity.GetMetricsHandler(ctx)
	} else {
		logger = log.NewStructuredLogger(w.rt.logger)
	}
	return callFn(callUntilDone(ctx), logger, metrics, w.rt, w.IDFn, args, func(t *starlark.Thread) {
		setScriptLogger(t, logger, w.Script)
	})
}

type EntrypointType string

const (
	EntrypointTypeSchedule                    EntrypointType = "schedule"
	EntrypointTypeHTTP                        EntrypointType = "http"
	EntrypointTypeOnDrainNode                 EntrypointType = "on_drain_node"
	EntrypointTypeOnFact                      EntrypointType = "on_fact"
	EntrypointTypeOnReserveNode               EntrypointType = "on_reserve_node"
	EntrypointTypeOnTaintNode                 EntrypointType = "on_taint_node"
	EntrypointTypeOnCordonNode                EntrypointType = "on_cordon_node"
	EntrypointTypeOnFactCheckDrainNode        EntrypointType = "on_fact_check_drain_node"
	EntrypointTypeOnFactCheckDrainDomain      EntrypointType = "on_fact_check_drain_domain"
	EntrypointTypeOnCRCreated                 EntrypointType = "on_cr_created"
	EntrypointTypeOnExternalRemediation       EntrypointType = "on_external_remediation"
	EntrypointTypeOnOCIMaintenance            EntrypointType = "on_oci_maintenance_event"
	EntrypointTypeOnGCPMaintenance            EntrypointType = "on_gcp_maintenance_event"
	EntrypointTypeOnGCPDomainMaintenance      EntrypointType = "on_gcp_domain_maintenance_event"
	EntrypointTypeOnJiraSMRequestQuery        EntrypointType = "on_jirasm_request_query"
	EntrypointTypeOnJiraRequestQuery          EntrypointType = "on_jira_request_query"
	EntrypointTypeOnForgeMaintenance          EntrypointType = "on_forge_maintenance_event"
	EntrypointTypeOnWorkflowToggled           EntrypointType = "on_workflow_toggled"
	EntrypointTypeOnCircuitBreakerToggled     EntrypointType = "on_circuit_breaker_toggled"
	EntrypointTypeOnGrafanaAlert              EntrypointType = "on_grafana_alert"
	EntrypointTypeScriptNodeRegistryPopulator EntrypointType = "script_node_registry_populator"
)

type Entrypoint struct {
	name string

	et EntrypointType

	workflowName string
	workflow     *Workflow

	baseArgs map[string]any
	argTypes *ArgTypes

	scriptID   uuid.UUID
	scriptName string

	opts map[string]any
}

func (e *Entrypoint) Name() string {
	return e.name
}

func (e *Entrypoint) Type() EntrypointType {
	return e.et
}

func (e *Entrypoint) ScriptID() uuid.UUID {
	return e.scriptID
}

func (e *Entrypoint) ScriptName() string {
	return e.scriptName
}

func (e *Entrypoint) Args() map[string]any {
	newArgs := make(map[string]any)

	for k, v := range wfutil.Iterate(e.baseArgs) {
		newArgs[k] = v
	}

	return newArgs
}

func (e *Entrypoint) ArgTypes() *ArgTypes {
	return e.argTypes
}

func (e *Entrypoint) WorkflowName() string {
	return e.workflowName
}

func (e *Entrypoint) Workflow() *Workflow {
	return e.workflow
}

// Callback returns a stored callback. An omitted optional function is stored
// as a nil *Callback. A missing key or a different option type is an error.
func (e *Entrypoint) Callback(key string) (*Callback, error) {
	cb, err := GetEntrypointOpt[*Callback](e, key)
	if err != nil {
		return nil, err
	}
	return *cb, nil
}

// NewTestEntrypoint creates an Entrypoint for testing. Name(), Type(),
// WorkflowName(), ScriptID(), and ScriptName() are populated; other methods may
// return zero values or panic if used.
func NewTestEntrypoint(name string, et EntrypointType, scriptID uuid.UUID, scriptName string) *Entrypoint {
	return &Entrypoint{
		name:         name,
		et:           et,
		workflowName: name,
		scriptID:     scriptID,
		scriptName:   scriptName,
		baseArgs:     make(map[string]any),
		argTypes: &ArgTypes{
			Args:                make(map[string]ArgType),
			PositionalArgsOrder: []string{},
		},
		opts: make(map[string]any),
	}
}

func GetOptionalEntrypointOpt[T any](e *Entrypoint, key string) (*T, error) {
	val, ok := e.opts[key]
	if !ok {
		var zero T
		return &zero, nil
	}

	typedVal, ok := val.(T)
	if !ok {
		return nil, fmt.Errorf("opt with key %s is not of expected type", key)
	}

	return &typedVal, nil
}

func GetEntrypointOpt[T any](e *Entrypoint, key string) (*T, error) {
	val, ok := e.opts[key]
	if !ok {
		return nil, fmt.Errorf("couldn't find opt with key %s", key)
	}

	typedVal, ok := val.(T)
	if !ok {
		return nil, fmt.Errorf("opt with key %s is not of expected type", key)
	}

	return &typedVal, nil
}
