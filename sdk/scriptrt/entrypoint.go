// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptrt

import (
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/wfutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

type Workflow struct {
	owner      callbackOwner
	MainFn     *starlark.Function
	IDFn       *starlark.Function
	OnErrorFn  *starlark.Function
	QueryFn    *starlark.Function
	OnCancelFn *starlark.Function

	MaxConcurrency int
	CircuitBreaker *CircuitBreaker
}

// IDCallback returns the optional workflow ID function with its registering
// script and runtime. An imported ID function keeps its original source position.
func (w *Workflow) IDCallback() *Callback {
	if w.IDFn == nil {
		return nil
	}
	return &Callback{fn: w.IDFn, owner: w.owner}
}

// CircuitBreaker is only configuration for a circuit breaker.
type CircuitBreaker struct {
	Threshold int           `json:"threshold"`
	Interval  time.Duration `json:"interval"`
	AutoReset bool          `json:"auto_reset"`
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
