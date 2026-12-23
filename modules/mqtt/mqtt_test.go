// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"

	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/client"

	signalstoremod "github.com/dsx-ai-factory/remediation-orchestrator/modules/signalstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/workflows"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

func newTestSignalstoreModule(w worker.Worker) *signalstoremod.Module {
	return signalstoremod.New(&signalstoremod.ModuleConfig{}, w, &mockSignalstoreClient{}, nil, "")
}

func TestNewModuleNoSideEffects(t *testing.T) {
	cfg := &ModuleConfig{BrokerURL: "tcp://test:1883"}
	w := worker.NewMockWorker()
	m, err := NewModule(cfg, w, newTestSignalstoreModule(w), slogt.New(t))
	if err != nil {
		t.Fatalf("NewModule failed: %v", err)
	}
	if m.runtime == nil {
		t.Fatal("expected runtime after NewModule")
	}
	if m.runtime.registry != nil {
		t.Error("expected registry to be nil after NewModule")
	}
}

func TestNewModuleRequiresSignalstore(t *testing.T) {
	cfg := &ModuleConfig{BrokerURL: "tcp://test:1883"}
	if _, err := NewModule(cfg, worker.NewMockWorker(), nil, slogt.New(t)); err == nil {
		t.Fatal("expected NewModule to fail without a signalstore module")
	}
}

func TestScheduleSpecs(t *testing.T) {
	cfg := &ModuleConfig{BrokerURL: "tcp://test:1883"}
	w := worker.NewMockWorker()
	m, err := NewModule(cfg, w, newTestSignalstoreModule(w), slogt.New(t))
	if err != nil {
		t.Fatalf("NewModule failed: %v", err)
	}

	specs := m.ScheduleSpecs("test-queue")
	if len(specs) != 1 {
		t.Fatalf("expected 1 schedule spec, got %d", len(specs))
	}

	spec := specs[0]
	if spec.ID != ensureConnectedScheduleID {
		t.Errorf("expected schedule ID %q, got %q", ensureConnectedScheduleID, spec.ID)
	}

	action, ok := spec.Action.(*client.ScheduleWorkflowAction)
	if !ok {
		t.Fatal("expected ScheduleWorkflowAction")
	}
	if action.Workflow != ensureConnectedWorkflowName {
		t.Errorf("expected workflow %q, got %q", ensureConnectedWorkflowName, action.Workflow)
	}
	if action.TaskQueue != "test-queue" {
		t.Errorf("expected task queue %q, got %q", "test-queue", action.TaskQueue)
	}
}

func TestOnMachineStateRegisters(t *testing.T) {
	if !strings.Contains(onMachineStateDoc, "Example:") || !strings.Contains(onMachineStateDoc, "mqtt.on_machine_state") {
		t.Fatal("on_machine_state documentation is missing its Starlark usage example")
	}

	m := &Module{}
	modules := scriptrt.NewModules(
		scriptrt.WithBuiltin(workflows.NewModule(nil)),
		scriptrt.WithModule("mqtt", scriptrt.ModuleFunc(
			"mqtt module",
			func(s *scriptrt.Session, logger *slog.Logger) scriptrt.StarDict {
				return m.Bindings()
			},
			m.StarTypes()...,
		)),
	)
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), modules)

	const workflow = `
def handle_machine(machine_id):
    """Handle a machine-state incident.

    Args:
        machine_id: string, the component machine ID.
    """
    pass

wf = register_workflow(handle_machine)
`
	for _, cause := range []string{" \t", " spdmattestationfailed", "spdmattestationfailed ", "SpdmAttestationFailed", "spdm_attestation_failed", "0failure"} {
		t.Run(fmt.Sprintf("reject %q", cause), func(t *testing.T) {
			script := workflow + fmt.Sprintf("mqtt.on_machine_state(\"invalid\", wf, failure_cause = %q)\n", cause)
			_, err := rt.LoadScript(&scriptrt.Script{Name: "invalid.star", Contents: script})
			if err == nil || !strings.Contains(err.Error(), "invalid failure_cause") {
				t.Fatalf("LoadScript() error = %v, want invalid failure_cause", err)
			}
		})
	}

	script := workflow + `
mqtt.on_machine_state("breakfix_machine_state", wf)
mqtt.on_machine_state("attestation_breakfix", wf, topic = "NICO/v1/machine/host-1/state", failure_cause = "spdmattestationfailed")
mqtt.on_machine_state("plain_cause", wf, failure_cause = "noerror")
`
	session, err := rt.LoadScript(&scriptrt.Script{Name: "test.star", Contents: script})
	if err != nil {
		t.Fatalf("LoadScript() error = %v", err)
	}

	entrypoint, err := session.GetEntrypoint(EntrypointTypeOnMachineState, "breakfix_machine_state")
	if err != nil {
		t.Fatalf("GetEntrypoint() error = %v", err)
	}
	topic, err := scriptrt.GetOptionalEntrypointOpt[string](entrypoint, machineStateTopicOptKey)
	if err != nil {
		t.Fatalf("GetOptionalEntrypointOpt() error = %v", err)
	}
	if topic == nil || *topic != NICOMachineStateTopic {
		t.Fatalf("topic = %v, want %q", topic, NICOMachineStateTopic)
	}

	filtered, err := session.GetEntrypoint(EntrypointTypeOnMachineState, "attestation_breakfix")
	if err != nil {
		t.Fatalf("GetEntrypoint() for filtered workflow: %v", err)
	}
	plain, err := session.GetEntrypoint(EntrypointTypeOnMachineState, "plain_cause")
	if err != nil {
		t.Fatalf("GetEntrypoint() for plain cause workflow: %v", err)
	}
	mqttClient := newMockMQTTClient()
	r := newTestRegistry(t, mqttClient, &mockTemporalClient{}, nil)
	var starts []string
	r.configureMachineStateStarter("task-queue", func(_ context.Context, req core.WorkflowExecutionRequest) (client.WorkflowRun, error) {
		starts = append(starts, req.WorkflowID)
		return nil, nil
	})
	if err := r.refreshMachineStateEntrypoints(t.Context(), []*scriptrt.Entrypoint{entrypoint, filtered, plain}); err != nil {
		t.Fatalf("refreshMachineStateEntrypoints(): %v", err)
	}

	for _, tc := range []struct {
		name         string
		cause        string
		wantCallback string
	}{
		{name: "attestation failure", cause: `{"spdmattestationfailed":{"err":"verification failed"}}`, wantCallback: filtered.Name()},
		{name: "plain string cause", cause: `"noerror"`, wantCallback: plain.Name()},
		{name: "unrelated failure", cause: `{"discovery":{"err":"spdmattestationfailed"}}`},
		{name: "ambiguous cause", cause: `{"spdmattestationfailed":{},"discovery":{}}`},
		{name: "absent cause", cause: `null`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			starts = nil
			payload := fmt.Sprintf(`{
				"machine_id":"host-1",
				"timestamp":"2026-09-18T10:00:05Z",
				"managed_host_state":{
					"state":"failed",
					"machine_id":"host-1",
					"details":{"failed_at":"2026-09-18T10:00:00Z","cause":%s}
				}
			}`, tc.cause)
			msg := mqttClient.simulateMessage("NICO/v1/machine/host-1/state", payload)
			const incident = "nico-machine-state/host-1/host-1/2026-09-18T10:00:00Z"
			want := []string{machineStateWorkflowID("test.star", entrypoint.Name(), incident)}
			if tc.wantCallback != "" {
				want = append(want, machineStateWorkflowID("test.star", tc.wantCallback, incident))
			}
			slices.Sort(starts)
			slices.Sort(want)
			if !slices.Equal(starts, want) {
				t.Errorf("workflow starts = %v, want %v", starts, want)
			}
			if !msg.isAcknowledged() {
				t.Error("expected dispatch or skip to be acknowledged")
			}
		})
	}
}

func TestOnMachineStateRegistersAndRoutesAssignedFailures(t *testing.T) {
	if !strings.Contains(onMachineStateDoc, "Example:") || !strings.Contains(onMachineStateDoc, "mqtt.on_machine_state") {
		t.Fatal("on_machine_state documentation is missing its Starlark usage example")
	}

	m := &Module{}
	modules := scriptrt.NewModules(
		scriptrt.WithBuiltin(workflows.NewModule(nil)),
		scriptrt.WithModule("mqtt", scriptrt.ModuleFunc(
			"mqtt module",
			func(s *scriptrt.Session, logger *slog.Logger) scriptrt.StarDict {
				return m.Bindings()
			},
			m.StarTypes()...,
		)),
	)
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), modules)

	script := `
def handle_machine(host_machine_id, component_machine_id, machine_state, machine_incident_key, machine_event_topic, machine_event_payload):
    """Handle a machine-state incident.

    Args:
        host_machine_id: string, the outer host ID.
        component_machine_id: string, the component machine ID.
        machine_state: string, the component state.
        machine_incident_key: string, the incident identity.
        machine_event_topic: string, the original MQTT topic.
        machine_event_payload: string, the original MQTT payload.
    """
    pass

wf = register_workflow(handle_machine)
mqtt.on_machine_state("breakfix_machine_state", wf)
mqtt.on_machine_state("component_machine_state", wf, include_assigned_failures = True)
mqtt.on_machine_state("filtered_assigned_state", wf, failure_cause = "discovery", include_assigned_failures = True)
`
	session, err := rt.LoadScript(&scriptrt.Script{Name: "test.star", Contents: script})
	if err != nil {
		t.Fatalf("LoadScript() error = %v", err)
	}

	entrypoint, err := session.GetEntrypoint(EntrypointTypeOnMachineState, "breakfix_machine_state")
	if err != nil {
		t.Fatalf("GetEntrypoint() error = %v", err)
	}
	topic, err := scriptrt.GetOptionalEntrypointOpt[string](entrypoint, machineStateTopicOptKey)
	if err != nil {
		t.Fatalf("GetOptionalEntrypointOpt() error = %v", err)
	}
	if topic == nil || *topic != NICOMachineStateTopic {
		t.Fatalf("topic = %v, want %q", topic, NICOMachineStateTopic)
	}
	assignedEntrypoint, err := session.GetEntrypoint(EntrypointTypeOnMachineState, "component_machine_state")
	if err != nil {
		t.Fatalf("GetEntrypoint() for assigned failures: %v", err)
	}

	filteredAssignedEntrypoint, err := session.GetEntrypoint(EntrypointTypeOnMachineState, "filtered_assigned_state")
	if err != nil {
		t.Fatalf("GetEntrypoint() for filtered assigned failures: %v", err)
	}

	mqttClient := newMockMQTTClient()
	registry := newTestRegistry(t, mqttClient, &mockTemporalClient{}, nil)
	var requests []core.WorkflowExecutionRequest
	started := make(map[string]bool)
	registry.configureMachineStateStarter("task-queue", func(_ context.Context, request core.WorkflowExecutionRequest) (client.WorkflowRun, error) {
		requests = append(requests, request)
		if started[request.WorkflowID] {
			return nil, core.ErrWorkflowAlreadyExists
		}
		started[request.WorkflowID] = true
		return nil, nil
	})
	if err := registry.refreshMachineStateEntrypoints(t.Context(), []*scriptrt.Entrypoint{entrypoint, assignedEntrypoint, filteredAssignedEntrypoint}); err != nil {
		t.Fatalf("refreshMachineStateEntrypoints() error = %v", err)
	}

	const eventTopic = "NICO/v1/machine/host-1/state"
	const assignedEnvelope = `{"machine_id":"host-1","timestamp":"2026-09-18T10:00:00Z","managed_host_state":{"state":"assigned","instance_state":%s}}`
	for _, instanceState := range []string{
		`{"state":"ready"}`,
		`{"state":"failed","details":{"failed_at":"2026-09-18T09:59:00Z"}}`,
		`{"state":"failed","machine_id":"component-1"}`,
		`[]`,
	} {
		mqttClient.simulateMessage(eventTopic, fmt.Sprintf(assignedEnvelope, instanceState))
	}
	const failedInstance = `{"state":"failed","machine_id":"component-1","details":{"failed_at":"2026-09-18T09:59:00Z","cause":{"dpfprovisioning":{"err":"test DPU failed"}}}}`
	failedPayload := fmt.Sprintf(assignedEnvelope, failedInstance)
	mqttClient.simulateMessage("NICO/v1/machine/other-host/state", failedPayload)
	if len(requests) != 0 {
		t.Fatalf("invalid or non-failed instance states produced %d dispatch attempts", len(requests))
	}

	redelivery := strings.Replace(failedPayload, "10:00:00Z", "10:01:00Z", 1)
	mqttClient.simulateMessage(eventTopic, failedPayload)
	mqttClient.simulateMessage(eventTopic, redelivery)
	if len(requests) != 2 || len(started) != 1 {
		t.Fatalf("dispatch attempts = %d and unique workflows = %d, want 2 attempts for one workflow", len(requests), len(started))
	}

	const incidentKey = "nico-machine-state/host-1/component-1/2026-09-18T09:59:00Z"
	wantWorkflowID := machineStateWorkflowID("test.star", "component_machine_state", incidentKey)
	for i, payload := range []string{failedPayload, redelivery} {
		request := requests[i]
		if request.WorkflowID != wantWorkflowID {
			t.Errorf("request %d workflow ID = %q, want %q", i, request.WorkflowID, wantWorkflowID)
		}
		for key, want := range map[string]string{
			"host_machine_id":       "host-1",
			"component_machine_id":  "component-1",
			"machine_state":         "failed",
			"machine_incident_key":  incidentKey,
			"machine_event_topic":   eventTopic,
			"machine_event_payload": payload,
		} {
			if got := request.Args[key]; got != want {
				t.Errorf("request %d arg %s = %v, want %q", i, key, got, want)
			}
		}
	}

	const topLevelFailure = `{"machine_id":"host-1","timestamp":"2026-09-18T10:02:00Z","managed_host_state":{"state":"failed","machine_id":"component-1","details":{"failed_at":"2026-09-18T10:01:30Z"}}}`
	const topLevelKey = "nico-machine-state/host-1/component-1/2026-09-18T10:01:30Z"
	mqttClient.simulateMessage(eventTopic, topLevelFailure)
	for _, callback := range []string{"breakfix_machine_state", "component_machine_state"} {
		if id := machineStateWorkflowID("test.star", callback, topLevelKey); !started[id] {
			t.Errorf("top-level failure did not start %s", id)
		}
	}
}
