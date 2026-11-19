// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"context"
	_ "embed"
	"fmt"
	"reflect"
	"slices"
	"testing"
	"time"

	"go.temporal.io/sdk/client"

	"github.com/dsx-ai-factory/remediation-orchestrator/integration/sim/mqttsim"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/signalstore"
)

//go:embed test_data/integration_mqtt.star
var mqttScriptContents string

const mqttSignalKind = "mqtt/on_topic"

func waitForSubscription(t *testing.T, ctx context.Context, sim *mqttsim.MQTTSimulator, topic string) {
	t.Helper()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			t.Fatalf("timed out waiting for MQTT subscription on %q", topic)
		case <-ticker.C:
			if sim.HasSubscribers(topic) {
				return
			}
		}
	}
}

func waitForNoSubscribers(t *testing.T, ctx context.Context, sim *mqttsim.MQTTSimulator, topic string) {
	t.Helper()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			t.Fatalf("timed out waiting for MQTT subscription on %q to be torn down", topic)
		case <-ticker.C:
			if !sim.HasSubscribers(topic) {
				return
			}
		}
	}
}

func mqttSignalCount(t *testing.T, ctx context.Context, env *TestEnvironment, runID string) int {
	t.Helper()
	count, err := env.SignalStore.Count(ctx, signalstore.WithRunID(runID), signalstore.WithKind(mqttSignalKind))
	if err != nil {
		t.Fatalf("failed to count signalstore rows for run %q: %v", runID, err)
	}
	return count
}

func waitForSignalsCleared(t *testing.T, ctx context.Context, env *TestEnvironment, runID string) {
	t.Helper()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			t.Fatalf("timed out waiting for signalstore rows for run %q to be removed", runID)
		case <-ticker.C:
			if mqttSignalCount(t, ctx, env, runID) == 0 {
				return
			}
		}
	}
}

func assertPayloads(t *testing.T, got []interface{}, want []string) {
	t.Helper()
	gotStrs := make([]string, 0, len(got))
	for i, v := range got {
		s, ok := v.(string)
		if !ok {
			t.Fatalf("payload %d is not a string: %T (%v)", i, v, v)
		}
		gotStrs = append(gotStrs, s)
	}

	gotSorted := slices.Clone(gotStrs)
	wantSorted := slices.Clone(want)
	slices.Sort(gotSorted)
	slices.Sort(wantSorted)
	if !reflect.DeepEqual(gotSorted, wantSorted) {
		t.Fatalf("payload mismatch:\n got %v\nwant %v", gotStrs, want)
	}
}

func newMQTTTestEnv(t *testing.T) (*TestEnvironment, *mqttsim.MQTTSimulator) {
	t.Helper()
	sim := mqttsim.NewMQTTSimulator()
	env := NewTestEnvironment(t,
		WithModuleConfig("signalstore", ""),
		WithSimulator("mqttsim", sim),
		WithScript("integration_mqtt.star", mqttScriptContents),
		WithTimeout(60*time.Second),
	)
	return env, sim
}

func TestMQTTSingleMessage(t *testing.T) {
	tests := []struct {
		name         string
		subscribeTo  string
		publishTopic string
		payload      string
	}{
		{
			name:         "basic_delivery",
			subscribeTo:  "/test/basic",
			publishTopic: "/test/basic",
			payload:      "hello from test",
		},
		{
			name:         "single_level_wildcard",
			subscribeTo:  "/test/+/data",
			publishTopic: "/test/room1/data",
			payload:      "sensor-reading",
		},
		{
			name:         "multi_level_wildcard",
			subscribeTo:  "/test/#",
			publishTopic: "/test/sensors/room1/temp",
			payload:      "25.5",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			env, sim := newMQTTTestEnv(t)
			defer env.Cleanup()

			workflowRun := env.RunWorkflow("integration_mqtt.star", "on_mqtt_single",
				map[string]any{"topic": tc.subscribeTo})

			cctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()

			waitForSubscription(t, cctx, sim, tc.subscribeTo)

			if mqttSignalCount(t, cctx, env, workflowRun.GetRunID()) == 0 {
				t.Fatalf("expected an mqtt signalstore row while subscribed on %q", tc.subscribeTo)
			}

			if err := sim.Publish(tc.publishTopic, []byte(tc.payload)); err != nil {
				t.Fatalf("failed to publish: %v", err)
			}

			err := workflowRun.GetWithOptions(cctx, nil, client.WorkflowRunGetOptions{
				DisableFollowingRuns: true,
			})
			if err != nil {
				t.Fatalf("workflow failed: %v", err)
			}

			var got string
			if err := env.QueryWorkflow(
				workflowRun.GetID(), workflowRun.GetRunID(),
				"on_mqtt_single", &got,
			); err != nil {
				t.Fatalf("failed to query workflow result: %v", err)
			}
			if got != tc.payload {
				t.Fatalf("payload mismatch: got %q want %q", got, tc.payload)
			}

			waitForSignalsCleared(t, cctx, env, workflowRun.GetRunID())
			waitForNoSubscribers(t, cctx, sim, tc.subscribeTo)
		})
	}
}

func TestMQTTCollectMessages(t *testing.T) {
	type publish struct {
		topic   string
		payload string
	}

	tests := []struct {
		name         string
		subscribeTo  string
		count        int
		wantPayloads []string
		publishes    []publish
	}{
		{
			name:         "exact_topic",
			subscribeTo:  "/test/multi",
			count:        3,
			wantPayloads: []string{"msg-1", "msg-2", "msg-3"},
			publishes: []publish{
				{topic: "/test/multi", payload: "msg-1"},
				{topic: "/test/multi", payload: "msg-2"},
				{topic: "/test/multi", payload: "msg-3"},
			},
		},
		{
			name:         "multi_level_wildcard",
			subscribeTo:  "/events/#",
			count:        2,
			wantPayloads: []string{"event-alpha", "event-beta"},
			publishes: []publish{
				{topic: "/events/a", payload: "event-alpha"},
				{topic: "/events/b/c", payload: "event-beta"},
			},
		},
		{
			name:         "ignores_unmatched_topics",
			subscribeTo:  "/sensors/temperature",
			count:        1,
			wantPayloads: []string{"matched-after-ignored"},
			publishes: []publish{
				{topic: "/other/topic1", payload: "ignored-1"},
				{topic: "/other/topic2", payload: "ignored-2"},
				{topic: "/other/topic3", payload: "ignored-3"},
				{topic: "/other/topic4", payload: "ignored-4"},
				{topic: "/other/topic5", payload: "ignored-5"},
				{topic: "/sensors/temperature", payload: "matched-after-ignored"},
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			env, sim := newMQTTTestEnv(t)
			defer env.Cleanup()

			workflowRun := env.RunWorkflow("integration_mqtt.star", "on_mqtt_collect",
				map[string]any{"topic": tc.subscribeTo, "count": tc.count})

			cctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()

			waitForSubscription(t, cctx, sim, tc.subscribeTo)

			if mqttSignalCount(t, cctx, env, workflowRun.GetRunID()) == 0 {
				t.Fatalf("expected an mqtt signalstore row while subscribed on %q", tc.subscribeTo)
			}

			for i, p := range tc.publishes {
				if err := sim.Publish(p.topic, []byte(p.payload)); err != nil {
					t.Fatalf("failed to publish message %d: %v", i, err)
				}
			}

			err := workflowRun.GetWithOptions(cctx, nil, client.WorkflowRunGetOptions{
				DisableFollowingRuns: true,
			})
			if err != nil {
				t.Fatalf("workflow failed: %v", err)
			}

			var result []interface{}
			if err := env.QueryWorkflow(
				workflowRun.GetID(), workflowRun.GetRunID(),
				"on_mqtt_collect", &result,
			); err != nil {
				t.Fatalf("failed to query workflow result: %v", err)
			}

			assertPayloads(t, result, tc.wantPayloads)
			waitForSignalsCleared(t, cctx, env, workflowRun.GetRunID())
			waitForNoSubscribers(t, cctx, sim, tc.subscribeTo)
		})
	}
}

func TestMQTTBurstNoLoss(t *testing.T) {
	env, sim := newMQTTTestEnv(t)
	defer env.Cleanup()

	const (
		topic = "/burst/test"
		n     = 200
	)

	run := env.RunWorkflow("integration_mqtt.star", "on_mqtt_burst",
		map[string]any{"topic": topic, "count": n})

	cctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()

	waitForSubscription(t, cctx, sim, topic)

	if mqttSignalCount(t, cctx, env, run.GetRunID()) == 0 {
		t.Fatalf("expected an mqtt signalstore row while subscribed on %q", topic)
	}

	want := make([]string, n)
	for i := 0; i < n; i++ {
		want[i] = fmt.Sprintf("msg-%d", i)
		if err := sim.Publish(topic, []byte(want[i])); err != nil {
			t.Fatalf("publish %d: %v", i, err)
		}
	}

	if err := run.GetWithOptions(cctx, nil, client.WorkflowRunGetOptions{
		DisableFollowingRuns: true,
	}); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}

	var result []interface{}
	if err := env.QueryWorkflow(run.GetID(), run.GetRunID(), "on_mqtt_burst", &result); err != nil {
		t.Fatalf("query: %v", err)
	}

	assertPayloads(t, result, want)
	waitForSignalsCleared(t, cctx, env, run.GetRunID())
	waitForNoSubscribers(t, cctx, sim, topic)
}
