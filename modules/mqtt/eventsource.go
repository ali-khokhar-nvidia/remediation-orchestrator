// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"fmt"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/patterns"
	signalstoremod "github.com/dsx-ai-factory/remediation-orchestrator/modules/signalstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/starvalue"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
)

const moduleName = "mqtt"

// OnTopicEventSource fires when an MQTT message arrives on the configured topic.
type OnTopicEventSource struct {
	topic string

	registerFn temporalutil.ExecuteActivityFunc[registerArgs, registerResult]

	signalName      string
	receivedPayload string
}

func executeCreateMQTTSignal(ctx workflow.Context, metadata map[string]any) (*signalstoremod.CreateSignalResult, error) {
	return signalstoremod.NewCreateSignalActivityFunc(moduleName, "on_topic")(ctx, signalstoremod.CreatePollerSignalArgs{Metadata: metadata}).Get(ctx)
}

func (s *OnTopicEventSource) SourceEvents(ctx workflow.Context, _ *patterns.Precursor, sink *patterns.EventSink) {
	if s.signalName == "" {
		info := workflow.GetInfo(ctx)

		result, err := executeCreateMQTTSignal(ctx, map[string]any{
			"topic": s.topic,
		})
		if err != nil {
			panic(fmt.Sprintf("failed to create MQTT signal: %v", err))
		}
		if result == nil {
			panic("failed to create MQTT signal: nil result")
		}
		s.signalName = result.SignalName

		if _, err := s.registerFn(ctx, registerArgs{
			Topic:      s.topic,
			WorkflowID: info.WorkflowExecution.ID,
			RunID:      info.WorkflowExecution.RunID,
			SignalName: s.signalName,
		}).Get(ctx); err != nil {
			panic(fmt.Sprintf("failed to register MQTT topic %q: %v", s.topic, err))
		}
	}

	sink.AddReceiveNoDiscard(ctx, workflow.GetSignalChannel(ctx, s.signalName), func(c workflow.ReceiveChannel, _ bool) {
		var payload string
		c.Receive(ctx, &payload)
		s.receivedPayload = payload
	})
}

func (s *OnTopicEventSource) Result(_ workflow.Context) (any, error) {
	return s.receivedPayload, nil
}

func (s *OnTopicEventSource) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"topic": scriptrt.MakeStarValue("The MQTT topic this source subscribes to.", s.topic),
		"value": scriptrt.MakeStarFn(
			"The message payload received when this event source was selected.",
			nil,
			[]scriptrt.Return{
				{Name: "value", Doc: "The MQTT message payload string."},
			},
			func(_ workflow.Context) (string, error) {
				return s.receivedPayload, nil
			}),
	}
}

func (s *OnTopicEventSource) Hash() (uint32, error) {
	return starvalue.String(fmt.Sprintf("mqtt:on_topic:%s", s.topic)).Hash()
}
