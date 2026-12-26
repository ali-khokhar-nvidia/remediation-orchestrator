// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"context"
	"fmt"
	"time"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/moduleloader"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

type tenantNameConfig struct {
	Name string `toml:"name"`
}

func (c tenantNameConfig) Validate() error {
	if c.Name == "" {
		return fmt.Errorf("name is required")
	}
	return nil
}

type tenantNameModule struct {
	name string
}

func (m *tenantNameModule) Doc() string { return "test module exposing the tenant name" }
func (m *tenantNameModule) Bindings() scriptrt.StarDict {
	return scriptrt.StarDict{
		"who": scriptrt.MakeStarFn(
			"Returns the configured tenant name.",
			[]scriptrt.Param{},
			[]scriptrt.Return{{Name: "name", Doc: "The tenant name configured for this module."}},
			func(_ workflow.Context) (string, error) {
				return m.name, nil
			},
		),
	}
}

// TenantNameModuleSpec builds the `tenantname` test module, whose `who()` returns
// the `name` in the tenant's module config. A test uses it to tell which tenant's
// config built a module instance.
func TenantNameModuleSpec() moduleloader.ModuleSpecConstructor {
	return moduleloader.NewModuleSpec("tenantname", func(cfg *tenantNameConfig, _ *moduleloader.ParsedTOMLConfig, _ moduleloader.ModuleInfra, _ *modules.Loader, _ worker.Worker) (scriptrt.Module, error) {
		return &tenantNameModule{name: cfg.Name}, nil
	})
}

// NewChannelModule creates a testing module that allows for sending and receiving messages on a channel.
// This is useful for workflows that need to communicate and/or wait for events from the test environment.
// **DO NOT** use this module or copy its function-blocking patterns for production workflow code.
// Use blocking and synchronization APIs provided by the Temporal SDK instead.
// https://docs.temporal.io/develop/go/selectors
func NewChannelModule(w worker.Worker, ch chan string, timeout time.Duration) scriptrt.Module {
	type Message struct {
		Message string
	}
	sendFn := temporalutil.RegisterActivity(w, "channel", "send", func(ctx context.Context, message Message) (*Message, error) {
		ch <- message.Message
		return nil, nil
	}, temporalutil.DefaultFastTimeout)
	receiveFn := temporalutil.RegisterActivity(w, "channel", "receive", func(ctx context.Context, _ Message) (*Message, error) {
		select {
		case message := <-ch:
			return &Message{Message: message}, nil
		case <-time.After(timeout):
			return nil, fmt.Errorf("timeout waiting for message")
		}
	}, temporalutil.DefaultFastTimeout)

	return scriptrt.ModuleFunc("channel", func() scriptrt.StarDict {
		return scriptrt.StarDict{
			"send": scriptrt.MakeStarFn(
				"Send a message to the channel.",
				[]scriptrt.Param{
					{Name: "message", Doc: "The message to send to the channel."},
				},
				[]scriptrt.Return{},
				func(ctx workflow.Context, message string) error {
					if _, err := sendFn(ctx, Message{Message: message}).Get(ctx); err != nil {
						return fmt.Errorf("failed to send message: %w", err)
					}
					return nil
				},
			),
			"receive": scriptrt.MakeStarFn(
				"Receive a message from the channel.",
				[]scriptrt.Param{},
				[]scriptrt.Return{
					{Name: "message", Doc: "The message received from the channel."},
				},
				func(ctx workflow.Context) (string, error) {
					message, err := receiveFn(ctx, Message{}).Get(ctx)
					if err != nil {
						return "", fmt.Errorf("failed to receive message: %w", err)
					}
					return message.Message, nil
				},
			),
		}
	})
}
