// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"fmt"
	"time"

	"go.temporal.io/sdk/workflow"
)

// ModuleConfig configures the agent workflows.
//
//moduleforms:title Agent
//moduleforms:summary LLM agent workflows that pick and run tools to resolve a node
type ModuleConfig struct {
	// DefaultCapability is the llm capability agent requests use. The
	// default is standard.
	DefaultCapability string `toml:"default_capability"`
	// DefaultModel is the model agent requests try first. Leave it blank to
	// use the capability's model ladder.
	DefaultModel string `toml:"default_model"`

	// MaxIterations caps the reasoning iterations of one agent run. The
	// default is 20 and the most is 50.
	MaxIterations int `toml:"max_iterations"`

	// RequireApproval makes an agent wait for an operator to approve a tool
	// call. A registered tool still runs without approval unless it is marked
	// approval_required, which is off by default.
	RequireApproval bool `toml:"require_approval"`

	// WorkflowTimeout is how long one agent run may take, as a duration such
	// as 4h. The default is 4h.
	WorkflowTimeout time.Duration `toml:"workflow_timeout"`
}

// Dependencies lets onboarding reject an agent table without llm, which
// every agent run calls. metrics, which it also needs, loads on its own.
func (ModuleConfig) Dependencies() []string {
	return []string{"llm"}
}

const (
	defaultMaxIterations = 20
	maxIterationsLimit   = 50
)

func (c ModuleConfig) Validate() error {
	return nil
}

func (c ModuleConfig) WithDefaults() ModuleConfig {
	if c.DefaultCapability == "" {
		c.DefaultCapability = "standard"
	}

	if c.MaxIterations <= 0 {
		c.MaxIterations = defaultMaxIterations
	}

	if c.MaxIterations > maxIterationsLimit {
		c.MaxIterations = maxIterationsLimit
	}

	if c.WorkflowTimeout <= 0 {
		c.WorkflowTimeout = 4 * time.Hour
	}

	return c
}

func (c *ModuleConfig) GetMaxIterations(ctx workflow.Context) (int, error) {
	var maxIterations int
	encoded := workflow.SideEffect(ctx, func(ctx workflow.Context) interface{} {
		return c.MaxIterations
	})
	err := encoded.Get(&maxIterations)
	if err != nil {
		return 0, fmt.Errorf("failed to get maxIterations from SideEffect: %w", err)
	}

	return maxIterations, nil
}

func (c *ModuleConfig) GetRequireApproval(ctx workflow.Context) (bool, error) {
	var requireApproval bool
	encoded := workflow.SideEffect(ctx, func(ctx workflow.Context) interface{} {
		return c.RequireApproval
	})
	err := encoded.Get(&requireApproval)
	if err != nil {
		return false, fmt.Errorf("failed to get requireApproval from SideEffect: %w", err)
	}

	return requireApproval, nil
}

func (c *ModuleConfig) GetWorkflowTimeout(ctx workflow.Context) time.Duration {
	var workflowTimeout time.Duration
	encoded := workflow.SideEffect(ctx, func(ctx workflow.Context) any {
		return c.WorkflowTimeout
	})
	_ = encoded.Get(&workflowTimeout)
	return workflowTimeout
}
