// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	commonpb "go.temporal.io/api/common/v1"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalcodec"
)

// AgentRunUsage distinguishes unavailable historical usage from recorded zero counts.
type AgentRunUsage struct {
	Model        *string `json:"model,omitempty"`
	TokensInput  *int64  `json:"tokens_input,omitempty"`
	TokensOutput *int64  `json:"tokens_output,omitempty"`
}

func recordedAgentUsage(model string, input, output int64) AgentRunUsage {
	usage := AgentRunUsage{TokensInput: &input, TokensOutput: &output}
	if model != "" {
		usage.Model = &model
	}
	return usage
}

func decodeAgentWorkflowResult(payload *commonpb.Payload) (*AgentWorkflowResults, AgentRunUsage, error) {
	var result AgentWorkflowResults
	if err := temporalcodec.FromPayload(payload, &result); err != nil {
		return nil, AgentRunUsage{}, err
	}
	if result.Model != "" {
		// Usage-bearing results omit zero counts, whereas older results have no usage fields.
		return &result, recordedAgentUsage(result.Model, result.TokensInput, result.TokensOutput), nil
	}
	var usage AgentRunUsage
	if err := temporalcodec.FromPayload(payload, &usage); err != nil {
		return nil, AgentRunUsage{}, err
	}
	usage.Model = nil
	return &result, usage, nil
}
