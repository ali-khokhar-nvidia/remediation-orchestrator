// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package llm

import (
	"fmt"
	"strings"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/llmclient"
)

// ModuleConfig holds everything needed to talk to a configured
// /chat/completions API and decide which model ladder should service a given
// capability request. It is loaded from the [modules.llm] TOML section.
//
//moduleforms:title LLM
//moduleforms:summary Chat completions client that scripts and the analysis modules call
type ModuleConfig struct {
	// APIKey is the key the /chat/completions API accepts.
	APIKey string `toml:"api_key" form:"required,secret,label=API Key"`
	// BaseURL is the base URL of the /chat/completions API.
	BaseURL string `toml:"base_url" form:"required"`

	// Capabilities maps capability names to model ladders. A map of lists has
	// no form field, so it stays in raw TOML.
	Capabilities map[string][]string `toml:"capabilities" form:"-"`
	// DefaultCapability is the capability a request without one uses. It must
	// name one of capabilities when those are set. The default is standard.
	DefaultCapability string `toml:"default_capability"`
	// DefaultModel is the model a request uses when no capability ladder
	// applies. Required unless capabilities is set, which only TOML can do.
	DefaultModel string `toml:"default_model"`

	// Temperature is the sampling temperature a request without one uses.
	// Leave it at 0 to use the model's default.
	Temperature float32 `toml:"temperature"`
	// TopP is the nucleus sampling value a request without one uses. Leave it
	// at 0 to use the model's default.
	TopP float32 `toml:"top_p"`
	// MaxTokens caps the tokens of a response for a request that sets no cap.
	// Leave it blank for no cap.
	MaxTokens *int `toml:"max_tokens"`
	// ReasoningEffort is low, medium, high or minimal, for a request that sets
	// none. The high_reasoning capability always uses high. Leave it blank to
	// use the model's default.
	ReasoningEffort string `toml:"reasoning_effort"`
}

func (c ModuleConfig) Validate() error {
	if c.APIKey == "" {
		return fmt.Errorf("api_key is required")
	}
	if strings.TrimSpace(c.BaseURL) == "" {
		return fmt.Errorf("base_url is required")
	}
	if c.ReasoningEffort != "" {
		switch c.ReasoningEffort {
		case "low", "medium", "high", "minimal":
		default:
			return fmt.Errorf("reasoning_effort must be one of [low medium high minimal], got %q", c.ReasoningEffort)
		}
	}
	if len(c.Capabilities) > 0 && c.DefaultCapability != "" {
		if _, ok := c.Capabilities[c.DefaultCapability]; !ok {
			return fmt.Errorf("default_capability %q not found in capabilities", c.DefaultCapability)
		}
	}
	if len(c.Capabilities) == 0 && c.DefaultModel == "" {
		return fmt.Errorf("either capabilities must be set or default_model must be set")
	}
	return nil
}

func (c ModuleConfig) WithDefaults() ModuleConfig {
	cfg := c
	if cfg.MaxTokens != nil {
		v := *cfg.MaxTokens
		cfg.MaxTokens = &v
	}
	if cfg.DefaultCapability == "" {
		cfg.DefaultCapability = "standard"
	}
	if cfg.DefaultModel == "" && cfg.Capabilities != nil {
		if ladder, ok := cfg.Capabilities[cfg.DefaultCapability]; ok && len(ladder) > 0 {
			cfg.DefaultModel = ladder[0]
		}
	}
	return cfg
}

// ResolveModels turns a capability+model request into (primary model,
// resolved capability name, full attempt ladder). An unknown capability
// falls back to DefaultCapability; an explicit model is always tried first.
func (c ModuleConfig) ResolveModels(reqCapability, reqModel string) (resolvedModel, resolvedCapability string, attemptModels []string) {
	reqCapability = strings.TrimSpace(reqCapability)
	reqModel = strings.TrimSpace(reqModel)

	capName := reqCapability
	if capName == "" {
		capName = c.DefaultCapability
	}

	var ladder []string
	var ladderOK bool
	if c.Capabilities != nil {
		ladder, ladderOK = c.Capabilities[capName]
	}
	if (!ladderOK || len(ladder) == 0) && capName != c.DefaultCapability && c.Capabilities != nil {
		if d, ok := c.Capabilities[c.DefaultCapability]; ok && len(d) > 0 {
			capName = c.DefaultCapability
			ladder = d
			ladderOK = true
		}
	}
	if !ladderOK || len(ladder) == 0 {
		capName = ""
	}

	attemptModels = llmclient.BuildAttemptList(reqModel, ladder)
	if len(attemptModels) == 0 {
		attemptModels = llmclient.BuildAttemptList(c.DefaultModel, nil)
	}

	if reqModel != "" {
		resolvedModel = reqModel
	} else if len(attemptModels) > 0 {
		resolvedModel = attemptModels[0]
	}
	resolvedCapability = capName
	return resolvedModel, resolvedCapability, attemptModels
}

// BuildChatArgs fills in Model/AttemptModels plus the sampling parameters on
// the supplied args using the requested capability+model and this config's
// defaults. Fields already set on args are preserved.
func (c ModuleConfig) BuildChatArgs(args llmclient.ChatArgs, capability, model string) llmclient.ChatArgs {
	_, resolvedCapability, ladder := c.ResolveModels(capability, model)

	args.Capability = resolvedCapability

	if len(ladder) > 0 {
		args.Model = ladder[0]
		args.AttemptModels = ladder
	}

	if args.Temperature == 0 {
		args.Temperature = c.Temperature
	}
	if args.TopP == 0 {
		args.TopP = c.TopP
	}
	if args.MaxTokens == 0 && c.MaxTokens != nil {
		args.MaxTokens = *c.MaxTokens
	}
	if args.ReasoningEffort == "" {
		if resolvedCapability == "high_reasoning" {
			args.ReasoningEffort = "high"
		} else {
			args.ReasoningEffort = c.ReasoningEffort
		}
	}
	return args
}
