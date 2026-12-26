// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package http

import (
	"fmt"
	"math"
	"time"

	"go.temporal.io/sdk/temporal"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

// RetryPolicy configures Temporal retries for one HTTP activity.
type RetryPolicy struct {
	InitialInterval        time.Duration
	BackoffCoefficient     float64
	MaximumInterval        time.Duration
	MaximumAttempts        int32
	NonRetryableErrorTypes []string
}

// Attrs exposes RetryPolicy to Starlark.
func (p *RetryPolicy) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"initial_interval":          scriptrt.MakeStarValue("Delay before the first retry.", p.InitialInterval),
		"backoff_coefficient":       scriptrt.MakeStarValue("Multiplier applied to each retry delay.", p.BackoffCoefficient),
		"maximum_interval":          scriptrt.MakeStarValue("Maximum delay between retries.", p.MaximumInterval),
		"maximum_attempts":          scriptrt.MakeStarValue("Maximum activity attempts; one disables retries and zero is unlimited.", p.MaximumAttempts),
		"non_retryable_error_types": scriptrt.MakeStarValue("Activity error types that Temporal must not retry.", p.NonRetryableErrorTypes),
	}
}

func newRetryPolicy(
	initialInterval time.Duration,
	backoffCoefficient float64,
	maximumInterval time.Duration,
	maximumAttempts int64,
	nonRetryableErrorTypes []string,
) (*RetryPolicy, error) {
	if initialInterval < 0 {
		return nil, fmt.Errorf("http: retry initial_interval cannot be negative")
	}
	if backoffCoefficient != 0 && backoffCoefficient < 1 {
		return nil, fmt.Errorf("http: retry backoff_coefficient must be zero or at least one")
	}
	if maximumInterval < 0 {
		return nil, fmt.Errorf("http: retry maximum_interval cannot be negative")
	}
	if initialInterval > 0 && maximumInterval > 0 && maximumInterval < initialInterval {
		return nil, fmt.Errorf("http: retry maximum_interval cannot be less than initial_interval")
	}
	if maximumAttempts < 0 || maximumAttempts > math.MaxInt32 {
		return nil, fmt.Errorf("http: retry maximum_attempts must be between zero and %d", math.MaxInt32)
	}

	return &RetryPolicy{
		InitialInterval:        initialInterval,
		BackoffCoefficient:     backoffCoefficient,
		MaximumInterval:        maximumInterval,
		MaximumAttempts:        int32(maximumAttempts),
		NonRetryableErrorTypes: nonRetryableErrorTypes,
	}, nil
}

func (p *RetryPolicy) temporalPolicy() *temporal.RetryPolicy {
	if p == nil {
		return nil
	}
	return &temporal.RetryPolicy{
		InitialInterval:        p.InitialInterval,
		BackoffCoefficient:     p.BackoffCoefficient,
		MaximumInterval:        p.MaximumInterval,
		MaximumAttempts:        p.MaximumAttempts,
		NonRetryableErrorTypes: append([]string(nil), p.NonRetryableErrorTypes...),
	}
}

func retryPolicyFromStar(value starlark.Value) (*RetryPolicy, error) {
	if value == nil || value == starlark.None {
		return nil, nil
	}

	// The Boolean form predates configurable policies. Keep accepting it so a
	// pinned script can replay after workers adopt the new module implementation.
	if enabled, ok := value.(starlark.Bool); ok {
		if bool(enabled) {
			return nil, nil
		}
		return &RetryPolicy{MaximumAttempts: 1}, nil
	}

	converted, err := scriptrt.FromStarValue(value)
	if err != nil {
		return nil, fmt.Errorf("http: convert retry policy: %w", err)
	}
	policy, ok := converted.(*RetryPolicy)
	if !ok {
		return nil, fmt.Errorf("http: retry must be None or a policy from http.retry_policy, got %s", value.Type())
	}
	return policy, nil
}

func retryParam() scriptrt.Param {
	return scriptrt.Param{
		Name:     "retry",
		Doc:      "Temporal activity retry policy from http.retry_policy. None preserves the existing Remediation Orchestrator default. The legacy True/False form remains supported for compatibility.",
		Optional: true,
		Default:  starlark.None,
	}
}
