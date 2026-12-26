// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package common

import (
	"fmt"
	"math"
	"time"

	"go.temporal.io/sdk/temporal"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

// RetryPolicy configures Temporal retries for one NICo activity.
type RetryPolicy struct {
	// InitialInterval is the delay before the first retry. Zero uses Temporal's default.
	InitialInterval time.Duration
	// BackoffCoefficient multiplies the delay after each retry. Zero uses Temporal's default.
	BackoffCoefficient float64
	// MaximumInterval caps the delay between retries. Zero uses Temporal's default.
	MaximumInterval time.Duration
	// MaximumAttempts is the total number of activity attempts, including the initial attempt.
	MaximumAttempts int32
}

// NewRetryPolicy validates and constructs a bounded retry policy.
func NewRetryPolicy(
	maximumAttempts int64,
	initialInterval time.Duration,
	backoffCoefficient float64,
	maximumInterval time.Duration,
) (*RetryPolicy, error) {
	if maximumAttempts < 1 || maximumAttempts > math.MaxInt32 {
		return nil, fmt.Errorf("nico: retry maximum_attempts must be between one and %d; use retry_until_timeout for no attempt limit", math.MaxInt32)
	}
	if initialInterval < 0 {
		return nil, fmt.Errorf("nico: retry initial_interval cannot be negative")
	}
	if math.IsNaN(backoffCoefficient) || math.IsInf(backoffCoefficient, 0) || (backoffCoefficient != 0 && backoffCoefficient < 1) {
		return nil, fmt.Errorf("nico: retry backoff_coefficient must be zero or a finite value of at least one")
	}
	if maximumInterval < 0 {
		return nil, fmt.Errorf("nico: retry maximum_interval cannot be negative")
	}
	if initialInterval > 0 && maximumInterval > 0 && maximumInterval < initialInterval {
		return nil, fmt.Errorf("nico: retry maximum_interval cannot be less than initial_interval")
	}

	return &RetryPolicy{
		InitialInterval:    initialInterval,
		BackoffCoefficient: backoffCoefficient,
		MaximumInterval:    maximumInterval,
		MaximumAttempts:    int32(maximumAttempts),
	}, nil
}

// NewRetryPolicyFromStarlark converts a Starlark retry policy value.
func NewRetryPolicyFromStarlark(value starlark.Value) (*RetryPolicy, error) {
	if value == nil {
		return nil, fmt.Errorf("nico: retry policy value cannot be nil")
	}
	// None intentionally represents an omitted optional retry policy.
	if value == starlark.None {
		return nil, nil
	}

	converted, err := scriptrt.FromStarValue(value)
	if err != nil {
		return nil, fmt.Errorf("nico: convert retry policy: %w", err)
	}
	policy, ok := converted.(*RetryPolicy)
	if !ok {
		return nil, fmt.Errorf("nico: retry must be None or a policy from nico.grpc or nico.rest, got %s", value.Type())
	}

	return policy, nil
}

// AsTemporalPolicy converts the policy to Temporal's retry policy type.
func (p *RetryPolicy) AsTemporalPolicy() *temporal.RetryPolicy {
	return &temporal.RetryPolicy{
		InitialInterval:    p.InitialInterval,
		BackoffCoefficient: p.BackoffCoefficient,
		MaximumInterval:    p.MaximumInterval,
		MaximumAttempts:    p.MaximumAttempts,
	}
}

// Attrs exposes RetryPolicy to Starlark.
func (p *RetryPolicy) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"initial_interval":    scriptrt.MakeStarValue("Delay before the first retry.", p.InitialInterval),
		"backoff_coefficient": scriptrt.MakeStarValue("Multiplier applied to each retry delay.", p.BackoffCoefficient),
		"maximum_interval":    scriptrt.MakeStarValue("Maximum delay between retries.", p.MaximumInterval),
		"maximum_attempts":    scriptrt.MakeStarValue("Maximum activity attempts; one disables retries and zero is unlimited.", p.MaximumAttempts),
	}
}

// ActivityOptionsFromStarlark leaves registration defaults intact for an omitted
// retry policy and otherwise applies the caller's policy to this activity only.
func ActivityOptionsFromStarlark(retry starlark.Value) ([]temporalutil.ActivityOption, error) {
	policy, err := NewRetryPolicyFromStarlark(retry)
	if err != nil {
		return nil, err
	}
	if policy == nil {
		return nil, nil
	}

	return []temporalutil.ActivityOption{
		temporalutil.WithActivityRetryPolicy(policy.AsTemporalPolicy()),
	}, nil
}

// StarlarkRetryPolicyParam describes an optional retry policy parameter.
func StarlarkRetryPolicyParam() scriptrt.Param {
	return scriptrt.Param{
		Name:     "retry",
		Doc:      "Temporal activity retry policy. None disables automatic retries.",
		Optional: true,
		Default:  starlark.None,
	}
}

// StarlarkRetryPolicyType registers one shared type independently of generated models.
func StarlarkRetryPolicyType() scriptrt.StarType {
	return scriptrt.MakeStarTypeWithName("Temporal retry policy for one NICo activity.", &RetryPolicy{}, "nico.RetryPolicy")
}

// StarlarkRetryPolicyBindings exposes the same constructors and presets in both modules.
func StarlarkRetryPolicyBindings() scriptrt.StarDict {
	return scriptrt.StarDict{
		"no_retry": scriptrt.MakeStarValue(
			"Disable automatic retries for a NICo call.",
			&RetryPolicy{MaximumAttempts: 1},
		),
		"retry_until_timeout": scriptrt.MakeStarValue(
			"Remove the attempt limit for a NICo call; its activity timeout still bounds retries.",
			&RetryPolicy{MaximumAttempts: 0},
		),
		"retry_policy": scriptrt.MakeStarFn(
			"Build a bounded Temporal activity retry policy for a NICo call. Zero interval and backoff values use Temporal defaults.",
			[]scriptrt.Param{
				{Name: "maximum_attempts", Doc: "Maximum activity attempts; one disables retries."},
				{Name: "initial_interval", Doc: "Delay before the first retry.", Optional: true, Default: time.Duration(0)},
				{Name: "backoff_coefficient", Doc: "Multiplier applied to each retry delay.", Optional: true, Default: float64(0)},
				{Name: "maximum_interval", Doc: "Maximum delay between retries.", Optional: true, Default: time.Duration(0)},
			},
			[]scriptrt.Return{{Name: "policy", Doc: "Retry policy accepted by every NICo REST and gRPC function."}},
			NewRetryPolicy,
			scriptrt.AllowDuringValidation(),
		),
	}
}
