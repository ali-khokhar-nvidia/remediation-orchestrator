// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nexus

import (
	"fmt"
	"slices"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/nexusdiscovery"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/nexuslifecycle"
)

func checkCapacity(st *runState) error {
	st.pending = slices.DeleteFunc(st.pending, func(f workflow.Future) bool { return f.IsReady() })
	if len(st.pending) >= maxConcurrentCalls {
		return fmt.Errorf("this run already has %d Nexus calls in flight, the most Temporal allows; "+
			"bound the fan-out, for example with patterns.pool(..., concurrency = %d)", len(st.pending), maxConcurrentCalls)
	}
	return nil
}

func (m *Module) description(svc nexuslifecycle.Service, result nexusdiscovery.LookupResult) (nexusdiscovery.Description, error) {
	if result.Exhausted {
		return nexusdiscovery.Description{}, fmt.Errorf("Nexus discovery for service %q exhausted its four-hour retry budget; the service may be unavailable or misconfigured", svc.String())
	}
	if !result.Ready {
		return nexusdiscovery.Description{}, fmt.Errorf("Nexus service %q discovery is pending: it has never been successfully discovered in the current cache generation; it may be unavailable or misconfigured", svc.String())
	}
	if err := result.Description.Validate(svc.Name); err != nil {
		return nexusdiscovery.Description{}, err
	}
	return result.Description, nil
}
