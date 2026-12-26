// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nexus

import (
	"fmt"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/nexusdiscovery"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/nexuslifecycle"
)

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
