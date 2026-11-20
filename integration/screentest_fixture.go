// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"testing"

	"github.com/google/uuid"
)

// screentestTenantTOML is the per-tenant module configuration override used
// by the two-tenant screentest fixture. It configures screentest and every
// module it hard-depends on.
//
// The slurm block carries the fields its ModuleConfig.Validate still
// requires. cluster_id is passed only to satisfy that existing validation,
// not as new tenant-scoping plumbing.
const screentestTenantTOML = `
[modules.noderegistry]

[modules.ssh]
user = "test-user"

[modules.ssh.client_options.default]
known_hosts_file = ""

[modules.command]
default_timeout = "30s"
execution_method = "ssh"

[modules.history]

[modules.slurm]
sync_enabled = false
sync_interval = "1h"
cluster_id = "test-cluster"
breakfix_batch_size = 1
scontrol_node_tag = "scontrol"

[modules.screentest]
`

// registerScreentestTenant registers a single tenant configured to load the
// screentest module from configTOML and returns its UUID. Pass
// screentestTenantTOML for the standard dependency set, or a variant when a
// test needs tenants whose configs differ.
//
// This is the shared primitive for the screentest multi-tenant tests:
// compose it per tenant on one dynamic-loader env (NewTestEnvironment with
// WithDynamicModuleLoading) so later phases (query isolation, end-to-end
// orchestration) can register tenants with independent configs rather than a
// single baked-in shape.
func registerScreentestTenant(t *testing.T, env *TestEnvironment, tenantID, configTOML string) uuid.UUID {
	t.Helper()

	tenantUUID := uuid.New()
	RegisterTestTenantWithConfig(t, env, tenantUUID, tenantID, configTOML)
	return tenantUUID
}
