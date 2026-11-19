// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"fmt"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/dsx-ai-factory/remediation-orchestrator/integration/sim/jirasim"
)

func TestJiraDynamicTenantScope_SharedServerProjectScopedWorkflow(t *testing.T) {
	t.Parallel()

	sim, err := jirasim.NewJiraSimulator(jirasim.ConnectionTest)
	if err != nil {
		t.Fatalf("failed to create Jira simulator: %v", err)
	}

	env := NewTestEnvironment(t,
		WithDynamicModuleLoading(),
		WithAdditionalDynamicModuleSpec(tenantNameModuleSpec()),
		WithSimulator("jirasim_test", sim),
	)

	configFor := func(name string) string {
		return fmt.Sprintf(`
[modules.tenantname]
name = %q
`, name)
	}
	tenantAUUID := uuid.New()
	tenantBUUID := uuid.New()
	RegisterTestTenantWithConfig(t, env, tenantAUUID, "jira-dynamic-tenant-a", configFor("tenant-a"))
	RegisterTestTenantWithConfig(t, env, tenantBUUID, "jira-dynamic-tenant-b", configFor("tenant-b"))

	const scriptName = "test_jira_dynamic_shared_server_project_scope.star"
	const script = `
def test_project_scoped_jira(project_key, issue_type, marker, expected_tenant_marker):
    """Create and search Jira issues inside the workflow-selected project scope.

    Args:
        project_key: string, Jira project key to scope through jira.Space
        issue_type: string, Jira issue type to scope through jira.WorkTypeScope
        marker: string, shared summary marker used by both tenants
        expected_tenant_marker: string, tenant config marker expected for this run

    Returns:
        string: workflow result.
    """
    actual_tenant_marker = tenantname.who()
    if actual_tenant_marker != expected_tenant_marker:
        fail("tenant marker = %s, want %s" % (actual_tenant_marker, expected_tenant_marker))

    scope = jira.open("test").space(project_key).work_type(issue_type)
    created = scope.workitem("", create = [
        messaging.field("summary", marker),
    ])

    if not created.key.startswith(project_key + "-"):
        fail("created %s outside project %s" % (created.key, project_key))

    results = scope.workitems('summary ~ "%s"' % marker)
    found_created = False
    for item in results:
        if not item.key.startswith(project_key + "-"):
            fail("project %s scope returned %s" % (project_key, item.key))
        if item.key == created.key:
            found_created = True

    if not found_created:
        fail("project %s scope did not return created issue %s" % (project_key, created.key))

    return created.key

register_workflow(test_project_scoped_jira)
`

	for _, tenantUUID := range []string{tenantAUUID.String(), tenantBUUID.String()} {
		if err := env.AddScriptWithTenant(scriptName, script, tenantUUID); err != nil {
			t.Fatalf("failed to add script for tenant %s: %v", tenantUUID, err)
		}
	}

	const marker = "dca-8876-shared-jira-server"
	runScopedJiraWorkflow := func(tenantUUID, projectKey, expectedTenantMarker string) {
		t.Helper()

		run := env.RunWorkflow(
			scriptName,
			"test_project_scoped_jira",
			map[string]any{
				"project_key":            projectKey,
				"issue_type":             "Bug",
				"marker":                 marker,
				"expected_tenant_marker": expectedTenantMarker,
			},
			WithTenantUUID(tenantUUID),
		)

		if err := run.Get(t.Context(), nil); err != nil {
			t.Fatalf("tenant %s project %s workflow failed: %v", tenantUUID, projectKey, err)
		}

		var createdKey string
		if err := env.QueryWorkflow(run.GetID(), run.GetRunID(), "test_project_scoped_jira", &createdKey); err != nil {
			t.Fatalf("failed to query tenant %s project %s workflow result: %v", tenantUUID, projectKey, err)
		}
		if !strings.HasPrefix(createdKey, projectKey+"-") {
			t.Fatalf("created key = %q, want prefix %q", createdKey, projectKey+"-")
		}
	}

	runScopedJiraWorkflow(tenantAUUID.String(), "TEST", "tenant-a")
	runScopedJiraWorkflow(tenantBUUID.String(), "DEMO", "tenant-b")
	runScopedJiraWorkflow(tenantAUUID.String(), "TEST", "tenant-a")
}
