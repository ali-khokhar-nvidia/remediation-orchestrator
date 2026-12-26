// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package uitest

import (
	"context"
	"strconv"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/integration"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

// brokenNodeEntries defines each breakfix lifecycle to seed.
// Multiple entries for the same hostname create separate breakfix IDs,
// so grouping by hostname produces multi-row groups.
var brokenNodeEntries = []struct {
	hostname  string
	reason    string
	clusterID string
}{
	{"test-broken-node-001", "GPU failure", "cluster-a"},
	{"test-broken-node-001", "GPU failure", "cluster-b"},
	{"test-broken-node-001", "GPU failure", "cluster-c"},
	{"test-broken-node-002", "NIC failure", "cluster-d"},
	{"test-broken-node-002", "NIC failure", "cluster-e"},
	{"test-broken-node-003", "Memory error", "cluster-f"},
	{"test-broken-node-003", "Memory error", "cluster-g"},
	{"test-broken-node-004", "GPU failure", "cluster-h"},
}

// brokenNodeHostnames are the unique hostnames seeded as "broken" nodes for monitor tests.
var brokenNodeHostnames = []string{
	"test-broken-node-001",
	"test-broken-node-002",
	"test-broken-node-003",
	"test-broken-node-004",
}

func init() {
	RegisterBeforeEnvStartedSetup("monitor.spec.ts", func() []integration.TestOption {
		return []integration.TestOption{
			integration.WithTestUserRole("maintainer"),
		}
	})
	RegisterBeforeEnvStartedSetup("monitor-no-ticket.spec.ts", func() []integration.TestOption {
		return []integration.TestOption{
			integration.WithTestUserRole("maintainer"),
			// An empty override would retain Jira defaults instead of exercising the ticket-free layout.
			integration.WithModuleConfig("monitor", `
jira_issue_projects = []
provider_issue_prefix = ""
`),
		}
	})
	RegisterBeforeEnvStartedSetup("monitor-teleport.spec.ts", func() []integration.TestOption {
		return []integration.TestOption{
			integration.WithTestUserRole("maintainer"),
			integration.WithModuleConfig("monitor", `
[teleport_console]
proxy_address = "teleport.example.com:443"
identifier_key = "teleport"
`),
		}
	})

	RegisterAfterEnvStartedSetup("monitor.spec.ts", func(env *integration.TestEnvironment) {
		seedMonitorTestData(env)
		data := map[string]string{}
		for name, value := range map[string]string{
			"METADATA": "example\"\\\ninjected = True\n#",
			"COMMAND":  `echo \"; injected = True; #`,
		} {
			literal := strconv.Quote(value)
			parsed, _, err := scriptrt.NewREPLSession(env.Runtime, nil).Execute(nil, literal)
			if err != nil || parsed.String() != literal {
				env.T.Fatalf("Starlark fixture %s did not round-trip: %v", name, err)
			}
			data["REPL_"+name] = value
			data["REPL_"+name+"_LITERAL"] = literal
		}
		PassDataToPlaywrightTest(env.T, "monitor.spec.ts", data)
	})
	RegisterAfterEnvStartedSetup("monitor-no-ticket.spec.ts", seedMonitorTestData)
	RegisterAfterEnvStartedSetup("monitor-teleport.spec.ts", func(env *integration.TestEnvironment) {
		seedMonitorTestData(env)
	})
}

func seedMonitorTestData(env *integration.TestEnvironment) {
	ctx := context.Background()

	// Insert a closed breakfix session with both ENTERED_BREAKFIX and EXITED_BREAKFIX events for the first broken node
	now := time.Now()
	_, err := env.Pool.Exec(ctx,
		`INSERT INTO node_history (hostname, workflow_id, run_id, event_type, tags, created_at, occurred_at, breakfix_id, cluster_id)
			VALUES ($1, $2, $3, $4, $5, $6, $7, NEXTVAL('breakfix_id_seq'), $8)`,
		brokenNodeHostnames[0],
		"test-workflow-id",
		"test-run-id",
		history.ENTERED_BREAKFIX,
		map[string]string{"reason": "Test breakfix for UI tests", "component": "GPU"},
		now.Add(-2*time.Hour),
		now.Add(-2*time.Hour),
		"test-cluster",
	)
	if err != nil {
		env.T.Fatalf("Failed to insert closed breakfix session for %s: %v", brokenNodeHostnames[0], err)
	}
	_, err = env.Pool.Exec(ctx,
		`INSERT INTO node_history (hostname, workflow_id, run_id, event_type, tags, created_at, occurred_at, breakfix_id, cluster_id)
			VALUES ($1, $2, $3, $4, $5, $6, $7, NEXTVAL('breakfix_id_seq'), $8)`,
		brokenNodeHostnames[0],
		"test-workflow-id",
		"test-run-id",
		history.EXITED_BREAKFIX,
		map[string]string{"reason": "Test breakfix for UI tests", "component": "GPU"},
		now.Add(-1*time.Hour),
		now.Add(-1*time.Hour),
		"test-cluster",
	)
	if err != nil {
		env.T.Fatalf("Failed to insert EXITED_BREAKFIX for %s: %v", brokenNodeHostnames[0], err)
	}

	// Insert deterministic "broken" nodes - these have ENTERED_BREAKFIX but no EXITED_BREAKFIX
	// so they will appear in the monitor page's BrokenNodes() query.
	// Each entry gets its own breakfix_id via NEXTVAL, so the same hostname can appear
	// multiple times (separate breakfix lifecycles) to test group-by.
	for i, entry := range brokenNodeEntries {
		offset := time.Duration(i) * time.Minute
		runID := "test-run-id"
		// Seed one row without run_id so overflow actions can exercise disabled-link behavior.
		if entry.hostname == "test-broken-node-004" {
			runID = ""
		}

		// First insert ENTERED_BREAKFIX event - this creates a new breakfix_id
		_, err = env.Pool.Exec(ctx,
			`INSERT INTO node_history (hostname, workflow_id, run_id, event_type, tags, created_at, occurred_at, breakfix_id, cluster_id)
				VALUES ($1, $2, $3, $4, $5, $6, $7, NEXTVAL('breakfix_id_seq'), $8)`,
			entry.hostname,
			"test-workflow-id",
			runID,
			history.ENTERED_BREAKFIX,
			map[string]string{"reason": entry.reason, "component": "GPU"},
			now.Add(-1*time.Hour+offset),
			now.Add(-1*time.Hour+offset),
			entry.clusterID,
		)
		if err != nil {
			env.T.Fatalf("Failed to insert ENTERED_BREAKFIX for %s (entry %d): %v", entry.hostname, i, err)
		}

		// Add a DIAGNOSED event to make the timeline more realistic
		_, err = env.Pool.Exec(ctx,
			`INSERT INTO node_history (hostname, workflow_id, run_id, event_type, tags, created_at, occurred_at, breakfix_id, cluster_id)
				VALUES ($1, $2, $3, $4, $5, $6, $7,
					(SELECT MAX(breakfix_id) FROM node_history WHERE hostname=$1 AND event_type=$8),
					$9)`,
			entry.hostname,
			"test-workflow-id",
			runID,
			history.DIAGNOSED,
			map[string]string{"component": "GPU", "signature": "test-sig"},
			now.Add(-30*time.Minute+offset),
			now.Add(-30*time.Minute+offset),
			history.ENTERED_BREAKFIX,
			entry.clusterID,
		)
		if err != nil {
			env.T.Fatalf("Failed to insert DIAGNOSED for %s (entry %d): %v", entry.hostname, i, err)
		}
	}
	env.T.Logf("Seeded %d broken node breakfixes across %d unique hostnames for monitor tests",
		len(brokenNodeEntries), len(brokenNodeHostnames))
}
