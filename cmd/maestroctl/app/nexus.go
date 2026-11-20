// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package app

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/peterbourgon/ff/v3/ffcli"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/nexuslifecycle"
)

func newNexusCommand(stdout, stderr io.Writer, client *http.Client) *ffcli.Command {
	flags := newFlagSet("maestroctl nexus", stderr)
	manifest := flags.String("manifest", "", "deployment Nexus manifest TOML")
	deploymentFile := flags.String("deployment", "", "deployment.yaml with NRO connection and authentication settings")
	tenantUUID := flags.String("tenant", "", "UUID of a tenant applying Nexus; defaults to the server's selected tenant")
	apply := flags.Bool("apply", false, "persist the proposed catalog; default prints a read-only plan")
	acceptance := flags.String("accept-removals", "", "exact acceptance token printed by the plan")
	wait := flags.Duration("wait", 0, "after applying, wait this long for retirement reconciliation before deregistering satellites")
	tunnels := tunnelFlag{}
	flags.Var(tunnels, "tunnel", "local Teleport application tunnel as APP=ADDRESS")
	return &ffcli.Command{
		Subcommands: []*ffcli.Command{newNexusFlushCommand(stdout, stderr, client)},
		Name:        "nexus", ShortUsage: "maestroctl nexus -deployment FILE -manifest FILE [-apply -accept-removals TOKEN -wait 5m]", ShortHelp: "Plan or apply a deployment's Nexus service inventory.", FlagSet: flags,
		Exec: func(ctx context.Context, args []string) error {
			if len(args) > 0 || *manifest == "" || *deploymentFile == "" {
				return fmt.Errorf("nexus requires -deployment and -manifest and accepts no positional arguments")
			}
			if *wait < 0 || (*wait > 0 && !*apply) {
				return fmt.Errorf("-wait requires -apply and a positive duration")
			}
			catalog, err := nexuslifecycle.LoadCatalog(*manifest)
			if err != nil {
				return err
			}
			config, err := readDeploymentConfig(*deploymentFile)
			if err != nil {
				return err
			}
			connections, err := deploymentConnections(ctx, client, []deployment{{name: "nexus", config: config}}, tunnels)
			if err != nil {
				return err
			}
			connection, err := connections["nexus"]()
			if err != nil {
				return err
			}
			route := []string{"api", "v1", "nexus", "catalog", "plan"}
			method, operation := http.MethodPost, "plan"
			var input any = catalog
			if *apply {
				route = route[:len(route)-1]
				method, operation = http.MethodPut, "apply"
				input = nexuslifecycle.ApplyRequest{Catalog: catalog, Acceptance: *acceptance}
			}
			endpoint, err := apiEndpoint(connection.server, route...)
			if err != nil {
				return err
			}
			body, err := json.Marshal(input)
			if err != nil {
				return err
			}
			plan, err := requestJSON[nexuslifecycle.Plan](ctx, client, apiRequest{
				headers: nexusTenantHeaders(*tenantUUID),
				subject: "Nexus catalog", operation: operation, method: method,
				endpoint: endpoint, auth: connection.auth, body: body, mediaType: "application/json",
			})
			if err != nil {
				return err
			}
			if err = json.NewEncoder(stdout).Encode(plan); err != nil {
				return err
			}
			if !*apply && len(plan.Removals) > 0 {
				return fmt.Errorf("Nexus deployment removes dependencies; review the report and explicitly accept its token when applying")
			}
			if *wait == 0 {
				return nil
			}
			return waitForNexusRetirement(ctx, client, connection, catalog.Revision, *wait, *tenantUUID)
		},
	}
}

func waitForNexusRetirement(ctx context.Context, client *http.Client, connection serverConnection, revision int64, wait time.Duration, tenantUUID string) error {
	endpoint, err := apiEndpoint(connection.server, "api", "v1", "nexus", "retirements", strconv.FormatInt(revision, 10))
	if err != nil {
		return err
	}
	waitCtx, cancel := context.WithTimeout(ctx, wait)
	defer cancel()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		status, requestErr := requestJSON[nexuslifecycle.RetirementStatus](waitCtx, client, apiRequest{
			headers: nexusTenantHeaders(tenantUUID),
			subject: "Nexus retirement", operation: "status", method: http.MethodGet,
			endpoint: endpoint, auth: connection.auth,
		})
		if waitCtx.Err() != nil {
			return fmt.Errorf("Nexus retirement is incomplete; keep satellites registered: %w", waitCtx.Err())
		}
		if requestErr != nil {
			return requestErr
		}
		if status.Outstanding == 0 {
			return nil
		}
		select {
		case <-waitCtx.Done():
			return fmt.Errorf("Nexus retirement is incomplete; keep satellites registered: %w", waitCtx.Err())
		case <-ticker.C:
		}
	}
}

func nexusTenantHeaders(tenantUUID string) http.Header {
	if tenantUUID == "" {
		return nil
	}
	return http.Header{"X-Tenant-UUID": []string{tenantUUID}}
}
