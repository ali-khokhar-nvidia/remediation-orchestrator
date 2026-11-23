// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package app

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/peterbourgon/ff/v3/ffcli"
)

func newNexusFlushCommand(stdout, stderr io.Writer, client *http.Client) *ffcli.Command {
	flags := newFlagSet("maestroctl nexus flush-discovery", stderr)
	deploymentFile := flags.String("deployment", "", "deployment.yaml with NRO connection and authentication settings")
	tenantUUID := flags.String("tenant", "", "UUID of a tenant applying Nexus; defaults to the server's selected tenant")
	timeout := flags.Duration("timeout", 2*time.Minute, "timeout waiting for the flush request acknowledgment; 0 uses the request context")
	tunnels := tunnelFlag{}
	flags.Var(tunnels, "tunnel", "local Teleport application tunnel as APP=ADDRESS")
	return &ffcli.Command{
		Name: "flush-discovery", ShortUsage: "maestroctl nexus flush-discovery -deployment FILE [-timeout 2m]",
		ShortHelp: "Clear the shared Nexus discovery cache and rediscover registered services.", FlagSet: flags,
		Exec: func(ctx context.Context, args []string) error {
			if len(args) != 0 || *deploymentFile == "" || *timeout < 0 {
				return fmt.Errorf("flush-discovery requires -deployment, a nonnegative -timeout, and no positional arguments")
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
			endpoint, err := apiEndpoint(connection.server, "api", "v1", "nexus", "discovery", "flush")
			if err != nil {
				return err
			}
			if *timeout > 0 {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, *timeout)
				defer cancel()
			}
			_, err = requestJSON[struct{}](ctx, client, apiRequest{
				headers: nexusTenantHeaders(*tenantUUID),
				subject: "Nexus discovery", operation: "flush", method: http.MethodPost, successStatus: http.StatusAccepted, endpoint: endpoint, auth: connection.auth,
			})
			if err != nil {
				return fmt.Errorf("could not confirm Nexus discovery flush: %w", err)
			}
			_, err = fmt.Fprintln(stdout, "Nexus discovery flush accepted.")
			return err
		},
	}
}
