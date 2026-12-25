// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package ocisr

import (
	"context"
	"fmt"
	"sync"

	"github.com/oracle/oci-go-sdk/v65/cims"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/oci"
)

type ociIncidentClient interface {
	CreateIncident(context.Context, cims.CreateIncidentRequest) (cims.CreateIncidentResponse, error)
	UpdateIncident(context.Context, cims.UpdateIncidentRequest) (cims.UpdateIncidentResponse, error)
}

func newOCIIncidentClientGetter(config oci.BaseModuleConfig, endpointOverride string) func() (ociIncidentClient, error) {
	var mu sync.Mutex
	var incidentClient ociIncidentClient

	return func() (ociIncidentClient, error) {
		mu.Lock()
		defer mu.Unlock()

		if incidentClient != nil {
			return incidentClient, nil
		}

		ociConfig, err := config.RequiredOCIConfig()
		if err != nil {
			return nil, fmt.Errorf("initialize OCI incident client: create OCI configuration provider: %w", err)
		}

		client, err := cims.NewIncidentClientWithConfigurationProvider(ociConfig)
		if err != nil {
			return nil, fmt.Errorf("initialize OCI incident client: create OCI incident client: %w", err)
		}
		if endpointOverride != "" {
			client.Host = endpointOverride
		}
		incidentClient = client
		return client, nil
	}
}
