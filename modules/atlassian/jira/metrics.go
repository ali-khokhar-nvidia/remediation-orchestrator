// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package jira

import (
	"context"
	"fmt"

	"github.com/ctreminiom/go-atlassian/v2/pkg/infra/models"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

type metrics struct {
	datacenter              string
	customerRequestsCreated metric.Int64Counter
}

func newMetrics(datacenter string) (*metrics, error) {
	customerRequestsCreated, err := otel.GetMeterProvider().Meter("maestro-jira").Int64Counter(
		"maestro_jira_customer_requests_created_total",
		metric.WithDescription("Jira Service Management customer requests created"),
	)
	if err != nil {
		return nil, fmt.Errorf("create customer request counter: %w", err)
	}
	return &metrics{datacenter: datacenter, customerRequestsCreated: customerRequestsCreated}, nil
}

func (m *metrics) recordCustomerRequestCreated(ctx context.Context, request *models.CreateCustomerRequestPayloadScheme) {
	m.customerRequestsCreated.Add(ctx, 1, metric.WithAttributes(
		attribute.String("datacenter_name", m.datacenter),
		attribute.String("service_desk_id", request.ServiceDeskID),
		attribute.String("request_type_id", request.RequestTypeID),
	))
}
