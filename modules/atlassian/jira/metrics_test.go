// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package jira

import (
	"context"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/integration/sim/jirasim"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/messaging"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

func TestCountsCreatedRequests(t *testing.T) {
	sim, err := jirasim.NewJiraSimulator(jirasim.ConnectionTest)
	if err != nil {
		t.Fatal(err)
	}
	address, err := sim.Start(t)
	if err != nil {
		t.Fatal(err)
	}
	const serviceDeskID, requestTypeID = 10000, 1

	for name, create := range map[string]func(workflow.Context) error{
		"jira.open": func(ctx workflow.Context) error {
			_, err := smPortalCreate(ctx, "test", "10000", []*messaging.Revision{
				messaging.Field("Request Type", messaging.SetContent(messaging.FormatText, "1")), messaging.Field("summary", messaging.SetContent(messaging.FormatText, "Broken node")),
			})
			return err
		},
		"jira.sm.legacy.open": func(ctx workflow.Context) error {
			legacy := &ServiceManagementLegacyConnection{
				conn:          &Connection{Name: "test", session: &scriptrt.Session{}},
				serviceDeskID: serviceDeskID, requestTypeID: requestTypeID,
			}
			_, err := legacy.createRequestSM(ctx, "Broken node", nil)
			return err
		},
		"rejected": func(ctx workflow.Context) error {
			_, err := smPortalCreate(ctx, "test", "10000", []*messaging.Revision{messaging.Field("Request Type", messaging.SetContent(messaging.FormatText, "1"))})
			if err == nil {
				t.Error("a request without a summary was created")
			}
			return nil
		},
	} {
		t.Run(name, func(t *testing.T) {
			reader := sdkmetric.NewManualReader()
			previous := otel.GetMeterProvider()
			otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
			t.Cleanup(func() { otel.SetMeterProvider(previous) })

			w := &recordingWorker{activities: map[string]any{}}
			cfg := ModuleConfig{Connections: map[string]*ConnectionConfig{"test": basicJiraConnection(address)}}
			if _, err := New(nil, w, cfg, nil, "dc-1", nil, nil); err != nil {
				t.Fatal(err)
			}
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			env.SetTestTimeout(30 * time.Second)
			for name, fn := range w.activities {
				env.RegisterActivityWithOptions(fn, activity.RegisterOptions{Name: name})
			}
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				return create(scriptrt.WithThreadLocalStorageInContext(ctx, scriptrt.NewThreadLocalStorage("cluster-1", "dc-1")))
			})
			if err := env.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}

			var collected metricdata.ResourceMetrics
			if err := reader.Collect(context.Background(), &collected); err != nil {
				t.Fatal(err)
			}
			var points []metricdata.DataPoint[int64]
			for _, scope := range collected.ScopeMetrics {
				for _, m := range scope.Metrics {
					if m.Name == "maestro_jira_customer_requests_created_total" {
						points = append(points, m.Data.(metricdata.Sum[int64]).DataPoints...)
					}
				}
			}
			if name == "rejected" {
				if len(points) != 0 {
					t.Fatalf("a rejected request was counted: %v", points)
				}
				return
			}
			want := attribute.NewSet(
				attribute.String("datacenter_name", "dc-1"), attribute.String("service_desk_id", "10000"),
				attribute.String("request_type_id", "1"), attribute.String("cluster_id", "cluster-1"),
			)
			if len(points) != 1 || points[0].Value != 1 || !points[0].Attributes.Equals(&want) {
				t.Fatalf("counter points = %+v, want one point of 1 with %v", points, want.ToSlice())
			}
		})
	}
}
