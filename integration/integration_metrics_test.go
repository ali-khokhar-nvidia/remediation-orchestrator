// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestMetricsModule(t *testing.T) {
	t.Parallel()
	// Create a test environment with shared Temporal
	env := NewTestEnvironment(t,
		WithMockDB(),
		WithModuleConfig("testing", ``),
		WithModuleConfig("metrics", ``),
		WithScript("metrics_test.star", `
def test_record_gauge():
	count = metrics.set_int_gauge('test_gauge', 7, attrs={"testkey1": "testval", "testkey2": "testval2"})
	testing.assert(count, 7)

def test_increment_counter():
	count = metrics.increment_int_counter('test_counter', 2, attrs={"testkey1": "testval", "testkey2": "testval2"})
	testing.assert(count, 2)

register_workflow(test_record_gauge)
metrics.define_int_gauge('test_gauge', 'gauge_for_testing')

register_workflow(test_increment_counter)
metrics.define_int_counter('test_counter', 'counter_for_testing')
`),
	)

	for _, wf := range []string{"test_record_gauge", "test_increment_counter"} {
		t.Run(wf, func(t *testing.T) {
			workflowRun := env.RunWorkflow("metrics_test.star", wf, nil)
			err := workflowRun.Get(t.Context(), nil)
			if err != nil {
				t.Fatalf("Failed to get workflow result: %v", err)
			}
		})
	}

	// TODO: how the heck do you expose a prometheus scrape compatible endpoint
	// so we can easily test this actually works
	// or an in-process OTEL thingy?
	rec := httptest.NewRecorder()
	env.MaestroMux.ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	if rec.Code != http.StatusNotFound {
		t.Errorf("Expected status code %d, got %d", http.StatusOK, rec.Code)
	}
}
