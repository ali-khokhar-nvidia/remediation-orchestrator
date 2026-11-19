// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"testing"
	"time"
)

func TestMaintenanceModeSetter_DynamicModuleLoader(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t,
		WithDynamicModuleLoading(),
		WithModuleConfig("featureflags", `use_ambient_featureflags = true`),
		WithTestUserRole("admin"),
	)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Seed maintenance_mode = true so we can verify the setter changes it to false.
	if err := env.Store.SetFeatureFlag(ctx, "maintenance_mode", true); err != nil {
		t.Fatalf("seed maintenance_mode: %v", err)
	}

	// Call workflow_pause with set_maintenance_mode=true, pause_workflows=false.
	// With dynamic module loading this resolves the featureflags module via
	// DynamicMaintenanceModeSetterLookup and calls SetMaintenanceMode.
	reqBody := map[string]any{"pause_workflows": false, "set_maintenance_mode": true}
	reqBodyBytes, _ := json.Marshal(reqBody)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost,
		env.ServerURL+"/api/v1/workflows/workflow_pause",
		bytes.NewReader(reqBodyBytes))
	if err != nil {
		t.Fatalf("create request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Tenant-UUID", "00000000-0000-0000-0000-000000000001")

	resp, err := env.HTTPClient().Do(req)
	if err != nil {
		t.Fatalf("HTTP request failed: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("expected 200, got %d: %s", resp.StatusCode, body)
	}

	// Verify the setter updated the DB — this confirms DynamicMaintenanceModeSetterLookup
	// correctly resolved the featureflags module and called SetMaintenanceMode.
	enabled, err := env.Store.GetFeatureFlag(ctx, "maintenance_mode")
	if err != nil {
		t.Fatalf("read maintenance_mode: %v", err)
	}
	if enabled {
		t.Fatal("expected maintenance_mode=false after workflow_pause with set_maintenance_mode=true and pause_workflows=false")
	}
}
