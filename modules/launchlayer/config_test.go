// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package launchlayer

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"go.temporal.io/sdk/temporal"

	"github.com/dsx-ai-factory/remediation-orchestrator/moduleloader"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker/workertest"
)

func TestTenantClientsUseSeparateTokenCaches(t *testing.T) {
	var exchanges atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/token" {
			id, secret, ok := r.BasicAuth()
			if !ok || secret != "secret-"+id {
				t.Error("SSA received the wrong tenant credential")
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			exchanges.Add(1)
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprintf(w, `{"access_token":"token-%s","expires_in":900,"token_type":"Bearer"}`, id)
			return
		}
		id := r.URL.Query().Get("org_id")
		if r.Header.Get("Authorization") != "Bearer token-"+id {
			t.Error("Compute received another tenant's token")
		}
		io.WriteString(w, `{"instance_id":"instance-1","operation_id":"op-1","action":"RESTART","status":"SUCCEEDED"}`)
	}))
	t.Cleanup(server.Close)

	registered, ok := modules.LookupConstruct(ModuleName)
	if !ok {
		t.Fatal("LaunchLayer constructor missing")
	}
	secretFile := filepath.Join(t.TempDir(), "credentials.json")
	if err := os.WriteFile(secretFile, []byte(`{"first":"secret-first","second":"secret-second"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	var workers []*workertest.RecordingWorker
	for _, org := range []string{"first", "second"} {
		input := fmt.Sprintf(`[modules.launchlayer]
base_url = "%[1]s"
org_id = "%[2]s"
ssa_token_url = "%[1]s/token"
client_id = "%[2]s"
client_secret = "{jsonfile:%[3]s:%[2]s}"
scope = "test-scope"
`, server.URL, org, secretFile)
		parsed, err := moduleloader.NewConfigFromTOML(input)
		if err != nil {
			t.Fatal(err)
		}
		cfg := registered.NewConfig()
		if err := parsed.GetModuleConfig(ModuleName, cfg); err != nil {
			t.Fatal(err)
		}
		w := workertest.NewRecordingWorker()
		if _, err := registered.Construct(cfg, nil, modules.Infra{}, w); err != nil {
			t.Fatal(err)
		}
		workers = append(workers, w)
	}
	for range 2 {
		for _, w := range workers {
			get := w.Activities["launchlayer/get_operation"].(func(context.Context, operationArgs) (*Operation, error))
			if _, err := get(t.Context(), operationArgs{InstanceID: "instance-1", OperationID: "op-1"}); err != nil {
				t.Fatal(err)
			}
		}
	}
	if got := exchanges.Load(); got != 2 {
		t.Errorf("got %d token requests, want one per tenant", got)
	}
}

func TestLaunchLayerForm(t *testing.T) {
	form, ok := modules.GetModuleConfigDescriptor(ModuleName)
	if !ok {
		t.Fatal("missing LaunchLayer onboarding form")
	}
	values := map[string]string{
		"base_url": "https://compute.example.com", "org_id": "example",
		"ssa_token_url": "https://identity.example.com/token", "client_id": "client",
		"client_secret": "{env:EXAMPLE_SECRET}", "client_secret_path": "", "scope": "example-scope",
	}
	var input string
	for _, group := range form.FieldGroups {
		for _, row := range group.Rows {
			for _, field := range row.Fields {
				value, found := values[field.JSONPath]
				if !found {
					t.Fatalf("unexpected field %s", field.JSONPath)
				}
				input += fmt.Sprintf("%s = %q\n", field.JSONPath, value)
				delete(values, field.JSONPath)
			}
		}
	}
	if len(values) != 0 {
		t.Fatal("missing LaunchLayer form fields")
	}
	parsed, err := modules.ParseModuleTOMLInput(ModuleName, input)
	if err != nil {
		t.Fatal(err)
	}
	if err := parsed.Validate(); err != nil {
		t.Fatal(err)
	}
	cfg := parsed.(*ModuleConfig)
	if cfg.ClientSecret != "{env:EXAMPLE_SECRET}" || cfg.ClientSecretPath != "" {
		t.Fatal("form did not preserve the secret reference")
	}
}

func TestInvalidConfig(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*ModuleConfig)
	}{
		{"insecure compute endpoint", func(c *ModuleConfig) { c.BaseURL = "http://compute.example.com" }},
		{"credentials in token URL", func(c *ModuleConfig) { c.SSATokenURL = "https://user@identity.example.com/token" }},
		{"missing organization", func(c *ModuleConfig) { c.OrgID = " " }},
		{"blank client", func(c *ModuleConfig) { c.ClientID = " " }},
		{"blank scope", func(c *ModuleConfig) { c.Scope = " " }},
		{"missing secret", func(c *ModuleConfig) { c.ClientSecret = "" }},
		{"conflicting secrets", func(c *ModuleConfig) { c.ClientSecretPath = "/mounted/secret" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := ModuleConfig{BaseURL: "https://compute.example.com", OrgID: "example", SSATokenURL: "https://identity.example.com/token", ClientID: "client", ClientSecret: "test-secret", Scope: "test-scope"}
			tc.change(&cfg)
			if err := cfg.Validate(); err == nil {
				t.Fatal("expected invalid config to fail validation")
			}
		})
	}
}

func TestSSATokenRedirectIsNotFollowed(t *testing.T) {
	redirectTarget := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		t.Error("SSA client followed a token endpoint redirect")
		w.WriteHeader(http.StatusInternalServerError)
	}))
	t.Cleanup(redirectTarget.Close)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/token" {
			t.Errorf("unexpected Compute request: %s", r.URL.Path)
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		http.Redirect(w, r, redirectTarget.URL, http.StatusTemporaryRedirect)
	}))
	t.Cleanup(server.Close)
	path := filepath.Join(t.TempDir(), "secret")
	if err := os.WriteFile(path, []byte("test-secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	api, err := newConfiguredClient(ModuleConfig{
		BaseURL: server.URL, OrgID: "test-org", SSATokenURL: server.URL + "/token",
		ClientID: "test-client", ClientSecretPath: path, Scope: "test-scope",
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = api.getInstance(t.Context(), instanceArgs{InstanceID: "test-instance"})
	var appErr *temporal.ApplicationError
	if !errors.As(err, &appErr) || appErr.Message() != "LaunchLayer SSA token endpoint returned HTTP 307" {
		t.Fatalf("getInstance() error = %v, want rejected SSA redirect", err)
	}
}
