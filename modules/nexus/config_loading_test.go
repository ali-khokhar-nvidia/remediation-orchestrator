// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nexus

import (
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"testing"

	"go.temporal.io/sdk/client"

	"github.com/dsx-ai-factory/remediation-orchestrator/moduleloader"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestNexusConstructorReceivesOrdinaryResolvedConfiguration(t *testing.T) {
	for _, kind := range []string{"env", "file", "jsonfile", "jsonfile_as_file"} {
		t.Run(kind, func(t *testing.T) {
			source := filepath.Join(t.TempDir(), "service")
			value := "inventory"
			placeholder := "{env:NRO_NEXUS_MODULE_NAME}"
			t.Setenv("NRO_NEXUS_MODULE_NAME", value)
			switch kind {
			case "file":
				placeholder = "{file:" + source + "}"
			case "jsonfile", "jsonfile_as_file":
				value = `{"service":"inventory"}`
				placeholder = "{" + kind + ":" + source + ":service}"
			}
			if err := os.WriteFile(source, []byte(value), 0o600); err != nil {
				t.Fatal(err)
			}
			parsed, err := moduleloader.NewConfigFromTOML(fmt.Sprintf("[secrets]\nexpected=%q\n[modules.nexus]\nservices=[{endpoint=\"satellite\",name=%q}]\n", placeholder, placeholder))
			if err != nil {
				t.Fatal(err)
			}
			loaded, err := moduleloader.NewModulesFromParsedTOMLConfig(t.Context(), parsed, nil, nil, slog.Default(), &core.Maestro{Worker: worker.NewMockWorker(), TenantWorkflowExecutor: modules.NoopInfra().TenantWorkflowExecutor})
			if err != nil {
				t.Fatal(err)
			}
			mod, ok := loaded.Modules.GetModule("nexus")
			if !ok {
				t.Fatal("Nexus was not loaded")
			}
			cfg := mod.(*Module).policy
			expected := parsed.Secrets()["expected"]
			if len(cfg.Services) != 1 || cfg.Services[0].Endpoint != "satellite" || cfg.Services[0].Name != expected {
				t.Fatalf("constructor config=%+v; ordinary parser value=%q", cfg, expected)
			}
			if kind == "jsonfile_as_file" {
				contents, err := os.ReadFile(expected)
				if err != nil || string(contents) != "inventory" {
					t.Fatalf("materialized value=%q error=%v", contents, err)
				}
			} else if expected != "inventory" {
				t.Fatalf("unresolved placeholder: %q", expected)
			}
		})
	}
}

func TestNexusConstructionValidationAndMetadataDoNotStartDiscovery(t *testing.T) {
	pool := &pgxpool.Pool{} // No database or Temporal client is required for passive loading.
	const table = `services=[{endpoint="unavailable-satellite",name="inventory"}]`
	t.Run("validation", func(t *testing.T) {
		for _, raw := range []string{"", table} {
			cfg, err := modules.ParseModuleTOMLInput("nexus", raw)
			if err != nil {
				t.Fatal(err)
			}
			if err := cfg.Validate(); err != nil {
				t.Fatal(err)
			}
		}
	})
	t.Run("construction", func(t *testing.T) {
		registration, ok := modules.LookupConstruct("nexus")
		if !ok {
			t.Fatal("Nexus constructor is not registered")
		}
		cfg, err := modules.ParseModuleTOMLInput("nexus", table)
		if err != nil {
			t.Fatal(err)
		}
		// Every method on the embedded nil client panics if construction performs I/O.
		if _, err := registration.Construct(cfg, modules.NewLoader(), modules.Infra{Pool: pool, Logger: slog.Default(), Core: &core.Maestro{Client: struct{ client.Client }{}, Worker: worker.NewMockWorker()}}, worker.NewMockWorker()); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("metadata", func(t *testing.T) {
		_, features, err := moduleloader.ConstructDocsRuntimeFromTOML(slog.Default(), "[modules.nexus]\n"+table)
		if err != nil {
			t.Fatal(err)
		}
		if features["nexus"].Module == nil {
			t.Fatal("metadata loading omitted Nexus")
		}
	})
}
