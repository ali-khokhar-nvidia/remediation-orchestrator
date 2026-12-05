// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runbooks

import (
	"reflect"
	"testing"

	"github.com/BurntSushi/toml"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/featureflags"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/objectstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/ssh"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/commandtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

// These calls model saved scripts: defaults must remain usable without new inputs.
func TestOperatorInputsStoredConfiguration(t *testing.T) {
	t.Parallel()

	rt := buildRunbooksModuleRuntime(t, &Module{})
	ses, err := rt.LoadScript(&scriptrt.Script{Name: "configuration.star", Contents: `
image_positional = runbooks.image_config("registry.example.com", "org", "team", "tool", "v1")
image_keyword = runbooks.image_config(tag="v1", name="tool", team="team", org="org", host="registry.example.com")
defaults = runbooks.cluster_config("synthetic")
configured = runbooks.cluster_config("synthetic", health_image=image_positional, feature_flags=["selected"], control_hostnames=["control.example.com"], eud_cleanup_wait="0s", dcgm_run_level=0, sdl_test_duration_seconds=0)
image_values = [image_keyword.host, image_keyword.org, image_keyword.team, image_keyword.name, image_keyword.tag]
`}, scriptrt.WithMetadataValidationSession())
	if err != nil {
		t.Fatal(err)
	}
	read := func(name string) any {
		t.Helper()
		v, err := ses.GetGlobal(name)
		if err != nil {
			t.Fatal(err)
		}
		out, err := scriptrt.FromStarValue(v)
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
	positional := read("image_positional").(*ImageConfig)
	keyword := read("image_keyword").(*ImageConfig)
	if !reflect.DeepEqual(positional, keyword) {
		t.Fatalf("positional/keyword images differ: %v / %v", positional, keyword)
	}
	if got, err := positional.GetFullImagePath(); err != nil || got != "registry.example.com/org/team/tool:v1" {
		t.Fatalf("image path = %q, %v", got, err)
	}
	if got := read("image_values"); !reflect.DeepEqual(got, []any{"registry.example.com", "org", "team", "tool", "v1"}) {
		t.Fatalf("image attributes = %v", got)
	}
	defaults := read("defaults").(*ClusterConfig)
	if defaults.DCGMRunLevel != 4 || defaults.SdlTestDurationSeconds != 900 || defaults.GPUsPerNode != "0" {
		t.Fatalf("stored defaults changed: level=%d duration=%d gpus=%q", defaults.DCGMRunLevel, defaults.SdlTestDurationSeconds, defaults.GPUsPerNode)
	}
	if defaults.HealthImage != nil || defaults.ScreenTestImage != nil || defaults.DcgmImage != nil {
		t.Fatal("omitted images must remain optional")
	}
	if defaults.FeatureFlags == nil || len(defaults.FeatureFlags) != 0 || defaults.ControlHostnames == nil || len(defaults.ControlHostnames) != 0 {
		t.Fatal("stored defaults must preserve empty collections")
	}
	configured := read("configured").(*ClusterConfig)
	if configured.DCGMRunLevel != 0 || configured.SdlTestDurationSeconds != 0 || configured.EudCleanupWait != "0s" {
		t.Fatal("explicit zero values were replaced with defaults")
	}
	if !configured.IsFeatureEnabled("selected") || !reflect.DeepEqual(configured.ControlHostnames, []NodeHostname{"control.example.com"}) {
		t.Fatal("stored collections lost values or named scalar types")
	}
	if !reflect.DeepEqual(configured.HealthImage, positional) {
		t.Fatal("image constructor did not reach cluster configuration")
	}
	if (&ClusterConfig{}).FeatureFlags != nil {
		t.Fatal("direct Go zero configuration must retain nil collections")
	}
}

// Loading old TOML must not require an integration or replace an explicit group.
func TestOperatorInputsModuleConfiguration(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name, input string
		present     bool
	}{
		{name: "omitted"},
		{name: "empty", input: `maestro_group = ""
[secrets]`},
		{name: "configured", input: `maestro_group = "operators"
[secrets]
TOKEN = "secret-reference"`, present: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var cfg ModuleConfig
			if _, err := toml.Decode(tc.input, &cfg); err != nil {
				t.Fatal(err)
			}
			if err := cfg.Validate(); err != nil {
				t.Fatal(err)
			}
			var storage *objectstore.Module
			var executor *ssh.Module
			if tc.present {
				storage, executor = &objectstore.Module{}, &ssh.Module{}
			}
			before := cfg
			m, err := NewModule(&cfg, commandtest.NewMockCommandExecutor(nil), &mockRegistry{}, &featureflags.Module{}, storage, nil, executor, "synthetic", worker.NewMockWorker())
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(cfg, before) {
				t.Fatal("constructor mutated caller configuration")
			}
			if m.objectstore != storage || (m.ssh == nil) == tc.present {
				t.Fatal("optional module presence changed")
			}
			if m.datacenter != "synthetic" || m.mnstConfig != &cfg.MNSTConfig {
				t.Fatal("existing constructor inputs changed")
			}
			if tc.present && m.maestroGroup != "operators" {
				t.Fatalf("explicit group = %q", m.maestroGroup)
			}
			wantGroup := "maestro-svc-users"
			if tc.present {
				wantGroup = "operators"
			}
			if m.maestroGroup != wantGroup {
				t.Fatalf("group = %q, want %q", m.maestroGroup, wantGroup)
			}
			for _, version := range []workflow.Version{workflow.DefaultVersion, 1} {
				env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
				env.OnGetVersion("runbooks-directory-creation-method", workflow.DefaultVersion, workflow.Version(1)).Return(version).Once()
				calls := 0
				m.command = &mockCommandModule{executeCommandFunc: func(_ workflow.Context, args command.ExecuteCommandArgs) (*command.ExecuteCommandResult, error) {
					calls++
					wantCommand, want := "sudo install -d -o $USER", []string{"-g", wantGroup, "-m", "775", "/tmp/configuration"}
					if version == workflow.DefaultVersion {
						wantCommand, want = "sudo", []string{"mkdir", "-p", "/tmp/configuration/"}
					}
					if args.NodeID != "node-1" || args.Command != wantCommand || !reflect.DeepEqual(args.Args, want) {
						t.Errorf("directory invocation = %+v, want args %v", args, want)
					}
					return &command.ExecuteCommandResult{}, nil
				}}
				env.ExecuteWorkflow(func(ctx workflow.Context) error {
					_, err := m.createDirectoryImpl(ctx, m, &CreateDirectoryArgs{nodeID: "node-1", dirPath: "/tmp/configuration"})
					return err
				})
				if err := env.GetWorkflowError(); err != nil {
					t.Fatal(err)
				}
				if calls != 1 {
					t.Fatalf("directory calls = %d", calls)
				}
			}
			if tc.name == "omitted" && cfg.Secrets != nil {
				t.Fatal("omitted secrets changed from nil")
			}
			if tc.name == "empty" && (cfg.Secrets == nil || len(cfg.Secrets) != 0) {
				t.Fatal("empty secrets changed")
			}
			if tc.present && cfg.Secrets["TOKEN"] != "secret-reference" {
				t.Fatal("secret reference was changed")
			}
		})
	}
}
