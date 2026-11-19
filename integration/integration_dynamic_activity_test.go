// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/moduleloader"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/secrets"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

// --- test dynamic module ---

type echoModuleConfig struct {
	Prefix string `toml:"prefix"`
}

func (c echoModuleConfig) Validate() error {
	if c.Prefix == "" {
		return fmt.Errorf("prefix is required")
	}
	return nil
}

type echoModule struct {
	echoFn temporalutil.ExecuteActivityFunc[echoArgs, echoResult]
}

type echoArgs struct {
	Message string
}
type echoResult struct {
	Response string
}

func (m *echoModule) Doc() string { return "echo test module" }
func (m *echoModule) ToStarDict(_ *scriptrt.Session, _ *slog.Logger) scriptrt.StarDict {
	return scriptrt.StarDict{
		"echo": scriptrt.MakeStarFn(
			"Echo a message with prefix.",
			[]scriptrt.Param{{Name: "message", Doc: "The message."}},
			[]scriptrt.Return{{Name: "response", Doc: "The echoed message."}},
			func(ctx workflow.Context, message string) (string, error) {
				result, err := m.echoFn(ctx, echoArgs{Message: message}).Get(ctx)
				if err != nil {
					return "", err
				}
				return result.Response, nil
			},
		),
	}
}

func echoModuleSpec(counter *atomic.Int32) moduleloader.ModuleSpecConstructor {
	return moduleloader.NewModuleSpec("echo", func(cfg *echoModuleConfig, parsed *moduleloader.ParsedTOMLConfig, infra moduleloader.ModuleInfra, l *modules.Loader, w worker.Worker) (scriptrt.Module, error) {
		echoActivity := func(ctx context.Context, args echoArgs) (*echoResult, error) {
			counter.Add(1)
			return &echoResult{Response: cfg.Prefix + args.Message}, nil
		}
		m := &echoModule{
			echoFn: temporalutil.RegisterActivity(w, "echo", "echo", echoActivity, temporalutil.DefaultFastTimeout),
		}
		return m, nil
	})
}

type tenantFileModuleConfig struct {
	SourceName string `toml:"source_name"`
	Content    string `toml:"content"`
}

func (c tenantFileModuleConfig) Validate() error {
	if c.SourceName == "" {
		return fmt.Errorf("source_name is required")
	}
	if c.Content == "" {
		return fmt.Errorf("content is required")
	}
	return nil
}

type tenantFileSource struct {
	content string
}

func (fs tenantFileSource) OpenFile(context.Context, string, string) (io.ReadCloser, error) {
	return io.NopCloser(strings.NewReader(fs.content)), nil
}

type tenantFileModule struct {
	sourceName string
	source     scriptrt.FileSource
	readFn     temporalutil.ExecuteActivityFunc[tenantFileArgs, tenantFileResult]
}

type tenantFileArgs struct{}

type tenantFileResult struct {
	Content string
}

func (m *tenantFileModule) Doc() string { return "tenant file source test module" }
func (m *tenantFileModule) FileSourceSpecs() []scriptrt.FileSourceSpec {
	return []scriptrt.FileSourceSpec{{Name: m.sourceName, Source: m.source}}
}

func (m *tenantFileModule) ToStarDict(_ *scriptrt.Session, _ *slog.Logger) scriptrt.StarDict {
	return scriptrt.StarDict{
		"read_file": scriptrt.MakeStarFn(
			"Read the tenant file.",
			nil,
			[]scriptrt.Return{{Name: "content", Doc: "The tenant file content."}},
			func(ctx workflow.Context) (string, error) {
				result, err := m.readFn(ctx, tenantFileArgs{}).Get(ctx)
				if err != nil {
					return "", err
				}
				return result.Content, nil
			},
		),
	}
}

func tenantFileModuleSpec() moduleloader.ModuleSpecConstructor {
	return moduleloader.NewModuleSpec("tenantfiles", func(cfg *tenantFileModuleConfig, parsed *moduleloader.ParsedTOMLConfig, infra moduleloader.ModuleInfra, l *modules.Loader, w worker.Worker) (scriptrt.Module, error) {
		readActivity := func(ctx context.Context, args tenantFileArgs) (*tenantFileResult, error) {
			file := scriptrt.NewFile("tenant.txt", cfg.SourceName, "id")
			rc, err := file.Open(ctx)
			if err != nil {
				return nil, err
			}
			defer rc.Close()

			data, err := io.ReadAll(rc)
			if err != nil {
				return nil, err
			}
			return &tenantFileResult{Content: string(data)}, nil
		}
		m := &tenantFileModule{
			sourceName: cfg.SourceName,
			source:     tenantFileSource{content: cfg.Content},
			readFn:     temporalutil.RegisterActivity(w, "tenantfiles", "read_file", readActivity, temporalutil.DefaultFastTimeout),
		}
		return m, nil
	})
}

type tenantSecretModule struct {
	getFn temporalutil.ExecuteActivityFunc[tenantSecretArgs, tenantSecretResult]
}

type tenantSecretArgs struct {
	Name string
}

type tenantSecretResult struct{}

func (m *tenantSecretModule) Doc() string { return "tenant secrets test module" }
func (m *tenantSecretModule) ToStarDict(_ *scriptrt.Session, _ *slog.Logger) scriptrt.StarDict {
	return scriptrt.StarDict{
		"get": scriptrt.MakeStarFn(
			"Get a tenant secret.",
			[]scriptrt.Param{{Name: "name", Doc: "The secret name."}},
			nil,
			func(ctx workflow.Context, name string) error {
				ctx = secrets.Provide(ctx, []string{name})
				_, err := m.getFn(ctx, tenantSecretArgs{Name: name}).Get(ctx)
				return err
			},
		),
	}
}

func tenantSecretModuleSpec(observed *atomic.Value) moduleloader.ModuleSpecConstructor {
	return moduleloader.NewModuleSpecNoConfig("tenantsecrets", func(parsed *moduleloader.ParsedTOMLConfig, infra moduleloader.ModuleInfra, l *modules.Loader, w worker.Worker) (scriptrt.Module, error) {
		getActivity := func(ctx context.Context, args tenantSecretArgs) (*tenantSecretResult, error) {
			value, err := secrets.Get(ctx, args.Name)
			if err != nil {
				return nil, err
			}
			observed.Store(value)
			return &tenantSecretResult{}, nil
		}
		return &tenantSecretModule{
			getFn: temporalutil.RegisterActivity(w, "tenantsecrets", "get", getActivity, temporalutil.DefaultFastTimeout),
		}, nil
	})
}

// --- tests ---

// TestDynamicActivity_ConfigRefResolvesFromDraftConfig proves the activity-layer
// fix for onboarding smoke tests: a script workflow dispatched with a pinned
// ConfigRef (a DRAFT config the tenant has not activated) can invoke a module
// activity, and the dynamic activity router builds that module from the draft
// config rather than the tenant's active config.
//
// The echo module is configured in both the active and the draft config, but
// with different prefixes. The activity's output prefix reveals which config it
// built the module from: without ConfigRef propagation the router resolves the
// active config ("active: "); the fix makes it resolve the pinned draft
// ("draft: ").
func TestDynamicActivity_ConfigRefResolvesFromDraftConfig(t *testing.T) {
	t.Parallel()

	var counter atomic.Int32

	env := NewTestEnvironment(t,
		WithDynamicModuleLoading(),
		WithAdditionalDynamicModuleSpec(echoModuleSpec(&counter)),
		WithModuleConfig("echo", `prefix = "active: "`),
	)

	tenantID := "configref-activity"
	tenantUUID := env.CreateTestTenant(tenantID)
	active, err := env.TenantStore.GetActiveConfig(env.Context(), tenantUUID)
	if err != nil {
		t.Fatalf("GetActiveConfig: %v", err)
	}

	// Draft config (created but never activated) overrides the echo prefix.
	draftTOML, err := moduleloader.MergeConfigTOML(active.ConfigTOML, "[modules.echo]\nprefix = \"draft: \"\n")
	if err != nil {
		t.Fatalf("MergeConfigTOML: %v", err)
	}
	draft, err := env.TenantStore.CreateConfig(env.Context(), tenantUUID, draftTOML, "test@nvidia.com", nil)
	if err != nil {
		t.Fatalf("CreateConfig (draft): %v", err)
	}

	script := `
def call_echo():
    """Run the workflow.

    Returns:
        string: workflow result.
    """
    return echo.echo("hi")

register_workflow(call_echo)
`
	if err = env.AddScriptWithTenant("configref_activity.star", script, tenantUUID.String()); err != nil {
		t.Fatalf("AddScriptWithTenant: %v", err)
	}

	// Dispatch pinned to the draft config, mirroring the smoke-test runner.
	ctx := tenantcontext.WithTenantUUIDInContext(env.Context(), tenantUUID.String())
	ctx = tenantcontext.WithTenantIDInContext(ctx, tenantID)
	run, err := env.Maestro.ExecuteWorkflow(ctx, core.WorkflowExecutionRequest{
		TaskQueue:    env.TemporalWorker.TaskQueue(),
		ScriptName:   "configref_activity.star",
		WorkflowName: "call_echo",
		WorkflowID:   "configref-activity-" + tenantUUID.String(),
		ConfigRef:    tenant.ConfigRef{ConfigID: draft.ID, ConfigSHA: draft.ConfigSHA},
		Options:      []core.ExecuteWorkflowOption{core.WithSkipIndexing(true)},
	})
	if err != nil {
		t.Fatalf("ExecuteWorkflow: %v", err)
	}
	if err = run.Get(env.Context(), nil); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}

	var result string
	if err = env.QueryWorkflow(run.GetID(), run.GetRunID(), "call_echo", &result); err != nil {
		t.Fatalf("QueryWorkflow: %v", err)
	}
	if result != "draft: hi" {
		t.Fatalf("echo result = %q, want %q (activity must build the module from the pinned draft config, not the active config)", result, "draft: hi")
	}
	if counter.Load() != 1 {
		t.Fatalf("echo activity calls = %d, want 1", counter.Load())
	}
}

func TestDynamicActivity_StarlarkEcho(t *testing.T) {
	t.Parallel()

	var counter atomic.Int32

	env := NewTestEnvironment(t,
		WithDynamicModuleLoading(),
		WithAdditionalDynamicModuleSpec(echoModuleSpec(&counter)),
		WithModuleConfig("testing", ""),
		WithModuleConfig("echo", `prefix = "ECHO: "`),
	)

	tenantUUID := env.CreateTestTenant("echo-test")

	script := `
def test_echo():
    result = echo.echo("Hello from Starlark!")
    testing.assert("ECHO: Hello from Starlark!", result)

register_workflow(test_echo)
`
	if err := env.AddScriptWithTenant("test_dynamic_echo.star", script, tenantUUID.String()); err != nil {
		t.Fatalf("failed to add script: %v", err)
	}

	workflowRun := env.RunWorkflow("test_dynamic_echo.star", "test_echo", nil, WithTenantUUID(tenantUUID.String()))
	if err := workflowRun.Get(t.Context(), nil); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}

	if counter.Load() != 1 {
		t.Fatalf("expected echo activity to be called once, got %d", counter.Load())
	}
}

func TestDynamicActivity_ConfigChangeAffectsValidation(t *testing.T) {
	t.Parallel()

	var counter atomic.Int32

	env := NewTestEnvironment(t,
		WithDynamicModuleLoading(),
		WithAdditionalDynamicModuleSpec(echoModuleSpec(&counter)),
	)

	// Create a tenant with no echo module configured
	tenantUUID := env.CreateTestTenant("echo-validation")
	tu := tenantUUID.String()

	echoScript := `
def test_echo():
    echo.echo("Hello!")

register_workflow(test_echo)
`

	// Adding a script that uses echo should fail because echo is not in the dynamic config
	err := env.AddScriptWithTenant("test_echo_validation.star", echoScript, tu)
	if err == nil {
		t.Fatalf("expected script validation to fail when echo module is not configured")
	}
	if !strings.Contains(err.Error(), "echo") {
		t.Fatalf("expected error to mention 'echo', got: %v", err)
	}

	// Now update the tenant config to include the echo module
	if err = env.TenantStore.UpsertDefaultTenant(env.Context(), tenantUUID, "echo-validation", env.tenantConfigTOML+"\n[modules.echo]\nprefix = \"ECHO: \"\n"); err != nil {
		t.Fatalf("failed to update tenant config: %v", err)
	}

	// Adding the same script should now succeed
	err = env.AddScriptWithTenant("test_echo_validation.star", echoScript, tu)
	if err != nil {
		t.Fatalf("expected script validation to pass after config update, got: %v", err)
	}

	// Verify the workflow actually runs successfully
	workflowRun := env.RunWorkflow("test_echo_validation.star", "test_echo", nil, WithTenantUUID(tu))
	if err = workflowRun.Get(t.Context(), nil); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}
}

func TestDynamicActivity_UsesTenantScopedFileSourceRegistry(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t,
		WithDynamicModuleLoading(),
		WithAdditionalDynamicModuleSpec(tenantFileModuleSpec()),
		WithModuleConfig("testing", ""),
	)

	tenantA := env.CreateTestTenant("tenant-file-a")
	tenantB := env.CreateTestTenant("tenant-file-b")

	configFor := func(content string) string {
		return env.tenantConfigTOML + fmt.Sprintf(`
[modules.tenantfiles]
source_name = "shared_source"
content = %q
`, content)
	}
	if err := env.TenantStore.UpsertDefaultTenant(env.Context(), tenantA, "tenant-file-a", configFor("tenant A content")); err != nil {
		t.Fatalf("failed to update tenant A config: %v", err)
	}
	if err := env.TenantStore.UpsertDefaultTenant(env.Context(), tenantB, "tenant-file-b", configFor("tenant B content")); err != nil {
		t.Fatalf("failed to update tenant B config: %v", err)
	}

	scriptFor := func(expected string) string {
		return fmt.Sprintf(`
def test_read_file():
    content = tenantfiles.read_file()
    testing.assert(%q, content)

register_workflow(test_read_file)
`, expected)
	}

	if err := env.AddScriptWithTenant("tenant_file_a.star", scriptFor("tenant A content"), tenantA.String()); err != nil {
		t.Fatalf("failed to add tenant A script: %v", err)
	}
	if err := env.AddScriptWithTenant("tenant_file_b.star", scriptFor("tenant B content"), tenantB.String()); err != nil {
		t.Fatalf("failed to add tenant B script: %v", err)
	}

	runA := env.RunWorkflow("tenant_file_a.star", "test_read_file", nil, WithTenantUUID(tenantA.String()))
	if err := runA.Get(t.Context(), nil); err != nil {
		t.Fatalf("tenant A workflow failed: %v", err)
	}

	runB := env.RunWorkflow("tenant_file_b.star", "test_read_file", nil, WithTenantUUID(tenantB.String()))
	if err := runB.Get(t.Context(), nil); err != nil {
		t.Fatalf("tenant B workflow failed: %v", err)
	}
}

func TestDynamicActivity_UsesTenantScopedSecrets(t *testing.T) {
	t.Parallel()

	var observed atomic.Value
	env := NewTestEnvironment(t,
		WithDynamicModuleLoading(),
		WithAdditionalDynamicModuleSpec(tenantSecretModuleSpec(&observed)),
		WithSecrets(map[string]string{
			"SHARED_SECRET": "startup-secret",
		}),
	)

	tenantA := env.CreateTestTenant("tenant-secret-a")
	tenantB := env.CreateTestTenant("tenant-secret-b")
	configFor := func(value string) string {
		return fmt.Sprintf(`
[modules.tenantsecrets]

[secrets]
SHARED_SECRET = %q
`, value)
	}
	env.UpsertTestTenantWithConfig(tenantA, "tenant-secret-a", configFor("tenant-a-secret"))
	env.UpsertTestTenantWithConfig(tenantB, "tenant-secret-b", configFor("tenant-b-secret"))

	const script = `
def get_secret():
    tenantsecrets.get("SHARED_SECRET")

register_workflow(get_secret)
`
	if err := env.AddScriptWithTenant("tenant_secret_a.star", script, tenantA.String()); err != nil {
		t.Fatalf("failed to add tenant A script: %v", err)
	}
	if err := env.AddScriptWithTenant("tenant_secret_b.star", script, tenantB.String()); err != nil {
		t.Fatalf("failed to add tenant B script: %v", err)
	}

	run := func(scriptName, tenantUUID string) {
		t.Helper()
		workflowRun := env.RunWorkflow(scriptName, "get_secret", nil, WithTenantUUID(tenantUUID))
		if err := workflowRun.Get(t.Context(), nil); err != nil {
			t.Fatalf("tenant workflow failed: %v", err)
		}
	}
	assertObserved := func(scenario, want string) {
		t.Helper()
		got, ok := observed.Load().(string)
		if !ok {
			t.Fatalf("%s: no tenant secret observed", scenario)
		}
		if got != want {
			t.Fatalf("%s: observed tenant secret did not match configured value", scenario)
		}
	}

	run("tenant_secret_a.star", tenantA.String())
	assertObserved("tenant A before rotation", "tenant-a-secret")
	run("tenant_secret_b.star", tenantB.String())
	assertObserved("tenant B before rotation", "tenant-b-secret")

	env.UpsertTestTenantWithConfig(tenantA, "tenant-secret-a", configFor("tenant-a-rotated"))

	run("tenant_secret_a.star", tenantA.String())
	assertObserved("tenant A after rotation", "tenant-a-rotated")
	run("tenant_secret_b.star", tenantB.String())
	assertObserved("tenant B after tenant A rotation", "tenant-b-secret")
}
