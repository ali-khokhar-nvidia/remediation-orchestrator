// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptbundlerelease

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/neilotoole/slogt"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/workflows"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptbundle"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

type fakeStore struct {
	snapshot            scriptbundle.Snapshot
	snapshotErr         error
	writes              []ReleaseWrite
	activateErr         error
	runtimeReadHasLimit bool
}

func (f *fakeStore) ReadBundleSnapshot(ctx context.Context, _ uuid.UUID) (scriptbundle.Snapshot, error) {
	_, f.runtimeReadHasLimit = ctx.Deadline()
	return f.snapshot, f.snapshotErr
}

func (f *fakeStore) ActivateBundleRelease(_ context.Context, write ReleaseWrite) (Deployment, error) {
	if f.activateErr != nil {
		return Deployment{}, f.activateErr
	}
	f.writes = append(f.writes, write)
	return Deployment{Outcome: OutcomeActivated, Generation: write.BaseGeneration + 1}, nil
}

func TestEngineDeployMaterializesCompleteRelease(t *testing.T) {
	store := &fakeStore{snapshot: testSnapshot(7, "datacenter = \"test\"\n")}
	store.snapshot.Generation = 4
	tenantUUID := uuid.New()
	runtimeBuilder := workflowRuntime(t)
	var builtTenantUUID uuid.UUID
	var builtConfigTOML string
	engine := New(store, func(ctx context.Context, selectedTenantUUID uuid.UUID, configTOML string) (*scriptrt.Runtime, error) {
		builtTenantUUID = selectedTenantUUID
		builtConfigTOML = configTOML
		return runtimeBuilder(ctx, selectedTenantUUID, configTOML)
	})

	deployment, err := engine.Deploy(
		t.Context(),
		tenantUUID,
		testReleasePayload("value = 1\n"),
		4,
		Actor{Issuer: "test", Subject: "operator"},
	)
	if err != nil {
		t.Fatal(err)
	}
	if builtTenantUUID != tenantUUID || builtConfigTOML != *store.snapshot.ConfigTOML {
		t.Fatalf("runtime builder inputs = (%v, %q), want (%v, %q)",
			builtTenantUUID, builtConfigTOML, tenantUUID, *store.snapshot.ConfigTOML)
	}
	if deployment.Outcome != OutcomeActivated || deployment.Generation != 5 {
		t.Fatalf("deployment = %+v", deployment)
	}
	if len(store.writes) != 1 {
		t.Fatalf("release writes = %d, want 1", len(store.writes))
	}
	write := store.writes[0]
	if write.BaseGeneration != 4 || write.PreparedGeneration != 4 || write.RuntimeConfigID != 7 {
		t.Fatalf("release preconditions = generation %d, runtime config %d", write.BaseGeneration, write.RuntimeConfigID)
	}
	if len(write.Scripts) != 2 || len(write.Entrypoints) != 1 || len(write.Workflows) != 1 {
		t.Fatalf("materialization = scripts %d, entrypoints %d, workflows %d", len(write.Scripts), len(write.Entrypoints), len(write.Workflows))
	}
	if write.Scripts[1].Name != "workflow.star" || len(write.Scripts[1].Dependencies) != 1 || write.Scripts[1].Dependencies[0] != "library.star" {
		t.Fatalf("workflow script = %+v", write.Scripts[1])
	}
	if write.Workflows[0].ScriptName != "workflow.star" || write.Workflows[0].WorkflowName != "repair" {
		t.Fatalf("workflow = %+v", write.Workflows[0])
	}
}

func TestEngineMaterializesBeforeActivation(t *testing.T) {
	store := &fakeStore{snapshot: testSnapshot(7, "")}
	engine := New(store, workflowRuntime(t))
	payload := scriptbundle.ScriptBundlePayload{
		SchemaVersion: scriptbundle.PayloadSchemaVersion,
		Manifest: scriptbundle.ScriptBundleManifest{
			SchemaVersion: scriptbundle.ManifestSchemaVersion,
			Scripts:       scriptbundle.ScriptSelection{Root: "scripts"},
		},
		Files: []scriptbundle.ScriptBundleFile{
			{Path: "scripts/broken.star", Content: "missing_builtin()\n"},
			{Path: "scripts/other.star", Content: "another_missing_builtin()\n"},
		},
	}

	_, err := engine.Deploy(
		t.Context(),
		uuid.New(),
		payload,
		0,
		Actor{Issuer: "test", Subject: "operator"},
	)
	if !errors.Is(err, ErrInvalidBundle) {
		t.Fatalf("Deploy() error = %v, want ErrInvalidBundle", err)
	}
	if !strings.Contains(err.Error(), `script "broken.star" failed validation:`) ||
		!strings.Contains(err.Error(), `script "other.star" failed validation:`) {
		t.Fatalf("Deploy() did not report both script failures: %v", err)
	}
	if len(store.writes) != 0 {
		t.Fatalf("release writes = %d, want 0", len(store.writes))
	}
}

func TestEngineValidatesAndMaterializesRetainedScripts(t *testing.T) {
	for _, content := range []string{
		"load(\"library.star\", \"value\")\nresult = value\n",
		"missing_builtin()\n",
	} {
		t.Run(content, func(t *testing.T) {
			store := &fakeStore{snapshot: testSnapshot(7, "")}
			store.snapshot.Generation = 9
			store.snapshot.Scripts = []scriptbundle.CurrentScript{{Name: "manual.star", Content: content}}
			engine := New(store, workflowRuntime(t))
			payload := testReleasePayload("value = 2\n")
			payload.Files = payload.Files[:1]
			if strings.HasPrefix(content, "load(") {
				_, err := engine.Deploy(t.Context(), uuid.New(), payload, 8, Actor{Issuer: "test", Subject: "operator"})
				if err != nil || len(store.writes) != 1 {
					t.Fatalf("retained deployment writes = %v, error = %v", store.writes, err)
				}
				write := store.writes[0]
				if write.BaseGeneration != 8 || write.PreparedGeneration != 9 || len(write.Scripts) != 2 || write.Scripts[1].Contents != content {
					t.Fatalf("retained release = %+v", write)
				}
				store.writes = nil
				payload.Files[0].Content = "other_value = 2\n"
			}
			_, err := engine.Deploy(t.Context(), uuid.New(), payload, 9, Actor{Issuer: "test", Subject: "operator"})
			if !errors.Is(err, ErrInvalidBundle) || !strings.Contains(err.Error(), "manual.star") || len(store.writes) != 0 {
				t.Fatalf("invalid retained script: writes = %v, error = %v", store.writes, err)
			}
		})
	}
}

func TestEngineDeployEditDoesNotPreserveDeletedScripts(t *testing.T) {
	store := &fakeStore{snapshot: testSnapshot(7, "")}
	store.snapshot.Generation = 4
	store.snapshot.Scripts = []scriptbundle.CurrentScript{{Name: "deleted.star", Content: "value = 1\n"}}
	engine := New(store, workflowRuntime(t))

	_, err := engine.DeployEdit(t.Context(), uuid.New(), testReleasePayload("value = 2\n"), 4, Actor{Issuer: "test", Subject: "editor"})
	if err != nil {
		t.Fatal(err)
	}
	if len(store.writes) != 1 {
		t.Fatalf("release writes = %d, want 1", len(store.writes))
	}
	write := store.writes[0]
	if write.Source != SourceEdit || write.PreparedGeneration != 4 || len(write.Scripts) != 2 {
		t.Fatalf("edit release = %+v", write)
	}
	for _, script := range write.Scripts {
		if script.Name == "deleted.star" {
			t.Fatal("edit restored the deleted script")
		}
	}
}

func TestEngineDeployRemovesOmittedScriptsWhenTenantEnablesIt(t *testing.T) {
	store := &fakeStore{snapshot: testSnapshot(7, "uploads_remove_omitted_scripts = true\n")}
	store.snapshot.Generation = 4
	store.snapshot.Scripts = []scriptbundle.CurrentScript{{Name: "omitted.star", Content: "value = 1\n"}}
	engine := New(store, workflowRuntime(t))

	_, err := engine.Deploy(t.Context(), uuid.New(), testReleasePayload("value = 2\n"), 4, Actor{Issuer: "test", Subject: "operator"})
	if err != nil {
		t.Fatal(err)
	}
	if len(store.writes) != 1 {
		t.Fatalf("release writes = %d, want 1", len(store.writes))
	}
	write := store.writes[0]
	if write.Source != SourceUpload || write.PreparedGeneration != 4 || len(write.Scripts) != 2 {
		t.Fatalf("upload release = %+v", write)
	}
	for _, script := range write.Scripts {
		if script.Name == "omitted.star" {
			t.Fatal("upload kept the omitted script")
		}
	}
}

func TestEngineBoundsDeploymentDuration(t *testing.T) {
	store := &fakeStore{snapshot: testSnapshot(7, "")}
	engine := New(store, workflowRuntime(t))

	_, err := engine.Deploy(
		t.Context(),
		uuid.New(),
		testReleasePayload("value = 1\n"),
		0,
		Actor{Issuer: "test", Subject: "operator"},
	)
	if err != nil {
		t.Fatal(err)
	}
	if !store.runtimeReadHasLimit {
		t.Fatal("runtime read context has no deadline")
	}
}

func TestEngineRejectsMissingActiveRuntime(t *testing.T) {
	store := &fakeStore{}
	engine := New(store, workflowRuntime(t))

	_, err := engine.Deploy(
		t.Context(),
		uuid.New(),
		testReleasePayload("value = 1\n"),
		0,
		Actor{Issuer: "test", Subject: "operator"},
	)
	if !errors.Is(err, ErrInvalidRuntime) || !errors.Is(err, ErrRuntimeNotConfigured) {
		t.Fatalf("Deploy() error = %v, want ErrRuntimeNotConfigured", err)
	}
	if len(store.writes) != 0 {
		t.Fatalf("release writes = %d, want 0", len(store.writes))
	}
}

func testSnapshot(configID int64, toml string) scriptbundle.Snapshot {
	return scriptbundle.Snapshot{ConfigID: &configID, ConfigTOML: &toml}
}

func workflowRuntime(t *testing.T) RuntimeBuilder {
	t.Helper()
	return func(context.Context, uuid.UUID, string) (*scriptrt.Runtime, error) {
		return scriptrt.NewRuntimeWithModules(
			slogt.New(t),
			scriptrt.NewModules(scriptrt.WithBuiltin(workflows.NewModule(nil))),
		), nil
	}
}

func testReleasePayload(libraryContents string) scriptbundle.ScriptBundlePayload {
	return scriptbundle.ScriptBundlePayload{
		SchemaVersion: scriptbundle.PayloadSchemaVersion,
		Manifest: scriptbundle.ScriptBundleManifest{
			SchemaVersion: scriptbundle.ManifestSchemaVersion,
			Scripts:       scriptbundle.ScriptSelection{Root: "scripts"},
		},
		Files: []scriptbundle.ScriptBundleFile{
			{Path: "scripts/library.star", Content: libraryContents},
			{
				Path: "scripts/workflow.star",
				Content: `load("library.star", "value")

def repair():
    """Repair a system.

    Returns:
        int: repair result.
    """
    return value

register_workflow(repair)
`,
			},
		},
	}
}

func TestEngineRejectsUndocumentedWorkflowBeforeActivation(t *testing.T) {
	store := &fakeStore{snapshot: testSnapshot(7, "")}
	engine := New(store, workflowRuntime(t))
	payload := testReleasePayload("value = 1\n")
	payload.Files = []scriptbundle.ScriptBundleFile{{Path: "scripts/check.star", Content: `
def check(node_id):
    """Check a node and report which one was checked."""
    return {"node_id": node_id}
register_workflow(check)
`}}
	_, err := engine.Deploy(t.Context(), uuid.New(), payload, 0, Actor{Issuer: "test", Subject: "operator"})
	if !errors.Is(err, ErrInvalidBundle) || !strings.Contains(err.Error(), `parameter "node_id"`) {
		t.Fatalf("Deploy() error = %v, want missing parameter diagnostic", err)
	}
	if len(store.writes) != 0 {
		t.Fatalf("release writes = %d, want 0", len(store.writes))
	}
}

// TestLoadScriptsGivesEachSessionItsLoadClosure checks that each session gets
// the scripts its script loads, directly or not, and no others, as a script
// workflow run does.
func TestLoadScriptsGivesEachSessionItsLoadClosure(t *testing.T) {
	payload := testReleasePayload("value = 1\n")
	payload.Files = []scriptbundle.ScriptBundleFile{
		{Path: "scripts/base.star", Content: "base = 1\n"},
		{Path: "scripts/library.star", Content: "load(\"base.star\", \"base\")\nvalue = base\n"},
		{Path: "scripts/workflow.star", Content: "load(\"library.star\", \"value\")\nresult = value\n"},
		{Path: "scripts/other.star", Content: "other = 1\n"},
	}
	bundle, err := scriptbundle.Validate(t.Context(), payload)
	if err != nil {
		t.Fatal(err)
	}
	runtime, err := workflowRuntime(t)(t.Context(), uuid.New(), "")
	if err != nil {
		t.Fatal(err)
	}

	sessions, errs := LoadScripts(runtime, uuid.New(), bundle)
	if len(errs) != 0 {
		t.Fatalf("LoadScripts errors = %v", errs)
	}
	want := map[string][]string{
		"base.star":     {},
		"library.star":  {"base.star"},
		"workflow.star": {"base.star", "library.star"},
		"other.star":    {},
	}
	for name, wantDependencies := range want {
		session, ok := sessions[name]
		if !ok {
			t.Fatalf("no session for %s", name)
		}
		var got []string
		for _, script := range session.DependencyScriptsList() {
			got = append(got, script.Name)
		}
		if !slices.Equal(got, wantDependencies) {
			t.Errorf("%s dependency scripts = %q, want %q", name, got, wantDependencies)
		}
	}
}
