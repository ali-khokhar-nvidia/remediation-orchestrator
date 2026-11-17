// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package modules

import (
	"context"
	"encoding/json"
	"errors"
	"io/fs"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/identity"
)

// SmokeTestStatus is the terminal-or-not state of a single smoke-test run.
// The values are persisted verbatim in the tenant_module_smoke_tests table
// and rendered to the wizard/detail page as status badges, so they must be
// kept stable.
type SmokeTestStatus string

const (
	// SmokeTestPending indicates the test has been dispatched but no terminal
	// result is available yet (e.g. a workflow is still running).
	SmokeTestPending SmokeTestStatus = "pending"
	// SmokeTestPassed indicates the test completed and the underlying check
	// succeeded.
	SmokeTestPassed SmokeTestStatus = "passed"
	// SmokeTestFailed indicates the check ran and reported that the
	// configuration or the cluster it targets is not usable; this blocks
	// config activation.
	SmokeTestFailed SmokeTestStatus = "failed"
	// SmokeTestError indicates Remediation Orchestrator could not produce a
	// verdict: the workflow failed, timed out, or was terminated before the
	// check returned. It blocks config activation like SmokeTestFailed, but
	// callers such as CI must not attribute it to the configuration.
	SmokeTestError SmokeTestStatus = "error"
	// SmokeTestSkipped indicates an operator chose to continue onboarding
	// without running this check.
	SmokeTestSkipped SmokeTestStatus = "skipped"
)

// SmokeTestResult is the structured outcome of one smoke-test run. It is what
// the runner persists and what both the wizard and the detail-page read-only
// card render. Bulk diagnostic output is intentionally not stored on the
// result; callers should surface it via EvidenceURL instead.
type SmokeTestResult struct {
	// Status is the terminal-or-not outcome. Required.
	Status SmokeTestStatus
	// Message is a one-line summary suitable for a status badge tooltip.
	Message string
	// Details is a small structured key/value map (exit_code, attempts, host,
	// etc.) rendered in the diagnostics panel.
	Details map[string]string
	// EvidenceURL is a deep link to the full firehose (Temporal run page,
	// Grafana panel, REPL session) when one exists. Workflow tests should
	// always populate this; in-process tests typically leave it empty.
	EvidenceURL string
}

// SmokeTestContext is the per-run inputs handed to every smoke test. All
// fields are guaranteed populated by the runner: smoke tests never see a
// synthetic Identity or a zero ConfigID. TenantConfigTOML is the TOML on the
// target tenant_configs row (not necessarily the active config), so workflow
// tests run against exactly the config they are verifying.
type SmokeTestContext struct {
	Identity         identity.Identity
	TenantConfigTOML string
	ConfigID         int64
}

// SmokeTest is the common shape of every registered smoke test. Concrete
// tests must additionally implement either InProcessSmokeTest or
// ScriptSmokeTest. Pick the flavor by where the check needs to run:
//
//   - InProcessSmokeTest runs in the Remediation Orchestrator HTTP handler. It only sees the
//     parsed ModuleConfig (plus the DB and any plain URLs) - no module
//     instances. Use it for cheap, side-effect-free checks: config shape,
//     DB lookups, URL stitching.
//   - ScriptSmokeTest dispatches a Starlark function on the tenant worker
//     via the core script-workflow path, so the check can call into the
//     same module bindings (ssh, slurm, ...) that serve real tenant
//     traffic.
//
// Inputs come from the module's own onboarding form (see GetModuleConfigDescriptor);
// smoke tests do NOT define their own separate input form. If a smoke test
// needs a field, the owning module's form must collect it.
type SmokeTest interface {
	// ID is the stable, dotted identifier (e.g. "ssh.connectivity"). Used as
	// the registry key and persisted in tenant_module_smoke_tests.smoke_test_id.
	ID() string
	// ModuleName must match the module's RegisterModuleDescriptor key so the
	// runner can resolve tests-for-module by name.
	ModuleName() string
	// DisplayName is a short human label for the status badge / row header.
	DisplayName() string
	// Description is a one-paragraph explanation rendered in the diagnostics
	// panel.
	Description() string
}

// InProcessSmokeTest runs synchronously inside the Remediation Orchestrator HTTP handler.
// See the SmokeTest doc comment for why it CANNOT use module instances.
type InProcessSmokeTest interface {
	SmokeTest
	// Run executes the check and returns a populated SmokeTestResult.
	// Expected check failures are reported as SmokeTestFailed in the result
	// with a nil error; the error return is reserved for infrastructure-level
	// faults the runner should log separately (e.g. inputs unmarshal failure).
	Run(ctx context.Context, sc SmokeTestContext, inputs json.RawMessage) (SmokeTestResult, error)
}

// ScriptSmokeTest dispatches a Starlark function via the core "script-workflow"
// path. The runner resolves (ScriptName, FunctionName) at dispatch time and
// hands the resulting map of arguments to core.Maestro.ExecuteWorkflow, which
// loads the script, builds typed scriptrt.Args, and starts the workflow on
// the tenant worker. Use this when the smoke test logic should live in a .star
// file alongside the module's Go code.
//
// The .star sources are served from the binary's embedded files (the
// sdk/smokescripts overlay), not the script-store database, so smoke
// tests are not seeded into the DB and do not appear in the script browser or
// REPL. They must be self-contained: load() is unsupported.
type ScriptSmokeTest interface {
	SmokeTest
	// ScriptName is the basename of the embedded .star file (e.g.
	// "smoketest.star"). It must match the file registered via
	// RegisterSmokeTestScripts. The overlay does not resolve this basename
	// directly: it keys scripts by the module-scoped name (ModuleName joined
	// with this basename, see smokescripts.ScopedName), and the runner
	// dispatches with that scoped name, so two modules may ship the same
	// basename without colliding.
	ScriptName() string
	// FunctionName is the top-level Starlark function within ScriptName that
	// the runner should invoke (e.g. "smoke").
	FunctionName() string
	// BuildArgs converts the per-run context + module-form inputs into the
	// keyword-argument map the Starlark function expects. Returning an error
	// aborts dispatch.
	BuildArgs(sc SmokeTestContext, inputs json.RawMessage) (map[string]any, error)
	// InterpretResult maps the value the script's function returned into a
	// SmokeTestResult. It receives the raw workflow output (typically a
	// json.RawMessage of the returned dict) and is only called when the
	// workflow completed: the runner reports workflow failures as
	// SmokeTestError itself, so a check that wants a config or cluster problem
	// reported as SmokeTestFailed must return a verdict instead of raising.
	InterpretResult(workflowResult any) SmokeTestResult
}

// RegisteredSmokeTestScripts pairs an embed.FS of .star sources with the
// module that registered them. At startup sdk/smokescripts.NewStore
// iterates these registrations and serves each file from the embedded FS via
// an overlay on the script-execution store (no DB seeding). ModuleName scopes
// each script's overlay key and name-derived ID (see smokescripts.ScopedName),
// so multiple modules can register the same basename without colliding and a
// user upload cannot shadow (or be shadowed by) an embedded script. The fs.FS
// root must contain the .star files directly (no nested directory prefix).
type RegisteredSmokeTestScripts struct {
	ModuleName string
	Files      fs.FS
}

// ErrInputRequired is wrapped by BuildArgs implementations when the error is
// caused by missing or invalid user-supplied input (e.g. an empty form field),
// not an infrastructure fault. The runner maps this to 422; unwrapped errors
// from BuildArgs are treated as infra faults and become 500s.
var ErrInputRequired = errors.New("required input missing")

var (
	smokeTestRegistry         = map[string]SmokeTest{}
	smokeTestOrder            []string
	smokeTestScriptRegistry   []RegisteredSmokeTestScripts
	smokeTestScriptRegistered = map[string]bool{}
)

// RegisterSmokeTest registers a smoke test under its own ID. Re-registering
// the same ID overwrites the previous entry without duplicating the order
// slot, mirroring RegisterModuleDescriptor's behavior. Concrete tests call
// this from init().
func RegisterSmokeTest(t SmokeTest) {
	id := t.ID()
	if _, exists := smokeTestRegistry[id]; !exists {
		smokeTestOrder = append(smokeTestOrder, id)
	}
	smokeTestRegistry[id] = t
}

// GetSmokeTest returns the registered test for the given ID, or false if no
// test is registered under that ID.
func GetSmokeTest(id string) (SmokeTest, bool) {
	t, ok := smokeTestRegistry[id]
	return t, ok
}

// ListSmokeTests returns every registered smoke test in registration order
// (i.e. the order RegisterSmokeTest was first called for each ID).
func ListSmokeTests() []SmokeTest {
	out := make([]SmokeTest, 0, len(smokeTestOrder))
	for _, id := range smokeTestOrder {
		out = append(out, smokeTestRegistry[id])
	}
	return out
}

// ListSmokeTestsForModule returns the subset of registered tests whose
// ModuleName matches the given module name, preserving registration order.
func ListSmokeTestsForModule(name string) []SmokeTest {
	out := make([]SmokeTest, 0)
	for _, id := range smokeTestOrder {
		t := smokeTestRegistry[id]
		if t.ModuleName() == name {
			out = append(out, t)
		}
	}
	return out
}

// RegisterSmokeTestScripts associates an embed.FS containing .star sources
// with the given module name so sdk/smokescripts.NewStore can serve each
// file from the embedded FS at startup. Re-registering the same module name is
// a no-op so packages can register from init() without ordering concerns.
func RegisterSmokeTestScripts(moduleName string, files fs.FS) {
	if smokeTestScriptRegistered[moduleName] {
		return
	}
	smokeTestScriptRegistered[moduleName] = true
	smokeTestScriptRegistry = append(smokeTestScriptRegistry, RegisteredSmokeTestScripts{
		ModuleName: moduleName,
		Files:      files,
	})
}

// ListRegisteredSmokeTestScripts returns every module-registered .star
// bundle in registration order, consumed by sdk/smokescripts.NewStore.
func ListRegisteredSmokeTestScripts() []RegisteredSmokeTestScripts {
	out := make([]RegisteredSmokeTestScripts, len(smokeTestScriptRegistry))
	copy(out, smokeTestScriptRegistry)
	return out
}
