// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Pins the package's platform boundary: only platform-prefixed files may
// import platform modules, so a decisions or mechanics edit can never
// quietly reach the scheduler
package touchless

import (
	"embed"
	"go/ast"
	"go/parser"
	"go/token"
	"slices"
	"strings"
	"testing"
)

// BUILD.bazel rides along because the boundary scan only sees what embedsrcs
// lists: a compiled file missing from it would be skipped silently, so the
// coverage test below diffs the embedded set against the build's own file list
//
//go:embed *.go BUILD.bazel
var packageSources embed.FS

// TestEmbeddedSourcesCoverTheBuild pins the scan's coverage: every .go file
// the build compiles must be visible to the boundary test, or a new file
// could import a platform module unscanned
func TestEmbeddedSourcesCoverTheBuild(t *testing.T) {
	build, err := packageSources.ReadFile("BUILD.bazel")
	if err != nil {
		t.Fatalf("read embedded BUILD.bazel: %v", err)
	}
	for _, field := range strings.FieldsFunc(string(build), func(r rune) bool { return r == '"' }) {
		if !strings.HasSuffix(field, ".go") || strings.ContainsAny(field, "/*") {
			continue
		}
		if _, err := packageSources.ReadFile(field); err != nil {
			t.Errorf("%s is in the build but not embedded, so the boundary scan cannot see it; run bazel run //tools/gazelle", field)
		}
	}
}

// platformImportPrefixes maps a platform module import prefix to the file
// prefix allowed to import it
var platformImportPrefixes = map[string]string{
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/slurm":      "slurm_",
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/nico":       "nico_",
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/bcm":        "bcm_",
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/kubernetes": "kubernetes_",
}

func TestOnlyPlatformFilesImportPlatformModules(t *testing.T) {
	entries, err := packageSources.ReadDir(".")
	if err != nil {
		t.Fatalf("read embedded sources: %v", err)
	}
	for _, entry := range entries {
		if !strings.HasSuffix(entry.Name(), ".go") {
			continue
		}
		source, err := packageSources.ReadFile(entry.Name())
		if err != nil {
			t.Fatalf("read %s: %v", entry.Name(), err)
		}
		parsed, err := parser.ParseFile(token.NewFileSet(), entry.Name(), source, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("parse %s: %v", entry.Name(), err)
		}
		for _, imported := range parsed.Imports {
			path := strings.Trim(imported.Path.Value, `"`)
			for modulePrefix, filePrefix := range platformImportPrefixes {
				if strings.HasPrefix(path, modulePrefix) && !strings.HasPrefix(entry.Name(), filePrefix) {
					t.Errorf("%s imports %s; only %s* files may speak that platform", entry.Name(), path, filePrefix)
				}
			}
		}
	}
}

// plannerImports is the deciding layer's per-file import allowlist: the
// standard library plus exactly the shared contract packages each planner
// already consumes. A platform module, a capability, or Temporal appearing
// in one of these files is a decision reaching for I/O — the disease the
// planner/executor split exists to prevent — and a new planner file must
// be listed here to be covered at all
var plannerImports = map[string][]string{
	"bindings.go": {},
	"decisions.go": {
		"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/history",
		"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline",
	},
	"discovery.go": {"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"},
	"evidence.go": {
		"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/history",
		"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline",
		"github.com/dsx-ai-factory/remediation-orchestrator/validation/schemas/3.0.0",
	},
	"fitness.go":         {"github.com/dsx-ai-factory/remediation-orchestrator/validation/schemas/3.0.0"},
	"gate_conditions.go": {},
	"gates.go":           {"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"},
	"graph.go":           {"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"},
	"grouping.go":        {"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"},
	"launch.go":          {"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"},
	"participants.go":    {"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"},
	"reconcile.go":       {"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"},
	"routing.go": {
		"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/history",
		"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline",
	},
	"phase.go": {"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"},
	"pipeline_spec.go": {
		"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt",
		"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline",
	},
	"roles.go": {"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"},
	"spec.go": {
		"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/testnames",
		"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline",
		"github.com/dsx-ai-factory/remediation-orchestrator/validation/schemas/3.0.0",
	},
}

// nonPlannerFiles is the explicit other half of the boundary: files allowed
// to reach capabilities, the platform, or Temporal. Every production file
// must sit in exactly one of the two lists, so a new file cannot land
// unscanned — coverage is the default, exemption is authored
var nonPlannerFiles = []string{
	"bcm_health.go", "config.go", "dispatch.go", "eligible_nodes.go", "engine.go",
	"engine_execute.go", "engine_execute_judge.go", "engine_execute_pairs.go",
	"engine_execute_perform.go", "engine_flush.go", "engine_print.go", "engine_reconcile.go",
	"engine_reconcile_marked.go", "engine_reconcile_strays.go",
	"engine_select.go", "engine_walk.go", "fitness_store.go",
	"launcher.go", "mechanics.go", "metrics.go",
	"kubernetes_adapter.go", "kubernetes_bindings.go", "kubernetes_classification.go", "kubernetes_placement.go",
	"module.go", "nico_adapter.go", "nico_bindings.go", "nico_classification.go", "nico_placement.go", "notifier.go", "printer.go", "recorder.go", "registry.go",
	"screentest_module.go", "screentest_reads.go", "slurm_adapter.go",
	"slurm_bindings.go", "slurm_classification.go", "slurm_placement.go", "operator_inputs.go",
	"sim_assembly.go", "slurm_sim_api.go",
	"tick.go", "types.go",
}

func TestPlannersImportOnlyDeclaredContracts(t *testing.T) {
	for name, source := range productionSources(t) {
		allowed, isPlanner := plannerImports[name]
		if !isPlanner {
			if !slices.Contains(nonPlannerFiles, name) {
				t.Errorf("%s is in neither plannerImports nor nonPlannerFiles; every production file takes a seat so none goes unscanned", name)
			}
			continue
		}
		for _, path := range moduleImports(t, name, source) {
			if !slices.Contains(allowed, path) {
				t.Errorf("%s imports %s; planners consume only the standard library and their allowlisted contracts", name, path)
			}
		}
	}
	for _, name := range nonPlannerFiles {
		if _, doubled := plannerImports[name]; doubled {
			t.Errorf("%s sits in both lists; a file is a planner or it is not", name)
		}
		if _, err := packageSources.ReadFile(name); err != nil {
			t.Errorf("%s is allowlisted but not in the package; remove the stale seat", name)
		}
	}
}

// TestPlannersNeverMentionTickContext pins the other half of "planners stay
// pure": TickContext carries deps and exec, so a planner taking one could
// reach capabilities without a new import the scan above would catch
func TestPlannersNeverMentionTickContext(t *testing.T) {
	for name := range plannerImports {
		source, err := packageSources.ReadFile(name)
		if err != nil {
			t.Fatalf("read %s: %v", name, err)
		}
		if strings.Contains(string(source), "TickContext") {
			t.Errorf("%s mentions TickContext; a planner takes facts, never the tick handle that reaches capabilities", name)
		}
	}
}

// moduleImports lists a source's non-stdlib imports: a dot in the first path
// segment marks a module path
func moduleImports(t *testing.T, name string, source []byte) []string {
	t.Helper()
	parsed, err := parser.ParseFile(token.NewFileSet(), name, source, parser.ImportsOnly)
	if err != nil {
		t.Fatalf("parse %s: %v", name, err)
	}
	paths := make([]string, 0, len(parsed.Imports))
	for _, imported := range parsed.Imports {
		path := strings.Trim(imported.Path.Value, `"`)
		first, _, _ := strings.Cut(path, "/")
		if !strings.Contains(first, ".") {
			continue
		}
		paths = append(paths, path)
	}
	return paths
}

// production PlannedAction literals live only in types.go: the constructors
// keep required fields explicit at every emission site, and a literal
// elsewhere is an emission the constructors cannot vouch for. Parsed, not
// line-scanned: []PlannedAction{PlannedAction{...}} and the implicit-type
// []PlannedAction{{...}} are both emissions a line filter would skip
func TestPlannedActionLiteralsLiveInTypes(t *testing.T) {
	for name, source := range productionSources(t) {
		if count := countPlannedActionLiterals(t, name, source); count > 0 && name != "types.go" {
			t.Errorf("%s constructs %d PlannedAction literal(s); emission goes through the constructors in types.go", name, count)
		}
	}
}

// countPlannedActionLiterals counts composite literals constructing a
// PlannedAction: the explicitly typed form and the implicit elements of a
// []PlannedAction literal
func countPlannedActionLiterals(t *testing.T, name string, source []byte) int {
	t.Helper()
	parsed, err := parser.ParseFile(token.NewFileSet(), name, source, 0)
	if err != nil {
		t.Fatalf("parse %s: %v", name, err)
	}
	isPlannedAction := func(expr ast.Expr) bool {
		ident, ok := expr.(*ast.Ident)
		return ok && ident.Name == "PlannedAction"
	}
	count := 0
	ast.Inspect(parsed, func(node ast.Node) bool {
		literal, ok := node.(*ast.CompositeLit)
		if !ok {
			return true
		}
		if isPlannedAction(literal.Type) {
			count++
			return true
		}
		arrayType, isArray := literal.Type.(*ast.ArrayType)
		if !isArray || !isPlannedAction(arrayType.Elt) {
			return true
		}
		for _, element := range literal.Elts {
			// the implicit-type element of a []PlannedAction literal
			if inner, isLiteral := element.(*ast.CompositeLit); isLiteral && inner.Type == nil {
				count++
			}
		}
		return true
	})
	return count
}

// the stories read has one production call site, inside
// thinRestatedBatches, which both thinning sites share; a second caller would
// be records read back to decide, the doctrine this pins. The routed read
// carries no story, only which nodes our record sent to breakfix, and has its
// one call in begin_tick. Occurrences are counted per file, never first-match,
// so a second read in the allowed file is caught
func TestRecordedStoriesReadsPinnedToThinningSites(t *testing.T) {
	want := map[string]int{"tick.go": 1}
	for name, source := range productionSources(t) {
		if got := strings.Count(string(source), ".RecordedStories("); got != want[name] {
			t.Errorf("%s calls RecordedStories %d time(s), want %d; the thinning sites are its only production consumers", name, got, want[name])
		}
		if got := strings.Count(string(source), ".RoutedNodes("); got != want[name] {
			t.Errorf("%s calls RoutedNodes %d time(s), want %d; begin_tick is its only production consumer", name, got, want[name])
		}
	}
}

// phaseEvidenceRaw is private to readPhaseSnapshots: every decision site reads
// through the fold so the on_return answer is always fresh
var wantPhaseEvidenceRawCallers = map[string]int{"tick.go": 2}

// TestPhaseEvidenceRawStaysPrivateToTheAdjustedPath pins the raw read's
// caller set: a new caller outside tick.go means a consumer started reading
// evidence a reset or the on_return credit fold should have disowned
func TestPhaseEvidenceRawStaysPrivateToTheAdjustedPath(t *testing.T) {
	for name, source := range productionSources(t) {
		if got := strings.Count(string(source), "phaseEvidenceRaw("); got != wantPhaseEvidenceRawCallers[name] {
			t.Errorf("%s mentions phaseEvidenceRaw( %d time(s), want %d; the raw read is private to tick.go's adjusted-path internals", name, got, wantPhaseEvidenceRawCallers[name])
		}
	}
}

// productionSources maps every non-test source file to its contents; scans
// range it so their coverage is the whole build by construction
//
//workflowcheck:ignore test-only map of sources
func productionSources(t *testing.T) map[string][]byte {
	t.Helper()
	entries, err := packageSources.ReadDir(".")
	if err != nil {
		t.Fatalf("read embedded sources: %v", err)
	}
	sources := map[string][]byte{}
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		source, readErr := packageSources.ReadFile(name)
		if readErr != nil {
			t.Fatalf("read %s: %v", name, readErr)
		}
		sources[name] = source
	}
	return sources
}

// the scans' negative halves: each detector must catch the shape its pin
// exists for, proven on synthetic sources rather than trusted
func TestScanPinsCatchTheirShapes(t *testing.T) {
	literals := "package touchless\n" +
		"func direct() PlannedAction { return PlannedAction{Kind: ActionMove} }\n" +
		"func inSlice() []PlannedAction { return []PlannedAction{PlannedAction{Kind: ActionMove}} }\n" +
		"func implicit() []PlannedAction { return []PlannedAction{{Kind: ActionMove}} }\n" +
		"func clean(a, b PlannedAction) []PlannedAction { return []PlannedAction{a, b} }\n"
	if got := countPlannedActionLiterals(t, "synthetic.go", []byte(literals)); got != 3 {
		t.Errorf("literal scan counted %d, want the direct, in-slice, and implicit literals (3) and not the value-only slice", got)
	}
	if got := strings.Count("a.RecordedStories(x)\nb.RecordedStories(y)", ".RecordedStories("); got != 2 {
		t.Errorf("occurrence count = %d, want every match counted, not just the first", got)
	}
	imports := "package touchless\nimport (\n\t\"fmt\"\n\t\"go.temporal.io/sdk/workflow\"\n)\nvar _ = fmt.Sprint(workflow.Context(nil))\n"
	paths := moduleImports(t, "synthetic.go", []byte(imports))
	if len(paths) != 1 || paths[0] != "go.temporal.io/sdk/workflow" {
		t.Errorf("module imports = %v, want exactly the non-stdlib path", paths)
	}
}

// recordedStoryOwners is the declared consumer list for the recorded-story
// read seam, per token: behavioral planning derives from evidence, placement,
// and the spec only, never the display — the two owners are the delta-rule
// thinning chain and the seam's own declaration and read
var recordedStoryOwners = map[string][]string{
	"RecordedStor":           {"evidence.go", "tick.go", "mechanics.go", "screentest_reads.go"},
	"GetNodeLastTransitions": {"screentest_module.go", "screentest_reads.go"},
}

// TestRecordedStoriesConsumedOnlyByDeclaredOwners freezes "records never
// plan behavior": a new consumer of the stories read joins the declared
// list deliberately or is named here
func TestRecordedStoriesConsumedOnlyByDeclaredOwners(t *testing.T) {
	for name, source := range productionSources(t) {
		for token, owners := range recordedStoryOwners {
			if strings.Contains(string(source), token) && !slices.Contains(owners, name) {
				t.Errorf("%s consumes the recorded-story read seam (%s); records never plan behavior — join recordedStoryOwners deliberately or derive from evidence instead", name, token)
			}
		}
	}
	for token, owners := range recordedStoryOwners {
		for _, name := range owners {
			source, err := packageSources.ReadFile(name)
			if err != nil || !strings.Contains(string(source), token) {
				t.Errorf("%s is a declared %s owner but never consumes it; remove the stale seat", name, token)
			}
		}
	}
}
