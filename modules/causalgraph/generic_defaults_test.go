// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package causalgraph

import (
	"context"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/llm"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
)

// Check membership because deployments can add to the defaults but cannot
// remove an entry. A count alone would miss substitutions.
var (
	wantDefaultLowSignalFunctions = []string{
		"_create_result_dict",
		"_get_slurm_cluster_name",
		"_record_test_metrics",
		"artifacts.list_from_run",
		"close_all_tickets",
		"count_unsafe_reservations",
		"get_error_message",
		"get_node_tags",
		"globals.get",
		"globals.set",
		"globals.unset",
		"history.is_broken",
		"history.record",
		"history.record_v2",
		"insights.get_allowed_tags",
		"is_err",
		"json.decode",
		"json.encode",
		"nautobot.dcim_get",
		"noderegistry.get_node_by_hostname",
		"noderegistry.list_nodes",
		"objectstore.create_write_presigned_post",
		"objectstore.get_file",
		"objectstore.list",
		"runbooks.cluster_config",
		"runbooks.image_config",
		"slurm.add_tag_to_drain_reason",
		"slurm.get_node_by_key",
		"slurm.remove_all_reservations",
		"stringutils.base64_encode",
		"temporal.run_id",
		"temporal.schedule",
		"temporal.url",
		"time.now",
	}
	wantDefaultLowSignalSubcommands = []string{
		"printenv cluster_name",
	}
	// Order matters here and nowhere else: the prefixes resolve to a slice, and
	// the fragment's restoration claim is about the exact list, not a set.
	wantDefaultLowSignalFunctionPrefixes = []string{
		"metrics.",
		"(*slurm.",
	}
)

// syntheticRestoredFunctions stands in, shape for shape, for the
// deployment-specific function names the default table no longer carries: a
// private module accessor, a bare existence check, a call in a compound
// namespace, and two lookups in a tool namespace that differ only in plurality.
// Nothing here names a real function; the point is that the shape of the name
// is irrelevant to whether low_signal_functions can restore it.
var syntheticRestoredFunctions = []string{
	"_get_omicron_module",
	"check_omicron_ticket_exists",
	"omicron_upsilon.query_requests",
	"psi.get_omicron_domain",
	"psi.get_omicron_domains",
}

// syntheticRestoredPrefix stands in for the receiver-method prefix the default
// list no longer carries.
const syntheticRestoredPrefix = "(*omicron."

func TestGenericDefaultsPruningInputMembership(t *testing.T) {
	if diff := stringSetDiff(slices.Sorted(maps.Keys(defaultLowSignalFunctions)), wantDefaultLowSignalFunctions); diff != "" {
		t.Errorf("defaultLowSignalFunctions %s", diff)
	}
	if diff := stringSetDiff(slices.Sorted(maps.Keys(defaultLowSignalSubcommands)), wantDefaultLowSignalSubcommands); diff != "" {
		t.Errorf("defaultLowSignalSubcommands %s", diff)
	}
	if !reflect.DeepEqual(defaultLowSignalFunctionPrefixes, wantDefaultLowSignalFunctionPrefixes) {
		t.Errorf("defaultLowSignalFunctionPrefixes = %v, want %v", defaultLowSignalFunctionPrefixes, wantDefaultLowSignalFunctionPrefixes)
	}
}

// stringSetDiff describes how got and want differ, so a renamed entry is
// reported as one arrival and one departure rather than as two long lists the
// reader has to compare by eye.
func stringSetDiff(got, want []string) string {
	var unexpected, missing []string
	for _, entry := range got {
		if !slices.Contains(want, entry) {
			unexpected = append(unexpected, entry)
		}
	}
	for _, entry := range want {
		if !slices.Contains(got, entry) {
			missing = append(missing, entry)
		}
	}
	switch {
	case unexpected == nil && missing == nil:
		return ""
	case missing == nil:
		return fmt.Sprintf("carries %d entries, want %d: unexpected %v", len(got), len(want), unexpected)
	case unexpected == nil:
		return fmt.Sprintf("carries %d entries, want %d: missing %v", len(got), len(want), missing)
	}
	return fmt.Sprintf("carries %d entries, want %d: unexpected %v, missing %v", len(got), len(want), unexpected, missing)
}

// promptRoleExamples returns the example names the prompt offers for role.
func promptRoleExamples(t *testing.T, prompt, role string) []string {
	t.Helper()
	start := strings.Index(prompt, "\n- "+role+":")
	if start < 0 {
		t.Fatalf("prompt declares no %q role", role)
	}
	lines := strings.Split(prompt[start+1:], "\n")
	if len(lines) < 2 {
		t.Fatalf("the %q role is the last line of the prompt and offers no examples", role)
	}
	rest, ok := strings.CutPrefix(lines[1], "  Examples: ")
	if !ok {
		t.Fatalf("the %q role offers no examples, so the model is never shown one", role)
	}
	return strings.Split(rest, ", ")
}

// wantPromptExamplesByRole pins which example names the default prompt offers
// for which role, in order. The role-to-example mapping is the whole of the
// prompt's discriminating signal and none of the other pins can see it: the
// byte length, the batch layout and the role-set equality all survive a swap of
// two examples between roles, and a swap between the two roles a reader
// confuses most easily -- external handoff and the routing that follows one
// coming back -- is byte-neutral, so not even the length pin moves. Restate
// this deliberately when the examples change, the way the byte constants are
// restated.
var wantPromptExamplesByRole = map[string][]string{
	RoleTrigger: {
		"break_fix_entry", "breakfix", "externally_initiated_entry",
	},
	RoleDiagnosis: {
		"get_triage_runbook_for_reason", "recidivism_check", "is_known_drain_source",
		"get_triage_function_for_reason", "determine_failure_category",
	},
	RolePrecheck: {
		"validate_host_present", "redfish.get_redfish_availability", "attempt_platform_validation",
		"is_node_powered_on_in_clustermanager",
	},
	RoleAction: {
		"collect_logs_and_get_recommendations", "collect_debug_artifacts", "prepare_logs",
		"package_logs", "upload_logs", "_handle_slurm_node_action", "slurm.drain_node",
		"slurm.set_slurm_state", "configure_test_environment", "stage_artifacts", "screen_test_phase",
		"ssh.bash", "run_screen_test", "execute_test_suite", "run_validation_workload", "launch_probe",
		"restore_slurm_state", "undrain_node", "release_reservation", "cleanup_artifacts",
		"cleanup_test_environment",
	},
	RoleCollection: {
		"_fetch_and_aggregate_results", "validation.aggregate_results_to_file", "fetch_results",
		"aggregate_results", "package_artifacts",
	},
	RoleParsing: {
		"_parse_and_store_results", "screentest.parse_results", "parse_results", "parse_logs",
		"normalize_result_payload",
	},
	RoleDecision: {
		"_handle_test_result", "evaluate_results", "determine_overall_status", "decide_next_step",
	},
	RoleFix: {
		"runbooks.triage_attempt_power_cycle", "runbooks.triage_attempt_healthcheck",
		"attempt_gpu_reset", "attempt_power_reset", "attempt_offline_node_recovery",
		"triage_redfish_availability", "clustermanager.reset_node", "triage_attempt_instance_reset",
		"power_on_node", "try_power_on_and_return", "terminate_node",
	},
	RoleValidation: {
		"single_node_validation", "single_node_screen_test", "attempt_single_node_validation",
		"runbooks.health_check", "attempt_single_node_screen_test",
	},
	RoleEscalation: {
		"handle_support_ticket", "send_to_provider_and_block_until_return", "send_to_engineer",
		"send_to_engineer_hold", "create_support_ticket", "wait_for_support_ticket", "send_to_provider",
		"handle_provider_request",
	},
	RolePostEscalation: {
		"resume_after_ticket_close_reason",
	},
	RoleTerminal: {
		"return_to_prod", "handle_in_production", "record_exited_breakfix",
	},
	RoleNoise: {
		"print", "dict", "format", "metrics.increment_int_counter", "history.record_v2",
		"slurm.add_tag_to_drain_reason",
		"objectstore.get_file", "objectstore.list", "get_node_tags", "is_err",
		"(*slurm.ParsedDrainReason).has_tag",
	},
}

func TestGenericDefaultsPromptExampleAssignment(t *testing.T) {
	// Every accepted role, not every pinned role: a role added to validRoles
	// and to the prompt but not here has to fail rather than go unread.
	for _, role := range slices.Sorted(maps.Keys(validRoles)) {
		want, ok := wantPromptExamplesByRole[role]
		if !ok {
			t.Errorf("validRoles accepts role %q, whose prompt examples are not pinned", role)
			continue
		}
		if got := promptRoleExamples(t, classifyPrompt, role); !reflect.DeepEqual(got, want) {
			t.Errorf("the prompt offers %s the examples %v, want %v", role, got, want)
		}
	}

	// An example offered for two roles teaches the model nothing and would let
	// the per-role comparison above pass on a duplicated rather than a moved
	// name.
	seen := make(map[string]string, len(validRoles))
	for _, role := range slices.Sorted(maps.Keys(wantPromptExamplesByRole)) {
		for _, name := range wantPromptExamplesByRole[role] {
			if other, ok := seen[name]; ok {
				t.Errorf("%q is offered as an example for both %s and %s", name, other, role)
				continue
			}
			seen[name] = role
		}
	}
}

// TestGenericDefaultsPromptNoiseExamplesArePruned pins the forward half of an
// invariant the prompt and the pruning table have always satisfied together but
// that nothing checked: every function the prompt offers as a NOISE example is
// also pruned before classification, so it does not spend model budget to be
// told it is noise. The two lists are edited independently, so the agreement is
// worth asserting.
func TestGenericDefaultsPromptNoiseExamplesArePruned(t *testing.T) {
	examples := promptRoleExamples(t, classifyPrompt, RoleNoise)
	if len(examples) == 0 {
		t.Fatal("the NOISE role offers no examples")
	}
	for _, name := range examples {
		if !lowSignalFunction(name, ModuleConfig{}.effectivePruningRules()) {
			t.Errorf("the prompt offers %q as a NOISE example but the default rules do not prune it", name)
		}
	}
}

// TestGenericDefaultsPromptNonNoiseExamplesSurvivePruning pins the reverse half,
// which is the half a mistake actually takes: a name the default rules prune
// never reaches the model, so offering it as an example of any other role is
// dead instruction at best and, since the same name is offered as NOISE by the
// table it sits in, a contradiction at worst. The forward half cannot catch it,
// because it only reads the NOISE list.
func TestGenericDefaultsPromptNonNoiseExamplesSurvivePruning(t *testing.T) {
	for _, role := range slices.Sorted(maps.Keys(validRoles)) {
		if role == RoleNoise {
			continue
		}
		for _, name := range promptRoleExamples(t, classifyPrompt, role) {
			if lowSignalFunction(name, ModuleConfig{}.effectivePruningRules()) {
				t.Errorf("the prompt offers %q as a %s example but the default rules prune it before the model sees it", name, role)
			}
		}
	}
}

// TestGenericDefaultsSyntheticValuesRestoreRemovedPruning is the no-capability-
// lost proof. For each shape of name the default table gave up, configuring a
// fictional stand-in through low_signal_functions restores the whole observable
// consequence of the entry: the node is pruned, it stops being a target, and --
// because walkTargets spends no depth level on a pruned node -- the descendant
// one level past the depth limit is promoted in its place. The unconfigured
// half of each case is the measured default-path delta: these names are now
// targets, which is the behaviour change this phase accepts.
func TestGenericDefaultsSyntheticValuesRestoreRemovedPruning(t *testing.T) {
	const promoted = "theta_leaf"
	baseTargets := []string{"beta_check", "gamma_repair", "delta_verify"}

	cases := append(slices.Clone(syntheticRestoredFunctions), syntheticRestoredPrefix+"Client).query_requests")
	for _, wrapper := range cases {
		t.Run(wrapper, func(t *testing.T) {
			var configured pruningRules
			if strings.HasPrefix(wrapper, "(*") {
				configured = ModuleConfig{LowSignalFunctionPrefixes: []string{syntheticRestoredPrefix}}.WithDefaults().effectivePruningRules()
			} else {
				configured = ModuleConfig{LowSignalFunctions: []string{wrapper}}.WithDefaults().effectivePruningRules()
			}

			// Unconfigured: the wrapper is a target and consumes a depth level,
			// so the deepest descendant never becomes one.
			wantUnpruned := append(slices.Clone(baseTargets), wrapper, "zeta_inner", "eta_nested")
			got := targetFunctionNames(selectTargetsWithDepth(syntheticPrunedDepthTree(wrapper), defaultCallPathDepth, ModuleConfig{}.effectivePruningRules()))
			if !reflect.DeepEqual(got, wantUnpruned) {
				t.Fatalf("targets under the generic defaults = %v, want %v", got, wantUnpruned)
			}

			// Configured: identical to the baseline target set phase 1 measured
			// for a wrapper the pre-migration table pruned.
			wantPruned := append(slices.Clone(baseTargets), "zeta_inner", "eta_nested", promoted)
			got = targetFunctionNames(selectTargetsWithDepth(syntheticPrunedDepthTree(wrapper), defaultCallPathDepth, configured))
			if !reflect.DeepEqual(got, wantPruned) {
				t.Fatalf("targets with the value configured = %v, want the measured baseline %v", got, wantPruned)
			}
		})
	}

	// The subcommand key takes an arbitrary value the same way, and the
	// receiver-unwrapping branch still prunes a builtin reached through a
	// receiver without any configuration at all.
	rules := ModuleConfig{LowSignalSubcommands: []string{"printenv omicron_name"}}.WithDefaults().effectivePruningRules()
	if !shouldPruneTarget(carrierNodeWithCommand("printenv omicron_name"), rules) {
		t.Error("a configured low-signal subcommand was not pruned")
	}
	if !lowSignalFunction("(*omicron.ParsedValue).format", ModuleConfig{}.effectivePruningRules()) {
		t.Error("the receiver-unwrapping branch stopped pruning a builtin reached through a receiver")
	}
}

// TestGenericDefaultsConfiguredValuesReproduceTheBaseline asserts node-set
// equality rather than role equality on an assumed node set: pruning decides
// which nodes exist, so the target list, the node list, the edge list and the
// call-path composition are all compared against phase 1's recorded baseline.
// Call paths are asserted directly because CallPath carries a json:"-" tag on
// roleIdentity and would otherwise be invisible to a node comparison.
//
// The configured values are fictional stand-ins. The pre-migration literals
// live only in the recorded deployment fragment outside the tree, and replaying
// that fragment against this baseline is a separate, untracked check.
func TestGenericDefaultsConfiguredValuesReproduceTheBaseline(t *testing.T) {
	cfg := ModuleConfig{
		ClassifyPromptTemplate:    validCustomPromptTemplate("Classify these targets."),
		LowSignalFunctions:        syntheticRestoredFunctions,
		LowSignalSubcommands:      []string{"printenv omicron_name"},
		LowSignalFunctionPrefixes: []string{syntheticRestoredPrefix},
	}.WithDefaults()
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate() = %v, want nil", err)
	}

	wantTargets := []string{"beta_check", "gamma_repair", "delta_verify", "zeta_inner", "eta_nested", "theta_leaf"}
	rules := cfg.effectivePruningRules()
	if got := targetFunctionNames(selectTargetsWithDepth(syntheticPrunedDepthTree("json.decode"), defaultCallPathDepth, rules)); !reflect.DeepEqual(got, wantTargets) {
		t.Errorf("target set = %v, want the measured baseline %v", got, wantTargets)
	}

	nodes, edges, identities := buildGenericDefaultsBaselineGraph(t, cfg)
	if !reflect.DeepEqual(nodes, genericDefaultsBaselineNodes()) {
		t.Fatalf("graph.Nodes = %+v, want the measured baseline %+v", nodes, genericDefaultsBaselineNodes())
	}
	if !reflect.DeepEqual(edges, genericDefaultsBaselineEdges()) {
		t.Fatalf("graph.Edges = %+v, want the measured baseline %+v", edges, genericDefaultsBaselineEdges())
	}
	if !reflect.DeepEqual(identities, genericDefaultsBaselineIdentities()) {
		t.Errorf("role identities = %+v, want the measured baseline %+v", identities, genericDefaultsBaselineIdentities())
	}
}

// TestGenericDefaultsRolesAndEdgesAreIndependentOfPromptText is AC2's
// differential evidence. It runs the same generic corpus twice, once on the
// generic default template and once on a configured one, and asserts the roles,
// the edges and the cache identities are identical. The chat function is the
// injectable stub in both runs: the module sets no seed and llm.Module.Chat has
// no retry or backoff, so a live model would make the comparison irreproducible
// and would be measuring the model rather than this change.
//
// What this proves is that nothing downstream of the prompt bytes moved. It
// does not and cannot evidence that the generic prompt classifies as well as
// the one it replaced; that claim rests on the per-role example mapping
// recorded with this phase.
func TestGenericDefaultsRolesAndEdgesAreIndependentOfPromptText(t *testing.T) {
	var seenPrompts []string
	runs := []struct {
		name string
		cfg  ModuleConfig
	}{
		{name: "generic default template", cfg: ModuleConfig{}.WithDefaults()},
		{name: "configured template", cfg: ModuleConfig{ClassifyPromptTemplate: validCustomPromptTemplate("Classify these targets.")}.WithDefaults()},
	}

	for _, run := range runs {
		classifier := newClassifier(nil, run.cfg.LLMCapability,
			withClassifierCallPathDepth(run.cfg.CallPathDepth),
			withRoleCacheMinHits(run.cfg.RoleCacheMinHits),
			withClassifyPromptTemplate(run.cfg.effectiveClassifyPromptTemplate()),
		)
		classifier.chat = func(_ context.Context, args llm.ChatArgs) (*llm.ChatResult, error) {
			seenPrompts = append(seenPrompts, args.Messages[0].Content)
			return &llm.ChatResult{Response: genericDefaultsBaselineResponse}, nil
		}
		builder := newBuilder(nil, classifier,
			withBuilderCallPathDepth(run.cfg.CallPathDepth),
			withBuilderPruningRules(run.cfg.effectivePruningRules()),
		)
		graph, err := builder.buildFromEventsWithRoleCache(t.Context(), characterizationEvents(), map[roleIdentity]string{}, false)
		if err != nil {
			t.Fatalf("%s: buildFromEventsWithRoleCache returned error: %v", run.name, err)
		}
		if !reflect.DeepEqual(graph.Nodes, genericDefaultsBaselineNodes()) {
			t.Errorf("%s: graph.Nodes = %+v, want %+v", run.name, graph.Nodes, genericDefaultsBaselineNodes())
		}
		if !reflect.DeepEqual(graph.Edges, genericDefaultsBaselineEdges()) {
			t.Errorf("%s: graph.Edges = %+v, want %+v", run.name, graph.Edges, genericDefaultsBaselineEdges())
		}
	}

	// Without this the comparison above would pass on two identical prompts and
	// prove nothing about independence.
	if len(seenPrompts) != 2 || seenPrompts[0] == seenPrompts[1] {
		t.Fatalf("the two runs sent %d prompts and they were not distinct, so the differential is vacuous", len(seenPrompts))
	}
}

// TestGenericDefaultsPruningChangeMovesTheKeySetNotTheCallPath states the cache
// consequence of a pruning change precisely, because the loose version -- that
// a pruning change alters the call_path component of the key -- is wrong.
// observedCallPath walks the parent chain and never consults the pruning rules,
// so a node's call path is the same whether or not its ancestors are pruned.
// What a pruning change moves is the SET of identities that get looked up: the
// pruned node leaves it and the promoted descendant joins it, while every
// identity common to both keeps a byte-identical call path. Rows for the
// departed identities are orphaned; nothing rewrites them.
//
// Both pruning paths are covered, because they are not the same assertion. The
// configured case compares the identity sets across a change; the default case
// asserts the call paths themselves, and it is the only one of the two that
// constrains observedCallPath against the rules this phase rewrote. A wrapper
// that is pruned only because a test configured it is not pruned by the default
// rules, so a version of observedCallPath that consulted the defaults would
// leave the configured case green.
func TestGenericDefaultsPruningChangeMovesTheKeySetNotTheCallPath(t *testing.T) {
	t.Run("a wrapper pruned by configuration", func(t *testing.T) {
		const wrapper = "omicron_wrapper"
		tree := syntheticPrunedDepthTree(wrapper)
		configured := ModuleConfig{LowSignalFunctions: []string{wrapper}}.WithDefaults().effectivePruningRules()

		before := identitiesByFunction(selectTargetsWithDepth(tree, defaultCallPathDepth, ModuleConfig{}.effectivePruningRules()))
		after := identitiesByFunction(selectTargetsWithDepth(tree, defaultCallPathDepth, configured))

		if _, ok := before[wrapper]; !ok {
			t.Fatalf("%q is not a target before the pruning change, so the case proves nothing", wrapper)
		}
		if _, ok := after[wrapper]; ok {
			t.Errorf("%q is still a target after being configured as low signal", wrapper)
		}
		if _, ok := before["theta_leaf"]; ok {
			t.Error("theta_leaf was already a target before the pruning change")
		}
		if _, ok := after["theta_leaf"]; !ok {
			t.Error("theta_leaf was not promoted when the wrapper became pruned")
		}

		// Decisive, and the reason the loose claim is wrong: at least one
		// surviving identity carries the wrapper inside its call-path window,
		// so if pruning affected call paths at all this is where it would show.
		witnessed := false
		for function, identity := range before {
			other, ok := after[function]
			if !ok {
				continue
			}
			if identity != other {
				t.Errorf("%q survived the pruning change but its identity moved: %+v then %+v", function, identity, other)
			}
			if strings.Contains(identity.CallPath, wrapper) {
				witnessed = true
			}
		}
		if !witnessed {
			t.Fatal("no surviving target carries the pruned wrapper in its call path, so the comparison is vacuous")
		}
	})

	t.Run("a wrapper pruned by the defaults", func(t *testing.T) {
		const wrapper = "json.decode"
		if !lowSignalFunction(wrapper, ModuleConfig{}.effectivePruningRules()) {
			t.Fatalf("%q is not pruned by the default rules, so the case proves nothing", wrapper)
		}

		identities := identitiesByFunction(selectTargetsWithDepth(syntheticPrunedDepthTree(wrapper), defaultCallPathDepth, ModuleConfig{}.effectivePruningRules()))
		if _, ok := identities[wrapper]; ok {
			t.Errorf("%q is a target under the default rules that prune it", wrapper)
		}

		// The recorded phase-1 call paths for the two surviving targets whose
		// depth-3 window reaches back over the pruned wrapper. They still name
		// it, which is the claim: pruning removes the node from the target set
		// and leaves every call path alone.
		want := map[string]string{
			"zeta_inner": "alpha_entry -> json.decode -> zeta_inner",
			"eta_nested": "json.decode -> zeta_inner -> eta_nested",
		}
		for _, function := range slices.Sorted(maps.Keys(want)) {
			identity, ok := identities[function]
			if !ok {
				t.Errorf("%q is not a target, so its call path cannot be compared", function)
				continue
			}
			if identity.CallPath != want[function] {
				t.Errorf("%q call path = %q, want the measured baseline %q", function, identity.CallPath, want[function])
			}
		}
	})
}

// TestGenericDefaultsConfiguredPrefixesDedupe pins the dedup in
// mergeLowSignalPrefixes, which is load-bearing for the restoration claim and
// for nothing else: the recorded deployment fragment re-supplies both generic
// default prefixes alongside the one this phase removed, so without the dedup
// the resolved list is five entries covering three distinct prefixes rather than
// exactly the three. Behaviour is identical either way, because a duplicated
// prefix prunes exactly what its original prunes, which is why the rest of the
// suite cannot see this.
func TestGenericDefaultsConfiguredPrefixesDedupe(t *testing.T) {
	configured := append(slices.Clone(defaultLowSignalFunctionPrefixes), syntheticRestoredPrefix)
	rules := ModuleConfig{LowSignalFunctionPrefixes: configured}.WithDefaults().effectivePruningRules()

	want := append(slices.Clone(wantDefaultLowSignalFunctionPrefixes), syntheticRestoredPrefix)
	if got := rules.prefixes; !reflect.DeepEqual(got, want) {
		t.Errorf("resolved prefixes = %v (%d entries), want the %d distinct entries %v", got, len(got), len(want), want)
	}
}

func identitiesByFunction(targets []*CallTreeNode) map[string]roleIdentity {
	out := make(map[string]roleIdentity, len(targets))
	for _, target := range targets {
		out[target.FunctionName] = roleIdentityForTarget(target, defaultCallPathDepth)
	}
	return out
}

// orphaningEvents is a single five-frame chain, so exactly one wrapper decides
// how deep the classifier reaches.
func orphaningEvents(wrapper string) []WorkflowEvent {
	return []WorkflowEvent{
		characterizationEvent(1, EventFunctionCall, "alpha_entry", nil, `{}`),
		characterizationEvent(2, EventFunctionCall, wrapper, nil, `{}`),
		characterizationEvent(3, EventFunctionCall, "zeta_inner", nil, `{}`),
		characterizationEvent(4, EventFunctionCall, "eta_nested", nil, `{}`),
		characterizationEvent(5, EventFunctionCall, "theta_leaf", nil, `{}`),
		characterizationEvent(6, EventFunctionReturn, "theta_leaf", intp(5), `{}`),
		characterizationEvent(7, EventFunctionReturn, "eta_nested", intp(4), `{}`),
		characterizationEvent(8, EventFunctionReturn, "zeta_inner", intp(3), `{}`),
		characterizationEvent(9, EventFunctionReturn, wrapper, intp(2), `{}`),
		characterizationEvent(10, EventFunctionReturn, "alpha_entry", intp(1), `{}`),
	}
}

// TestGenericDefaultsRepruningOrphansRowsAndMisses is the phase's own M5 run
// against the database. A deployment restoring a removed pruning entry through
// configuration changes which nodes are classified, so the role cache is asked
// a different set of questions. The pre-existing row for the node that stopped
// being a target is never consulted -- it cannot produce a wrong-role hit, and
// nothing deletes or rewrites it -- while the promoted descendant has no row at
// all and is therefore a miss, classified fresh and written at one hit.
func TestGenericDefaultsRepruningOrphansRowsAndMisses(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.NewMaestroTestDB(t)

	const wrapper = "omicron_orphan_wrapper"
	orphaned := newRoleIdentity(wrapper, "", "alpha_entry -> "+wrapper)
	survivingInner := newRoleIdentity("zeta_inner", "", "alpha_entry -> "+wrapper+" -> zeta_inner")
	survivingNested := newRoleIdentity("eta_nested", "", wrapper+" -> zeta_inner -> eta_nested")
	promoted := newRoleIdentity("theta_leaf", "", "zeta_inner -> eta_nested -> theta_leaf")

	insertRoleCacheRow(t, ctx, pool, orphaned, RoleDiagnosis, defaultRoleCacheMinHits)
	insertRoleCacheRow(t, ctx, pool, survivingInner, RolePrecheck, defaultRoleCacheMinHits)
	insertRoleCacheRow(t, ctx, pool, survivingNested, RoleAction, defaultRoleCacheMinHits)

	var prompts []string
	classifier := newTestClassifier(func(_ context.Context, args llm.ChatArgs) (*llm.ChatResult, error) {
		prompts = append(prompts, args.Messages[0].Content)
		return &llm.ChatResult{Response: `{"calls":[{"seq":5,"role":"VALIDATION"}]}`}, nil
	})
	rules := ModuleConfig{LowSignalFunctions: []string{wrapper}}.WithDefaults().effectivePruningRules()
	graph, err := newBuilder(newStore(pool), classifier, withBuilderPruningRules(rules)).
		buildFromEventsWithRoleCache(ctx, orphaningEvents(wrapper), nil, true)
	if err != nil {
		t.Fatalf("buildFromEventsWithRoleCache returned error: %v", err)
	}

	if len(prompts) != 1 {
		t.Fatalf("model was called %d times, want 1 for the single promoted target", len(prompts))
	}
	if strings.Contains(prompts[0], wrapper) {
		t.Errorf("the pruned wrapper reached the model: %.200q", prompts[0])
	}

	for _, node := range graph.Nodes {
		if node.Function == wrapper {
			t.Errorf("the pruned wrapper is in the graph as %+v", node)
		}
	}
	if node := graphNodeBySeq(t, graph, 3); node.Role != RolePrecheck || node.ClassifiedBy != "cache" {
		t.Errorf("zeta_inner = role %s classified_by %s, want the cached PRECHECK", node.Role, node.ClassifiedBy)
	}
	if node := graphNodeBySeq(t, graph, 5); node.Role != RoleValidation || node.ClassifiedBy != "llm" {
		t.Errorf("theta_leaf = role %s classified_by %s, want a fresh VALIDATION from the model", node.Role, node.ClassifiedBy)
	}

	// The orphaned row is untouched: not deleted, not rewritten, and never able
	// to serve a role for a call path that no longer occurs.
	if role, hits, found := roleCacheRow(t, ctx, pool, orphaned); !found || role != RoleDiagnosis || hits != defaultRoleCacheMinHits {
		t.Errorf("orphaned row = role %s hits %d found %v, want DIAGNOSIS at %d hits", role, hits, found, defaultRoleCacheMinHits)
	}
	// The identities the pruning change did not move are still hits, which is
	// the other half of the claim: only the departed and arriving keys change.
	for _, identity := range []roleIdentity{survivingInner, survivingNested} {
		if _, hits, found := roleCacheRow(t, ctx, pool, identity); !found || hits != defaultRoleCacheMinHits {
			t.Errorf("surviving row %+v = hits %d found %v, want it served and left at %d hits", identity, hits, found, defaultRoleCacheMinHits)
		}
	}
	if role, hits, found := roleCacheRow(t, ctx, pool, promoted); !found || role != RoleValidation || hits != 1 {
		t.Errorf("promoted row = role %s hits %d found %v, want a new VALIDATION row at 1 hit", role, hits, found)
	}
}

const genericDefaultsBaselineResponse = `{"calls":[
	{"seq":2,"role":"PRECHECK"},
	{"seq":4,"role":"FIX"},
	{"seq":8,"role":"VALIDATION"},
	{"seq":10,"role":"NOISE"},
	{"seq":12,"role":"TERMINAL"}
]}`

func genericDefaultsBaselineNodes() []CausalGraphNode {
	return []CausalGraphNode{
		{SeqID: 1, ReturnSeqID: intp(14), Function: "alpha_entry", Role: RoleTrigger, InferredOutcome: InferredOutcomeNotInferred, ClassifiedBy: "deterministic", CallPath: "alpha_entry"},
		{SeqID: 2, ReturnSeqID: intp(3), Function: "beta_check", Role: RolePrecheck, InferredOutcome: InferredOutcomeSuccess, ClassifiedBy: "llm", CallPath: "alpha_entry -> beta_check"},
		{SeqID: 4, ReturnSeqID: intp(7), Function: "gamma_repair", Role: RoleFix, InferredOutcome: InferredOutcomeFail, ClassifiedBy: "llm", CallPath: "alpha_entry -> gamma_repair"},
		{SeqID: 8, ReturnSeqID: intp(9), Function: "delta_verify", Role: RoleValidation, InferredOutcome: InferredOutcomeSuccess, ClassifiedBy: "llm", CallPath: "alpha_entry -> delta_verify"},
		{SeqID: 12, ReturnSeqID: intp(13), Function: "omega_finish", Role: RoleTerminal, InferredOutcome: InferredOutcomeNotInferred, ClassifiedBy: "llm", CallPath: "alpha_entry -> omega_finish"},
	}
}

func genericDefaultsBaselineEdges() []CausalEdge {
	return []CausalEdge{
		{FromSeq: 1, ToSeq: 2, EdgeType: EdgeCaused},
		{FromSeq: 2, ToSeq: 4, EdgeType: EdgeAttempted},
		{FromSeq: 4, ToSeq: 8, EdgeType: EdgeFailedThen},
		{FromSeq: 8, ToSeq: 12, EdgeType: EdgeValidatedBy},
	}
}

func genericDefaultsBaselineIdentities() []roleIdentity {
	return []roleIdentity{
		{FunctionName: "alpha_entry", CallPath: "alpha_entry"},
		{FunctionName: "beta_check", CallPath: "alpha_entry -> beta_check"},
		{FunctionName: "gamma_repair", CallPath: "alpha_entry -> gamma_repair"},
		{FunctionName: "delta_verify", CallPath: "alpha_entry -> delta_verify"},
		{FunctionName: "omega_finish", CallPath: "alpha_entry -> omega_finish"},
	}
}

func buildGenericDefaultsBaselineGraph(t *testing.T, cfg ModuleConfig) ([]CausalGraphNode, []CausalEdge, []roleIdentity) {
	t.Helper()
	classifier := newClassifier(nil, cfg.LLMCapability,
		withClassifierCallPathDepth(cfg.CallPathDepth),
		withRoleCacheMinHits(cfg.RoleCacheMinHits),
		withClassifyPromptTemplate(cfg.effectiveClassifyPromptTemplate()),
	)
	classifier.chat = func(context.Context, llm.ChatArgs) (*llm.ChatResult, error) {
		return &llm.ChatResult{Response: genericDefaultsBaselineResponse}, nil
	}
	builder := newBuilder(nil, classifier,
		withBuilderCallPathDepth(cfg.CallPathDepth),
		withBuilderPruningRules(cfg.effectivePruningRules()),
	)
	graph, err := builder.buildFromEventsWithRoleCache(t.Context(), characterizationEvents(), map[roleIdentity]string{}, false)
	if err != nil {
		t.Fatalf("buildFromEventsWithRoleCache returned error: %v", err)
	}
	identities := make([]roleIdentity, 0, len(graph.Nodes))
	for _, node := range graph.Nodes {
		identities = append(identities, roleIdentityForNode(node))
	}
	return graph.Nodes, graph.Edges, identities
}
