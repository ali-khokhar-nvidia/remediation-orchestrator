// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package causalgraph

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
)

// classifyPrompt is the default classifier prompt template. It carries a
// single trailing %s verb, which renderPrompt fills with the target list.
//
// The role examples name generic operations functions rather than any
// particular deployment's, so that the default classifies a workflow this
// module knows nothing about. A deployment whose own function names carry more
// signal than the generic ones supplies its own template through
// classify_prompt_template; a replacement must keep the role names, response
// schema, and single target-list placeholder.
const classifyPrompt = `You are classifying function calls in a GPU operations workflow into a causal graph.
Your goal: produce a graph where just READING the node sequence tells the story of what happened.

ROLES (use exactly these values):
- TRIGGER: workflow entry point, initial drain/failure detection
  Examples: break_fix_entry, breakfix, externally_initiated_entry
- DIAGNOSIS: identifies what is wrong or selects the repair strategy
  Examples: get_triage_runbook_for_reason, recidivism_check, is_known_drain_source, get_triage_function_for_reason, determine_failure_category
- PRECHECK: readiness/reachability check before a fix attempt
  Examples: validate_host_present, redfish.get_redfish_availability, attempt_platform_validation, is_node_powered_on_in_clustermanager
- ACTION: meaningful internal workflow work that advances the response but is not diagnosis, repair, validation, post-escalation routing, external escalation, or result collection/parsing/decision
  Examples: collect_logs_and_get_recommendations, collect_debug_artifacts, prepare_logs, package_logs, upload_logs, _handle_slurm_node_action, slurm.drain_node, slurm.set_slurm_state, configure_test_environment, stage_artifacts, screen_test_phase, ssh.bash, run_screen_test, execute_test_suite, run_validation_workload, launch_probe, restore_slurm_state, undrain_node, release_reservation, cleanup_artifacts, cleanup_test_environment
- COLLECTION: collecting, fetching, aggregating, or persisting artifacts/results/logs after execution
  Examples: _fetch_and_aggregate_results, validation.aggregate_results_to_file, fetch_results, aggregate_results, package_artifacts
- PARSING: transforming raw outputs/artifacts into structured records
  Examples: _parse_and_store_results, screentest.parse_results, parse_results, parse_logs, normalize_result_payload
- DECISION: interpreting structured results and deciding pass/fail/next action
  Examples: _handle_test_result, evaluate_results, determine_overall_status, decide_next_step
- FIX: active repair attempt (reset, power cycle, reprovision, healthcheck-as-fix)
  Examples: runbooks.triage_attempt_power_cycle, runbooks.triage_attempt_healthcheck, attempt_gpu_reset, attempt_power_reset, attempt_offline_node_recovery, triage_redfish_availability, clustermanager.reset_node, triage_attempt_instance_reset, power_on_node, try_power_on_and_return, terminate_node
- VALIDATION: post-fix check to confirm the fix worked
  Examples: single_node_validation, single_node_screen_test, attempt_single_node_validation, runbooks.health_check, attempt_single_node_screen_test
- ESCALATION: external handoff to a human, provider, ticketing system, or external team
  Examples: handle_support_ticket, send_to_provider_and_block_until_return, send_to_engineer, send_to_engineer_hold, create_support_ticket, wait_for_support_ticket, send_to_provider, handle_provider_request
- POST_ESCALATION: workflow continuation after an external ticket, provider, or human handoff returns control; does not imply the node recovered
  Examples: resume_after_ticket_close_reason
- TERMINAL: workflow exits, node returned to production or final failure
  Examples: return_to_prod, handle_in_production, record_exited_breakfix
- NOISE: utility calls that add no causal signal (metrics, tags, prints, lookups, state bookkeeping)
  Examples: print, dict, format, metrics.increment_int_counter, history.record_v2, slurm.add_tag_to_drain_reason, objectstore.get_file, objectstore.list, get_node_tags, is_err, (*slurm.ParsedDrainReason).has_tag

RULES:
1. Be aggressive with NOISE. If a function only logs, increments counters, checks tags, does passive lookups, does pure bookkeeping, or implements an already-visible parent call, it is NOISE.
2. DIAGNOSIS should identify the actual problem or select the repair strategy. Simple boolean gates (is_*, has_*) are usually NOISE, but keep gates that decide production/exclusion/finality or materially route the workflow.
3. Only use FIX for calls that actively attempt to change the state of the node (reboot, reset, reprovision, healthcheck-as-remediation).
4. Use ACTION/COLLECTION/PARSING/DECISION for operational workflows such as screen tests, diagnostics, probes, and batch validations.
5. VALIDATION is a correctness/health/result check. A healthcheck BEFORE a fix is PRECHECK. A test workload itself is ACTION unless it is specifically checking a previous fix.
6. Use ESCALATION only for external handoff/ticket/provider/human flows. Local automation orchestration is ACTION unless a more specific operational role applies.
7. Use POST_ESCALATION for post-ticket/post-provider routing after control returns to the workflow. If that routing sends the node to another provider/team, the later handoff is still ESCALATION.
8. Each function gets exactly one role.

RESPOND WITH ONLY THIS JSON (no markdown):
{"calls": [
  {"seq": <call_sequence_id>, "role": "..."}
]}

FUNCTIONS TO CLASSIFY:
%s`

const (
	maxArgSnippetBytes           = 200
	maxResultSnippetBytes        = 200
	defaultPromptChildLimit      = 8
	defaultPromptErrorLimit      = 5
	maxPromptPayloadBytes        = 16000
	maxPromptResponseReserveBase = 512
	maxPromptResponseReserveEach = 128
)

type promptOptions struct {
	Template             string
	CallPathDepth        int
	ChildFunctionLimit   int
	ErrorDescendantLimit int
}

func defaultPromptOptions() promptOptions {
	return promptOptions{
		Template:             classifyPrompt,
		CallPathDepth:        defaultCallPathDepth,
		ChildFunctionLimit:   defaultPromptChildLimit,
		ErrorDescendantLimit: defaultPromptErrorLimit,
	}
}

func (o promptOptions) effectiveTemplate() string {
	if o.Template == "" {
		return classifyPrompt
	}
	return o.Template
}

type promptTarget struct {
	Seq              int      `json:"seq"`
	Function         string   `json:"function"`
	CallPath         string   `json:"call_path,omitempty"`
	Subcommand       string   `json:"subcommand,omitempty"`
	Args             any      `json:"args,omitempty"`
	ReturnType       string   `json:"return_type,omitempty"`
	ReturnValue      any      `json:"return_value,omitempty"`
	ChildFunctions   []string `json:"child_functions,omitempty"`
	DescendantCount  int      `json:"descendant_count,omitempty"`
	ErrorDescendants []string `json:"error_descendants,omitempty"`
	PreviousSibling  string   `json:"previous_sibling,omitempty"`
	NextSibling      string   `json:"next_sibling,omitempty"`
	Position         int      `json:"position"`
}

type classifyResponse struct {
	Calls []classifyItem `json:"calls"`
}

type classifyItem struct {
	Seq  int    `json:"seq"`
	Role string `json:"role"`
}

func buildPromptTarget(t *CallTreeNode, position int, options promptOptions) promptTarget {
	item := promptTarget{
		Seq:             t.CallSeqID,
		Function:        t.FunctionName,
		CallPath:        observedCallPath(t, options.CallPathDepth),
		ChildFunctions:  directChildFunctionNames(t, options.ChildFunctionLimit),
		PreviousSibling: previousSiblingFunctionName(t),
		NextSibling:     nextSiblingFunctionName(t),
		Position:        position,
	}
	if subcommand, ok := promptSubcommand(t); ok {
		item.Subcommand = subcommand
	}
	if args := extractArgs(t.CallEventData); args != nil {
		item.Args = args
	}
	if t.ReturnType != "" {
		item.ReturnType = t.ReturnType
		if rv := extractResult(t.ReturnEventData); rv != nil {
			item.ReturnValue = rv
		}
	}
	item.DescendantCount = countDescendants(t)
	item.ErrorDescendants = collectErrorDescendants(t, options.ErrorDescendantLimit)
	return item
}

func renderPrompt(items []promptTarget, options promptOptions) string {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	_ = enc.Encode(items)
	return fmt.Sprintf(options.effectiveTemplate(), strings.TrimSpace(b.String()))
}

func estimateReservedResponseBytes(targetCount int) int {
	return maxPromptResponseReserveBase + targetCount*maxPromptResponseReserveEach
}

func buildPromptWithOptions(targets []*CallTreeNode, options promptOptions) string {
	items := make([]promptTarget, 0, len(targets))
	for i, t := range targets {
		items = append(items, buildPromptTarget(t, i+1, options))
	}
	return renderPrompt(items, options)
}

func buildPromptBatchesWithOptions(targets []*CallTreeNode, options promptOptions) [][]*CallTreeNode {
	if len(targets) == 0 {
		return nil
	}

	var batches [][]*CallTreeNode
	var batch []*CallTreeNode
	for _, target := range targets {
		candidate := append(append([]*CallTreeNode(nil), batch...), target)
		if len(batch) > 0 && len(buildPromptWithOptions(candidate, options))+estimateReservedResponseBytes(len(candidate)) > maxPromptPayloadBytes {
			batches = append(batches, batch)
			batch = []*CallTreeNode{target}
			continue
		}
		batch = candidate
	}
	if len(batch) > 0 {
		batches = append(batches, batch)
	}
	return batches
}

var validRoles = map[string]bool{
	RoleTrigger: true, RoleDiagnosis: true, RolePrecheck: true,
	RoleAction: true, RoleCollection: true, RoleParsing: true, RoleDecision: true,
	RoleFix: true, RoleValidation: true, RoleEscalation: true, RolePostEscalation: true,
	RoleTerminal: true, RoleNoise: true,
}

func parseClassifyResponse(response string) ([]classifyItem, error) {
	var parsed classifyResponse
	if err := json.Unmarshal([]byte(strings.TrimSpace(response)), &parsed); err != nil {
		return nil, fmt.Errorf("failed to parse response: %w", err)
	}
	for _, c := range parsed.Calls {
		if !validRoles[c.Role] {
			return nil, fmt.Errorf("llm classification response seq %d has invalid role %q", c.Seq, c.Role)
		}
	}
	return parsed.Calls, nil
}

func extractArgs(data json.RawMessage) any {
	if len(data) == 0 {
		return nil
	}
	var envelope struct {
		Details struct {
			Args []json.RawMessage `json:"args"`
		} `json:"details"`
	}
	if json.Unmarshal(data, &envelope) != nil {
		return nil
	}
	var args []any
	for _, raw := range envelope.Details.Args {
		args = append(args, parseOrString(raw, maxArgSnippetBytes))
	}
	return args
}

func extractResult(data json.RawMessage) any {
	if len(data) == 0 {
		return nil
	}
	var envelope struct {
		Details struct {
			Result json.RawMessage `json:"result"`
			Error  string          `json:"error"`
		} `json:"details"`
	}
	if json.Unmarshal(data, &envelope) != nil {
		return nil
	}
	if envelope.Details.Error != "" {
		return map[string]string{"error": truncStr(envelope.Details.Error, maxResultSnippetBytes)}
	}
	if len(envelope.Details.Result) == 0 {
		return nil
	}
	return parseOrString(envelope.Details.Result, maxResultSnippetBytes)
}

func parseOrString(raw json.RawMessage, maxBytes int) any {
	var v any
	if json.Unmarshal(raw, &v) == nil {
		return v
	}
	return truncStr(string(raw), maxBytes)
}

func countDescendants(node *CallTreeNode) int {
	count := 0
	var walk func(n *CallTreeNode)
	walk = func(n *CallTreeNode) {
		for _, ch := range n.Children {
			count++
			walk(ch)
		}
	}
	walk(node)
	return count
}

func collectErrorDescendants(node *CallTreeNode, max int) []string {
	var out []string
	var walk func(n *CallTreeNode)
	walk = func(n *CallTreeNode) {
		if len(out) >= max {
			return
		}
		for _, ch := range n.Children {
			if len(out) >= max {
				return
			}
			if ch.ReturnType == EventFunctionError {
				out = append(out, fmt.Sprintf("%d:%s", ch.CallSeqID, ch.FunctionName))
			}
			walk(ch)
		}
	}
	walk(node)
	return out
}
