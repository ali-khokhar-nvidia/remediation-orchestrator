// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package causalgraph

import (
	"maps"
	"slices"
	"strings"
)

// pruningRules carries the fully resolved low-signal inputs for a target walk.
type pruningRules struct {
	functions   map[string]bool
	subcommands map[string]bool
	prefixes    []string
}

// mergeLowSignalNames adds configured entries to the defaults instead of
// replacing them, so a deployment naming one of its own functions does not
// lose the generic pruning it never asked to turn off.
func mergeLowSignalNames(defaults map[string]bool, configured []string) map[string]bool {
	merged := make(map[string]bool, len(defaults)+len(configured))
	maps.Copy(merged, defaults)
	for _, name := range configured {
		if name != "" {
			merged[name] = true
		}
	}
	return merged
}

func mergeLowSignalPrefixes(defaults, configured []string) []string {
	merged := slices.Clone(defaults)
	for _, prefix := range configured {
		if prefix != "" && !slices.Contains(merged, prefix) {
			merged = append(merged, prefix)
		}
	}
	return merged
}

func shouldPruneTarget(node *CallTreeNode, rules pruningRules) bool {
	if node == nil {
		return true
	}
	if lowSignalFunction(node.FunctionName, rules) {
		return true
	}
	if subcommand, ok := cacheSubcommand(node); ok && rules.subcommands[subcommand] {
		return true
	}
	return false
}

func lowSignalFunction(name string, rules pruningRules) bool {
	if starlarkBuiltins[name] || rules.functions[name] {
		return true
	}
	for _, prefix := range rules.prefixes {
		if strings.HasPrefix(name, prefix) {
			return true
		}
	}
	if strings.HasPrefix(name, "(*") && strings.Contains(name, ").") {
		inner := name[strings.Index(name, ").")+2:]
		return starlarkBuiltins[inner]
	}
	return false
}

// starlarkBuiltins is deliberately not configurable. Pruning the language's
// own builtins carries no deployment-specific vocabulary, and leaving it out
// of the configuration surface means no configuration can switch it off.
var starlarkBuiltins = map[string]bool{
	"abs":       true,
	"bool":      true,
	"dict":      true,
	"enumerate": true,
	"float":     true,
	"format":    true,
	"getattr":   true,
	"hasattr":   true,
	"int":       true,
	"len":       true,
	"list":      true,
	"lower":     true,
	"max":       true,
	"min":       true,
	"print":     true,
	"range":     true,
	"repr":      true,
	"sorted":    true,
	"str":       true,
	"type":      true,
	"upper":     true,
	"zip":       true,
}

// defaultLowSignalFunctions names calls that carry no causal signal in any
// operations workflow. Most are bookkeeping, passive lookups or serialization,
// but the set is not confined to those: it also prunes calls that change state,
// such as closing tickets, dropping reservations, writing
// globals, scheduling work and minting upload credentials. The test for
// membership is whether the call is part of the story the graph tells, not
// whether it is read-only, so a deployment weighing an addition should judge it
// on signal rather than on side effects. It is deliberately generic, so it
// prunes nothing a deployment has to recognise as its own. Deployment-specific
// names are added through low_signal_functions, which merges onto this set;
// nothing subtracts from it, so an entry here prunes for every deployment.
var defaultLowSignalFunctions = map[string]bool{
	"_create_result_dict":                     true,
	"_get_slurm_cluster_name":                 true,
	"_record_test_metrics":                    true,
	"artifacts.list_from_run":                 true,
	"close_all_tickets":                       true,
	"count_unsafe_reservations":               true,
	"get_error_message":                       true,
	"get_node_tags":                           true,
	"globals.get":                             true,
	"globals.set":                             true,
	"globals.unset":                           true,
	"history.is_broken":                       true,
	"history.record":                          true,
	"history.record_v2":                       true,
	"insights.get_allowed_tags":               true,
	"is_err":                                  true,
	"json.decode":                             true,
	"json.encode":                             true,
	"nautobot.dcim_get":                       true,
	"noderegistry.get_node_by_hostname":       true,
	"noderegistry.list_nodes":                 true,
	"objectstore.create_write_presigned_post": true,
	"objectstore.get_file":                    true,
	"objectstore.list":                        true,
	"runbooks.cluster_config":                 true,
	"runbooks.image_config":                   true,
	"slurm.add_tag_to_drain_reason":           true,
	"slurm.get_node_by_key":                   true,
	"slurm.remove_all_reservations":           true,
	"stringutils.base64_encode":               true,
	"temporal.run_id":                         true,
	"temporal.schedule":                       true,
	"temporal.url":                            true,
	"time.now":                                true,
}

var defaultLowSignalSubcommands = map[string]bool{
	"printenv cluster_name": true,
}

// defaultLowSignalFunctionPrefixes holds the prefix matches that used to be
// inline branches of lowSignalFunction. The receiver-unwrapping branch above
// stays in code because it is structural rather than a literal prefix.
var defaultLowSignalFunctionPrefixes = []string{
	"metrics.",
	"(*slurm.",
}
