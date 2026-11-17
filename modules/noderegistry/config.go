// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package noderegistry

import (
	"fmt"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
)

// ModuleConfig holds optional configuration for the noderegistry module.
type ModuleConfig struct {
	EnableKnowledgeGraphSync bool `toml:"enable_knowledge_graph_sync" json:"enable_knowledge_graph_sync,omitempty"`
	EnableAtomicSync         bool `toml:"enable_atomic_sync" json:"enable_atomic_sync,omitempty"`

	// TopologyProvider makes the registry the tenant's topology source. Empty
	// (the default): consumers pick their own source, slurm then nautobot.
	// "per_node": every node is its own domain and rack, for clusters with no
	// topology source (e.g. RTX PRO 6000). Explicit only, never a fallback:
	// a tenant with broken slurm/nautobot config must fail to load, not
	// quietly screen with single-node grouping.
	TopologyProvider string `toml:"topology_provider,omitempty" json:"topology_provider,omitempty"`
}

func (mc ModuleConfig) Validate() error {
	if mc.TopologyProvider != "" && mc.TopologyProvider != TopologyProviderPerNode {
		return fmt.Errorf("invalid topology_provider %q: must be empty or %q", mc.TopologyProvider, TopologyProviderPerNode)
	}
	return nil
}

// ConfigDescriptor returns the noderegistry onboarding form.
func (ModuleConfig) ConfigDescriptor() modules.ModuleConfigDescriptor {
	return modules.ModuleConfigDescriptor{
		DisplayName: "Node Registry Module",
		Description: "Node registry sync behavior",
		FieldGroups: []modules.FormFieldGroup{
			{
				Label: "Topology",
				Rows: []modules.FormRow{
					{Fields: []modules.FormField{
						{ID: "noderegistry-topology-provider", JSONPath: "topology_provider", Label: "Topology Provider", Type: "text", Placeholder: `empty or "per_node"`, HelpText: "Leave blank when another module (slurm or nautobot) provides topology. Set to per_node to treat every node as its own domain and rack, for clusters with no topology source at all (e.g. single-node GPU architectures such as RTX PRO 6000). per_node is never a fallback: it only applies when set here."},
					}},
				},
			},
			{
				Rows: []modules.FormRow{
					{Fields: []modules.FormField{
						{
							ID:       "noderegistry-enable-knowledge-graph-sync",
							JSONPath: "enable_knowledge_graph_sync",
							Label:    "Enable Knowledge Graph Sync",
							Type:     "checkbox",
							HelpText: "Sync node registry facts to the knowledge graph",
						},
						{
							ID:       "noderegistry-enable-atomic-sync",
							JSONPath: "enable_atomic_sync",
							Label:    "Enable Atomic Sync",
							Type:     "checkbox",
							HelpText: "Buffer batches in a Temporal session and commit them in a single transaction",
						},
					}},
				},
			},
		},
	}
}

// AutoLoad marks noderegistry as present on every tenant: ssh, slurm and
// most hardware modules load it as a hard dependency, and its table only
// tunes it.
func (ModuleConfig) AutoLoad() bool { return true }
