// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package teleport

import (
	"context"
	"fmt"
	"net"

	"github.com/gravitational/teleport/api/client"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
)

// ModuleConfig defines the configuration for the Teleport module.
type ModuleConfig struct {
	IdentityPath string            `toml:"identity_path" json:"identity_path,omitempty"` // Path to the Teleport identity file.
	ProxyAddress string            `toml:"proxy_address" json:"proxy_address,omitempty"` // Teleport proxy address (e.g., "teleport.example.com:443").
	Labels       map[string]string `toml:"labels" json:"labels,omitempty"`               // Merged into every get_nodes query; configured values override caller values on key conflicts.

	// EnableKnowledgeGraphSync enables the periodic Temporal schedule that syncs
	// Teleport node state to the knowledge graph. Defaults to false (sync disabled).
	EnableKnowledgeGraphSync bool `toml:"enable_knowledge_graph_sync" json:"enable_knowledge_graph_sync,omitempty"`

	// KnowledgeGraphLabels specifies additional label filters used when querying
	// Teleport nodes for the knowledge graph sync. They are merged with Labels,
	// which win on conflicting keys. At least one of KnowledgeGraphLabels or
	// Labels must be set when enable_knowledge_graph_sync is true.
	//
	//   [modules.teleport.knowledge_graph_labels]
	//   cluster = "cluster01"
	KnowledgeGraphLabels map[string]string `toml:"knowledge_graph_labels" json:"knowledge_graph_labels,omitempty"`

	// KnowledgeGraphPropertyLabels is the allow-list of Teleport node label keys
	// that are promoted to knowledge graph properties during sync. Only labels whose
	// key appears in this list are stored; all others are dropped. If unset, defaults
	// to defaultKGPropertyLabels.
	//
	//   knowledge_graph_property_labels = ["cluster", "env", "datacenter"]
	KnowledgeGraphPropertyLabels []string `toml:"knowledge_graph_property_labels" json:"knowledge_graph_property_labels,omitempty"`
}

// defaultKGPropertyLabels is the set of Teleport label keys promoted to KG
// properties when KnowledgeGraphPropertyLabels is not configured. "cluster" is
// the primary key used for cross-system linking (e.g., to SLURM facts).
var defaultKGPropertyLabels = []string{
	"cluster",
	"environment",
	"node-type",
	"node_category",
	"provider",
	"resource-group",
	"site",
}

// effectivePropertyLabels returns the label keys to promote to knowledge graph
// properties. Falls back to defaultKGPropertyLabels when
// KnowledgeGraphPropertyLabels is empty.
func (c ModuleConfig) effectivePropertyLabels() []string {
	if len(c.KnowledgeGraphPropertyLabels) > 0 {
		return c.KnowledgeGraphPropertyLabels
	}
	return defaultKGPropertyLabels
}

// ClusterName returns the cluster name (host portion) from the proxy address.
// For example, "teleport.example.com:443" returns "teleport.example.com".
func (c ModuleConfig) ClusterName() string {
	host, _, err := net.SplitHostPort(c.ProxyAddress)
	if err != nil {
		// If no port, return as-is
		return c.ProxyAddress
	}
	return host
}

// GetAuthClient returns a new Teleport auth client.
// Close() the client when you are done with it.
func (c ModuleConfig) GetAuthClient(ctx context.Context) (*client.Client, error) {
	creds, err := client.NewDynamicIdentityFileCreds(c.IdentityPath)
	if err != nil {
		return nil, fmt.Errorf("failed to load Teleport identity file: %w", err)
	}
	authClient, err := client.New(ctx, client.Config{
		Credentials: []client.Credentials{creds},
		Addrs:       []string{c.ProxyAddress},
	})
	if err != nil {
		return nil, fmt.Errorf("failed to create Teleport auth client: %w", err)
	}
	return authClient, nil
}

// Validate checks if the ModuleConfig is valid.
func (c ModuleConfig) Validate() error {
	if c.IdentityPath == "" {
		return fmt.Errorf("teleport config: identity_path is required")
	}
	if c.ProxyAddress == "" {
		return fmt.Errorf("teleport config: proxy_address is required")
	}
	if c.EnableKnowledgeGraphSync && len(c.KnowledgeGraphLabels) == 0 && len(c.Labels) == 0 {
		return fmt.Errorf("teleport config: knowledge_graph_labels or labels must be set when enable_knowledge_graph_sync is true")
	}
	return nil
}

// ConfigDescriptor returns the teleport onboarding form.
func (ModuleConfig) ConfigDescriptor() modules.ModuleConfigDescriptor {
	return modules.ModuleConfigDescriptor{
		DisplayName: "Teleport Module",
		Description: "Lists Teleport nodes for scripts and optionally syncs them into the knowledge graph",
		FieldGroups: []modules.FormFieldGroup{
			{
				Rows: []modules.FormRow{
					{Fields: []modules.FormField{
						{
							ID:          "teleport-identity-path",
							JSONPath:    "identity_path",
							Label:       "Identity Path",
							Type:        "text",
							Placeholder: "e.g. /etc/tbot/identity/identity",
							HelpText:    "Path to a Teleport identity file, such as one written by tbot. The module rereads it on every call, so renewals need no restart",
							Required:    true,
						},
						{
							ID:          "teleport-proxy-address",
							JSONPath:    "proxy_address",
							Label:       "Proxy Address",
							Type:        "text",
							Placeholder: "e.g. teleport.example.com:443",
							HelpText:    "Teleport proxy address including port",
							Required:    true,
						},
					}},
				},
			},
			{
				Label: "Knowledge Graph Sync",
				Rows: []modules.FormRow{
					{Fields: []modules.FormField{
						{
							ID:       "teleport-enable-knowledge-graph-sync",
							JSONPath: "enable_knowledge_graph_sync",
							Label:    "Enable Knowledge Graph Sync",
							Type:     "checkbox",
							HelpText: "Periodically sync Teleport node state into the knowledge graph (requires labels or knowledge_graph_labels to be set via advanced config)",
						},
					}},
					{Fields: []modules.FormField{
						{
							ID:          "teleport-knowledge-graph-property-labels",
							JSONPath:    "knowledge_graph_property_labels",
							Label:       "Knowledge Graph Property Labels",
							Type:        "text_list",
							Placeholder: "e.g. cluster, environment, site",
							HelpText:    "Comma-separated allow-list of Teleport label keys promoted to knowledge graph properties (defaults apply when unset)",
						},
					}},
				},
			},
		},
	}
}
