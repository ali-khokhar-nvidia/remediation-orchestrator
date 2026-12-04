// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package syncnoderegistry

import (
	"fmt"
	"maps"
	"regexp"
	"slices"
	"time"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
)

const (
	PopulatorScript     = "script"
	PopulatorKubernetes = "kubernetes"
	PopulatorNautobot   = "nautobot"
)

type ModuleConfig struct {
	SyncInterval        string                         `toml:"sync_interval" json:"sync_interval,omitempty"`
	Populator           string                         `toml:"populator" json:"populator,omitempty"`
	HardcodedNodes      []*noderegistry.DatacenterNode `toml:"hardcoded_nodes" json:"hardcoded_nodes,omitempty"`
	HostnameTagPatterns map[string]string              `toml:"hostname_tag_patterns" json:"hostname_tag_patterns,omitempty"` // map of tag_name -> hostname_regex_pattern
}

// Dependencies names the populator's module too, since NewModule fails
// without the module its populator reads from.
// TODO: declare nautobot for its populator once nautobot has a form.
func (c ModuleConfig) Dependencies() []string {
	switch c.Populator {
	case PopulatorScript:
		return []string{"noderegistry", "scriptnoderegistrypopulator"}
	case PopulatorKubernetes:
		return []string{"noderegistry", "kubernetes"}
	}
	return []string{"noderegistry"}
}

func (c ModuleConfig) Validate() error {
	_, err := time.ParseDuration(c.SyncInterval)
	if err != nil {
		return fmt.Errorf("failed to parse sync interval: %w", err)
	}

	if c.Populator == "" {
		return fmt.Errorf("populator is required")
	}

	supportedPopulators := []string{PopulatorScript, PopulatorKubernetes, PopulatorNautobot}
	if !slices.Contains(supportedPopulators, c.Populator) {
		return fmt.Errorf("only %q populators are supported, got: %s", supportedPopulators, c.Populator)
	}

	for i, node := range c.HardcodedNodes {
		if err := node.Validate(); err != nil {
			return fmt.Errorf("hardcoded node at index %d is invalid: %w", i, err)
		}
		// The store would skip these values on every sync, so reject them here.
		if _, message := noderegistry.InvalidNodeName(node.DatacenterNodeID, node.Hostname); message != "" {
			return fmt.Errorf("hardcoded node at index %d is invalid: %s has characters outside the allowed set", i, message)
		}
		for _, systemName := range slices.Sorted(maps.Keys(node.Identifiers)) {
			systemNodeID := node.Identifiers[systemName].SystemNodeID
			if systemNodeID != "" && !noderegistry.ValidSystemNodeID(systemNodeID) {
				return fmt.Errorf("hardcoded node at index %d is invalid: system_node_id %q of system %q has characters outside the allowed set", i, systemNodeID, systemName)
			}
		}
	}

	for tagName, pattern := range c.HostnameTagPatterns {
		if tagName == "" {
			return fmt.Errorf("tag name cannot be empty in hostname tag patterns")
		}
		if pattern == "" {
			return fmt.Errorf("hostname regex pattern cannot be empty for tag '%s' in hostname tag patterns", tagName)
		}
		_, err := regexp.Compile(pattern)
		if err != nil {
			return fmt.Errorf("invalid hostname regex pattern '%s' for tag '%s': %w", pattern, tagName, err)
		}
	}

	return nil
}

// ConfigDescriptor returns the syncnoderegistry onboarding form.
func (ModuleConfig) ConfigDescriptor() modules.ModuleConfigDescriptor {
	return modules.ModuleConfigDescriptor{
		DisplayName: "Sync Node Registry Module",
		Description: "Periodically syncs the node registry from a populator (e.g. a Starlark script)",
		FieldGroups: []modules.FormFieldGroup{
			{
				Rows: []modules.FormRow{
					{Fields: []modules.FormField{
						{
							ID:          "syncnoderegistry-sync-interval",
							JSONPath:    "sync_interval",
							Label:       "Sync Interval",
							Type:        "duration",
							Placeholder: "e.g. 300s, 5m, 1h",
							HelpText:    "How often to run the populator and sync the node registry",
							Required:    true,
						},
						{
							ID:          "syncnoderegistry-populator",
							JSONPath:    "populator",
							Label:       "Populator",
							Type:        "text",
							Placeholder: "script",
							HelpText:    "Source used to populate node registry rows; 'script' or 'kubernetes' are supported. Select that module too: script needs Script Node Registry Populator and kubernetes needs Kubernetes Module",
							Required:    true,
						},
					}},
					{Fields: []modules.FormField{
						{
							ID:          "syncnoderegistry-hostname-tag-patterns",
							JSONPath:    "hostname_tag_patterns",
							Label:       "Hostname Tag Patterns",
							Type:        "key_value_map",
							Placeholder: "scontrol-host = .*-login.*",
							HelpText:    "One `tag = hostname_regex` pair per line; nodes whose hostname matches the regex get the tag",
						},
					}},
				},
			},
		},
	}
}

func (c *ModuleConfig) GetHardcodedNodes(ctx workflow.Context) ([]*noderegistry.DatacenterNode, error) {
	var hardcodedNodes []*noderegistry.DatacenterNode
	encoded := workflow.SideEffect(ctx, func(ctx workflow.Context) interface{} {
		return c.HardcodedNodes
	})
	err := encoded.Get(&hardcodedNodes)
	if err != nil {
		return nil, fmt.Errorf("failed to get hardcoded nodes from SideEffect: %w", err)
	}
	return hardcodedNodes, nil
}

func (c *ModuleConfig) GetHostnameTagPatterns(ctx workflow.Context) (map[string]string, error) {
	var hostnameTagPatterns map[string]string
	encoded := workflow.SideEffect(ctx, func(ctx workflow.Context) interface{} {
		return c.HostnameTagPatterns
	})
	err := encoded.Get(&hostnameTagPatterns)
	if err != nil {
		return nil, fmt.Errorf("failed to get hostname tag patterns from SideEffect: %w", err)
	}
	return hostnameTagPatterns, nil
}
