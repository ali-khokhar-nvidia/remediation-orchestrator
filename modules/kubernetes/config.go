// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package kubernetes

import (
	"errors"
	"fmt"
	"time"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
)

type ModuleConfig struct {
	KubeConfigPath          string   `toml:"kube_config_path" json:"kube_config_path,omitempty"`
	SyncNodesInterval       string   `toml:"sync_nodes_interval" json:"sync_nodes_interval,omitempty"`
	CRStatusPollingInterval string   `toml:"cr_status_polling_interval" json:"cr_status_polling_interval,omitempty"`
	DomainLabelKey          string   `toml:"domain_label_key" json:"domain_label_key,omitempty"`
	ClusterNames            []string `toml:"cluster_names" json:"cluster_names,omitempty"`
	IdleBlockerEnabled      bool     `toml:"idle_blocker_enabled" json:"idle_blocker_enabled,omitempty"`
	IdleBlockerNamespace    string   `toml:"idle_blocker_namespace" json:"idle_blocker_namespace,omitempty"`
}

func (mc ModuleConfig) Validate() error {
	if mc.KubeConfigPath == "" {
		return fmt.Errorf("config must have kube config path")
	}
	if mc.SyncNodesInterval == "" {
		return fmt.Errorf("config must have sync nodes interval")
	}
	if _, err := time.ParseDuration(mc.SyncNodesInterval); err != nil {
		return fmt.Errorf("config must have valid sync nodes interval: %w", err)
	}
	if mc.CRStatusPollingInterval != "" {
		if _, err := time.ParseDuration(mc.CRStatusPollingInterval); err != nil {
			return fmt.Errorf("config must have valid cr status polling interval: %w", err)
		}
	}
	for _, clusterName := range mc.ClusterNames {
		if clusterName == "" {
			return fmt.Errorf("config cluster_names cannot include empty cluster names")
		}
	}
	return nil
}

// ConfigDescriptor returns the kubernetes onboarding form.
func (ModuleConfig) ConfigDescriptor() modules.ModuleConfigDescriptor {
	return modules.ModuleConfigDescriptor{
		DisplayName: "Kubernetes Module",
		Description: "Kubernetes cluster connection and node sync settings. Pair with noderegistry and syncnoderegistry (populator = \"kubernetes\") to populate the Node Registry from cluster nodes.",
		FieldGroups: []modules.FormFieldGroup{
			{
				Rows: []modules.FormRow{
					{Fields: []modules.FormField{
						{ID: "k8s-kube-config-path", JSONPath: "kube_config_path", Label: "Kube Config Path", Type: "text", Placeholder: "e.g. /etc/maestro/kubeconfig", HelpText: "Path to the kubeconfig file for cluster authentication", Required: true},
						{ID: "k8s-sync-nodes-interval", JSONPath: "sync_nodes_interval", Label: "Sync Nodes Interval", Type: "text", Placeholder: "e.g. 5m", HelpText: "How often to sync node state from the cluster (Go duration)", Required: true},
					}},
					{Fields: []modules.FormField{
						{ID: "k8s-cr-status-polling-interval", JSONPath: "cr_status_polling_interval", Label: "CR Status Polling Interval", Type: "text", Placeholder: "e.g. 30s", HelpText: "How often to poll custom resource status (Go duration, optional)"},
						{ID: "k8s-domain-label-key", JSONPath: "domain_label_key", Label: "Domain Label Key", Type: "text", Placeholder: "e.g. nvidia.com/domain", HelpText: "Kubernetes node label key used to identify domains"},
					}},
					{Fields: []modules.FormField{
						{ID: "k8s-cluster-names", JSONPath: "cluster_names", Label: "Cluster Names", Type: "text_list", Placeholder: "e.g. alpha,beta", HelpText: "Optional kubeconfig context names to sync. Empty syncs all contexts."},
					}},
					{Fields: []modules.FormField{
						{ID: "k8s-idle-blocker-enabled", JSONPath: "idle_blocker_enabled", Label: "Idle Blocker Enabled", Type: "checkbox", HelpText: "When enabled, Remediation Orchestrator maintains idle-blocker pods on cluster nodes until explicitly released via delete_idle_blocker_pod. Release is keyed to the node's Kubernetes UID; sync does not recreate a released pod for that UID. A replacement node reusing the hostname but with a new UID is treated as newly ingested. Disabling stops reconciliation but does not remove existing pods."},
						{ID: "k8s-idle-blocker-namespace", JSONPath: "idle_blocker_namespace", Label: "Idle Blocker Namespace", Type: "text", Placeholder: "default", HelpText: "Optional. Defaults to \"default\". Overrides the default namespace for idle-blocker pods during sync auto-activation and when Starlark calls omit namespace."},
					}},
				},
			},
		},
	}
}

func (mc *ModuleConfig) GetClusterNames(ctx workflow.Context) ([]string, error) {
	if mc == nil || len(mc.ClusterNames) == 0 {
		return nil, nil
	}

	var clusterNames []string
	encoded := workflow.SideEffect(ctx, func(ctx workflow.Context) interface{} {
		return append([]string(nil), mc.ClusterNames...)
	})
	if err := encoded.Get(&clusterNames); err != nil {
		return nil, fmt.Errorf("failed to get cluster_names from SideEffect: %w", err)
	}
	return clusterNames, nil
}

func (mc *ModuleConfig) validateClusterAllowed(clusterName string) error {
	if mc == nil || clusterNameAllowed(mc.ClusterNames, clusterName) {
		return nil
	}
	return errors.New(unconfiguredClusterMessage(clusterName))
}

func (mc *ModuleConfig) validateClusterAllowedInWorkflow(ctx workflow.Context, clusterName string) error {
	clusterNames, err := mc.GetClusterNames(ctx)
	if err != nil {
		return err
	}
	if clusterNameAllowed(clusterNames, clusterName) {
		return nil
	}
	return errors.New(unconfiguredClusterMessage(clusterName))
}

func clusterNameAllowed(clusterNames []string, clusterName string) bool {
	if len(clusterNames) == 0 {
		return true
	}
	for _, configuredClusterName := range clusterNames {
		if configuredClusterName == clusterName {
			return true
		}
	}
	return false
}

func unconfiguredClusterMessage(clusterName string) string {
	return fmt.Sprintf("cluster %q is not configured in [modules.kubernetes] cluster_names", clusterName)
}

func (mc *ModuleConfig) IdleBlockerNamespaceOrDefault() string {
	if mc == nil || mc.IdleBlockerNamespace == "" {
		return "default"
	}
	return mc.IdleBlockerNamespace
}

func (mc *ModuleConfig) GetIdleBlockerNamespace(ctx workflow.Context) (string, error) {
	if mc == nil {
		return "default", nil
	}

	var namespace string
	encoded := workflow.SideEffect(ctx, func(ctx workflow.Context) interface{} {
		return mc.IdleBlockerNamespaceOrDefault()
	})
	if err := encoded.Get(&namespace); err != nil {
		return "", fmt.Errorf("failed to get idle_blocker_namespace from SideEffect: %w", err)
	}
	return namespace, nil
}

func (mc *ModuleConfig) GetIdleBlockerEnabled(ctx workflow.Context) (bool, error) {
	if mc == nil {
		return false, nil
	}

	var enabled bool
	encoded := workflow.SideEffect(ctx, func(ctx workflow.Context) interface{} {
		return mc.IdleBlockerEnabled
	})
	if err := encoded.Get(&enabled); err != nil {
		return false, fmt.Errorf("failed to get idle_blocker_enabled from SideEffect: %w", err)
	}
	return enabled, nil
}
