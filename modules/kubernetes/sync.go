// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package kubernetes

import (
	"fmt"
	"net/netip"
	"sort"
	"time"

	"github.com/google/uuid"
	"go.temporal.io/sdk/workflow"
	coreV1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

var taintsToIgnore = map[string]bool{
	"nvidia.com/gpu":     true,
	"kwok.x-k8s.io/node": true,
}

const (
	compactNodeSyncResultVersionKey = "kubernetes-compact-node-sync-result"
	compactNodeSyncResultVersion    = 1
)

type Node struct {
	// UID is the canonical Kubernetes node instance identity within the module.
	// Name is the K8s API handle used for scheduling and node mutations.
	ID            uuid.UUID              `db:"id" json:"id"`
	UID           string                 `db:"uid" json:"uid"`
	Name          string                 `db:"name" json:"name"`
	Cluster       string                 `db:"cluster_name" json:"cluster_name"`
	ProviderID    string                 `db:"provider_id" json:"provider_id"`
	BootID        string                 `db:"boot_id" json:"boot_id"`
	ReadyStatus   string                 `db:"ready_status" json:"ready_status"`
	InternalIP    netip.Addr             `db:"internal_ip" json:"internal_ip"`
	Unschedulable bool                   `db:"unschedulable" json:"unschedulable"`
	Taints        []*Taint               `db:"taints" json:"taints"`
	DomainLabel   string                 `db:"domain_label" json:"domain_label"`
	UpdatedAt     time.Time              `db:"updated_at" json:"updated_at"`
	Conditions    []coreV1.NodeCondition `json:"conditions"`
}

// CR represents a Custom Resource that can trigger workflows
type CR struct {
	Name      string   `json:"name"`
	Namespace string   `json:"namespace,omitempty"`
	NodeName  string   `json:"node_name"`
	NodeNames []string `json:"node_names,omitempty"`
	UID       string   `json:"uid"` // Kubernetes UID, unique per CR instance (changes on delete+recreate)
	GVR       *GVR     `json:"gvr"` // The GroupVersionResource for this CR type
}

// ExtRR represents a pending NVSentinel ExternalRemediationRequest CR.
type ExtRR struct {
	Name        string         `json:"name"`
	NodeName    string         `json:"node_name"`
	UID         string         `json:"uid"`
	GVR         *GVR           `json:"gvr"`
	HealthEvent map[string]any `json:"health_event,omitempty"`
}

type Taint struct {
	Key       string    `json:"key"`
	Value     string    `json:"value"`
	Effect    string    `json:"effect"`
	TimeAdded time.Time `json:"time_added"`
}

// GVR wraps schema.GroupVersionResource to expose it as a Starlark type.
// This allows Starlark scripts to specify which CR types to watch.
type GVR struct {
	schema.GroupVersionResource
}

func (g *GVR) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"group":    scriptrt.MakeStarValue("API group (e.g., 'workflow.example.com')", g.Group),
		"version":  scriptrt.MakeStarValue("API version (e.g., 'v1alpha1')", g.Version),
		"resource": scriptrt.MakeStarValue("resource name in plural form (e.g., 'nodeactions')", g.Resource),
	}
}

type (
	SyncNodesAndTriggerArgs struct {
		ClusterName string `json:"cluster_name"`
	}
	SyncNodesAndTriggerResult struct {
		SyncNodesAndTriggerArgs
		NumNodes           int      `json:"num_nodes"`
		NumNodesWithTaints int      `json:"num_nodes_with_taints"`
		NumCordonedNodes   int      `json:"num_cordoned_nodes"`
		NumPendingCRs      int      `json:"num_pending_crs"`
		NumPendingExtRRs   int      `json:"num_pending_extrrs"`
		Errors             []string `json:"errors,omitempty"`
	}
	SyncAllNodesAndTriggerResult struct {
		Clusters           []string `json:"clusters"`
		NumClusters        int      `json:"num_clusters"`
		NumNodes           int      `json:"num_nodes"`
		NumNodesWithTaints int      `json:"num_nodes_with_taints"`
		NumCordonedNodes   int      `json:"num_cordoned_nodes"`
		NumPendingCRs      int      `json:"num_pending_crs"`
		NumPendingExtRRs   int      `json:"num_pending_extrrs"`
		Errors             []string `json:"errors,omitempty"`
	}
)

func (m *Module) syncAllNodesAndTrigger(wctx workflow.Context) (*SyncAllNodesAndTriggerResult, error) {
	clustersResult, err := m.getClustersFromConfigFn(wctx, getClustersFromConfigArgs{}).Get(wctx)
	if err != nil {
		return nil, fmt.Errorf("couldn't get clusters from config: %w", err)
	}

	clusters, err := m.filteredClusters(wctx, clustersResult.Clusters)
	if err != nil {
		return nil, err
	}

	type clusterFuture struct {
		cluster string
		future  workflow.ChildWorkflowFuture
	}

	futures := make([]clusterFuture, 0, len(clusters))
	for _, cluster := range clusters {
		future, err := m.tenantWorkflowExecutor.ExecuteChild(wctx, workflowexec.TenantChildRequest{
			ID: workflowexec.AutoID(),
		}, SyncNodesAndTriggerWorkflowsName, SyncNodesAndTriggerArgs{ClusterName: cluster})
		if err != nil {
			return nil, fmt.Errorf("couldn't prepare sync workflow for cluster %s: %w", cluster, err)
		}
		futures = append(futures, clusterFuture{cluster: cluster, future: future})
	}

	result := &SyncAllNodesAndTriggerResult{
		Clusters:    clusters,
		NumClusters: len(clusters),
	}
	var childErrors []string
	for _, f := range futures {
		var childResult SyncNodesAndTriggerResult
		if err := f.future.Get(wctx, &childResult); err != nil {
			childErrors = append(childErrors, fmt.Sprintf("%s: %v", f.cluster, err))
			continue
		}
		result.NumNodes += childResult.NumNodes
		result.NumNodesWithTaints += childResult.NumNodesWithTaints
		result.NumCordonedNodes += childResult.NumCordonedNodes
		result.NumPendingCRs += childResult.NumPendingCRs
		result.NumPendingExtRRs += childResult.NumPendingExtRRs
		for _, triggerErr := range childResult.Errors {
			result.Errors = append(result.Errors, fmt.Sprintf("%s: %s", f.cluster, triggerErr))
		}
	}

	if len(childErrors) > 0 {
		result.Errors = append(result.Errors, childErrors...)
		return result, fmt.Errorf("one or more kubernetes sync workflows failed: %v", childErrors)
	}

	return result, nil
}

func (m *Module) filteredClusters(wctx workflow.Context, clusters []string) ([]string, error) {
	clusterNames, err := m.config.GetClusterNames(wctx)
	if err != nil {
		return nil, err
	}
	if len(clusterNames) == 0 {
		sortedClusters := append([]string(nil), clusters...)
		sort.Strings(sortedClusters)
		return sortedClusters, nil
	}

	allowedClusters := make(map[string]struct{}, len(clusterNames))
	for _, clusterName := range clusterNames {
		allowedClusters[clusterName] = struct{}{}
	}
	filtered := make([]string, 0, len(clusters))
	for _, cluster := range clusters {
		if _, ok := allowedClusters[cluster]; ok {
			filtered = append(filtered, cluster)
		}
	}
	sort.Strings(filtered)
	return filtered, nil
}

func (m *Module) syncNodesAndTrigger(wctx workflow.Context, args SyncNodesAndTriggerArgs) (*SyncNodesAndTriggerResult, error) {
	wctx = workflow.WithActivityOptions(wctx, workflow.ActivityOptions{ScheduleToCloseTimeout: 5 * time.Minute})
	// Preserve the original downstream activity decisions when replaying histories
	// whose sync results contain node snapshots instead of compact counts.
	useCompactResult := workflow.GetVersion(
		wctx,
		compactNodeSyncResultVersionKey,
		workflow.DefaultVersion,
		compactNodeSyncResultVersion,
	) == compactNodeSyncResultVersion

	res, err := m.syncNodesToDBFn(wctx, syncNodesToDBArgs(args)).Get(wctx)
	if err != nil {
		return nil, fmt.Errorf("couldn't sync nodes to db: %w", err)
	}

	idleBlockerEnabled, err := m.config.GetIdleBlockerEnabled(wctx)
	if err != nil {
		return nil, fmt.Errorf("couldn't get idle_blocker_enabled: %w", err)
	}
	logger := workflow.GetLogger(wctx)
	syncErrors := logSyncStepErrors(logger, "sync nodes", res.Errors)

	if idleBlockerEnabled {
		reconcileArgs := reconcileIdleBlockerIntentArgs{
			ClusterName: args.ClusterName,
		}
		if !useCompactResult {
			// Preserve the activity input recorded in legacy histories. The current
			// activity reloads these nodes from the database instead of reading this field.
			reconcileArgs.Nodes = nodeInstancesFromNodes(res.Nodes)
		}
		reconcileResult, err := m.reconcileIdleBlockerIntentFn(wctx, reconcileArgs).Get(wctx)
		if err != nil {
			msg := fmt.Sprintf("idle blocker reconcile: %v", err)
			logger.Warn("couldn't reconcile idle-blocker intent", "error", err)
			syncErrors = append(syncErrors, msg)
		} else {
			syncErrors = append(syncErrors, logSyncStepErrors(logger, "idle blocker reconcile", reconcileResult.Errors)...)
		}
	}
	numCordonedNodes := res.NumCordonedNodes
	numNodesWithTaints := res.NumNodesWithTaints
	cordonArgs := triggerOnCordonArgs{ClusterName: args.ClusterName}
	taintArgs := triggerOnTaintArgs{ClusterName: args.ClusterName}
	if !useCompactResult {
		numCordonedNodes = len(res.CordonedNodes)
		numNodesWithTaints = len(res.TaintedNodes)
		cordonArgs.Nodes = res.CordonedNodes
		cordonArgs.NodeUIDByName = res.NodeUIDByName
		taintArgs.NodesToTaints = res.TaintedNodes
		taintArgs.NodeUIDByName = res.NodeUIDByName
	}

	// trigger on cordon workflows
	if numCordonedNodes > 0 {
		triggerResult, err := m.triggerOnCordonFn(wctx, cordonArgs).Get(wctx)
		if err != nil {
			msg := fmt.Sprintf("on cordon: %v", err)
			logger.Warn("couldn't trigger on cordon workflows", "error", err)
			syncErrors = append(syncErrors, msg)
		} else {
			syncErrors = append(syncErrors, logSyncStepErrors(logger, "on cordon", triggerResult.Errors)...)
		}
	}

	// trigger on taint workflows
	if numNodesWithTaints > 0 {
		triggerResult, err := m.triggerOnTaintFn(wctx, taintArgs).Get(wctx)
		if err != nil {
			msg := fmt.Sprintf("on taint: %v", err)
			logger.Warn("couldn't trigger on taint workflows", "error", err)
			syncErrors = append(syncErrors, msg)
		} else {
			syncErrors = append(syncErrors, logSyncStepErrors(logger, "on taint", triggerResult.Errors)...)
		}
	}

	// trigger on CR created workflows
	if len(res.PendingCRs) > 0 {
		triggerResult, err := m.triggerOnCRCreatedFn(wctx, triggerOnCRCreatedArgs{
			PendingCRs:  res.PendingCRs,
			ClusterName: args.ClusterName,
		}).Get(wctx)
		if err != nil {
			msg := fmt.Sprintf("on cr created: %v", err)
			logger.Warn("couldn't trigger on cr created workflows", "error", err)
			syncErrors = append(syncErrors, msg)
		} else {
			syncErrors = append(syncErrors, logSyncStepErrors(logger, "on cr created", triggerResult.Errors)...)
		}
	}

	// trigger on external remediation workflows
	if len(res.PendingExtRRs) > 0 {
		triggerResult, err := m.triggerOnExternalRemediationFn(wctx, triggerOnExternalRemediationArgs{
			PendingExtRRs: res.PendingExtRRs,
			ClusterName:   args.ClusterName,
		}).Get(wctx)
		if err != nil {
			msg := fmt.Sprintf("on external remediation: %v", err)
			logger.Warn("couldn't trigger on external remediation workflows", "error", err)
			syncErrors = append(syncErrors, msg)
		} else {
			syncErrors = append(syncErrors, logSyncStepErrors(logger, "on external remediation", triggerResult.Errors)...)
		}
	}

	return &SyncNodesAndTriggerResult{
		SyncNodesAndTriggerArgs: args,
		NumNodes:                res.NumNodes,
		NumNodesWithTaints:      numNodesWithTaints,
		NumCordonedNodes:        numCordonedNodes,
		NumPendingCRs:           len(res.PendingCRs),
		NumPendingExtRRs:        len(res.PendingExtRRs),
		Errors:                  syncErrors,
	}, nil
}

func logSyncStepErrors(logger interface {
	Warn(msg string, keyvals ...any)
}, step string, errors []string,
) []string {
	if len(errors) == 0 {
		return nil
	}
	logged := make([]string, 0, len(errors))
	for _, err := range errors {
		msg := fmt.Sprintf("%s: %s", step, err)
		logger.Warn("sync step error", "step", step, "error", err)
		logged = append(logged, msg)
	}
	return logged
}
