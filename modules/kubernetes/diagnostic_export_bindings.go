// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package kubernetes

import (
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

const resourceExportDoc = " Only a selection reference enters Temporal history; resource contents are read when a File consumer opens it. No content redaction or export byte ceiling. Resource contents can include literal environment values, arguments and annotations. The File is not a snapshot until consumed: reopening can read changed or replacement resources. Upload promptly to a distinct collection prefix, then reuse the stored File for durable evidence."

func (m *Module) resourceExportFile(ctx workflow.Context, args resourceExportArgs) (*scriptrt.File, error) {
	if err := m.config.validateClusterAllowedInWorkflow(ctx, args.ClusterName); err != nil {
		return nil, err
	}
	return newResourceExportFile(args)
}

func (m *Module) addDiagnosticExportFunctions(members scriptrt.StarDict) {
	members["export_events"] = scriptrt.MakeStarFn(
		"Prepare a lazy JSON EventList File using the tenant's single configured cluster. Example: f = kubernetes.export_events(object_kind=\"Node\", object_uid=\"node-instance-uid\"); key = objectstore.upload_file(f, \"diagnostics/collection\"). Requires a namespace or object_uid; object name or kind alone is insufficient across namespaces. Object filters are combined. Follows all Kubernetes pages inside the consuming activity. Expired pages or inconsistent resource versions fail the consumer; retry collection. Requires list on events in the selected scope. Expired events cannot be recovered."+resourceExportDoc,
		[]scriptrt.Param{
			{Name: "namespace", Doc: "Namespace; empty requires object_uid and includes matching events across namespaces.", Optional: true, Default: ""},
			{Name: "object_name", Doc: "Filter by involvedObject.name.", Optional: true, Default: ""},
			{Name: "object_kind", Doc: "Filter by involvedObject.kind, such as Node or Pod.", Optional: true, Default: ""},
			{Name: "object_uid", Doc: "Filter by involvedObject.uid to distinguish resource instances. Required when namespace is empty.", Optional: true, Default: ""},
		},
		[]scriptrt.Return{{Name: "file", Doc: "JSON File containing a complete EventList for the selection; size is unknown until consumed. No event bodies return to Starlark."}},
		func(ctx workflow.Context, namespace, objectName, objectKind, objectUID string) (*scriptrt.File, error) {
			cluster, err := m.tenantClusterName(ctx)
			if err != nil {
				return nil, err
			}
			return m.resourceExportFile(ctx, resourceExportArgs{ClusterName: cluster, Resource: "events", Namespace: namespace, ObjectName: objectName, ObjectKind: objectKind, ObjectUID: objectUID})
		},
	)
	members["export_pod"] = scriptrt.MakeStarFn(
		"Prepare a lazy JSON File containing one complete Pod resource. Example: f = kubernetes.export_pod(kubernetes.tenant_pod_handle(\"default\", \"worker-pod\")); key = objectstore.upload_file(f, \"diagnostics/collection\"). Requires get on pods when consumed."+resourceExportDoc,
		[]scriptrt.Param{{Name: "pod", Doc: "PodHandle selecting the pod."}},
		[]scriptrt.Return{{Name: "file", Doc: "JSON File containing the complete Pod, including metadata, spec and status; size is unknown until consumed."}},
		func(ctx workflow.Context, pod *PodHandle) (*scriptrt.File, error) {
			if pod == nil || pod.PodName == "" {
				return nil, invalidDiagnosticArgs("pod is required")
			}
			return m.resourceExportFile(ctx, resourceExportArgs{ClusterName: pod.Cluster, Resource: "pods", Namespace: pod.Namespace, Name: pod.PodName})
		},
	)
	members["export_node"] = scriptrt.MakeStarFn(
		"Prepare a lazy JSON File containing one complete Node resource. Example: f = kubernetes.export_node(\"cluster-context\", \"worker-1\"); key = objectstore.upload_file(f, \"diagnostics/collection\"). Requires get on nodes when consumed."+resourceExportDoc,
		[]scriptrt.Param{{Name: "cluster", Doc: "Configured Kubernetes cluster context."}, {Name: "node", Doc: "Node name selecting the live resource at consumption time."}},
		[]scriptrt.Return{{Name: "file", Doc: "JSON File containing the complete Node, including metadata, spec and status; size is unknown until consumed."}},
		func(ctx workflow.Context, cluster, node string) (*scriptrt.File, error) {
			return m.resourceExportFile(ctx, resourceExportArgs{ClusterName: cluster, Resource: "nodes", Name: node})
		},
	)
	members["export_pods"] = scriptrt.MakeStarFn(
		"Prepare a lazy JSON PodList File using the tenant's single configured cluster. Example: f = kubernetes.export_pods(node=\"worker-1\"); key = objectstore.upload_file(f, \"diagnostics/collection\"). Requires a namespace or node; a label selector alone is insufficient. Follows all Kubernetes pages inside the consuming activity; no resource bodies or continuation tokens return to Starlark. Expired continuation tokens or inconsistent resource versions fail the consumer; retry collection. Requires list on pods in the selected scope when consumed."+resourceExportDoc,
		[]scriptrt.Param{
			{Name: "namespace", Doc: "Namespace; empty requires node and includes matching Pods across namespaces.", Optional: true, Default: ""},
			{Name: "node", Doc: "Only Pods scheduled on this node; empty requires namespace and includes all nodes in that namespace.", Optional: true, Default: ""},
			{Name: "label_selector", Doc: "Kubernetes label selector.", Optional: true, Default: ""},
		},
		[]scriptrt.Return{{Name: "file", Doc: "JSON File containing a complete PodList for the selection, including full Pod specs and status; size is unknown until consumed."}},
		func(ctx workflow.Context, namespace, node, labelSelector string) (*scriptrt.File, error) {
			cluster, err := m.tenantClusterName(ctx)
			if err != nil {
				return nil, err
			}
			return m.resourceExportFile(ctx, resourceExportArgs{ClusterName: cluster, Resource: "pods", Namespace: namespace, NodeName: node, LabelSelector: labelSelector})
		},
	)
	members["export_daemonsets"] = scriptrt.MakeStarFn(
		"Prepare a lazy JSON DaemonSetList File using the tenant's single configured cluster. Example: f = kubernetes.export_daemonsets(\"gpu-operator\"); key = objectstore.upload_file(f, \"diagnostics/collection\"). Includes complete Pod templates. Follows all Kubernetes pages inside the consuming activity. Expired continuation tokens or inconsistent resource versions fail the consumer; retry collection. Requires list on daemonsets in the namespace when consumed."+resourceExportDoc,
		[]scriptrt.Param{
			{Name: "namespace", Doc: "Required namespace containing the DaemonSets."},
			{Name: "label_selector", Doc: "Kubernetes label selector.", Optional: true, Default: ""},
		},
		[]scriptrt.Return{{Name: "file", Doc: "JSON File containing a complete DaemonSetList for the selection, including full Pod templates and status; size is unknown until consumed."}},
		func(ctx workflow.Context, namespace, labelSelector string) (*scriptrt.File, error) {
			cluster, err := m.tenantClusterName(ctx)
			if err != nil {
				return nil, err
			}
			return m.resourceExportFile(ctx, resourceExportArgs{ClusterName: cluster, Resource: "daemonsets", Namespace: namespace, LabelSelector: labelSelector})
		},
	)
}
