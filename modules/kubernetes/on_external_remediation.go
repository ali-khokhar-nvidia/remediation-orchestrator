// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package kubernetes

import (
	"context"
	"errors"
	"fmt"
	"reflect"

	"go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/activity"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metaV1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
)

type onExternalRemediationOpts struct {
	ClusterName           string
	AllConfiguredClusters bool
	GVR                   *GVR
}

func externalRemediationEntrypointMatchesCluster(opts *onExternalRemediationOpts, cluster string) bool {
	return opts.AllConfiguredClusters || opts.ClusterName == cluster
}

type (
	triggerOnExternalRemediationArgs struct {
		PendingExtRRs []*ExtRR `json:"pending_extrrs"`
		ClusterName   string   `json:"cluster_name"`
	}
	triggerOnExternalRemediationResult struct {
		triggerOnExternalRemediationArgs
		NumWorkflowsLaunched int      `json:"num_workflows_launched"`
		WorkflowsLaunched    []string `json:"workflows_launched"`
		Errors               []string `json:"errors"`
	}
)

func (a *Activities) getPendingExtRRs(ctx context.Context, clusterName string) ([]*ExtRR, error) {
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID).String()
	ctx = tenantcontext.WithTenantUUIDInContext(ctx, tenantUUID)

	dynamicClient, err := a.DynamicClientForContext(clusterName)
	if err != nil {
		return nil, fmt.Errorf("couldn't get dynamic client: %w", err)
	}

	entrypoints, err := a.store.GetLatestEntrypoints(ctx, scriptrt.EntrypointTypeOnExternalRemediation)
	if err != nil {
		return nil, fmt.Errorf("couldn't get on external remediation entrypoints: %w", err)
	}

	gvrMap := getWatchedExtRRTypes(entrypoints, clusterName)

	extrrs := make([]*ExtRR, 0)
	var errs []error

	for _, gvrPtr := range gvrMap {
		gvr := gvrPtr.GroupVersionResource
		crList, err := dynamicClient.Resource(gvr).List(ctx, metaV1.ListOptions{})
		if k8serrors.IsNotFound(err) {
			continue // Clusters need not install every watched CRD.
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("couldn't list ExtRRs for %s: %w", gvr, err))
			continue
		}

		for _, item := range crList.Items {
			if item.GetDeletionTimestamp() != nil {
				continue
			}

			extrr, err := parseExtRR(item.Object)
			if err != nil || !isPendingExtRR(extrr) {
				continue
			}

			nodeName, ok := extRRNodeName(extrr)
			if !ok {
				continue
			}

			healthEvent, _ := healthEventToMap(extrr.GetSpec().GetHealthEvent())

			extrrs = append(extrrs, &ExtRR{
				Name:        item.GetName(),
				NodeName:    nodeName,
				UID:         string(item.GetUID()),
				GVR:         gvrPtr,
				HealthEvent: healthEvent,
			})
		}
	}

	return extrrs, errors.Join(errs...)
}

func (a *Activities) triggerOnExternalRemediationWorkflows(ctx context.Context, args triggerOnExternalRemediationArgs) (*triggerOnExternalRemediationResult, error) {
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID).String()
	ctx = tenantcontext.WithTenantUUIDInContext(ctx, tenantUUID)

	entrypoints, err := a.store.GetLatestEntrypoints(ctx, scriptrt.EntrypointTypeOnExternalRemediation)
	if err != nil {
		return nil, fmt.Errorf("couldn't get on external remediation entrypoints: %w", err)
	}

	workflowsLaunched := make([]string, 0)
	var errs []error

	for _, e := range entrypoints {
		launched, err := a.triggerOnExternalRemediationWorkflow(ctx, args, e)
		if err != nil {
			errs = append(errs, err)
		}
		workflowsLaunched = append(workflowsLaunched, launched...)
	}

	result := &triggerOnExternalRemediationResult{
		triggerOnExternalRemediationArgs: args,
		NumWorkflowsLaunched:             len(workflowsLaunched),
		WorkflowsLaunched:                workflowsLaunched,
	}

	if len(errs) > 0 {
		result.Errors = make([]string, 0)
		for _, err := range errs {
			result.Errors = append(result.Errors, err.Error())
		}
	}

	return result, nil
}

func (a *Activities) triggerOnExternalRemediationWorkflow(ctx context.Context, args triggerOnExternalRemediationArgs, e *scriptrt.Entrypoint) ([]string, error) {
	opts, err := scriptrt.GetEntrypointOpt[onExternalRemediationOpts](e, "opts")
	if err != nil {
		return nil, fmt.Errorf("couldn't get opts: %w", err)
	}

	if !externalRemediationEntrypointMatchesCluster(opts, args.ClusterName) {
		return []string{}, nil
	}

	if opts.GVR == nil || len(args.PendingExtRRs) == 0 {
		return []string{}, nil
	}

	dynamicClient, err := a.DynamicClientForContext(args.ClusterName)
	if err != nil {
		return nil, fmt.Errorf("couldn't get dynamic client for ExtRR revalidation: %w", err)
	}

	workflowsLaunched := make([]string, 0)
	var errs []error

	for _, extrr := range args.PendingExtRRs {
		if extrr.GVR == nil {
			continue
		}
		if opts.GVR.Group != extrr.GVR.Group || opts.GVR.Version != extrr.GVR.Version || opts.GVR.Resource != extrr.GVR.Resource {
			continue
		}

		// Recorded candidates may outlive the request or its eligibility. Recheck
		// each launch, including activity retries and subsequent entrypoints.
		item, err := dynamicClient.Resource(opts.GVR.GroupVersionResource).Get(ctx, extrr.Name, metaV1.GetOptions{})
		if k8serrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("couldn't revalidate ExtRR %s: %w", extrr.Name, err))
			continue
		}
		if string(item.GetUID()) != extrr.UID || item.GetDeletionTimestamp() != nil {
			continue
		}
		current, err := parseExtRR(item.Object)
		if err != nil {
			errs = append(errs, fmt.Errorf("couldn't parse ExtRR %s during revalidation: %w", extrr.Name, err))
			continue
		}
		if !isPendingExtRR(current) {
			continue
		}
		nodeName, ok := extRRNodeName(current)
		healthEvent, _ := healthEventToMap(current.GetSpec().GetHealthEvent())
		// Do not retarget a saved candidate when its remediation payload changes.
		// A later poll can evaluate the updated request.
		if !ok || nodeName != extrr.NodeName || !reflect.DeepEqual(healthEvent, extrr.HealthEvent) {
			continue
		}

		wfID := GetOnExternalRemediationWorkflowID(e.ScriptName(), e.Name(), args.ClusterName, extrr.Name, extrr.UID)
		wfArgs := e.Args()
		wfArgs["cr_name"] = extrr.Name
		// Only callbacks that declare cr_uid opt into request identity forwarding.
		if _, acceptsUID := e.ArgTypes().Args["cr_uid"]; acceptsUID {
			wfArgs["cr_uid"] = extrr.UID
		}
		wfArgs["node_name"] = extrr.NodeName
		wfArgs["cluster_name"] = args.ClusterName
		wfArgs["gvr_group"] = opts.GVR.Group
		wfArgs["gvr_version"] = opts.GVR.Version
		wfArgs["gvr_resource"] = opts.GVR.Resource
		if extrr.HealthEvent != nil {
			wfArgs["health_event"] = extrr.HealthEvent
		}

		req := core.NewEntrypointWorkflowExecutionRequestFromActivity(
			ctx,
			activity.GetInfo(ctx).TaskQueue,
			&core.FilteredEntrypoint{
				Entrypoint: e,
				WorkflowID: wfID,
				Hostname:   extrr.NodeName,
				Args:       wfArgs,
			},
			true,
		)
		// Replacing a custom ID would bypass retained executions under the old
		// ID and allow duplicate remediation, including during mixed-version rollout.
		if req.Workflow != nil && req.Workflow.IDFn != nil {
			errs = append(errs, fmt.Errorf("couldn't launch for ExtRR %s: custom workflow_id is not supported for on_external_remediation; stop old dispatchers and reconcile prior executions before removing workflow_id", extrr.Name))
			continue
		}
		req.Options = append(req.Options,
			core.WithWorkflowIDReusePolicy(enums.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE),
			core.WithWorkflowIDConflictPolicy(enums.WORKFLOW_ID_CONFLICT_POLICY_FAIL),
		)

		_, err = a.executeWorkflow(ctx, req)
		if err != nil {
			if errors.Is(err, core.ErrWorkflowAlreadyExists) {
				continue
			}
			errs = append(errs, fmt.Errorf("couldn't launch for ExtRR %s: %w", extrr.Name, err))
			continue
		}

		workflowsLaunched = append(workflowsLaunched, req.WorkflowID)
	}

	if len(errs) > 0 {
		return workflowsLaunched, fmt.Errorf("couldn't launch some on external remediation workflows for %s: %w", e.Name(), errors.Join(errs...))
	}

	return workflowsLaunched, nil
}

// GetOnExternalRemediationWorkflowID returns the workflow ID for an on_external_remediation workflow.
func GetOnExternalRemediationWorkflowID(scriptName, entrypointName, clusterName, crName, crUID string) string {
	prefix := fmt.Sprintf("%s_%s", scriptrt.EntrypointTypeOnExternalRemediation, scriptName)
	shortUID := crUID
	if len(shortUID) > 8 {
		shortUID = shortUID[:8]
	}
	return fmt.Sprintf("%s-%s-%s-%s-%s", prefix, entrypointName, clusterName, crName, shortUID)
}

func getWatchedExtRRTypes(entrypoints []*scriptrt.Entrypoint, clusterName string) map[string]*GVR {
	gvrMap := make(map[string]*GVR)

	for _, e := range entrypoints {
		opts, err := scriptrt.GetEntrypointOpt[onExternalRemediationOpts](e, "opts")
		if err != nil {
			continue
		}

		if !externalRemediationEntrypointMatchesCluster(opts, clusterName) {
			continue
		}

		if opts.GVR == nil {
			continue
		}

		key := fmt.Sprintf("%s/%s/%s", opts.GVR.Group, opts.GVR.Version, opts.GVR.Resource)
		if _, exists := gvrMap[key]; !exists {
			gvrMap[key] = opts.GVR
		}
	}

	return gvrMap
}
