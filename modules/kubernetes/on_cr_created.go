// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package kubernetes

import (
	"context"
	"errors"
	"fmt"

	"go.temporal.io/sdk/activity"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
)

type onCRCreatedOpts struct {
	ClusterName string
	GVR         *GVR // The GroupVersionResource for the CR type to watch
}

type (
	triggerOnCRCreatedArgs struct {
		PendingCRs  []*CR  `json:"pending_crs"`
		ClusterName string `json:"cluster_name"`
	}
	triggerOnCRCreatedResult struct {
		triggerOnCRCreatedArgs
		NumWorkflowsLaunched int      `json:"num_workflows_launched"`
		WorkflowsLaunched    []string `json:"workflows_launched"`
		Errors               []string `json:"errors"`
	}
)

func (a *Activities) triggerOnCRCreatedWorkflows(ctx context.Context, args triggerOnCRCreatedArgs) (*triggerOnCRCreatedResult, error) {
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID).String()
	ctx = tenantcontext.WithTenantUUIDInContext(ctx, tenantUUID)

	entrypoints, err := a.store.GetLatestEntrypoints(ctx, scriptrt.EntrypointTypeOnCRCreated)
	if err != nil {
		return nil, fmt.Errorf("couldn't get on cr created entrypoints: %w", err)
	}

	workflowsLaunched := make([]string, 0)
	var errs []error

	for _, e := range entrypoints {
		launched, err := a.triggerOnCRCreatedWorkflow(ctx, args, e)
		if err != nil {
			errs = append(errs, err)
		}
		workflowsLaunched = append(workflowsLaunched, launched...)
	}

	result := &triggerOnCRCreatedResult{
		triggerOnCRCreatedArgs: args,
		NumWorkflowsLaunched:   len(workflowsLaunched),
		WorkflowsLaunched:      workflowsLaunched,
	}

	if len(errs) > 0 {
		result.Errors = make([]string, 0)
		for _, err := range errs {
			result.Errors = append(result.Errors, err.Error())
		}
	}

	return result, nil
}

func (a *Activities) triggerOnCRCreatedWorkflow(ctx context.Context, args triggerOnCRCreatedArgs, e *scriptrt.Entrypoint) ([]string, error) {
	opts, err := scriptrt.GetEntrypointOpt[onCRCreatedOpts](e, "opts")
	if err != nil {
		return nil, fmt.Errorf("couldn't get opts: %w", err)
	}

	if opts.ClusterName != args.ClusterName {
		return []string{}, nil
	}

	if opts.GVR == nil {
		return []string{}, nil
	}

	workflowsLaunched := make([]string, 0)
	var errs []error

	for _, cr := range args.PendingCRs {
		if cr.GVR == nil {
			continue
		}
		if opts.GVR.Group != cr.GVR.Group || opts.GVR.Version != cr.GVR.Version || opts.GVR.Resource != cr.GVR.Resource {
			continue
		}

		crName := cr.Name
		if cr.Namespace != "" {
			crName = cr.Namespace + "/" + crName
		}
		wfID := GetOnCRCreatedWorkflowID(e.ScriptName(), e.Name(), args.ClusterName, crName, cr.UID)
		wfArgs := e.Args()
		wfArgs["cr_name"] = cr.Name
		wfArgs["node_name"] = cr.NodeName
		wfArgs["cluster_name"] = args.ClusterName
		wfArgs["gvr_group"] = opts.GVR.Group
		wfArgs["gvr_version"] = opts.GVR.Version
		wfArgs["gvr_resource"] = opts.GVR.Resource
		// Existing callbacks reject undeclared arguments. New request fields are
		// supplied only when the callback's argument contract includes them.
		if _, ok := e.ArgTypes().Args["cr_namespace"]; ok {
			wfArgs["cr_namespace"] = cr.Namespace
		}
		if _, ok := e.ArgTypes().Args["cr_uid"]; ok {
			wfArgs["cr_uid"] = cr.UID
		}
		if _, ok := e.ArgTypes().Args["node_names"]; ok {
			names := cr.NodeNames
			if len(names) == 0 && cr.NodeName != "" {
				names = []string{cr.NodeName}
			}
			wfArgs["node_names"] = names
		} else if len(cr.NodeNames) > 1 {
			errs = append(errs, fmt.Errorf("CR %s has multiple nodes; callback %s must declare node_names", crName, e.Name()))
			continue
		}

		req := core.NewEntrypointWorkflowExecutionRequestFromActivity(
			ctx,
			activity.GetInfo(ctx).TaskQueue,
			&core.FilteredEntrypoint{
				Entrypoint: e,
				WorkflowID: wfID,
				Args:       wfArgs,
			},
			true,
		)

		_, err := a.executeWorkflow(ctx, req)
		if err != nil {
			// A workflow already ran for this exact CR instance -- not an error,
			// just skip it (the CR will be cleaned up when completionTime is set
			// or the CR is deleted).
			if errors.Is(err, core.ErrWorkflowAlreadyExists) {
				continue
			}
			errs = append(errs, fmt.Errorf("couldn't launch for CR %s: %w", cr.Name, err))
			continue
		}

		workflowsLaunched = append(workflowsLaunched, req.WorkflowID)
	}

	if len(errs) > 0 {
		return workflowsLaunched, fmt.Errorf("couldn't launch some on cr created workflows for %s: %w", e.Name(), errors.Join(errs...))
	}

	return workflowsLaunched, nil
}

// GetOnCRCreatedWorkflowID returns the workflow ID for an on_cr_created workflow.
// Includes the first 8 characters of the CR's Kubernetes UID so that a
// delete+recreate of the same CR name produces a different workflow ID, while
// re-detecting the same CR instance produces the same ID for deduplication and
// stays well within Temporal's 256-character workflow ID limit.
func GetOnCRCreatedWorkflowID(scriptName, entrypointName, clusterName, crName, crUID string) string {
	prefix := fmt.Sprintf("%s_%s", scriptrt.EntrypointTypeOnCRCreated, scriptName)
	shortUID := crUID
	if len(shortUID) > 8 {
		shortUID = shortUID[:8]
	}
	return fmt.Sprintf("%s-%s-%s-%s-%s", prefix, entrypointName, clusterName, crName, shortUID)
}
