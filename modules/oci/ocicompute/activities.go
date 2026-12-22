// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package ocicompute

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/oracle/oci-go-sdk/v65/common"
	"github.com/oracle/oci-go-sdk/v65/core"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/log"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

type ociActivities struct {
	computeClient ComputeClient
}

func newActivity(computeClient ComputeClient) *ociActivities {
	return &ociActivities{
		computeClient: computeClient,
	}
}

type (
	hardResetInstanceArgs struct {
		InstanceOCID string
	}
	hardResetInstanceResult struct {
		InstanceOCID string
	}
)

func hardResetRetryToken(workflowID, activityID, instanceOCID string) string {
	tokenInput := fmt.Sprintf("%s:%s:%s", workflowID, activityID, instanceOCID)
	return fmt.Sprintf("%x", sha256.Sum256([]byte(tokenInput)))
}

func (a *ociActivities) hardResetInstance(ctx context.Context, args hardResetInstanceArgs) (*hardResetInstanceResult, error) {
	if args.InstanceOCID == "" {
		return nil, temporal.NewNonRetryableApplicationError("instance OCID is required", "InvalidArgument", nil)
	}

	info := activity.GetInfo(ctx)
	// Activity retries reuse the token so a lost OCI response cannot cause another power cycle.
	retryToken := hardResetRetryToken(
		info.WorkflowExecution.ID,
		info.ActivityID,
		args.InstanceOCID,
	)
	requestID := uuid.New().String()
	req := core.InstanceActionRequest{
		InstanceId:    &args.InstanceOCID,
		Action:        core.InstanceActionActionReset,
		OpcRequestId:  &requestID,
		OpcRetryToken: &retryToken,
	}

	l := log.With(
		activity.GetLogger(ctx),
		"InstanceOCID", args.InstanceOCID,
		"RequestID", requestID,
	)
	l.Info("Hard resetting OCI instance")
	if _, err := a.computeClient.InstanceAction(ctx, req); err != nil {
		if isErrNotFoundOrNotAuthorized(err) {
			return nil, temporal.NewNonRetryableApplicationError(
				fmt.Sprintf("failed to hard reset instance %q (request id: %q)", args.InstanceOCID, requestID),
				errorCodeNotFoundOrNotAuthorized,
				err,
			)
		}

		return nil, fmt.Errorf("failed to hard reset instance %q (request id: %q): %w", args.InstanceOCID, requestID, err)
	}

	return &hardResetInstanceResult{InstanceOCID: args.InstanceOCID}, nil
}

type (
	terminateInstanceArgs struct {
		InstanceOCID string
	}
	terminateInstanceResult struct {
		InstanceOCID string
	}
)

func (a *ociActivities) terminateInstance(ctx context.Context, args terminateInstanceArgs) (*terminateInstanceResult, error) {
	if args.InstanceOCID == "" {
		return nil, temporal.NewNonRetryableApplicationError("instance OCID is required", "InvalidArgument", nil)
	}

	requestID := uuid.New().String()
	req := core.TerminateInstanceRequest{
		InstanceId: &args.InstanceOCID,
		// Echoed back in the errors below and recorded in the OCI audit log, so a failed
		// termination can be matched to the request Oracle actually received.
		OpcRequestId: &requestID,
		// Matches the SDK default. Set explicitly because the node is being handed back
		// for physical repair and must not leave billed storage behind.
		PreserveBootVolume: new(false),
		// Overrides the SDK default of true, for the same reason. This only covers volumes
		// created as part of the launch: anything attached afterwards is detached and left
		// intact. BCM terminates via the same API without passing either flag and instead
		// deletes attached volumes itself through the block storage API, so it also cleans
		// up post-launch attachments that this call leaves behind.
		PreserveDataVolumesCreatedAtLaunch: new(false),
		// No OpcRetryToken: unlike InstanceActionRequest the field does not exist here, and
		// re-issuing a terminate is not destructive.
	}

	l := log.With(
		activity.GetLogger(ctx),
		"InstanceOCID", args.InstanceOCID,
		"RequestID", requestID,
	)
	l.Info("Terminating OCI instance")
	if _, err := a.computeClient.TerminateInstance(ctx, req); err != nil {
		if isErrNotFoundOrNotAuthorized(err) {
			return nil, temporal.NewNonRetryableApplicationError(
				fmt.Sprintf("failed to terminate instance %q (request id: %q)", args.InstanceOCID, requestID),
				errorCodeNotFoundOrNotAuthorized,
				err,
			)
		}

		return nil, fmt.Errorf("failed to terminate instance %q (request id: %q): %w", args.InstanceOCID, requestID, err)
	}

	return &terminateInstanceResult{InstanceOCID: args.InstanceOCID}, nil
}

type (
	waitForInstanceTerminatedArgs struct {
		InstanceOCID string
	}
	waitForInstanceTerminatedResult struct{}
)

func (a *ociActivities) waitForInstanceTerminated(ctx context.Context, args waitForInstanceTerminatedArgs) (*waitForInstanceTerminatedResult, error) {
	reqID := uuid.New().String()
	l := log.With(activity.GetLogger(ctx), "InstanceOCID", args.InstanceOCID, "RequestID", reqID)

	if args.InstanceOCID == "" {
		return nil, temporal.NewNonRetryableApplicationError("instance OCID is required", "InvalidArgument", nil)
	}

	instance, err := a.getInstance(ctx, args.InstanceOCID, reqID)
	if err != nil {
		if isErrNotFoundOrNotAuthorized(err) {
			return nil, temporal.NewNonRetryableApplicationError(
				fmt.Sprintf("failed to get instance %q while waiting for it to terminate (request id: %q)", args.InstanceOCID, reqID),
				errorCodeNotFoundOrNotAuthorized,
				err,
			)
		}

		return nil, err
	}

	if instance.LifecycleState != core.InstanceLifecycleStateTerminated {
		l.Info(fmt.Sprintf("instance is %q, waiting for it to terminate", instance.LifecycleState))
		return nil, fmt.Errorf("instance %q is %q, waiting for it to terminate", args.InstanceOCID, instance.LifecycleState)
	}

	return &waitForInstanceTerminatedResult{}, nil
}

type (
	markInstanceAsUnhealthyArgs struct {
		InstanceOCID string
	}
	markInstanceAsUnhealthyResult struct {
		InstanceOCID string
		Success      bool
	}
)

type (
	getInstanceArgs struct {
		InstanceOCID string
	}
	getInstanceResult struct {
		Instance *OciInstance
	}
)

// OciInstance wraps the core.Instance struct for Starlark exposure
type OciInstance struct {
	Instance *core.Instance
}

func (i *OciInstance) Attrs() scriptrt.StarDict {
	tag := map[string]any{"present": nil, "value": nil}
	if i.Instance != nil {
		raw, present := lookupInstanceCustomerReportedHostStatusTag(i.Instance)
		tag["present"] = present
		if value, ok := raw.(string); ok {
			tag["value"] = value
		}
	}
	hostStatusTag := scriptrt.MakeStarValue("The ComputeInstanceHostActions.CustomerReportedHostStatus defined tag. The present key is None when the instance is unavailable. The value key is the original string or None.", tag)

	if i.Instance == nil {
		return scriptrt.StarDict{
			"customer_reported_host_status_tag": hostStatusTag,
			"lifecycle_state":                   scriptrt.MakeStarValue("The current lifecycle state of the instance.", ""),
			"cluster_id":                        scriptrt.MakeStarValue("The cluster id of the instance.", "unknown"),
			"instance_id":                       scriptrt.MakeStarValue("The instance id of the instance.", ""),
			"display_name":                      scriptrt.MakeStarValue("The display name (hostname) of the instance.", ""),
		}
	}
	var ok bool
	tags := i.Instance.FreeformTags
	cluster_id, ok := tags["BCM_Cluster"]
	if !ok {
		cluster_id = "unknown"
	}

	displayName := ""
	if i.Instance.DisplayName != nil {
		displayName = *i.Instance.DisplayName
	}

	return scriptrt.StarDict{
		"customer_reported_host_status_tag": hostStatusTag,
		"lifecycle_state":                   scriptrt.MakeStarValue("The current lifecycle state of the instance.", string(i.Instance.LifecycleState)),
		"cluster_id":                        scriptrt.MakeStarValue("The cluster id of the instance.", cluster_id),
		"instance_id":                       scriptrt.MakeStarValue("The instance id of the instance.", i.Instance.Id),
		"display_name":                      scriptrt.MakeStarValue("The display name (hostname) of the instance.", displayName),
	}
}

func (a *ociActivities) markInstanceAsUnhealthy(ctx context.Context, args markInstanceAsUnhealthyArgs) (*markInstanceAsUnhealthyResult, error) {
	// first fetch the instance to get the existing defined tags
	// then mark the instance as unhealthy (if it isn't already)

	var instance *core.Instance
	var err error

	// fetching the instance
	reqID := uuid.New().String()
	instance, err = a.getInstance(ctx, args.InstanceOCID, reqID)
	if err != nil {
		if isErrNotFoundOrNotAuthorized(err) {
			// do not retry if the error is not found or not authorized
			return nil, temporal.NewNonRetryableApplicationError(
				fmt.Sprintf("failed to fetch instance %q (request id: %q)", args.InstanceOCID, reqID),
				errorCodeNotFoundOrNotAuthorized,
				err,
			)
		}

		return nil, err
	}

	// checking if the instance is already marked as unhealthy
	customerReportedHostStatusVal := fetchInstanceCustomerReportedHostStatusTag(instance)
	if customerReportedHostStatusVal == InstanceTagCustomerReportedStatusUnhealthyValue {
		return &markInstanceAsUnhealthyResult{
			InstanceOCID: args.InstanceOCID,
			Success:      true,
		}, nil
	}

	// reaching here means the instance is not marked as unhealthy yet
	reqID = uuid.New().String()
	instance, err = a.setInstanceUnhealthy(ctx, instance, reqID)
	if err != nil {
		if isErrNotFoundOrNotAuthorized(err) {
			// do not retry if the error is not found or not authorized
			return nil, temporal.NewNonRetryableApplicationError(
				fmt.Sprintf("failed to mark instance %q as unhealthy (request id: %q)", args.InstanceOCID, reqID),
				errorCodeNotFoundOrNotAuthorized,
				err,
			)
		}

		return nil, err
	}

	// validating unhealthy tag was set successfully
	customerReportedHostStatusVal = fetchInstanceCustomerReportedHostStatusTag(instance)
	if customerReportedHostStatusVal == InstanceTagCustomerReportedStatusUnhealthyValue {
		return &markInstanceAsUnhealthyResult{
			InstanceOCID: args.InstanceOCID,
			Success:      true,
		}, nil
	}

	// we don't expect this to happen, so we return an error to retry the activity
	return nil, fmt.Errorf("failed to mark instance %q as unhealthy (request id: %q)", args.InstanceOCID, reqID)
}

func (a *ociActivities) getInstance(ctx context.Context, instanceOCID, reqID string) (*core.Instance, error) {
	l := log.With(activity.GetLogger(ctx), "InstanceOCID", instanceOCID, "RequestID", reqID)

	req := core.GetInstanceRequest{
		InstanceId:   &instanceOCID,
		OpcRequestId: &reqID,
	}

	l.Info(fmt.Sprintf("Fetching instance via request: %q", req))
	resp, err := a.computeClient.GetInstance(ctx, req)
	if err != nil {
		l.Error(fmt.Sprintf("failed to get instance: %v", err))
		return nil, err
	}

	return &resp.Instance, nil
}

func (a *ociActivities) getInstanceActivity(ctx context.Context, args getInstanceArgs) (*getInstanceResult, error) {
	reqID := uuid.New().String()

	instance, err := a.getInstance(ctx, args.InstanceOCID, reqID)
	if err != nil {
		if isErrNotFoundOrNotAuthorized(err) {
			// do not retry if the error is not found or not authorized
			return nil, temporal.NewNonRetryableApplicationError(
				fmt.Sprintf("failed to get instance %q (request id: %q)", args.InstanceOCID, reqID),
				errorCodeNotFoundOrNotAuthorized,
				err,
			)
		}
		return nil, err
	}

	return &getInstanceResult{
		Instance: &OciInstance{Instance: instance},
	}, nil
}

func (a *ociActivities) setInstanceUnhealthy(ctx context.Context, i *core.Instance, reqID string) (*core.Instance, error) {
	instanceOCID := *i.Id
	l := log.With(activity.GetLogger(ctx), "InstanceOCID", instanceOCID, "RequestID", reqID)

	if i.DefinedTags == nil {
		i.DefinedTags = make(map[string]map[string]any)
	}
	i.DefinedTags[InstanceTagComputeInstanceHostActionsKey] = map[string]interface{}{
		InstanceTagCustomerReportedHostStatusKey: InstanceTagCustomerReportedStatusUnhealthyValue,
	}
	d := core.UpdateInstanceDetails{
		DefinedTags: i.DefinedTags,
	}
	req := core.UpdateInstanceRequest{
		InstanceId:            &instanceOCID,
		UpdateInstanceDetails: d,
		OpcRequestId:          &reqID,
	}

	// We've been told the UpdateInstance() is synchronous which is why we are not checking workRequestId in the response.
	// If this were to change, then we will need to poll the WorkRequest API to wait for the operation to complete
	l.Info(fmt.Sprintf("Marking instance as unhealthy via request: %q", req))
	resp, err := a.computeClient.UpdateInstance(ctx, req)
	if err != nil {
		l.Error(fmt.Sprintf("failed to mark instance as unhealthy: %v", err))
		return nil, err
	}

	return &resp.Instance, nil
}

type (
	markClusterAsUnhealthyArgs struct {
		ComputeGpuMemoryClusterOCID string
	}
	markClusterAsUnhealthyResult struct {
		ComputeGpuMemoryClusterOCID string
		Success                     bool
	}
)

func (a *ociActivities) markClusterAsUnhealthy(ctx context.Context, args markClusterAsUnhealthyArgs) (*markClusterAsUnhealthyResult, error) {
	// first fetch the cluster to get the existing defined tags and then mark it as unhealthy (if it isn't already)
	var cluster *core.ComputeGpuMemoryCluster
	var err error

	// fetching the cluster
	reqID := uuid.New().String()
	cluster, err = a.getComputeGpuMemoryCluster(ctx, args.ComputeGpuMemoryClusterOCID, reqID)
	if err != nil {
		return nil, err
	}

	// checking if the cluster is already marked as unhealthy
	customerReportedGmcStatusVal := fetchGpuMemoryClusterCustomerReportedGmcStatusTag(cluster)
	if customerReportedGmcStatusVal == InstanceTagCustomerReportedStatusUnhealthyValue {
		return &markClusterAsUnhealthyResult{
			ComputeGpuMemoryClusterOCID: args.ComputeGpuMemoryClusterOCID,
			Success:                     true,
		}, nil
	}

	// reaching here means the cluster is not marked as unhealthy yet, so marking it as unhealthy
	reqID = uuid.New().String()
	cluster, err = a.setGpuMemoryClusterUnhealthy(ctx, cluster, reqID)
	if err != nil {
		if isErrNotFoundOrNotAuthorized(err) {
			// do not retry if the error is not found or not authorized
			return nil, temporal.NewNonRetryableApplicationError(
				fmt.Sprintf("failed to mark compute GPU memory cluster %q as unhealthy (request id: %q)", args.ComputeGpuMemoryClusterOCID, reqID),
				errorCodeNotFoundOrNotAuthorized,
				err,
			)
		}

		return nil, err
	}

	// validating unhealthy tag was set successfully
	customerReportedGmcStatusVal = fetchGpuMemoryClusterCustomerReportedGmcStatusTag(cluster)
	if customerReportedGmcStatusVal == InstanceTagCustomerReportedStatusUnhealthyValue {
		return &markClusterAsUnhealthyResult{
			ComputeGpuMemoryClusterOCID: args.ComputeGpuMemoryClusterOCID,
			Success:                     true,
		}, nil
	}

	return nil, fmt.Errorf("failed to mark compute GPU memory cluster %q as unhealthy (request id: %q)", args.ComputeGpuMemoryClusterOCID, reqID)
}

func (a *ociActivities) getComputeGpuMemoryCluster(ctx context.Context, gpuMemoryClusterOCID, reqID string) (*core.ComputeGpuMemoryCluster, error) {
	l := log.With(activity.GetLogger(ctx), "GPUMemoryClusterOCID", gpuMemoryClusterOCID, "RequestID", reqID)

	req := core.GetComputeGpuMemoryClusterRequest{
		ComputeGpuMemoryClusterId: &gpuMemoryClusterOCID,
		OpcRequestId:              &reqID,
	}

	l.Info(fmt.Sprintf("Fetching compute GPU memory cluster via request: %q", req))
	resp, err := a.computeClient.GetComputeGpuMemoryCluster(ctx, req)
	if err != nil {
		l.Error(fmt.Sprintf("failed to get cluster: %v", err))
		return nil, err
	}

	return &resp.ComputeGpuMemoryCluster, nil
}

func (a *ociActivities) setGpuMemoryClusterUnhealthy(ctx context.Context, gmc *core.ComputeGpuMemoryCluster, reqID string) (*core.ComputeGpuMemoryCluster, error) {
	l := log.With(activity.GetLogger(ctx), "GPUMemoryClusterOCID", gmc.Id, "RequestID", reqID)

	gmc.DefinedTags[InstanceTagComputeInstanceHostActionsKey] = map[string]interface{}{
		InstanceTagCustomerReportedGmcStatusKey: InstanceTagCustomerReportedStatusUnhealthyValue,
	}

	details := core.UpdateComputeGpuMemoryClusterDetails{
		DefinedTags: gmc.DefinedTags,
	}
	req := core.UpdateComputeGpuMemoryClusterRequest{
		ComputeGpuMemoryClusterId:            gmc.Id,
		UpdateComputeGpuMemoryClusterDetails: details,
		OpcRequestId:                         &reqID,
	}

	l.Info(fmt.Sprintf("Marking compute GPU memory cluster as unhealthy via request: %q", req))
	resp, err := a.computeClient.UpdateComputeGpuMemoryCluster(ctx, req)
	if err != nil {
		l.Error(fmt.Sprintf("failed to mark compute GPU memory cluster as unhealthy: %v", err))
		return nil, err
	}

	return &resp.ComputeGpuMemoryCluster, nil
}

type (
	waitForAvailableComputeHostArgs struct {
		CompartmentOCID            string
		ComputeGpuMemoryFabricOCID string
	}
	waitForAvailableComputeHostResult struct{}
)

func (a *ociActivities) waitForAvailableComputeHost(ctx context.Context, args waitForAvailableComputeHostArgs) (*waitForAvailableComputeHostResult, error) {
	reqID := uuid.New().String()
	l := log.With(activity.GetLogger(ctx), "CompartmentOCID", args.CompartmentOCID, "ComputeGpuMemoryFabricOCID", args.ComputeGpuMemoryFabricOCID, "RequestID", reqID)

	resp, err := a.listComputeHosts(ctx, reqID, args.CompartmentOCID, args.ComputeGpuMemoryFabricOCID, &listComputeHostsOptionalFilters{
		LifecycleState: core.ComputeHostLifecycleStateAvailable,
		Health:         core.ComputeHostHealthHealthy,
	})
	if err != nil {
		return nil, err
	}

	if len(resp.Items) == 0 {
		// reaching here means no available compute host was found
		l.Error("failed to find a available compute host on ComputeGpuMemoryFabric")
		return nil, errors.New("failed to find a available compute host on ComputeGpuMemoryFabric")
	}

	for _, host := range resp.Items {
		l.Info(fmt.Sprintf("compute host %q detected with lifecycle state: %q and health status: %q",
			*host.Id,
			string(host.LifecycleState),
			string(host.Health),
		))
	}
	return &waitForAvailableComputeHostResult{}, nil
}

type (
	getAvailableComputeHostsArgs struct {
		CompartmentOCID            string
		ComputeGpuMemoryFabricOCID string
	}
	getAvailableComputeHostsResult struct {
		ComputeHostIDs []string
	}
)

func (a *ociActivities) getAvailableComputeHosts(ctx context.Context, args getAvailableComputeHostsArgs) (*getAvailableComputeHostsResult, error) {
	l := activity.GetLogger(ctx)
	reqID := uuid.New().String()
	l.Debug("getting available compute hosts", "CompartmentOCID", args.CompartmentOCID, "ComputeGpuMemoryFabricOCID", args.ComputeGpuMemoryFabricOCID, "RequestID", reqID)

	resp, err := a.listComputeHosts(ctx, reqID, args.CompartmentOCID, args.ComputeGpuMemoryFabricOCID, &listComputeHostsOptionalFilters{
		LifecycleState: core.ComputeHostLifecycleStateAvailable,
		Health:         core.ComputeHostHealthHealthy,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to list compute hosts: %w", err)
	}

	computeHostIDs := make([]string, 0)
	for _, host := range resp.Items {
		computeHostIDs = append(computeHostIDs, *host.Id)
	}

	return &getAvailableComputeHostsResult{
		ComputeHostIDs: computeHostIDs,
	}, nil
}

type (
	getComputeHostForInstanceArgs struct {
		CompartmentOCID            string
		ComputeGpuMemoryFabricOCID string
		InstanceOCID               string
	}
	getComputeHostForInstanceResult struct {
		ComputeHostOCID string
	}
)

func (a *ociActivities) getComputeHostForInstance(ctx context.Context, args getComputeHostForInstanceArgs) (*getComputeHostForInstanceResult, error) {
	l := activity.GetLogger(ctx)
	l = log.With(l, "CompartmentOCID", args.CompartmentOCID, "ComputeGpuMemoryFabricOCID", args.ComputeGpuMemoryFabricOCID, "InstanceOCID", args.InstanceOCID)

	if args.InstanceOCID == "" {
		return nil, temporal.NewNonRetryableApplicationError("instance OCID is required", "invalid argument", nil)
	}

	// generating a new request id for the next request
	reqID := uuid.New().String()

	resp, err := a.listComputeHosts(ctx, reqID, args.CompartmentOCID, args.ComputeGpuMemoryFabricOCID, nil)
	if err != nil {
		return nil, err
	}

	for _, host := range resp.Items {
		if host.InstanceId != nil && *host.InstanceId == args.InstanceOCID {
			return &getComputeHostForInstanceResult{
				ComputeHostOCID: *host.Id,
			}, nil
		}
	}

	l.Error("failed to find the compute host associated with instance")
	return &getComputeHostForInstanceResult{
		ComputeHostOCID: "",
	}, nil
}

type (
	listComputeHostsOptionalFilters struct {
		LifecycleState core.ComputeHostLifecycleStateEnum
		Health         core.ComputeHostHealthEnum
	}
)

func (a *ociActivities) listComputeHosts(ctx context.Context, reqID, compartmentOCID, computeGpuMemoryFabricOCID string, filters *listComputeHostsOptionalFilters) (*core.ListComputeHostsResponse, error) {
	l := activity.GetLogger(ctx)
	l = log.With(l, "CompartmentOCID", compartmentOCID, "ComputeGpuMemoryFabricOCID", computeGpuMemoryFabricOCID, "RequestID", reqID)

	if compartmentOCID == "" {
		return nil, temporal.NewNonRetryableApplicationError("compartment OCID is required", "invalid argument", nil)
	}
	if computeGpuMemoryFabricOCID == "" {
		return nil, temporal.NewNonRetryableApplicationError("compute GPU memory fabric OCID is required", "invalid argument", nil)
	}

	req := core.ListComputeHostsRequest{
		CompartmentId:     &compartmentOCID,
		NetworkResourceId: &computeGpuMemoryFabricOCID,
		OpcRequestId:      &reqID,
	}

	if filters != nil {
		if filters.LifecycleState != "" {
			lifecycleStateStr := string(filters.LifecycleState)
			req.ComputeHostLifecycleState = &lifecycleStateStr
		}
		if filters.Health != "" {
			healthStr := string(filters.Health)
			req.ComputeHostHealth = &healthStr
		}
	}

	var combined core.ListComputeHostsResponse
	for {
		l.Info(fmt.Sprintf("fetching compute hosts on ComputeGpuMemoryFabric via request: %q", req))
		resp, err := a.computeClient.ListComputeHosts(ctx, req)
		if err != nil {
			if isErrNotFoundOrNotAuthorized(err) {
				return nil, temporal.NewNonRetryableApplicationError("failed to get compute hosts on ComputeGpuMemoryFabric", errorCodeNotFoundOrNotAuthorized, err)
			}
			return nil, err
		}
		items := append(combined.Items, resp.Items...)
		combined = resp
		combined.Items = items
		if resp.OpcNextPage == nil || *resp.OpcNextPage == "" {
			break
		}
		req.Page = resp.OpcNextPage
	}
	return &combined, nil
}

type (
	waitForHealthyGpuMemoryFabricArgs struct {
		ComputeGpuMemoryFabricOCID string
	}
	waitForHealthyGpuMemoryFabricResult struct{}
)

func (a *ociActivities) waitForHealthyGpuMemoryFabric(ctx context.Context, args waitForHealthyGpuMemoryFabricArgs) (*waitForHealthyGpuMemoryFabricResult, error) {
	reqID := uuid.New().String()
	l := log.With(activity.GetLogger(ctx), "ComputeGpuMemoryFabricOCID", args.ComputeGpuMemoryFabricOCID, "RequestID", reqID)

	if args.ComputeGpuMemoryFabricOCID == "" {
		return nil, temporal.NewNonRetryableApplicationError("compute GPU memory fabric OCID is required", "invalid argument", nil)
	}

	req := core.GetComputeGpuMemoryFabricRequest{
		ComputeGpuMemoryFabricId: &args.ComputeGpuMemoryFabricOCID,
		OpcRequestId:             &reqID,
	}

	l.Info(fmt.Sprintf("fetching compute GPU memory fabric via request: %q", req))
	resp, err := a.computeClient.GetComputeGpuMemoryFabric(ctx, req)
	if err != nil {
		l.Error(fmt.Sprintf("failed to get compute GPU memory fabric: %v", err))

		if isErrNotFoundOrNotAuthorized(err) {
			return nil, temporal.NewNonRetryableApplicationError(
				"failed to get compute GPU memory fabric",
				errorCodeNotFoundOrNotAuthorized,
				err,
			)
		}

		return nil, err
	}

	if resp.FabricHealth != core.ComputeGpuMemoryFabricFabricHealthHealthy {
		l.Error(fmt.Sprintf("compute GPU memory fabric is %q instead of healthy", resp.FabricHealth))
		return nil, fmt.Errorf("compute GPU memory fabric is not yet healthy")
	}

	// Occupied is a valid healthy state for a GMF when we want to validate it is healthy
	if resp.LifecycleState != core.ComputeGpuMemoryFabricLifecycleStateAvailable && resp.LifecycleState != core.ComputeGpuMemoryFabricLifecycleStateOccupied {
		l.Error(fmt.Sprintf("compute GPU Memory fabric is %q instead of available or occupied", resp.LifecycleState))
		return nil, fmt.Errorf("compute GPU memory fabric is not yet available or occupied")
	}

	return &waitForHealthyGpuMemoryFabricResult{}, nil
}

type (
	getGpuMemoryFabricArgs struct {
		ComputeGpuMemoryFabricOCID string
	}
	getGpuMemoryFabricResult struct {
		GpuMemoryFabric *OciGpuMemoryFabric
	}
)

// OciGpuMemoryFabric wraps the core.ComputeGpuMemoryFabric struct for Starlark exposure
type OciGpuMemoryFabric struct {
	Fabric *core.ComputeGpuMemoryFabric
}

func (f *OciGpuMemoryFabric) Attrs() scriptrt.StarDict {
	if f.Fabric == nil {
		return scriptrt.StarDict{
			"fabric_id":                  scriptrt.MakeStarValue("The OCID of the GPU memory fabric.", ""),
			"compartment_id":             scriptrt.MakeStarValue("The OCID of the compartment containing the fabric.", ""),
			"display_name":               scriptrt.MakeStarValue("The display name of the fabric.", ""),
			"fabric_health":              scriptrt.MakeStarValue("The health status of the fabric.", ""),
			"lifecycle_state":            scriptrt.MakeStarValue("The current lifecycle state of the fabric.", ""),
			"current_firmware_bundle_id": scriptrt.MakeStarValue("The OCID of the current firmware bundle on the fabric.", ""),
			"target_firmware_bundle_id":  scriptrt.MakeStarValue("The OCID of the target firmware bundle.", ""),
			"desired_firmware_bundle_id": scriptrt.MakeStarValue("The OCID of the customer-desired firmware bundle (from preferences).", ""),
			"fabric_recycle_level":       scriptrt.MakeStarValue("The fabric recycle level from preferences (e.g. FULL_RECYCLE).", ""),
			"defined_tags":               scriptrt.MakeStarValue("Defined tags for the fabric.", map[string]map[string]interface{}{}),
			"freeform_tags":              scriptrt.MakeStarValue("Freeform tags for the fabric.", map[string]string{}),
		}
	}

	definedTags := map[string]map[string]interface{}{}
	if f.Fabric.DefinedTags != nil {
		definedTags = f.Fabric.DefinedTags
	}

	freeformTags := map[string]string{}
	if f.Fabric.FreeformTags != nil {
		freeformTags = f.Fabric.FreeformTags
	}

	currentFirmware := ""
	if f.Fabric.CurrentFirmwareBundleId != nil {
		currentFirmware = *f.Fabric.CurrentFirmwareBundleId
	}
	targetFirmware := ""
	if f.Fabric.TargetFirmwareBundleId != nil {
		targetFirmware = *f.Fabric.TargetFirmwareBundleId
	}
	desiredFirmware := ""
	recycleLevel := ""
	if f.Fabric.MemoryFabricPreferences != nil {
		if f.Fabric.MemoryFabricPreferences.CustomerDesiredFirmwareBundleId != nil {
			desiredFirmware = *f.Fabric.MemoryFabricPreferences.CustomerDesiredFirmwareBundleId
		}
		recycleLevel = string(f.Fabric.MemoryFabricPreferences.FabricRecycleLevel)
	}

	displayName := ""
	if f.Fabric.DisplayName != nil {
		displayName = *f.Fabric.DisplayName
	}

	return scriptrt.StarDict{
		"fabric_id":                  scriptrt.MakeStarValue("The OCID of the GPU memory fabric.", f.Fabric.Id),
		"compartment_id":             scriptrt.MakeStarValue("The OCID of the compartment containing the fabric.", f.Fabric.CompartmentId),
		"display_name":               scriptrt.MakeStarValue("The display name of the fabric.", displayName),
		"fabric_health":              scriptrt.MakeStarValue("The health status of the fabric.", string(f.Fabric.FabricHealth)),
		"lifecycle_state":            scriptrt.MakeStarValue("The current lifecycle state of the fabric.", string(f.Fabric.LifecycleState)),
		"current_firmware_bundle_id": scriptrt.MakeStarValue("The OCID of the current firmware bundle on the fabric.", currentFirmware),
		"target_firmware_bundle_id":  scriptrt.MakeStarValue("The OCID of the target firmware bundle.", targetFirmware),
		"desired_firmware_bundle_id": scriptrt.MakeStarValue("The OCID of the customer-desired firmware bundle (from preferences).", desiredFirmware),
		"fabric_recycle_level":       scriptrt.MakeStarValue("The fabric recycle level from preferences (e.g. FULL_RECYCLE).", recycleLevel),
		"defined_tags":               scriptrt.MakeStarValue("Defined tags for the fabric.", definedTags),
		"freeform_tags":              scriptrt.MakeStarValue("Freeform tags for the fabric.", freeformTags),
	}
}

// OciGpuMemoryFabricSummary wraps the core.ComputeGpuMemoryFabricSummary struct for Starlark exposure
type OciGpuMemoryFabricSummary struct {
	Fabric *core.ComputeGpuMemoryFabricSummary
}

func (f *OciGpuMemoryFabricSummary) Attrs() scriptrt.StarDict {
	if f.Fabric == nil {
		return scriptrt.StarDict{
			"fabric_id":       scriptrt.MakeStarValue("The OCID of the GPU memory fabric.", ""),
			"compartment_id":  scriptrt.MakeStarValue("The OCID of the compartment containing the fabric.", ""),
			"display_name":    scriptrt.MakeStarValue("The display name of the fabric.", ""),
			"fabric_health":   scriptrt.MakeStarValue("The health status of the fabric.", ""),
			"lifecycle_state": scriptrt.MakeStarValue("The current lifecycle state of the fabric.", ""),
			"defined_tags":    scriptrt.MakeStarValue("Defined tags for the fabric.", map[string]map[string]interface{}{}),
			"freeform_tags":   scriptrt.MakeStarValue("Freeform tags for the fabric.", map[string]string{}),
		}
	}

	definedTags := map[string]map[string]interface{}{}
	if f.Fabric.DefinedTags != nil {
		definedTags = f.Fabric.DefinedTags
	}

	freeformTags := map[string]string{}
	if f.Fabric.FreeformTags != nil {
		freeformTags = f.Fabric.FreeformTags
	}

	return scriptrt.StarDict{
		"fabric_id":       scriptrt.MakeStarValue("The OCID of the GPU memory fabric.", f.Fabric.Id),
		"compartment_id":  scriptrt.MakeStarValue("The OCID of the compartment containing the fabric.", f.Fabric.CompartmentId),
		"fabric_health":   scriptrt.MakeStarValue("The health status of the fabric.", string(f.Fabric.FabricHealth)),
		"lifecycle_state": scriptrt.MakeStarValue("The current lifecycle state of the fabric.", string(f.Fabric.LifecycleState)),
		"defined_tags":    scriptrt.MakeStarValue("Defined tags for the fabric.", definedTags),
		"freeform_tags":   scriptrt.MakeStarValue("Freeform tags for the fabric.", freeformTags),
	}
}

func (a *ociActivities) getGpuMemoryFabricActivity(ctx context.Context, args getGpuMemoryFabricArgs) (*getGpuMemoryFabricResult, error) {
	reqID := uuid.New().String()
	l := log.With(activity.GetLogger(ctx), "ComputeGpuMemoryFabricOCID", args.ComputeGpuMemoryFabricOCID, "RequestID", reqID)

	if args.ComputeGpuMemoryFabricOCID == "" {
		return nil, temporal.NewNonRetryableApplicationError("compute GPU memory fabric OCID is required", "invalid argument", nil)
	}

	req := core.GetComputeGpuMemoryFabricRequest{
		ComputeGpuMemoryFabricId: &args.ComputeGpuMemoryFabricOCID,
		OpcRequestId:             &reqID,
	}

	l.Info(fmt.Sprintf("fetching compute GPU memory fabric via request: %q", req))
	resp, err := a.computeClient.GetComputeGpuMemoryFabric(ctx, req)
	if err != nil {
		l.Error(fmt.Sprintf("failed to get compute GPU memory fabric: %v", err))

		if isErrNotFoundOrNotAuthorized(err) {
			return nil, temporal.NewNonRetryableApplicationError(
				fmt.Sprintf("failed to get compute GPU memory fabric %q (request id: %q)", args.ComputeGpuMemoryFabricOCID, reqID),
				errorCodeNotFoundOrNotAuthorized,
				err,
			)
		}

		return nil, err
	}

	return &getGpuMemoryFabricResult{
		GpuMemoryFabric: &OciGpuMemoryFabric{Fabric: &resp.ComputeGpuMemoryFabric},
	}, nil
}

type (
	listMaintenanceEventsArgs struct {
		NextPage        string
		CompartmentOCID string
		LifecycleState  core.InstanceMaintenanceEventLifecycleStateEnum
	}
	listMaintenanceEventsResult struct {
		NextPage          string
		MaintenanceEvents []core.InstanceMaintenanceEventSummary
	}
)

var listMaintenanceEventsLimit = 100

func (a *ociActivities) listMaintenanceEvents(ctx context.Context, args listMaintenanceEventsArgs) (*listMaintenanceEventsResult, error) {
	reqID := uuid.New().String()

	var page *string
	if args.NextPage != "" {
		page = &args.NextPage
	}

	req := core.ListInstanceMaintenanceEventsRequest{
		CompartmentId: &args.CompartmentOCID,
		OpcRequestId:  &reqID,
		Page:          page,
		Limit:         &listMaintenanceEventsLimit,
	}

	if args.LifecycleState != "" {
		req.LifecycleState = args.LifecycleState
	}

	resp, err := a.computeClient.ListInstanceMaintenanceEvents(ctx, req)
	if err != nil {
		if isErrNotFoundOrNotAuthorized(err) {
			return nil, temporal.NewNonRetryableApplicationError(
				"failed to list maintenance events",
				errorCodeNotFoundOrNotAuthorized,
				err,
			)
		}
		return nil, err
	}

	var nextPage string
	if resp.OpcNextPage != nil {
		nextPage = *resp.OpcNextPage
	}

	return &listMaintenanceEventsResult{
		MaintenanceEvents: resp.Items,
		NextPage:          nextPage,
	}, nil
}

type (
	getMaintenanceEventArgs struct {
		MaintenanceEventID string
	}
	getMaintenanceEventResult struct {
		MaintenanceEvent core.InstanceMaintenanceEvent
	}
)

func (a *ociActivities) getMaintenanceEvent(ctx context.Context, args getMaintenanceEventArgs) (*getMaintenanceEventResult, error) {
	reqID := uuid.New().String()

	if args.MaintenanceEventID == "" {
		return nil, temporal.NewNonRetryableApplicationError("instance maintenance event id is required", "invalid argument", nil)
	}

	resp, err := a.computeClient.GetInstanceMaintenanceEvent(ctx, core.GetInstanceMaintenanceEventRequest{
		InstanceMaintenanceEventId: &args.MaintenanceEventID,
		OpcRequestId:               &reqID,
	})
	if err != nil {
		return nil, err
	}

	return &getMaintenanceEventResult{
		MaintenanceEvent: resp.InstanceMaintenanceEvent,
	}, nil
}

type (
	waitForMaintenanceEventStateArgs struct {
		MaintenanceEventID     string
		MaintenanceEventStates []core.InstanceMaintenanceEventLifecycleStateEnum
	}
	waitForMaintenanceEventStateResult struct {
		MaintenanceEvent core.InstanceMaintenanceEvent
	}
)

func (a *ociActivities) waitForMaintenanceEventState(ctx context.Context, args waitForMaintenanceEventStateArgs) (*waitForMaintenanceEventStateResult, error) {
	reqID := uuid.New().String()

	l := log.With(activity.GetLogger(ctx), "EventOCID", args.MaintenanceEventID, "EventStates", args.MaintenanceEventStates)
	if args.MaintenanceEventID == "" {
		return nil, temporal.NewNonRetryableApplicationError("instance maintenance event id is required", "invalid argument", nil)
	}

	resp, err := a.computeClient.GetInstanceMaintenanceEvent(ctx, core.GetInstanceMaintenanceEventRequest{
		InstanceMaintenanceEventId: &args.MaintenanceEventID,
		OpcRequestId:               &reqID,
	})
	if err != nil {
		return nil, err
	}

	if !slices.Contains(args.MaintenanceEventStates, resp.LifecycleState) {
		// reaching here means the maintenance event state is not in the list of states to wait for
		l.Error("maintenance event state not in the list of states to wait for")
		return nil, errors.New("maintenance event state not in the list of states to wait for")
	}

	return &waitForMaintenanceEventStateResult{
		MaintenanceEvent: resp.InstanceMaintenanceEvent,
	}, nil
}

type (
	startMaintenanceEventArgs struct {
		MaintenanceEventID string
	}
	startMaintenanceEventResult struct {
		MaintenanceEvent core.InstanceMaintenanceEvent
	}
)

func (a *ociActivities) startMaintenanceEvent(ctx context.Context, args startMaintenanceEventArgs) (*startMaintenanceEventResult, error) {
	reqID := uuid.New().String()

	if args.MaintenanceEventID == "" {
		return nil, temporal.NewNonRetryableApplicationError("instance maintenance event id is required", "invalid argument", nil)
	}

	timeNow := time.Now().UTC()
	_, err := a.computeClient.UpdateInstanceMaintenanceEvent(ctx, core.UpdateInstanceMaintenanceEventRequest{
		InstanceMaintenanceEventId: &args.MaintenanceEventID,
		OpcRequestId:               &reqID,
		UpdateInstanceMaintenanceEventDetails: core.UpdateInstanceMaintenanceEventDetails{
			TimeWindowStart: &common.SDKTime{Time: timeNow},
		},
	})
	if err != nil {
		return nil, err
	}

	getReqID := uuid.New().String()
	getResp, err := a.computeClient.GetInstanceMaintenanceEvent(ctx, core.GetInstanceMaintenanceEventRequest{
		InstanceMaintenanceEventId: &args.MaintenanceEventID,
		OpcRequestId:               &getReqID,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to get maintenance event: %w", err)
	}

	return &startMaintenanceEventResult{
		MaintenanceEvent: getResp.InstanceMaintenanceEvent,
	}, nil
}

type MaintenanceEvent struct {
	ID                  string
	InstanceID          string
	CompartmentID       string
	MaintenanceCategory string
	MaintenanceReason   string
	InstanceAction      string
	TimeWindowStart     time.Time
	CanReschedule       bool
	Description         string
	LifecycleState      string
	CreatedBy           string
	DisplayName         string
	TimeCreated         time.Time
	TimeStarted         time.Time
	TimeFinished        time.Time
	CorrelationToken    string
	Reason              string
}

func (m *MaintenanceEvent) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"id":                   scriptrt.MakeStarValue("The ID of the maintenance event.", m.ID),
		"instance_id":          scriptrt.MakeStarValue("The ID of the instance that the maintenance event is for.", m.InstanceID),
		"compartment_id":       scriptrt.MakeStarValue("The ID of the compartment that the instance belongs to.", m.CompartmentID),
		"maintenance_category": scriptrt.MakeStarValue("The category of the maintenance event.", m.MaintenanceCategory),
		"maintenance_reason":   scriptrt.MakeStarValue("The reason for the maintenance event.", m.MaintenanceReason),
		"instance_action":      scriptrt.MakeStarValue("The action that will be performed on the instance by OCI.", m.InstanceAction),
		"time_window_start":    scriptrt.MakeStarValue("The scheduled start time of the maintenance event.", m.TimeWindowStart),
		"can_reschedule":       scriptrt.MakeStarValue("Whether the maintenance event can be rescheduled.", m.CanReschedule),
		"description":          scriptrt.MakeStarValue("The description of the maintenance event.", m.Description),
		"lifecycle_state":      scriptrt.MakeStarValue("The current lifecycle state of the maintenance event.", m.LifecycleState),
		"created_by":           scriptrt.MakeStarValue("The user who created the maintenance event.", m.CreatedBy),
		"display_name":         scriptrt.MakeStarValue("The display name of the maintenance event.", m.DisplayName),
		"time_created":         scriptrt.MakeStarValue("The time the maintenance event was created.", m.TimeCreated),
		"time_started":         scriptrt.MakeStarValue("The time the maintenance event started.", m.TimeStarted),
		"time_finished":        scriptrt.MakeStarValue("The time the maintenance event finished.", m.TimeFinished),
		"correlation_token":    scriptrt.MakeStarValue("The correlation token of the maintenance event.", m.CorrelationToken),
		"reason":               scriptrt.MakeStarValue("The reason for the maintenance event.", m.Reason),
	}
}

type onMaintenanceOpts struct {
	CompartmentOCID string
	Category        string
	ExcludeEventFn  *scriptrt.Callback
}

func GetOnMaintenanceWorkflowID(scriptName, name, maintenanceEventID string) string {
	prefix := fmt.Sprintf("%s_%s", scriptrt.EntrypointTypeOnOCIMaintenance, strings.TrimSuffix(scriptName, ".star"))
	return fmt.Sprintf("%s-%s-%s", prefix, name, maintenanceEventID)
}

func lookupInstanceCustomerReportedHostStatusTag(i *core.Instance) (any, bool) {
	if i == nil {
		return nil, false
	}
	for _, namespace := range workflow.DeterministicKeys(i.DefinedTags) {
		if !strings.EqualFold(namespace, InstanceTagComputeInstanceHostActionsKey) {
			continue
		}
		tags := i.DefinedTags[namespace]
		for _, key := range workflow.DeterministicKeys(tags) {
			if strings.EqualFold(key, InstanceTagCustomerReportedHostStatusKey) {
				return tags[key], true
			}
		}
	}
	return nil, false
}

func fetchInstanceCustomerReportedHostStatusTag(i *core.Instance) string {
	value, _ := lookupInstanceCustomerReportedHostStatusTag(i)
	status, _ := value.(string)
	return status
}

func fetchGpuMemoryClusterCustomerReportedGmcStatusTag(gmc *core.ComputeGpuMemoryCluster) string {
	if gmc == nil {
		return ""
	}
	if gmc.DefinedTags == nil {
		return ""
	}
	computeInstanceHostActionsVal, ok := gmc.DefinedTags[InstanceTagComputeInstanceHostActionsKey]
	if !ok {
		return ""
	}
	customerReportedGmcStatusVal, ok := computeInstanceHostActionsVal[InstanceTagCustomerReportedGmcStatusKey]
	if !ok {
		return ""
	}
	customerReportedGmcStatusValStr, ok := customerReportedGmcStatusVal.(string)
	if !ok {
		return ""
	}
	return customerReportedGmcStatusValStr
}

func isErrNotFoundOrNotAuthorized(err error) bool {
	return isErrOfHttpStatusCodeAndOciErrorCode(err, http.StatusNotFound, errorCodeNotFoundOrNotAuthorized)
}

// isErrClientFault returns true for OCI errors that should not be retried (4xx client errors).
// Callers should wrap these in NonRetryableApplicationError so the workflow fails fast.
func isErrClientFault(err error) bool {
	if svcErr, ok := common.IsServiceError(err); ok {
		status := svcErr.GetHTTPStatusCode()
		return status >= 400 && status < 500
	}
	return false
}

// isErrConflict returns true for OCI 409 Conflict (e.g. desired firmware bundle already set).
func isErrConflict(err error) bool {
	if svcErr, ok := common.IsServiceError(err); ok {
		return svcErr.GetHTTPStatusCode() == http.StatusConflict
	}
	return false
}

func isErrOfHttpStatusCodeAndOciErrorCode(err error, httpStatusCode int, ociErrorCode string) bool {
	if svcErr, ok := common.IsServiceError(err); ok {
		if svcErr.GetHTTPStatusCode() == httpStatusCode && svcErr.GetCode() == ociErrorCode {
			return true
		}
	}
	return false
}

type (
	listGpuMemoryFabricsArgs struct {
		CompartmentOCID string
	}
	listGpuMemoryFabricsResult struct {
		Fabrics []*OciGpuMemoryFabricSummary
	}
)

func (a *ociActivities) listGpuMemoryFabricsActivity(ctx context.Context, args listGpuMemoryFabricsArgs) (*listGpuMemoryFabricsResult, error) {
	l := log.With(activity.GetLogger(ctx), "CompartmentOCID", args.CompartmentOCID)

	if args.CompartmentOCID == "" {
		return nil, temporal.NewNonRetryableApplicationError("compartment OCID is required", "invalid argument", nil)
	}

	fabrics := make([]*OciGpuMemoryFabricSummary, 0)
	var page *string

	for {
		reqID := uuid.New().String()
		req := core.ListComputeGpuMemoryFabricsRequest{
			CompartmentId: &args.CompartmentOCID,
			OpcRequestId:  &reqID,
			Page:          page,
		}

		l.Debug(fmt.Sprintf("fetching compute GPU memory fabrics via request: %q", req))
		resp, err := a.computeClient.ListComputeGpuMemoryFabrics(ctx, req)
		if err != nil {
			l.Error(fmt.Sprintf("failed to list compute GPU memory fabrics: %v", err))

			if isErrNotFoundOrNotAuthorized(err) {
				return nil, temporal.NewNonRetryableApplicationError(
					"failed to list compute GPU memory fabrics",
					errorCodeNotFoundOrNotAuthorized,
					err,
				)
			}

			return nil, err
		}

		for _, item := range resp.Items {
			fabrics = append(fabrics, &OciGpuMemoryFabricSummary{Fabric: &item})
		}

		if resp.OpcNextPage == nil {
			break
		}
		page = resp.OpcNextPage
	}

	return &listGpuMemoryFabricsResult{Fabrics: fabrics}, nil
}

type (
	listComputeHostsArgs struct {
		CompartmentOCID            string
		ComputeGpuMemoryFabricOCID string
		LifecycleState             string
		Health                     string
	}
	listComputeHostsResult struct {
		ComputeHosts []*OciComputeHost
	}
)

func (a *ociActivities) listComputeHostsActivity(ctx context.Context, args listComputeHostsArgs) (*listComputeHostsResult, error) {
	reqID := uuid.New().String()

	filters := &listComputeHostsOptionalFilters{}
	if args.LifecycleState != "" {
		filters.LifecycleState = core.ComputeHostLifecycleStateEnum(args.LifecycleState)
	}
	if args.Health != "" {
		filters.Health = core.ComputeHostHealthEnum(args.Health)
	}

	resp, err := a.listComputeHosts(ctx, reqID, args.CompartmentOCID, args.ComputeGpuMemoryFabricOCID, filters)
	if err != nil {
		return nil, fmt.Errorf("failed to list compute hosts: %w", err)
	}

	computeHosts := make([]*OciComputeHost, 0, len(resp.Items))
	for _, host := range resp.Items {
		computeHost := &OciComputeHost{
			ComputeHostOCID:            *host.Id,
			ComputeHostCompartmentOCID: *host.CompartmentId,
			LifecycleState:             string(host.LifecycleState),
			Health:                     string(host.Health),
		}
		if host.InstanceId != nil {
			computeHost.InstanceOCID = *host.InstanceId
		}
		computeHosts = append(computeHosts, computeHost)
	}

	return &listComputeHostsResult{
		ComputeHosts: computeHosts,
	}, nil
}

// OciFirmwareBundle wraps firmware bundle data for Starlark exposure
type OciFirmwareBundle struct {
	ID             string
	DisplayName    string
	Description    string
	CompartmentID  string
	TimeCreated    string
	TimeUpdated    string
	LifecycleState string
	Platforms      []OciFirmwareBundlePlatform
}

// OciFirmwareBundlePlatform represents a platform's pinned firmware versions
type OciFirmwareBundlePlatform struct {
	Platform string
	Versions []OciFirmwareComponentVersion
}

// OciFirmwareComponentVersion represents a component type and its firmware versions
type OciFirmwareComponentVersion struct {
	ComponentType string
	Versions      []string
}

func (f *OciFirmwareBundle) Attrs() scriptrt.StarDict {
	platforms := make([]map[string]any, len(f.Platforms))
	for i, p := range f.Platforms {
		versions := make([]map[string]any, len(p.Versions))
		for j, v := range p.Versions {
			versions[j] = map[string]any{
				"component_type": v.ComponentType,
				"versions":       v.Versions,
			}
		}
		platforms[i] = map[string]any{
			"platform": p.Platform,
			"versions": versions,
		}
	}

	return scriptrt.StarDict{
		"id":              scriptrt.MakeStarValue("The OCID of the firmware bundle.", f.ID),
		"display_name":    scriptrt.MakeStarValue("The display name of the firmware bundle.", f.DisplayName),
		"description":     scriptrt.MakeStarValue("A description of the firmware bundle.", f.Description),
		"compartment_id":  scriptrt.MakeStarValue("The OCID of the compartment.", f.CompartmentID),
		"time_created":    scriptrt.MakeStarValue("The time the firmware bundle was created.", f.TimeCreated),
		"time_updated":    scriptrt.MakeStarValue("The time the firmware bundle was last updated.", f.TimeUpdated),
		"lifecycle_state": scriptrt.MakeStarValue("The current lifecycle state of the firmware bundle.", f.LifecycleState),
		"platforms":       scriptrt.MakeStarValue("The platforms and their pinned firmware versions.", platforms),
	}
}

type (
	listFirmwareBundlesArgs struct {
		Platform        string
		CompartmentOCID string
		IsDefaultBundle bool
		LifecycleState  string
	}
	listFirmwareBundlesResult struct {
		FirmwareBundles []*OciFirmwareBundle
	}
)

func (a *ociActivities) listFirmwareBundlesActivity(ctx context.Context, args listFirmwareBundlesArgs) (*listFirmwareBundlesResult, error) {
	l := activity.GetLogger(ctx)
	reqID := uuid.New().String()

	l = log.With(l, "Platform", args.Platform, "CompartmentOCID", args.CompartmentOCID, "RequestID", reqID)
	l.Info("Listing firmware bundles")

	req := core.ListFirmwareBundlesRequest{
		Platform:      &args.Platform,
		CompartmentId: &args.CompartmentOCID,
		OpcRequestId:  &reqID,
	}

	if args.IsDefaultBundle {
		req.IsDefaultBundle = &args.IsDefaultBundle
	}

	if args.LifecycleState != "" {
		req.LifecycleState = &args.LifecycleState
	}

	var allBundles []*OciFirmwareBundle

	for {
		resp, err := a.computeClient.ListFirmwareBundles(ctx, req)
		if err != nil {
			l.Error(fmt.Sprintf("failed to list firmware bundles: %v", err))
			return nil, err
		}

		for _, bundle := range resp.Items {
			fb := &OciFirmwareBundle{
				LifecycleState: string(bundle.LifecycleState),
			}

			if bundle.Id != nil {
				fb.ID = *bundle.Id
			}
			if bundle.DisplayName != nil {
				fb.DisplayName = *bundle.DisplayName
			}
			if bundle.Description != nil {
				fb.Description = *bundle.Description
			}
			if bundle.CompartmentId != nil {
				fb.CompartmentID = *bundle.CompartmentId
			}
			if bundle.TimeCreated != nil {
				fb.TimeCreated = bundle.TimeCreated.String()
			}
			if bundle.TimeUpdated != nil {
				fb.TimeUpdated = bundle.TimeUpdated.String()
			}

			// Convert platforms
			for _, platform := range bundle.Platforms {
				p := OciFirmwareBundlePlatform{}
				if platform.Platform != nil {
					p.Platform = *platform.Platform
				}
				for _, cv := range platform.Versions {
					v := OciFirmwareComponentVersion{
						Versions: cv.Version, // Version is []string in SDK
					}
					if cv.ComponentType != nil {
						v.ComponentType = *cv.ComponentType
					}
					p.Versions = append(p.Versions, v)
				}
				fb.Platforms = append(fb.Platforms, p)
			}

			allBundles = append(allBundles, fb)
		}

		if resp.OpcNextPage == nil {
			break
		}
		req.Page = resp.OpcNextPage
	}

	l.Info(fmt.Sprintf("Found %d firmware bundles", len(allBundles)))

	return &listFirmwareBundlesResult{
		FirmwareBundles: allBundles,
	}, nil
}

type (
	getFirmwareBundleArgs struct {
		FirmwareBundleOCID string
	}
	getFirmwareBundleResult struct {
		FirmwareBundle *OciFirmwareBundle
	}
)

func (a *ociActivities) getFirmwareBundleActivity(ctx context.Context, args getFirmwareBundleArgs) (*getFirmwareBundleResult, error) {
	l := activity.GetLogger(ctx)
	reqID := uuid.New().String()

	l = log.With(l, "FirmwareBundleOCID", args.FirmwareBundleOCID, "RequestID", reqID)
	l.Info("Getting firmware bundle")

	req := core.GetFirmwareBundleRequest{
		FirmwareBundleId: &args.FirmwareBundleOCID,
		OpcRequestId:     &reqID,
	}

	resp, err := a.computeClient.GetFirmwareBundle(ctx, req)
	if err != nil {
		l.Error(fmt.Sprintf("failed to get firmware bundle: %v", err))
		return nil, err
	}

	bundle := resp.FirmwareBundle
	fb := &OciFirmwareBundle{
		LifecycleState: string(bundle.LifecycleState),
	}

	if bundle.Id != nil {
		fb.ID = *bundle.Id
	}
	if bundle.DisplayName != nil {
		fb.DisplayName = *bundle.DisplayName
	}
	if bundle.Description != nil {
		fb.Description = *bundle.Description
	}
	if bundle.CompartmentId != nil {
		fb.CompartmentID = *bundle.CompartmentId
	}
	if bundle.TimeCreated != nil {
		fb.TimeCreated = bundle.TimeCreated.String()
	}
	if bundle.TimeUpdated != nil {
		fb.TimeUpdated = bundle.TimeUpdated.String()
	}

	// Convert platforms
	for _, platform := range bundle.Platforms {
		p := OciFirmwareBundlePlatform{}
		if platform.Platform != nil {
			p.Platform = *platform.Platform
		}
		for _, cv := range platform.Versions {
			v := OciFirmwareComponentVersion{
				Versions: cv.Version,
			}
			if cv.ComponentType != nil {
				v.ComponentType = *cv.ComponentType
			}
			p.Versions = append(p.Versions, v)
		}
		fb.Platforms = append(fb.Platforms, p)
	}

	l.Info("Successfully retrieved firmware bundle")

	return &getFirmwareBundleResult{
		FirmwareBundle: fb,
	}, nil
}

type (
	updateDesiredFirmwareBundleOnFabricArgs struct {
		ComputeGpuMemoryFabricOCID      string
		CustomerDesiredFirmwareBundleID string
		FabricRecycleLevel              string // FULL_RECYCLE, SKIP_RECYCLE, or OPPORTUNISTIC_FULL_RECYCLE
	}
	updateDesiredFirmwareBundleOnFabricResult struct {
		Changed bool   // true if this call changed the fabric's desired bundle; false if already set (409 no-op)
		Message string // human-readable description of the outcome
	}
)

// Attrs exposes the result to Starlark so callers can branch on result.changed (e.g. skip scale down/up when false).
func (r *updateDesiredFirmwareBundleOnFabricResult) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"changed": scriptrt.MakeStarValue("True if this call changed the fabric's desired bundle; false if it was already set (409 no-op).", r.Changed),
		"message": scriptrt.MakeStarValue("Human-readable description of the outcome.", r.Message),
	}
}

func (a *ociActivities) updateDesiredFirmwareBundleOnFabric(ctx context.Context, args updateDesiredFirmwareBundleOnFabricArgs) (*updateDesiredFirmwareBundleOnFabricResult, error) {
	l := activity.GetLogger(ctx)
	reqID := uuid.New().String()

	var recycleLevel core.MemoryFabricPreferencesDescriptorFabricRecycleLevelEnum
	if args.FabricRecycleLevel == "" {
		recycleLevel = core.MemoryFabricPreferencesDescriptorFabricRecycleLevelFullRecycle
	} else {
		var ok bool
		recycleLevel, ok = core.GetMappingMemoryFabricPreferencesDescriptorFabricRecycleLevelEnum(args.FabricRecycleLevel)
		if !ok {
			return nil, temporal.NewNonRetryableApplicationError(
				fmt.Sprintf("invalid fabric_recycle_level %q; valid values: %s", args.FabricRecycleLevel, validFabricRecycleLevels),
				"invalid_argument",
				nil,
			)
		}
	}

	levelForLog := args.FabricRecycleLevel
	if levelForLog == "" {
		levelForLog = string(core.MemoryFabricPreferencesDescriptorFabricRecycleLevelFullRecycle)
	}
	l = log.With(l, "ComputeGpuMemoryFabricOCID", args.ComputeGpuMemoryFabricOCID, "CustomerDesiredFirmwareBundleID", args.CustomerDesiredFirmwareBundleID, "FabricRecycleLevel", levelForLog, "RequestID", reqID)
	l.Info("Updating desired firmware bundle on fabric")

	req := core.UpdateComputeGpuMemoryFabricRequest{
		ComputeGpuMemoryFabricId: &args.ComputeGpuMemoryFabricOCID,
		UpdateComputeGpuMemoryFabricDetails: core.UpdateComputeGpuMemoryFabricDetails{
			MemoryFabricPreferences: &core.MemoryFabricPreferencesDescriptor{
				CustomerDesiredFirmwareBundleId: &args.CustomerDesiredFirmwareBundleID,
				FabricRecycleLevel:              recycleLevel,
			},
		},
		OpcRequestId: &reqID,
	}

	_, err := a.computeClient.UpdateComputeGpuMemoryFabric(ctx, req)
	if err != nil {
		if isErrConflict(err) {
			// 409 Conflict: desired bundle already set (no change). Treat as success so caller can skip scale down/up.
			l.Info("Desired firmware bundle already set on fabric (409), no change performed")
			return &updateDesiredFirmwareBundleOnFabricResult{
				Changed: false,
				Message: "Desired firmware bundle was already set on fabric (409); no change performed.",
			}, nil
		}
		l.Error(fmt.Sprintf("failed to update desired firmware bundle on fabric: %v", err))
		if isErrClientFault(err) {
			return nil, temporal.NewNonRetryableApplicationError(
				fmt.Sprintf("failed to update desired firmware bundle on fabric (request id: %q): %v", reqID, err),
				"oci_client_error",
				err,
			)
		}
		return nil, err
	}

	l.Info("Successfully updated desired firmware bundle on fabric")

	return &updateDesiredFirmwareBundleOnFabricResult{
		Changed: true,
		Message: "Desired firmware bundle updated on fabric.",
	}, nil
}
