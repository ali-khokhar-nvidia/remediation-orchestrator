// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nebius

import (
	"context"
	"fmt"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
	common "github.com/nebius/gosdk/proto/nebius/common/v1"
	compute "github.com/nebius/gosdk/proto/nebius/compute/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type (
	stopInstanceArgs struct {
		InstanceID string `json:"instance_id"` // oss-allow: private-surface (grandfathered)
	}

	stopInstanceResult struct{}

	startInstanceArgs struct {
		InstanceID string `json:"instance_id"` // oss-allow: private-surface (grandfathered)
	}

	startInstanceResult struct{}

	listInstancesArgs   struct{}
	listInstancesResult struct {
		Instances []*MnInstance // Use MnInstance for custom JSON marshaling
	}

	getInstanceByNameArgs struct {
		Hostname string `json:"hostname"` // oss-allow: private-surface (grandfathered)
	}
	getInstanceByNameResult struct {
		Instance *MnInstance `json:"instance"` // Use MnInstance for custom JSON marshaling // oss-allow: private-surface (grandfathered)
	}

	getInstanceByIdArgs struct {
		Id string `json:"id"` // oss-allow: private-surface (grandfathered)
	}

	getInstanceByIdResult struct {
		Instance *MnInstance `json:"instance"` // Use MnInstance for custom JSON marshaling // oss-allow: private-surface (grandfathered)
	}

	setInstanceUnhealthyArgs struct {
		InstanceID  string `json:"instance_id"` // oss-allow: private-surface (grandfathered)
		CheckId     string `json:"check_id"`    // oss-allow: private-surface (grandfathered)
		Description string `json:"description"` // oss-allow: private-surface (grandfathered)
	}

	setInstanceUnhealthyResult struct{}
)

// stopInstance is an activity that stops a Nebius instance by its instanceID.
func (a *activities) stopInstance(ctx context.Context, mc ModuleConfig, args stopInstanceArgs) (*stopInstanceResult, error) {
	sdk, err := getNebiusSdk(ctx, mc)
	if err != nil {
		return nil, WrapGrpcError(err)
	}
	defer sdk.Close()

	instanceService := sdk.Services().Compute().V1().Instance()

	// Stop request object
	stopRequest := &compute.StopInstanceRequest{
		Id: args.InstanceID,
	}

	// Try to stop the instance. This returns an Operation that we need to wait on for completion.
	stopOp, err := instanceService.Stop(ctx, stopRequest)
	if err != nil {
		return nil, WrapGrpcError(err)
	}

	stopOp, err = stopOp.Wait(ctx)
	if err != nil {
		return nil, WrapGrpcError(err)
	}

	if !stopOp.Successful() {
		return nil, fmt.Errorf("stop operation was not successful")
	}

	return &stopInstanceResult{}, nil
}

func (a *activities) startInstance(ctx context.Context, mc ModuleConfig, args startInstanceArgs) (*startInstanceResult, error) {
	sdk, err := getNebiusSdk(ctx, mc)
	if err != nil {
		return nil, WrapGrpcError(err)
	}
	defer sdk.Close()

	instanceService := sdk.Services().Compute().V1().Instance()

	// Start request object
	startRequest := &compute.StartInstanceRequest{
		Id: args.InstanceID,
	}

	// Try to start the instance. This returns an Operation that we need to wait on for completion.
	startOp, err := instanceService.Start(ctx, startRequest)
	if err != nil {
		return nil, WrapGrpcError(err)
	}

	startOp, err = startOp.Wait(ctx)
	if err != nil {
		return nil, WrapGrpcError(err)
	}

	if !startOp.Successful() {
		return nil, fmt.Errorf("start operation was not successful")
	}

	return &startInstanceResult{}, nil
}

func stopInstanceStarFn(nm *module) scriptrt.StarFn {
	return scriptrt.MakeStarFn(
		"Stop a Nebius instance.",
		[]scriptrt.Param{
			{Name: "instance_id", Doc: "The ID of the instance to stop."},
		},
		[]scriptrt.Return{},
		func(wctx workflow.Context, instanceID starlark.String) error {
			stopArgs := stopInstanceArgs{
				InstanceID: string(instanceID),
			}

			_, err := nm.stopInstanceFn(wctx, stopArgs).Get(wctx)
			if err != nil {
				return fmt.Errorf("failed to stop instance %s: %w", instanceID, err)
			}

			return nil
		},
	)
}

func startInstanceStarFn(nm *module) scriptrt.StarFn {
	return scriptrt.MakeStarFn(
		"Start a Nebius instance.",
		[]scriptrt.Param{
			{Name: "instance_id", Doc: "The ID of the instance to start."},
		},
		[]scriptrt.Return{},
		func(wctx workflow.Context, instanceID starlark.String) error {
			startArgs := startInstanceArgs{
				InstanceID: string(instanceID),
			}

			_, err := nm.startInstanceFn(wctx, startArgs).Get(wctx)
			if err != nil {
				return fmt.Errorf("failed to start instance %s: %w", instanceID, err)
			}

			return nil
		},
	)
}

func resetInstanceStarFn(nm *module) scriptrt.StarFn {
	return scriptrt.MakeStarFn(
		"Reset a Nebius instance.",
		[]scriptrt.Param{
			{Name: "instance_id", Doc: "The ID of the instance to reset."},
		},
		[]scriptrt.Return{},
		func(wctx workflow.Context, instanceID starlark.String) error {
			stopArgs := stopInstanceArgs{
				InstanceID: string(instanceID),
			}

			_, err := nm.stopInstanceFn(wctx, stopArgs).Get(wctx)
			if err != nil {
				return fmt.Errorf("failed to stop instance %s: %w", instanceID, err)
			}

			startArgs := startInstanceArgs{
				InstanceID: string(instanceID),
			}

			_, err = nm.startInstanceFn(wctx, startArgs).Get(wctx)
			if err != nil {
				return fmt.Errorf("failed to start instance %s: %w", instanceID, err)
			}

			return nil
		},
	)
}

// Fetch a list of Nebius instances, returning them as MnInstance objects.
func (a *activities) listInstances(ctx context.Context, mc ModuleConfig, _ listInstancesArgs) (*listInstancesResult, error) {
	sdk, err := getNebiusSdk(ctx, mc)
	if err != nil {
		return nil, WrapGrpcError(err)
	}
	defer sdk.Close()

	instanceService := sdk.Services().Compute().V1().Instance()

	listArgs := &compute.ListInstancesRequest{
		ParentId: mc.TenantID,
	}

	seq := instanceService.Filter(ctx, listArgs)
	instances := []*compute.Instance{}

	for instance, err := range seq {
		if err != nil {
			return nil, WrapGrpcError(err)
		}

		instances = append(instances, instance)
	}

	return &listInstancesResult{
		Instances: WrapInstances(instances),
	}, nil
}

// Build a StarFn wrapper for the listInstances function, which can be called
// from Starlark scripts.
func listInstancesStarFn(nm *module) scriptrt.StarFn {
	return scriptrt.MakeStarFn(
		"List Nebius instances.",
		[]scriptrt.Param{},
		[]scriptrt.Return{
			{Name: "instances", Doc: "A list of compute instances."},
		},
		func(wctx workflow.Context) ([]*MnInstance, error) {
			args := listInstancesArgs{}

			// Call the activity to list instances
			instances, err := nm.listInstancesFn(wctx, args).Get(wctx)
			if err != nil {
				return nil, err
			}

			return instances.Instances, nil
		},
	)
}

// Fetch a single Nebius instance by its name, returning it as an MnInstance
// object.
func (a *activities) getInstanceByName(ctx context.Context, mc ModuleConfig, args getInstanceByNameArgs) (*getInstanceByNameResult, error) {
	sdk, err := getNebiusSdk(ctx, mc)
	if err != nil {
		return nil, WrapGrpcError(err)
	}
	defer sdk.Close()

	instanceService := sdk.Services().Compute().V1().Instance()

	getArgs := common.GetByNameRequest{
		ParentId: mc.TenantID,
		Name:     args.Hostname,
	}

	instance, err := instanceService.GetByName(ctx, &getArgs)
	if err != nil {
		return nil, WrapGrpcError(err)
	}

	return &getInstanceByNameResult{
		Instance: WrapInstance(instance),
	}, nil
}

// Build a StarFn wrapper for the getInstanceByName function, which can be
// called from Starlark scripts.
func getInstanceByNameStarFn(nm *module) scriptrt.StarFn {
	return scriptrt.MakeStarFn(
		"Get a Nebius instance by its name.",
		[]scriptrt.Param{
			{Name: "hostname", Doc: "The name of the instance."},
		},
		[]scriptrt.Return{
			{Name: "instance", Doc: "The Nebius instance."},
		},
		func(wctx workflow.Context, hostname starlark.String) (*MnInstance, error) {
			args := getInstanceByNameArgs{
				Hostname: string(hostname),
			}

			result, err := nm.getInstanceByNameFn(wctx, args).Get(wctx)
			if err != nil {
				return nil, fmt.Errorf("failed to get instance by name: %w", err)
			}

			return result.Instance, nil
		},
	)
}

func (a *activities) getInstanceById(ctx context.Context, mc ModuleConfig, args getInstanceByIdArgs) (*getInstanceByIdResult, error) {
	sdk, err := getNebiusSdk(ctx, mc)
	if err != nil {
		return nil, WrapGrpcError(err)
	}
	defer sdk.Close()

	instanceService := sdk.Services().Compute().V1().Instance()

	getArgs := compute.GetInstanceRequest{
		Id: args.Id,
	}

	instance, err := instanceService.Get(ctx, &getArgs)
	if err != nil {
		return nil, WrapGrpcError(err)
	}

	return &getInstanceByIdResult{
		Instance: WrapInstance(instance),
	}, nil
}

func getInstanceByIdStarFn(nm *module) scriptrt.StarFn {
	return scriptrt.MakeStarFn(
		"Get a Nebius instance by its ID.",
		[]scriptrt.Param{
			{Name: "id", Doc: "The ID of the instance."},
		},
		[]scriptrt.Return{
			{Name: "instance", Doc: "The Nebius instance."},
		},
		func(wctx workflow.Context, id starlark.String) (*MnInstance, error) {
			args := getInstanceByIdArgs{
				Id: string(id),
			}

			result, err := nm.getInstanceByIdFn(wctx, args).Get(wctx)
			if err != nil {
				return nil, fmt.Errorf("failed to get instance by ID: %w", err)
			}

			return result.Instance, nil
		},
	)
}

func (a *activities) setInstanceUnhealthy(ctx context.Context, mc ModuleConfig, args setInstanceUnhealthyArgs) (*setInstanceUnhealthyResult, error) {
	sdk, err := getNebiusSdk(ctx, mc)
	if err != nil {
		return nil, WrapGrpcError(err)
	}
	defer sdk.Close()

	nodeService := sdk.Services().Compute().V1().Node()

	request := compute.NodeSetUnhealthyRequest{
		InstanceId: args.InstanceID,
		HealthCheckInfo: &compute.NodeSetUnhealthyRequest_HealthCheckInfo{
			ObservedAt:  timestamppb.Now(),
			CheckId:     args.CheckId,
			Description: args.Description,
		},
		DryRun: false,
	}

	_, err = nodeService.SetUnhealthy(ctx, &request)
	if err != nil {
		return nil, WrapGrpcError(err)
	}

	return &setInstanceUnhealthyResult{}, nil
}

func setInstanceUnhealthyStarFn(nm *module) scriptrt.StarFn {
	return scriptrt.MakeStarFn(
		"Mark a Nebius instance as unhealthy.",
		[]scriptrt.Param{
			{Name: "instance_id", Doc: "The ID of the instance to mark as unhealthy."},
			{Name: "check_id", Doc: "The ID of the health check that detected the failure."},
			{Name: "description", Doc: "A description of the failure."},
		},
		[]scriptrt.Return{},
		func(wctx workflow.Context, instanceID, checkID, description starlark.String) error {
			args := setInstanceUnhealthyArgs{
				InstanceID:  string(instanceID),
				CheckId:     string(checkID),
				Description: string(description),
			}

			_, err := nm.setInstanceUnhealthyFn(wctx, args).Get(wctx)
			if err != nil {
				return fmt.Errorf("failed to set instance %s as unhealthy: %w", instanceID, err)
			}

			return nil
		},
	)
}
