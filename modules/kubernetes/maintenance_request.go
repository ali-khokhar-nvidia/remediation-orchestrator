// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package kubernetes

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"time"

	nvsprotos "github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/timestamppb"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metaV1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
)

const (
	// CRD identity from maintenance_request.proto CRD annotation.
	defaultMaintenanceRequestGroup    = "nvsentinel.dgxc.nvidia.com"
	defaultMaintenanceRequestVersion  = "v1"
	defaultMaintenanceRequestResource = "maintenancerequests"
)

type (
	createMaintenanceRequestArgs struct {
		ClusterName string         `json:"cluster_name"`
		Name        string         `json:"name"`
		HealthEvent map[string]any `json:"health_event"`
		StartTime   string         `json:"start_time"`
	}
	createMaintenanceRequestResult struct {
		Name string `json:"name"`
		UID  string `json:"uid"`
	}
	createMaintenanceRequestsArgs struct {
		ClusterName string               `json:"cluster_name"`
		Requests    []MaintenanceRequest `json:"requests"`
	}
	createMaintenanceRequestsResult struct {
		// Failures carries only failed requests, keyed by request name; absence means created.
		Failures map[string]string `json:"failures"`
	}
	deleteMaintenanceRequestArgs struct {
		ClusterName             string `json:"cluster_name"`
		Name                    string `json:"name"`
		ExpectedUID             string `json:"expected_uid,omitempty"`
		ExpectedResourceVersion string `json:"expected_resource_version,omitempty"`
	}
	deleteMaintenanceRequestResult struct {
		Deleted bool `json:"deleted"`
	}
)

// MaintenanceRequest is one NVSentinel MaintenanceRequest to create
type MaintenanceRequest struct {
	Name        string         `json:"name"`
	HealthEvent map[string]any `json:"health_event"`
	StartTime   string         `json:"start_time"`
}

// DefaultMaintenanceRequestGVR returns the GVR for NVSentinel MaintenanceRequest CRs.
func DefaultMaintenanceRequestGVR() *GVR {
	return &GVR{
		GroupVersionResource: schema.GroupVersionResource{
			Group:    defaultMaintenanceRequestGroup,
			Version:  defaultMaintenanceRequestVersion,
			Resource: defaultMaintenanceRequestResource,
		},
	}
}

func maintenanceRequestObject(name string, healthEvent map[string]any, startTime string) (*unstructured.Unstructured, error) {
	if name == "" {
		return nil, fmt.Errorf("maintenance request name is required")
	}
	if len(healthEvent) == 0 {
		return nil, fmt.Errorf("maintenance request health event is required")
	}

	parsedStartTime, err := time.Parse(time.RFC3339, startTime)
	if err != nil {
		return nil, fmt.Errorf("invalid maintenance request start time %q: %w", startTime, err)
	}

	healthEventJSON, err := json.Marshal(healthEvent)
	if err != nil {
		return nil, fmt.Errorf("couldn't marshal maintenance request health event: %w", err)
	}

	var event nvsprotos.HealthEvent
	if unmarshalErr := protojson.Unmarshal(healthEventJSON, &event); unmarshalErr != nil {
		return nil, fmt.Errorf("invalid maintenance request health event: %w", unmarshalErr)
	}
	if event.GetNodeName() == "" {
		return nil, fmt.Errorf("maintenance request health event nodeName is required")
	}

	request := &nvsprotos.MaintenanceRequest{
		Spec: &nvsprotos.MaintenanceRequestSpec{
			HealthEvent: &event,
			StartTime:   timestamppb.New(parsedStartTime),
		},
	}
	requestJSON, err := protojson.Marshal(request)
	if err != nil {
		return nil, fmt.Errorf("couldn't marshal maintenance request: %w", err)
	}

	object := map[string]any{}
	if err := json.Unmarshal(requestJSON, &object); err != nil {
		return nil, fmt.Errorf("couldn't convert maintenance request to Kubernetes object: %w", err)
	}
	object["apiVersion"] = defaultMaintenanceRequestGroup + "/" + defaultMaintenanceRequestVersion
	object["kind"] = "MaintenanceRequest"
	object["metadata"] = map[string]any{"name": name}

	return &unstructured.Unstructured{Object: object}, nil
}

func (a *Activities) createMaintenanceRequest(ctx context.Context, args createMaintenanceRequestArgs) (*createMaintenanceRequestResult, error) {
	dynamicClient, err := a.DynamicClientForContext(args.ClusterName)
	if err != nil {
		return nil, fmt.Errorf("couldn't get dynamic client: %w", err)
	}
	return createMaintenanceRequestWithClient(ctx, dynamicClient, args)
}

func maintenanceRequestSpecsEqual(left, right any) bool {
	leftJSON, err := json.Marshal(left)
	if err != nil {
		return false
	}
	rightJSON, err := json.Marshal(right)
	if err != nil {
		return false
	}

	return bytes.Equal(leftJSON, rightJSON)
}

func createMaintenanceRequestWithClient(ctx context.Context, dynamicClient dynamic.Interface, args createMaintenanceRequestArgs) (*createMaintenanceRequestResult, error) {
	request, err := maintenanceRequestObject(args.Name, args.HealthEvent, args.StartTime)
	if err != nil {
		return nil, err
	}
	requests := dynamicClient.Resource(DefaultMaintenanceRequestGVR().GroupVersionResource)
	created, err := requests.Create(ctx, request, metaV1.CreateOptions{})
	if k8serrors.IsAlreadyExists(err) {
		existing, getErr := requests.Get(ctx, args.Name, metaV1.GetOptions{})
		if getErr != nil {
			return nil, fmt.Errorf("couldn't get existing MaintenanceRequest %q: %w", args.Name, getErr)
		}
		if !maintenanceRequestSpecsEqual(existing.Object["spec"], request.Object["spec"]) {
			return nil, fmt.Errorf("MaintenanceRequest %q already exists with a different spec", args.Name)
		}
		created = existing
		err = nil
	}
	if err != nil {
		return nil, fmt.Errorf("couldn't create MaintenanceRequest %q: %w", args.Name, err)
	}

	return &createMaintenanceRequestResult{
		Name: created.GetName(),
		UID:  string(created.GetUID()),
	}, nil
}

// createMaintenanceRequests files each request on its own, fail-forward like the bulk
// node mutations: failures come back per request, an identical existing request counts
// as created, and the caller's next tick retries the failed ones
func (a *Activities) createMaintenanceRequests(ctx context.Context, args createMaintenanceRequestsArgs) (*createMaintenanceRequestsResult, error) {
	if err := validateMaintenanceRequests(args.Requests); err != nil {
		return nil, err
	}
	dynamicClient, err := a.DynamicClientForContext(args.ClusterName)
	if err != nil {
		return nil, fmt.Errorf("couldn't get dynamic client: %w", err)
	}
	return createMaintenanceRequestsWithClient(ctx, dynamicClient, args)
}

// validateMaintenanceRequests refuses duplicate names because the name keys the failures
func validateMaintenanceRequests(requests []MaintenanceRequest) error {
	if len(requests) == 0 {
		return invalidNodeMutationArgsError("maintenance requests are required")
	}
	if len(requests) > maxBulkNodes {
		return invalidNodeMutationArgsError(
			fmt.Sprintf("too many maintenance requests: %d exceeds the max of %d per call", len(requests), maxBulkNodes))
	}
	seen := make(map[string]struct{}, len(requests))
	for _, request := range requests {
		if request.Name == "" {
			return invalidNodeMutationArgsError("maintenance request names must not be empty")
		}
		if _, ok := seen[request.Name]; ok {
			return invalidNodeMutationArgsError(fmt.Sprintf("duplicate maintenance request name %q", request.Name))
		}
		seen[request.Name] = struct{}{}
	}
	return nil
}

func createMaintenanceRequestsWithClient(ctx context.Context, dynamicClient dynamic.Interface, args createMaintenanceRequestsArgs) (*createMaintenanceRequestsResult, error) {
	byName := make(map[string]MaintenanceRequest, len(args.Requests))
	names := make([]string, 0, len(args.Requests))
	for _, request := range args.Requests {
		byName[request.Name] = request
		names = append(names, request.Name)
	}
	failures, err := forEachNodeConcurrently(ctx, names, "created MaintenanceRequests for",
		func(name string) error {
			request := byName[name]
			_, err := createMaintenanceRequestWithClient(ctx, dynamicClient, createMaintenanceRequestArgs{
				ClusterName: args.ClusterName,
				Name:        request.Name,
				HealthEvent: request.HealthEvent,
				StartTime:   request.StartTime,
			})
			return err
		},
		// the create error already names the request
		func(_ string, err error) string {
			return err.Error()
		})
	if err != nil {
		return nil, err
	}
	return &createMaintenanceRequestsResult{Failures: failures}, nil
}

// CreateMaintenanceRequests creates the requests in one activity on the tenant's single
// cluster, fail-forward with per-request failures keyed by request name; requests absent
// from the failures were created or already existed with the same spec
func (m *Module) CreateMaintenanceRequests(ctx workflow.Context, requests []MaintenanceRequest) (*BulkNodeMutationResult, error) {
	if len(requests) == 0 {
		return &BulkNodeMutationResult{}, nil
	}
	cluster, err := m.tenantClusterName(ctx)
	if err != nil {
		return nil, err
	}
	result, err := m.createMaintenanceRequestsFn(ctx, createMaintenanceRequestsArgs{
		ClusterName: cluster,
		Requests:    requests,
	}).Get(ctx)
	if err != nil {
		return nil, err
	}
	return &BulkNodeMutationResult{Failures: result.Failures}, nil
}

func (a *Activities) deleteMaintenanceRequest(ctx context.Context, args deleteMaintenanceRequestArgs) (*deleteMaintenanceRequestResult, error) {
	if args.Name == "" {
		return nil, invalidNodeMutationArgsError("maintenance request name is required")
	}
	if args.ExpectedUID == "" || args.ExpectedResourceVersion == "" {
		return nil, invalidNodeMutationArgsError("expected_uid and expected_resource_version are required to delete a MaintenanceRequest")
	}

	dynamicClient, err := a.DynamicClientForContext(args.ClusterName)
	if err != nil {
		return nil, fmt.Errorf("couldn't get dynamic client: %w", err)
	}
	return deleteMaintenanceRequestWithClient(ctx, dynamicClient, args)
}

func deleteMaintenanceRequestWithClient(ctx context.Context, dynamicClient dynamic.Interface, args deleteMaintenanceRequestArgs) (*deleteMaintenanceRequestResult, error) {
	uid := types.UID(args.ExpectedUID)
	err := dynamicClient.Resource(DefaultMaintenanceRequestGVR().GroupVersionResource).Delete(ctx, args.Name, metaV1.DeleteOptions{
		Preconditions: &metaV1.Preconditions{
			UID:             &uid,
			ResourceVersion: &args.ExpectedResourceVersion,
		},
	})
	if k8serrors.IsConflict(err) {
		return nil, temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("MaintenanceRequest %q no longer matches the expected UID and resource version: %v", args.Name, err),
			nonRetryableErrorTypeCRIdentity, err)
	}
	if err != nil && !k8serrors.IsNotFound(err) {
		return nil, fmt.Errorf("couldn't delete MaintenanceRequest %q: %w", args.Name, err)
	}

	return &deleteMaintenanceRequestResult{Deleted: true}, nil
}
