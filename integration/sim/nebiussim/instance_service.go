// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nebiussim

import (
	"context"

	compute "github.com/nebius/gosdk/proto/nebius/compute/v1"
)

// InstanceServiceServer handles the gRPC server functionality for the compute instance service
type InstanceServiceServer struct {
	state *computeState
	compute.UnimplementedInstanceServiceServer
}

// NewInstanceServiceServer creates a new instance service server with test data
func NewInstanceServiceServer(state *computeState) *InstanceServiceServer {
	return &InstanceServiceServer{
		state: state,
	}
}

// List implements the ListInstances endpoint
func (s *InstanceServiceServer) List(context.Context, *compute.ListInstancesRequest) (*compute.ListInstancesResponse, error) {
	// Optionally filter by req.ParentId if desired
	return &compute.ListInstancesResponse{
		Items: s.state.Instances,
	}, nil
}
