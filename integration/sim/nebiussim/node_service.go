// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nebiussim

import (
	"context"
	"fmt"

	compute "github.com/nebius/gosdk/proto/nebius/compute/v1"
)

// NodeServiceServer handles the gRPC server functionality for the compute node service
type NodeServiceServer struct {
	state *computeState
	compute.UnimplementedNodeServiceServer
}

// NewNodeServiceServer creates a new node service server with test data
func NewNodeServiceServer(state *computeState) *NodeServiceServer {
	return &NodeServiceServer{
		state: state,
	}
}

func (n *NodeServiceServer) SetUnhealthy(ctx context.Context, request *compute.NodeSetUnhealthyRequest) (*compute.NodeSetUnhealthyResponse, error) {
	var instance *compute.Instance

	for _, inst := range n.state.Instances {
		if inst.Metadata.Id == request.InstanceId {
			instance = inst
			break
		}
	}

	if instance == nil {
		return nil, fmt.Errorf("instance %s not found", request.InstanceId)
	}

	instance.Status.MaintenanceEventId = "simulated-unhealthy"

	return nil, fmt.Errorf("method SetUnhealthy not implemented")
}
