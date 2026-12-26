// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptrt

import "go.temporal.io/sdk/workflow"

// Run says what a run of a script is for.
type Run struct {
	ClusterID    string
	DatacenterID string
}

// RunOf returns the run that ctx belongs to. It is empty outside a run.
func RunOf(ctx workflow.Context) Run {
	if ctx == nil { // from AllowOutsideWorkflow
		return Run{}
	}
	storage, ok := GetThreadLocalStorageFromContext(ctx)
	if !ok {
		return Run{}
	}
	return Run{ClusterID: storage.ClusterID, DatacenterID: storage.DatacenterID}
}
