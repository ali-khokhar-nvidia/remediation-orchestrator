// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nebiussim

import (
	"encoding/json"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/nebius"
	compute "github.com/nebius/gosdk/proto/nebius/compute/v1"
)

type computeState struct {
	Instances []*compute.Instance
}

func NewComputeState() *computeState {
	data, err := staticFS.ReadFile("static/instances.json")
	if err != nil {
		panic("Failed to read instances.json: " + err.Error())
	}

	var instances []nebius.MnInstance
	err = json.Unmarshal(data, &instances)
	if err != nil {
		panic("Failed to unmarshal instances.json: " + err.Error())
	}

	return &computeState{
		Instances: nebius.UnwrapInstances(instances),
	}
}
