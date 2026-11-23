// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package kubernetes

import (
	"fmt"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// nodeNamesForWatchedCR handles the NVSentinel request fields and uses spec.nodeName for other watched CRs.
func nodeNamesForWatchedCR(item *unstructured.Unstructured, gvr *GVR) ([]string, error) {
	path := []string{"spec", "nodeName"}
	switch gvr.GroupVersionResource {
	case schema.GroupVersionResource{Group: "nvsentinel.dgxc.nvidia.com", Version: "v1", Resource: "maintenancerequests"}:
		path = []string{"spec", "healthEvent", "nodeName"}
	case schema.GroupVersionResource{Group: "nvsentinel.nvidia.com", Version: "v1alpha1", Resource: "validationrequests"}:
		nodes, _, err := unstructured.NestedSlice(item.Object, "spec", "nodes")
		if err != nil {
			return nil, err
		}
		names := make([]string, 0, len(nodes))
		for i, node := range nodes {
			fields, ok := node.(map[string]any)
			if !ok {
				return nil, fmt.Errorf("spec.nodes[%d] must be an object", i)
			}
			name, _, err := unstructured.NestedString(fields, "name")
			if err != nil || name == "" {
				return nil, fmt.Errorf("spec.nodes[%d].name must be a nonempty string", i)
			}
			names = append(names, name)
		}
		return names, nil
	}
	name, found, err := unstructured.NestedString(item.Object, path...)
	if err != nil {
		return nil, err
	}
	if !found || name == "" {
		return nil, nil
	}
	return []string{name}, nil
}
