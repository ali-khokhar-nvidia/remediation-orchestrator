// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package kubernetes

import (
	"encoding/json"

	nvsprotos "github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"google.golang.org/protobuf/encoding/protojson"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

const (
	// Condition types from ADR-040; must match datamodels.Condition.type in external_remediation.proto.
	extRROwnershipReleasedCondition   = "NVSentinelOwnershipReleased"
	extRRRemediationCompleteCondition = "ExternalRemediationComplete"

	// CRD identity from external_remediation.proto CRD annotation.
	defaultExtRRGroup    = "nvsentinel.dgxc.nvidia.com"
	defaultExtRRVersion  = "v1"
	defaultExtRRResource = "externalremediationrequests"
)

// DefaultExternalRemediationGVR returns the GVR for NVSentinel ExternalRemediationRequest CRs.
func DefaultExternalRemediationGVR() *GVR {
	return &GVR{
		GroupVersionResource: schema.GroupVersionResource{
			Group:    defaultExtRRGroup,
			Version:  defaultExtRRVersion,
			Resource: defaultExtRRResource,
		},
	}
}

func parseExtRR(obj map[string]any) (*nvsprotos.ExternalRemediationRequest, error) {
	payload := map[string]any{}
	if spec, ok, _ := unstructured.NestedMap(obj, "spec"); ok {
		payload["spec"] = spec
	}
	if status, ok, _ := unstructured.NestedMap(obj, "status"); ok {
		payload["status"] = status
	}

	data, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}

	var extrr nvsprotos.ExternalRemediationRequest
	if err := protojson.Unmarshal(data, &extrr); err != nil {
		return nil, err
	}

	return &extrr, nil
}

func extRRConditionStatus(extrr *nvsprotos.ExternalRemediationRequest, condType string) (string, bool) {
	if extrr == nil || extrr.GetStatus() == nil {
		return "", false
	}

	for _, c := range extrr.GetStatus().GetConditions() {
		if c.GetType() == condType {
			return c.GetStatus(), true
		}
	}

	return "", false
}

func isPendingExtRR(extrr *nvsprotos.ExternalRemediationRequest) bool {
	if extrr.GetStatus().GetCompletionTime() != nil {
		return false
	}

	ownership, ok := extRRConditionStatus(extrr, extRROwnershipReleasedCondition)
	if !ok || ownership != "True" {
		return false
	}

	complete, ok := extRRConditionStatus(extrr, extRRRemediationCompleteCondition)
	if ok && complete != "Unknown" {
		return false
	}

	return true
}

func extRRNodeName(extrr *nvsprotos.ExternalRemediationRequest) (string, bool) {
	if extrr == nil || extrr.GetSpec() == nil || extrr.GetSpec().GetHealthEvent() == nil {
		return "", false
	}

	nodeName := extrr.GetSpec().GetHealthEvent().GetNodeName()
	if nodeName == "" {
		return "", false
	}

	return nodeName, true
}

func healthEventToMap(he *nvsprotos.HealthEvent) (map[string]any, bool) {
	if he == nil {
		return nil, false
	}

	data, err := protojson.Marshal(he)
	if err != nil {
		return nil, false
	}

	var m map[string]any
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, false
	}

	if len(m) == 0 {
		return nil, false
	}

	return m, true
}
