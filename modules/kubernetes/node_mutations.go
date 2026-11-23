// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package kubernetes

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	coreV1 "k8s.io/api/core/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metaV1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
)

const nonRetryableErrorTypeNodeMutation = "KubernetesNodeMutationError"

type (
	setNodeStatusConditionArgs struct {
		ClusterName   string                   `json:"cluster_name"`
		NodeName      string                   `json:"node_name"`
		ConditionType coreV1.NodeConditionType `json:"condition_type"`
		Status        coreV1.ConditionStatus   `json:"status"`
		Reason        string                   `json:"reason"`
		Message       string                   `json:"message"`
	}
	setNodeStatusConditionResult struct {
		Success bool `json:"success"`
	}
	removeNodeStatusConditionArgs struct {
		ClusterName   string                   `json:"cluster_name"`
		NodeName      string                   `json:"node_name"`
		ConditionType coreV1.NodeConditionType `json:"condition_type"`
	}
	removeNodeStatusConditionResult struct {
		Success bool `json:"success"`
	}
	setNodeLabelArgs struct {
		ClusterName   string  `json:"cluster_name"`
		NodeName      string  `json:"node_name"`
		Key           string  `json:"key"`
		Value         string  `json:"value"`
		ExpectedUID   string  `json:"expected_uid,omitempty"`
		ExpectedValue *string `json:"expected_value,omitempty"`
	}
	setNodeLabelResult struct {
		Success bool `json:"success"`
	}
	removeNodeLabelArgs struct {
		ClusterName string `json:"cluster_name"`
		NodeName    string `json:"node_name"`
		Key         string `json:"key"`
	}
	removeNodeLabelResult struct {
		Success bool `json:"success"`
	}
	nodeConditionStrategicMergePatch struct {
		Patch              string                   `json:"$patch,omitempty"`
		Type               coreV1.NodeConditionType `json:"type"`
		Status             *coreV1.ConditionStatus  `json:"status,omitempty"`
		LastHeartbeatTime  *metaV1.Time             `json:"lastHeartbeatTime,omitempty"`
		LastTransitionTime *metaV1.Time             `json:"lastTransitionTime,omitempty"`
		Reason             *string                  `json:"reason,omitempty"`
		Message            *string                  `json:"message,omitempty"`
	}
)

func (a *Activities) setNodeStatusCondition(ctx context.Context, args setNodeStatusConditionArgs) (*setNodeStatusConditionResult, error) {
	if args.NodeName == "" {
		return nil, invalidNodeMutationArgsError("node name is required")
	}
	if args.ConditionType == "" {
		return nil, invalidNodeMutationArgsError("condition type is required")
	}
	switch args.Status {
	case coreV1.ConditionTrue, coreV1.ConditionFalse, coreV1.ConditionUnknown:
	default:
		return nil, invalidNodeMutationArgsError(fmt.Sprintf("invalid condition status %q", args.Status))
	}

	clientset, err := a.ClientsetForContext(args.ClusterName)
	if err != nil {
		return nil, fmt.Errorf("couldn't get clientset: %w", err)
	}
	nodes := clientset.CoreV1().Nodes()

	err = retry.RetryOnConflict(retry.DefaultRetry, func() error {
		node, getErr := nodes.Get(ctx, args.NodeName, metaV1.GetOptions{})
		if getErr != nil {
			return getErr
		}

		now := metaV1.Now()
		transitionTime := now
		for _, condition := range node.Status.Conditions {
			if condition.Type == args.ConditionType && condition.Status == args.Status {
				transitionTime = condition.LastTransitionTime
				break
			}
		}

		patch, marshalErr := json.Marshal(map[string]any{
			"metadata": map[string]string{"resourceVersion": node.ResourceVersion},
			"status": map[string]any{"conditions": []nodeConditionStrategicMergePatch{{
				Type:               args.ConditionType,
				Status:             &args.Status,
				LastHeartbeatTime:  &now,
				LastTransitionTime: &transitionTime,
				Reason:             &args.Reason,
				Message:            &args.Message,
			}}},
		})
		if marshalErr != nil {
			return fmt.Errorf("couldn't marshal node condition patch: %w", marshalErr)
		}

		_, patchErr := nodes.Patch(ctx, args.NodeName, types.StrategicMergePatchType, patch, metaV1.PatchOptions{}, "status")
		return patchErr
	})
	if err != nil {
		return nil, wrapNodeMutationError(err, "couldn't set condition %q on node %q", args.ConditionType, args.NodeName)
	}

	return &setNodeStatusConditionResult{Success: true}, nil
}

func (a *Activities) removeNodeStatusCondition(ctx context.Context, args removeNodeStatusConditionArgs) (*removeNodeStatusConditionResult, error) {
	if args.NodeName == "" {
		return nil, invalidNodeMutationArgsError("node name is required")
	}
	if args.ConditionType == "" {
		return nil, invalidNodeMutationArgsError("condition type is required")
	}

	clientset, err := a.ClientsetForContext(args.ClusterName)
	if err != nil {
		return nil, fmt.Errorf("couldn't get clientset: %w", err)
	}
	nodes := clientset.CoreV1().Nodes()

	patch, err := json.Marshal(map[string]any{
		"status": map[string]any{"conditions": []nodeConditionStrategicMergePatch{{
			Patch: "delete",
			Type:  args.ConditionType,
		}}},
	})
	if err != nil {
		return nil, fmt.Errorf("couldn't marshal node condition patch: %w", err)
	}
	_, err = nodes.Patch(ctx, args.NodeName, types.StrategicMergePatchType, patch, metaV1.PatchOptions{}, "status")
	if err != nil {
		return nil, wrapNodeMutationError(err, "couldn't remove condition %q from node %q", args.ConditionType, args.NodeName)
	}

	return &removeNodeStatusConditionResult{Success: true}, nil
}

func (a *Activities) setNodeLabel(ctx context.Context, args setNodeLabelArgs) (*setNodeLabelResult, error) {
	if args.NodeName == "" {
		return nil, invalidNodeMutationArgsError("node name is required")
	}
	if args.Key == "" {
		return nil, invalidNodeMutationArgsError("label key is required")
	}
	if (args.ExpectedUID == "") != (args.ExpectedValue == nil) {
		return nil, invalidNodeMutationArgsError("expected_uid and expected_value must be supplied together")
	}

	clientset, err := a.ClientsetForContext(args.ClusterName)
	if err != nil {
		return nil, fmt.Errorf("couldn't get clientset: %w", err)
	}
	nodes := clientset.CoreV1().Nodes()

	var patch []byte
	patchType := types.StrategicMergePatchType
	if args.ExpectedValue != nil {
		// An earlier attempt may have applied the patch before losing its response.
		if activity.IsActivity(ctx) && activity.GetInfo(ctx).Attempt > 1 {
			node, readErr := nodes.Get(ctx, args.NodeName, metaV1.GetOptions{})
			if readErr != nil {
				return nil, wrapNodeMutationError(readErr, "couldn't verify label %q on node %q after retry", args.Key, args.NodeName)
			}
			if value, present := node.Labels[args.Key]; string(node.UID) == args.ExpectedUID && present && value == args.Value {
				return &setNodeLabelResult{Success: true}, nil
			}
		}
		patchType = types.JSONPatchType
		labelPath := "/metadata/labels/" + strings.NewReplacer("~", "~0", "/", "~1").Replace(args.Key)
		// An API-side test prevents the write if the node or label changes after the caller inspects it.
		patch, err = json.Marshal([]map[string]string{
			{"op": "test", "path": "/metadata/uid", "value": args.ExpectedUID},
			{"op": "test", "path": labelPath, "value": *args.ExpectedValue},
			{"op": "replace", "path": labelPath, "value": args.Value},
		})
	} else {
		patch, err = json.Marshal(map[string]any{
			"metadata": map[string]any{"labels": map[string]string{args.Key: args.Value}},
		})
	}
	if err != nil {
		return nil, fmt.Errorf("couldn't marshal node label patch: %w", err)
	}
	_, err = nodes.Patch(ctx, args.NodeName, patchType, patch, metaV1.PatchOptions{})
	if err != nil {
		return nil, wrapNodeMutationError(err, "couldn't set label %q on node %q", args.Key, args.NodeName)
	}

	return &setNodeLabelResult{Success: true}, nil
}

func (a *Activities) removeNodeLabel(ctx context.Context, args removeNodeLabelArgs) (*removeNodeLabelResult, error) {
	if args.NodeName == "" {
		return nil, invalidNodeMutationArgsError("node name is required")
	}
	if args.Key == "" {
		return nil, invalidNodeMutationArgsError("label key is required")
	}

	clientset, err := a.ClientsetForContext(args.ClusterName)
	if err != nil {
		return nil, fmt.Errorf("couldn't get clientset: %w", err)
	}
	nodes := clientset.CoreV1().Nodes()

	patch, err := json.Marshal(map[string]any{
		"metadata": map[string]any{"labels": map[string]any{args.Key: nil}},
	})
	if err != nil {
		return nil, fmt.Errorf("couldn't marshal node label patch: %w", err)
	}
	_, err = nodes.Patch(ctx, args.NodeName, types.StrategicMergePatchType, patch, metaV1.PatchOptions{})
	if err != nil {
		return nil, wrapNodeMutationError(err, "couldn't remove label %q from node %q", args.Key, args.NodeName)
	}

	return &removeNodeLabelResult{Success: true}, nil
}

func invalidNodeMutationArgsError(message string) error {
	return temporal.NewNonRetryableApplicationError(message, nonRetryableErrorTypeInvalidArgs, nil)
}

func wrapNodeMutationError(err error, format string, args ...any) error {
	message := fmt.Sprintf(format, args...)
	if k8serrors.IsInvalid(err) || k8serrors.IsBadRequest(err) || k8serrors.IsForbidden(err) || k8serrors.IsNotFound(err) {
		return temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("%s: %v", message, err),
			nonRetryableErrorTypeNodeMutation,
			err,
		)
	}
	return fmt.Errorf("%s: %w", message, err)
}
