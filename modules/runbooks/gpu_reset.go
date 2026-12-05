// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runbooks

import (
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
)

const (
	gpuResetScriptVersion              = "runbooks-gpu-reset-script"
	gpuResetCommandTimeout             = 10 * time.Minute
	gpuResetCommandKillAfter           = 30 * time.Second
	gpuResetCancellationGracePeriod    = 5 * time.Minute
	gpuResetServiceStopWaitAttempts    = 60
	gpuResetServiceRestoreWaitAttempts = 90
	gpuResetServiceStatePollSeconds    = 1
	gpuResetCleanupCommandAttempts     = 3
	gpuResetMaxAdditionalServices      = 16
)

var gpuResetServiceOrder = []string{
	"nvidia-persistenced",
	"nvidia-fabricmanager",
	"nvidia-imex",
	"nvidia-dcgm",
	"dcgm",
	"cuda-dcgm",
	"nvsm",
	"nvsm-core",
	"nvsm-mqtt",
	"nvsm-api-gateway",
	"nvsm-notifier",
	"dcgm-exporter",
	"fleetintd",
	"slurmd",
	"cmd",
}

var gpuResetServiceNamePattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9:_.@-]*$`)

var legacyGPUResetBlockers = []string{
	"nvsm",
	"dcgm-exporter",
	"nvidia-dcgm",
	"nvidia-persistenced",
	"nvidia-fabricmanager",
	"nvidia-imex",
	"slurmd",
}

// GPUResetFailureCategory lets workflow callers choose a fallback without
// parsing command output or error text.
type GPUResetFailureCategory string

const (
	// GPUResetFailureUnknown keeps unclassified infrastructure failures within
	// the structured fallback contract.
	GPUResetFailureUnknown GPUResetFailureCategory = "unknown"
	// GPUResetFailurePrecondition tells callers to wait until node state can be
	// verified before retrying a disruptive operation.
	GPUResetFailurePrecondition GPUResetFailureCategory = "precondition_failed"
	// GPUResetFailureUnsafeActiveCompute prevents a fallback from disrupting
	// compute work that appeared after the reset was scheduled.
	GPUResetFailureUnsafeActiveCompute GPUResetFailureCategory = "unsafe_active_compute"
	// GPUResetFailureQuiesce directs recovery toward service or module cleanup
	// instead of another reset attempt.
	GPUResetFailureQuiesce GPUResetFailureCategory = "quiesce_failed"
	// GPUResetFailureUnsafeDeviceHolder distinguishes a safety refusal from a
	// reset command failure.
	GPUResetFailureUnsafeDeviceHolder GPUResetFailureCategory = "unsafe_device_holder"
	// GPUResetFailureReset lets callers record that preparation succeeded but
	// the provider reset command did not reset every GPU.
	GPUResetFailureReset GPUResetFailureCategory = "reset_failed"
	// GPUResetFailureTimeout separates an indeterminate reset outcome from an
	// explicit command rejection.
	GPUResetFailureTimeout GPUResetFailureCategory = "reset_timeout"
	// GPUResetFailureRestore warns callers that the node may require manual
	// recovery before another workflow can safely use it.
	GPUResetFailureRestore GPUResetFailureCategory = "restore_failed"
	// GPUResetFailureVerification preserves an inconclusive outcome when the
	// reset command completed but the expected GPUs could not be confirmed.
	GPUResetFailureVerification GPUResetFailureCategory = "verification_failed"
)

// GPUResetError preserves structured failure context for workflow history,
// fallback handling, and bounded operational diagnostics.
type GPUResetError struct {
	Category GPUResetFailureCategory
	NodeID   NodeID
	ExitCode int
	Details  string
	Cause    error
}

func (e *GPUResetError) Error() string {
	if e.Cause != nil {
		return fmt.Sprintf("GPU reset failed on node %s (%s): %v", e.NodeID, e.Category, e.Cause)
	}
	return fmt.Sprintf("GPU reset failed on node %s with exit code %d (%s): %s", e.NodeID, e.ExitCode, e.Category, e.Details)
}

func (e *GPUResetError) Unwrap() error {
	return e.Cause
}

// GPUResetArgs contains the arguments for the GPU reset runbook.
type GPUResetArgs struct {
	config             *ClusterConfig
	nodeID             NodeID
	additionalServices []string
}

type GPUResetResult struct{}

// GPUResetImpl resets every GPU only after confirming that the node has no
// compute applications or remaining GPU device holders. The remote script owns
// cleanup so modules and all originally active services are restored on every
// exit path.
func GPUResetImpl(ctx workflow.Context, m *Module, args *GPUResetArgs) (*GPUResetResult, error) {
	if workflow.GetVersion(ctx, gpuResetScriptVersion, workflow.DefaultVersion, 1) == workflow.DefaultVersion {
		return gpuResetLegacyImpl(ctx, m, args)
	}
	return gpuResetScriptImpl(ctx, m, args)
}

func gpuResetScriptImpl(ctx workflow.Context, m *Module, args *GPUResetArgs) (*GPUResetResult, error) {
	if args == nil || args.config == nil {
		return nil, fmt.Errorf("GPUResetImpl: args or config is nil")
	}
	if args.config.GPUsPerNode == "" {
		return nil, fmt.Errorf("GPUResetImpl: GPUsPerNode is empty")
	}

	expectedGPUCount, err := strconv.Atoi(args.config.GPUsPerNode)
	if err != nil || expectedGPUCount <= 0 {
		return nil, fmt.Errorf("invalid GPUsPerNode value %q", args.config.GPUsPerNode)
	}
	serviceCandidates, err := gpuResetServiceCandidates(args.additionalServices)
	if err != nil {
		return nil, err
	}

	result, err := m.command.ExecuteCommand(ctx, command.ExecuteCommandArgs{
		NodeID:                  string(args.nodeID),
		Command:                 "sudo",
		DisableUserTimeout:      true,
		CancellationGracePeriod: gpuResetCancellationGracePeriod,
		Args: []string{
			"bash",
			"-c",
			gpuResetScript(expectedGPUCount, serviceCandidates),
		},
	})
	if err != nil {
		return nil, &GPUResetError{Category: GPUResetFailureUnknown, NodeID: args.nodeID, Cause: err}
	}
	if result == nil {
		return nil, &GPUResetError{Category: GPUResetFailureUnknown, NodeID: args.nodeID, Cause: fmt.Errorf("command returned no result")}
	}
	if result.ExitCode != 0 {
		return nil, &GPUResetError{
			Category: gpuResetFailureCategory(result.ExitCode),
			NodeID:   args.nodeID,
			ExitCode: result.ExitCode,
			Details:  gpuResetCommandDetails(result.Stdout, result.Stderr),
		}
	}

	return &GPUResetResult{}, nil
}

// gpuResetLegacyImpl preserves replay compatibility for workflows that began
// before the reset was consolidated into one cleanup-owned remote script.
func gpuResetLegacyImpl(ctx workflow.Context, m *Module, args *GPUResetArgs) (*GPUResetResult, error) {
	if args == nil || args.config == nil {
		return nil, fmt.Errorf("GPUResetImpl: args or config is nil")
	}
	if args.config.GPUsPerNode == "" {
		return nil, fmt.Errorf("GPUResetImpl: GPUsPerNode is empty")
	}

	result, err := m.command.ExecuteCommand(ctx, command.ExecuteCommandArgs{
		NodeID:  string(args.nodeID),
		Command: "nvidia-smi -L 2>/dev/null | wc -l",
	})
	if err != nil {
		return nil, fmt.Errorf("failed to get GPU count on node %s: %w", args.nodeID, err)
	}

	gpuCount := 0
	gpuCountStr := strings.TrimSpace(result.Stdout)
	if gpuCountStr != "" {
		gpuCount, err = strconv.Atoi(gpuCountStr)
		if err != nil {
			return nil, fmt.Errorf("failed to parse GPU count from nvidia-smi output '%s': %w", gpuCountStr, err)
		}
	}

	gpusPerNode, err := strconv.Atoi(args.config.GPUsPerNode)
	if err != nil {
		return nil, fmt.Errorf("invalid GPUsPerNode value in config: %w", err)
	}
	if gpuCount != gpusPerNode {
		return nil, fmt.Errorf("GPU count mismatch: expected %d GPUs but found %d GPUs on node %s", gpusPerNode, gpuCount, args.nodeID)
	}

	_, err = m.command.ExecuteCommand(ctx, command.ExecuteCommandArgs{
		NodeID:  string(args.nodeID),
		Command: "sudo lsof /dev/nvidia* | systemctl",
	})
	if err != nil {
		return nil, fmt.Errorf("failed to check GPU processes on node %s: %w", args.nodeID, err)
	}

	blockers := append([]string{}, legacyGPUResetBlockers...)
	blockers = append(blockers, "cuda-dcgm")
	lockedServices, err := m.lockGPUServicesImpl(ctx, m, &lockGPUServicesArgs{
		nodeID:   args.nodeID,
		services: blockers,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to lock GPU services on node %s: %w", args.nodeID, err)
	}

	sleepErr := workflow.Sleep(ctx, 5*time.Second)
	if sleepErr != nil {
		return nil, fmt.Errorf("failed to wait for GPU processes to stop on node %s: %w", args.nodeID, sleepErr)
	}

	backoffSeconds := []int{1, 5, 25, 0}
	failedGPUCount := 0
	for _, backoff := range backoffSeconds {
		resetResult, resetErr := m.command.ExecuteCommand(ctx, command.ExecuteCommandArgs{
			NodeID:  string(args.nodeID),
			Command: "sudo",
			Args:    []string{"nvidia-smi", "--gpu-reset"},
		})
		if resetErr != nil {
			return nil, fmt.Errorf("failed to reset GPUs after retries: %w", resetErr)
		}

		successfulGPUCount := 0
		lines := strings.Split(resetResult.Stdout, "\n")
		for _, line := range lines {
			line = strings.TrimSpace(line)
			if strings.Contains(line, "was successfully reset.") {
				successfulGPUCount++
			}
		}
		failedGPUCount = gpuCount - successfulGPUCount

		driverNotLoadedCount := 0
		for _, line := range lines {
			if strings.Contains(line, "Driver Not Loaded") {
				driverNotLoadedCount++
			}
		}
		if driverNotLoadedCount > 0 {
			return nil, fmt.Errorf("GPU driver not loaded: %d out of %d GPUs have no driver on node %s", driverNotLoadedCount, gpuCount, args.nodeID)
		}

		if failedGPUCount > 0 {
			for _, line := range resetResult.Stdout {
				if strings.Contains(strings.ToLower(string(line)), "failed") ||
					strings.Contains(strings.ToLower(string(line)), "error") ||
					strings.Contains(strings.ToLower(string(line)), "in use by another client") {
					fmt.Printf("[GPU RESET] Warning on node %s: %s\n", args.nodeID, string(line))
				}
			}

			if backoff > 0 {
				sleepErr := workflow.Sleep(ctx, time.Duration(backoff)*time.Second)
				if sleepErr != nil {
					return nil, fmt.Errorf("failed to wait between GPU reset attempts on node %s: %w", args.nodeID, sleepErr)
				}
				continue
			}
		} else {
			break
		}
	}

	if failedGPUCount > 0 {
		return nil, fmt.Errorf("GPU reset failed after 4 attempts: %d out of %d GPUs failed to reset on node %s", failedGPUCount, gpuCount, args.nodeID)
	}

	driverResult, err := m.command.ExecuteCommand(ctx, command.ExecuteCommandArgs{
		NodeID:  string(args.nodeID),
		Command: "nvidia-smi",
	})
	if err != nil || driverResult.ExitCode != 0 {
		return nil, fmt.Errorf("driver not loaded after reset: %w", err)
	}

	if slices.Contains(lockedServices.lockedServices, "cuda-dcgm") {
		idx := slices.Index(lockedServices.lockedServices, "cuda-dcgm")
		lockedServices.lockedServices = slices.Delete(lockedServices.lockedServices, idx, idx+1)
	}

	_, err = m.unlockGPUServicesImpl(ctx, m, &unlockGPUServicesArgs{
		nodeID:   args.nodeID,
		services: lockedServices.lockedServices,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to unlock GPU services on node %s: %w", args.nodeID, err)
	}

	return &GPUResetResult{}, nil
}

func gpuResetFailureCategory(exitCode int) GPUResetFailureCategory {
	switch exitCode {
	case 2:
		return GPUResetFailurePrecondition
	case 3:
		return GPUResetFailureUnsafeActiveCompute
	case 4, 5, 8:
		return GPUResetFailureQuiesce
	case 6, 7:
		return GPUResetFailureUnsafeDeviceHolder
	case 9:
		return GPUResetFailureReset
	case 10:
		return GPUResetFailureRestore
	case 11:
		return GPUResetFailureVerification
	case 12:
		return GPUResetFailureTimeout
	default:
		return GPUResetFailureUnknown
	}
}

func gpuResetCommandDetails(stdout, stderr string) string {
	const maxDetailsLength = 4096
	details := strings.TrimSpace(strings.Join([]string{stdout, stderr}, "\n"))
	if len(details) <= maxDetailsLength {
		return details
	}
	return details[len(details)-maxDetailsLength:]
}

func gpuResetServiceCandidates(additionalServices []string) ([]string, error) {
	if len(additionalServices) > gpuResetMaxAdditionalServices {
		return nil, fmt.Errorf("GPU reset accepts at most %d additional services", gpuResetMaxAdditionalServices)
	}

	services := slices.Clone(gpuResetServiceOrder)
	for _, service := range additionalServices {
		if len(service) > 255 || !gpuResetServiceNamePattern.MatchString(service) {
			return nil, fmt.Errorf("invalid GPU reset service name %q", service)
		}
		if !slices.Contains(services, service) {
			services = append(services, service)
		}
	}
	return services, nil
}
