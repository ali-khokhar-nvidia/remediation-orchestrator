// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runbooks

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
	report "github.com/dsx-ai-factory/remediation-orchestrator/sdk/testreport"
)

// ResultsSchemaVersion preserves the report schema used by existing result consumers.
const ResultsSchemaVersion = "v1.5.0"

type DcgmValidationArgs struct {
	config         *ClusterConfig
	nodeID         NodeID
	screenTest     bool
	runLevel       int
	publishResults bool
}

type DcgmValidationResult struct {
	Results   *report.Report
	StartedAt time.Time
	Evidence  *DCGMExecutionEvidence
}

// DCGMExecutionEvidence retains bounded process metadata from the terminal
// attempt without copying complete diagnostic output into the public result.
type DCGMExecutionEvidence struct {
	ProcessExitCode int    `json:"process_exit_code"`
	StderrSummary   string `json:"stderr_summary,omitempty"`
}

const (
	dcgmTestName                  = "dcgmi"
	dcgmDirectSSHFeatureFlag      = "dcgm_validation_via_ssh"
	dcgmWfrunFeatureFlag          = "dcgm_validation_via_wfrun"
	dcgmFeatureFlagFallbackMetric = "maestro_runbooks_dcgm_feature_flag_fallback_total"
	dcgmExecutionGroupTimeout     = 179 * time.Minute
	dcgmExecutionAttempts         = 4
	dcgmExecutionRetryDelay       = 30 * time.Second
	dcgmStderrSummaryMaxBytes     = 4 * 1024
	dcgmRuntimePreflightTime      = time.Minute
)

type dcgmOuterRetryPolicy struct {
	TotalGroups     int
	InitialInterval time.Duration
	BackoffFactor   float64
}

func dcgmValidationImpl(ctx workflow.Context, m *Module, args *DcgmValidationArgs) (result *DcgmValidationResult, err error) {
	version := workflow.GetVersion(ctx, "runbooks-dcgm-direct-ssh", workflow.DefaultVersion, 4)
	if version == 3 && args.publishResults {
		// Version 3 histories returned every failure that was not a publication
		// failure as a missing result. Keep that error for their replay.
		defer func() {
			var publicationErr *dcgmPublicationError
			var unavailableErr *dcgmResultUnavailableError
			if err != nil && !errors.As(err, &publicationErr) && !errors.As(err, &unavailableErr) {
				err = &dcgmResultUnavailableError{cause: err}
			}
		}()
	}
	switch version {
	case workflow.DefaultVersion:
		return dcgmValidationLegacyImpl(ctx, m, args)
	case 1:
		// Retain the flag lookup because existing histories may have recorded
		// its activity before selecting either execution path.
		directSSHEnabled, err := m.featureFlags.IsEnabled(ctx, dcgmDirectSSHFeatureFlag)
		if err != nil {
			workflow.GetLogger(ctx).Warn(
				"Failed to check DCGM SSH feature flag; using legacy Wfrun",
				"feature_flag", dcgmDirectSSHFeatureFlag,
				"error", err,
			)
			workflow.GetMetricsHandler(ctx).Counter(dcgmFeatureFlagFallbackMetric).Inc(1)
			return dcgmValidationLegacyImpl(ctx, m, args)
		}
		if !directSSHEnabled {
			return dcgmValidationLegacyImpl(ctx, m, args)
		}
	case 2, 4:
	case 3:
		// Version 3 looked up the removed wfrun opt-in before it selected SSH.
		// Keep the lookup so that its histories replay, and ignore the value.
		_, err := m.featureFlags.IsEnabled(ctx, dcgmWfrunFeatureFlag)
		if temporal.IsCanceledError(err) {
			return nil, err
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
	default:
		return nil, fmt.Errorf("unsupported DCGM execution version %d", version)
	}
	if args.publishResults && workflow.GetVersion(ctx, "runbooks-dcgm-result-publication", workflow.DefaultVersion, 1) != workflow.DefaultVersion {
		return dcgmValidationWithPublicationImpl(ctx, m, args)
	}
	return dcgmValidationDirectSSHImpl(ctx, m, args)
}

func dcgmValidationLegacyImpl(ctx workflow.Context, m *Module, args *DcgmValidationArgs) (*DcgmValidationResult, error) {
	if args.config.DcgmImage == nil {
		return nil, fmt.Errorf("DCGM image configuration is required")
	}

	imagePath, err := args.config.DcgmImage.GetFullImagePath()
	if err != nil {
		return nil, fmt.Errorf("failed to get DCGM image path: %w", err)
	}

	// Set up environment variables
	envVars := make(map[string]string)
	if args.config.MellanoxVisibleDevices != "" {
		envVars["MELLANOX_VISIBLE_DEVICES"] = args.config.MellanoxVisibleDevices
	}

	// Build DCGMI parameters based on cloud provider configuration.
	var dcgmParams []string

	// Always disable nvbandwidth for all environments to prevent bandwidth test failures
	// on virtualized infrastructure
	dcgmParams = append(dcgmParams, "nvbandwidth.is_allowed=false")

	// Add EUD test restrictions if configured (typically for cloud/virtualized environments).
	// These restrictions exclude HSIO and other hardware-level tests that are not
	// supported in cloud VM environments.
	// Example restriction: "run_tests=compute,high_vf,memory,misc"
	if args.config.DCGMEUDRestrictions != "" {
		dcgmParams = append(dcgmParams, fmt.Sprintf("eud.passthrough_args='%s'", args.config.DCGMEUDRestrictions))
	}

	// Build the command with parameters
	paramString := ""
	if len(dcgmParams) > 0 {
		paramString = fmt.Sprintf(`-p "%s"`, strings.Join(dcgmParams, ";"))
	}
	command := fmt.Sprintf("PATH=/opt/bin/shims:$PATH; dcgmi diag -r %d %s -j -v > /logs/dcgmi.json; python3 /opt/dcgm_diag/dcgmdiag.py -v -r %d", args.runLevel, paramString, args.runLevel)

	wfrunOpts := WfrunOptions{
		Name:            "dcgm",
		Command:         command,
		Image:           fmt.Sprintf("docker://%s", imagePath),
		Timeout:         180 * time.Minute,
		EnvironmentVars: envVars,
	}

	// Execute the DCGM validation using wfrun
	wfrunResult, err := m.wfrunExecImpl(ctx, m, &wfrunExecArgs{
		nodeID:  args.nodeID,
		config:  args.config,
		options: wfrunOpts,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to execute DCGM validation: %w", err)
	}

	return &DcgmValidationResult{
		Results: wfrunResult.resultsReport,
	}, nil
}

func dcgmValidationDirectSSHImpl(ctx workflow.Context, m *Module, args *DcgmValidationArgs) (result *DcgmValidationResult, err error) {
	startedAt := workflow.Now(ctx)
	defer func() {
		recordDCGMExecutionMetrics(ctx, startedAt, result, err)
	}()
	if args.runLevel < 1 || args.runLevel > 4 {
		return nil, fmt.Errorf("DCGM run level must be between 1 and 4, got %d", args.runLevel)
	}
	if m.ssh == nil {
		return nil, fmt.Errorf("SSH module is required for DCGM validation")
	}
	if hostErr := validateDCGMRuntimeWithExecutor(ctx, m.ssh, args.nodeID); hostErr != nil {
		return nil, fmt.Errorf("validate host before DCGM validation: %w", hostErr)
	}

	policy, err := dcgmRetryPolicy(ctx, args.config)
	if err != nil {
		return nil, fmt.Errorf("load DCGM retry policy: %w", err)
	}
	// Parser results determine retry timers, so replay must keep the old
	// classification until a history records support for warning arrays.
	allowWarningArrays := workflow.GetVersion(ctx, "runbooks-dcgm-warning-arrays", workflow.DefaultVersion, 1) != workflow.DefaultVersion
	retryInterval := policy.InitialInterval
	var lastErr error
	for group := 0; group < policy.TotalGroups; group++ {
		groupDeadline := workflow.Now(ctx).Add(dcgmExecutionGroupTimeout)
		attempts := make([]report.Attempt, 0, dcgmExecutionAttempts)
		for attempt := 0; attempt < dcgmExecutionAttempts; attempt++ {
			remaining := groupDeadline.Sub(workflow.Now(ctx))
			if remaining <= 0 {
				lastErr = dcgmExecutionGroupTimeoutError()
				break
			}
			commandResult, executeErr := m.ssh.ExecuteCommand(ctx, dcgmExecuteCommandArgs(args, remaining))
			if executeErr != nil {
				recordDCGMAttemptMetric(ctx, "error", "transport", "ssh_error")
				if temporal.IsCanceledError(executeErr) {
					return nil, fmt.Errorf("DCGM SSH execution canceled: %w", executeErr)
				}
				lastErr = fmt.Errorf("execute DCGM diagnostic over SSH: %w", executeErr)
				break
			}
			if commandResult == nil {
				recordDCGMAttemptMetric(ctx, "error", "transport", "nil_result")
				lastErr = fmt.Errorf("execute DCGM diagnostic over SSH: nil result")
				break
			}
			parsed := parseDCGMDiagnosticOutputImpl(commandResult.Stdout, args.runLevel, allowWarningArrays)
			parsed.Schema = ResultsSchemaVersion
			recordDCGMAttemptMetric(ctx, dcgmMetricOutcome(parsed.Result), dcgmMetricCategory(parsed.Category), "none")
			attempts = append(attempts, report.Attempt{
				Attempt: attempt, Result: parsed.Result, Category: parsed.Category,
				Message: parsed.Message, Retryable: parsed.Retryable,
			})
			parsed.Attempts = attempts
			if parsed.Result == "PASS" || !parsed.Retryable || attempt == dcgmExecutionAttempts-1 {
				return &DcgmValidationResult{
					Results: report.NewReport(parsed), StartedAt: startedAt,
					Evidence: dcgmExecutionEvidence(commandResult),
				}, nil
			}
			remaining = groupDeadline.Sub(workflow.Now(ctx))
			if remaining <= 0 {
				lastErr = dcgmExecutionGroupTimeoutError()
				break
			}
			if remaining < dcgmExecutionRetryDelay {
				if sleepErr := workflow.Sleep(ctx, remaining); sleepErr != nil {
					return nil, fmt.Errorf("wait for DCGM execution group deadline: %w", sleepErr)
				}
				lastErr = dcgmExecutionGroupTimeoutError()
				break
			}
			if sleepErr := workflow.Sleep(ctx, dcgmExecutionRetryDelay); sleepErr != nil {
				return nil, fmt.Errorf("wait before retrying DCGM diagnostic: %w", sleepErr)
			}
		}

		if group == policy.TotalGroups-1 {
			break
		}
		if sleepErr := workflow.Sleep(ctx, retryInterval); sleepErr != nil {
			return nil, fmt.Errorf("wait before retrying DCGM SSH group: %w", sleepErr)
		}
		retryInterval = time.Duration(float64(retryInterval) * policy.BackoffFactor)
	}
	return nil, fmt.Errorf("DCGM SSH execution failed after %d groups: %w", policy.TotalGroups, lastErr)
}

func validateDCGMRuntimeWithExecutor(ctx workflow.Context, executor command.CommandExecutor, nodeID NodeID) error {
	result, err := executor.ExecuteCommand(ctx, dcgmRuntimePreflightCommandArgs(nodeID))
	if err != nil {
		return fmt.Errorf("DCGM runtime preflight: %w", err)
	}
	if result == nil {
		return fmt.Errorf("DCGM runtime preflight: nil command result")
	}
	if result.ExitCode != 0 {
		return fmt.Errorf(
			"DCGM runtime preflight: required timeout command exited with code %d: %s",
			result.ExitCode,
			boundedDCGMStderrSummary(result.Stderr),
		)
	}
	return nil
}

func dcgmRuntimePreflightCommandArgs(nodeID NodeID) command.ExecuteCommandArgs {
	return command.ExecuteCommandArgs{
		NodeID:  string(nodeID),
		Command: "timeout",
		Args:    []string{"--signal=TERM", "--kill-after=1s", "1s", "true"},
		Timeout: dcgmRuntimePreflightTime,
	}
}

func dcgmExecutionEvidence(commandResult *command.ExecuteCommandResult) *DCGMExecutionEvidence {
	return &DCGMExecutionEvidence{
		ProcessExitCode: commandResult.ExitCode,
		StderrSummary:   boundedDCGMStderrSummary(commandResult.Stderr),
	}
}

func boundedDCGMStderrSummary(stderr string) string {
	const marker = "... [truncated]"
	summary := strings.TrimSpace(strings.ToValidUTF8(stderr, ""))
	if len(summary) <= dcgmStderrSummaryMaxBytes {
		return summary
	}
	limit := dcgmStderrSummaryMaxBytes - len(marker)
	for limit > 0 && !utf8.RuneStart(summary[limit]) {
		limit--
	}
	return summary[:limit] + marker
}

func recordDCGMExecutionMetrics(
	ctx workflow.Context,
	startedAt time.Time,
	result *DcgmValidationResult,
	executionErr error,
) {
	outcome := "error"
	category := "other"
	failureReason := "execution_error"
	if result != nil && result.Results != nil {
		outcome = dcgmMetricOutcome(result.Results.Result)
		category = dcgmMetricCategory(result.Results.Category)
		failureReason = "none"
	} else if temporal.IsCanceledError(executionErr) {
		failureReason = "canceled"
	} else if temporal.IsTimeoutError(executionErr) {
		failureReason = "timeout"
	}
	handler := workflow.GetMetricsHandler(ctx).WithTags(map[string]string{
		"outcome": outcome, "category": category, "failure_reason": failureReason,
	})
	handler.Counter("maestro_runbooks_dcgm_execution_total").Inc(1)
	handler.Timer("maestro_runbooks_dcgm_duration_seconds").Record(workflow.Now(ctx).Sub(startedAt))
}

func recordDCGMAttemptMetric(ctx workflow.Context, outcome, category, failureReason string) {
	workflow.GetMetricsHandler(ctx).WithTags(map[string]string{
		"outcome": outcome, "category": category, "failure_reason": failureReason,
	}).Counter("maestro_runbooks_dcgm_attempt_total").Inc(1)
}

func dcgmMetricOutcome(result string) string {
	if result == "PASS" {
		return "pass"
	}
	return "fail"
}

func dcgmMetricCategory(category string) string {
	switch {
	case category == "EUD":
		return "eud"
	case strings.HasPrefix(category, "INFRA_"):
		return "infra"
	default:
		return "other"
	}
}

func dcgmExecutionGroupTimeoutError() error {
	return temporal.NewTimeoutError(
		enumspb.TIMEOUT_TYPE_START_TO_CLOSE,
		errors.New("DCGM execution group deadline exceeded"),
	)
}

func dcgmRetryPolicy(ctx workflow.Context, config *ClusterConfig) (dcgmOuterRetryPolicy, error) {
	var policy dcgmOuterRetryPolicy
	encoded := workflow.SideEffect(ctx, func(workflow.Context) any {
		return dcgmOuterRetryPolicy{
			TotalGroups:     config.GetWfrunRetryMaxAttempts(),
			InitialInterval: config.GetWfrunRetryInitialDelay(),
			BackoffFactor:   config.GetWfrunRetryBackoffFactor(),
		}
	})
	if err := encoded.Get(&policy); err != nil {
		return dcgmOuterRetryPolicy{}, fmt.Errorf("snapshot DCGM retry policy: %w", err)
	}
	return policy, nil
}

// dcgmDiagnosticCommandArgs keeps persisted test identity independent of the
// host watchdog while sharing the arguments used for execution. The node gets
// the -p parameter as is; the stored record passes it shell-quoted.
func dcgmDiagnosticCommandArgs(args *DcgmValidationArgs, parameter string) []string {
	return []string{dcgmTestName, "diag", "-r", strconv.Itoa(args.runLevel), "-p", parameter, "-j", "-v"}
}

func dcgmDiagnosticParameter(args *DcgmValidationArgs) string {
	parameter := "nvbandwidth.is_allowed=false"
	if args.config.DCGMEUDRestrictions != "" {
		parameter += ";eud.passthrough_args='" + args.config.DCGMEUDRestrictions + "'"
	}
	return parameter
}

func dcgmExecuteCommandArgs(args *DcgmValidationArgs, timeout time.Duration) command.ExecuteCommandArgs {
	environment := map[string]string{}
	if args.config.MellanoxVisibleDevices != "" {
		environment["MELLANOX_VISIBLE_DEVICES"] = args.config.MellanoxVisibleDevices
	}
	timeoutSeconds := int64(timeout / time.Second)
	if timeout%time.Second != 0 {
		timeoutSeconds++
	}
	if timeoutSeconds < 1 {
		timeoutSeconds = 1
	}
	return command.ExecuteCommandArgs{
		NodeID:  string(args.nodeID),
		Command: "timeout",
		Args: append([]string{
			"--signal=TERM", "--kill-after=30s", strconv.FormatInt(timeoutSeconds, 10) + "s",
		}, dcgmDiagnosticCommandArgs(args, dcgmDiagnosticParameter(args))...),
		Environment: environment,
		Timeout:     timeout,
	}
}
