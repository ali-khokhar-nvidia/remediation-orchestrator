// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runbooks

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
)

const hobbitsSnstObjectStorePrefix = "artifacts/runs/"

// SingleNodeValidationArgs represents arguments for comprehensive node validation
type SingleNodeValidationArgs struct {
	config            *ClusterConfig
	nodeID            NodeID
	failFast          bool
	performSnst       bool
	publishEUDResults bool
}

// SingleNodeValidationResult represents the result of single node validation
type SingleNodeValidationResult struct {
	Healthy     bool
	TestOutputs []*TestOutput
}

// preserveWfrunSkipSSHMount carries the execution option into an isolated test
// suite without enabling any additional tests. Version the change because the
// resulting wfrun command is part of workflow history.
func preserveWfrunSkipSSHMount(ctx workflow.Context, original, filtered *ClusterConfig) {
	if original.IsFeatureEnabled(FeatureFlagWfrunSkipSSHMount) &&
		workflow.GetVersion(ctx, "single-node-validation-skip-ssh-mount", workflow.DefaultVersion, 1) == 1 {
		filtered.FeatureFlags = append(filtered.FeatureFlags, FeatureFlagWfrunSkipSSHMount)
	}
}

// executeTestByFeatureFlag executes a test suite based on the feature flag name
func (m *Module) executeTestByFeatureFlag(ctx workflow.Context, featureFlag string, args *SingleNodeValidationArgs) (healthy bool, testOutputs []*TestOutput, err error) {
	switch featureFlag {
	case FeatureFlagHealthcheck:
		var result *TestSuiteHealthValidationResult
		result, err = m.testSuiteHealthValidationImpl(ctx, m, &TestSuiteHealthValidationArgs{
			config: args.config,
			nodeID: args.nodeID,
		})
		if err != nil {
			return false, nil, fmt.Errorf("failed to run testSuiteHealthValidation: %w", err)
		}
		return result.Healthy, result.TestOutputs, nil

	case FeatureFlagSnstEnabled:
		if !args.performSnst {
			return true, nil, nil
		}
		// snst_enabled acts as a gate for SNST infrastructure but runs no tests
		return true, nil, nil

	case FeatureFlagSnstNccl, FeatureFlagSnstNemotron, FeatureFlagSnstNcclLoopback:
		if !args.performSnst {
			return true, nil, nil
		}
		// Filter config to run only the specific SNST test while maintaining gate requirement
		filteredConfig := *args.config
		filteredConfig.FeatureFlags = []string{FeatureFlagSnstEnabled, featureFlag}
		preserveWfrunSkipSSHMount(ctx, args.config, &filteredConfig)

		var result *SnstValidationResult
		result, err = m.snstValidationImpl(ctx, m, &SnstValidationArgs{
			config:   &filteredConfig,
			nodeID:   args.nodeID,
			failFast: args.failFast,
		})
		if err != nil {
			return false, nil, fmt.Errorf("failed to run snstValidation: %w", err)
		}

		// Convert DetailedResults to TestOutputs
		snstTests := []string{
			SnstTestNcclLoopback,
			SnstTestNccl,
			SnstTestNemotron,
		}

		var testOutputs []*TestOutput
		for _, testName := range snstTests {
			if resultsReport, exists := result.DetailedResults[testName]; exists {
				jsonData, marshalErr := json.Marshal(resultsReport)
				if marshalErr != nil {
					return false, nil, fmt.Errorf("failed to marshal SNST results for %s: %w", testName, marshalErr)
				}
				testOutputs = append(testOutputs, &TestOutput{
					ResultType: TestOutputType(testName),
					Result:     jsonData,
				})
			}
		}

		return result.Healthy, testOutputs, nil

	case FeatureFlagNvssvt, FeatureFlagEud:
		// Create a filtered config with only the current feature flag
		// This ensures testSuiteGb200Impl only runs the specific test we want
		filteredConfig := *args.config
		filteredConfig.FeatureFlags = []string{featureFlag}
		if featureFlag == FeatureFlagNvssvt {
			preserveWfrunSkipSSHMount(ctx, args.config, &filteredConfig)
		}

		var result *TestSuiteGb200Result
		result, err = m.testSuiteGb200Impl(ctx, m, &TestSuiteGb200Args{
			config:            &filteredConfig,
			nodeID:            args.nodeID,
			failFast:          args.failFast,
			publishEUDResults: args.publishEUDResults,
		})
		var publicationErr *dcgmPublicationError
		completedButUnpublished := errors.As(err, &publicationErr) && publicationErr.result != nil && !temporal.IsCanceledError(err)
		if err != nil && !completedButUnpublished {
			return false, nil, fmt.Errorf("failed to run testSuiteGb200: %w", err)
		}

		// Apply cleanup delay after EUD test to prevent race conditions with subsequent tests.
		// The delay allows wfrun cleanup and GPU state stabilization to complete before
		// the next test begins, particularly important for tests that verify idle state.
		if featureFlag == FeatureFlagEud {
			// Use versioning for backward compatibility with replaying workflows
			version := workflow.GetVersion(ctx, "eud-cleanup-delay", workflow.DefaultVersion, 1)
			if version == 1 {
				cleanupDelay := args.config.GetEudCleanupWait()
				if cleanupDelay > 0 {
					workflow.GetLogger(ctx).Info("Applying EUD cleanup delay",
						"delay_seconds", cleanupDelay.Seconds())
					if sleepErr := workflow.Sleep(ctx, cleanupDelay); sleepErr != nil && completedButUnpublished {
						return false, nil, &dcgmPublicationError{cause: fmt.Errorf("wait for EUD stabilization: %w", sleepErr), result: publicationErr.result}
					}
				}
			}
		}

		if err != nil {
			return false, nil, fmt.Errorf("failed to publish completed EUD: %w", err)
		}
		return result.Healthy, result.TestOutputs, nil

	case FeatureFlagFieldDiags:
		var result *TestSuiteFieldDiagsResult
		result, err = m.testSuiteFieldDiagsImpl(ctx, m, &TestSuiteFieldDiagsArgs{
			config:   args.config,
			nodeID:   args.nodeID,
			failFast: args.failFast,
		})
		if err != nil {
			return false, nil, fmt.Errorf("failed to run testSuiteFieldDiags: %w", err)
		}
		return result.Healthy, nil, nil

	case FeatureFlagSnstSdl, FeatureFlagSnstLlmbPytorch, FeatureFlagSnstLlmbGrok, FeatureFlagSnstLlmbNemotron:
		if !args.performSnst {
			return true, nil, nil
		}
		spec := hobbitsSnstTestSpec{featureFlag: featureFlag, timeout: 1 * time.Hour}
		switch featureFlag {
		case FeatureFlagSnstSdl:
			durationSec := args.config.SdlTestDurationSeconds
			if durationSec <= 0 {
				durationSec = 60
			}
			spec.script = "hobbits/bit/tests/sdl/sdl_test.py"
			spec.extraArgs = fmt.Sprintf(" --test-duration %d --include-results", durationSec)
			spec.timeout = time.Duration(durationSec+600) * time.Second
			spec.testLabel = "SDL"
		case FeatureFlagSnstLlmbPytorch:
			spec.script, spec.testLabel = "hobbits/bit/tests/llmb_pytorch/llmb_pytorch_test.py", "LLMB PyTorch"
		case FeatureFlagSnstLlmbGrok:
			spec.script, spec.testLabel = "hobbits/bit/tests/llmb_grok/llmb_grok_test.py", "LLMB Grok"
		case FeatureFlagSnstLlmbNemotron:
			spec.script, spec.testLabel = m.snstLlmbNemotronScript, "LLMB Nemotron"
			if spec.script == "" {
				return false, nil, fmt.Errorf("SNST LLMB Nemotron script is not configured")
			}
			spec.extraArgs = " --bit-test-timeout 900"
		}
		return m.runHobbitsSnstTest(ctx, args, &spec)

	default:
		// Unknown feature flag - skip silently
		return true, nil, nil
	}
}

// hobbitsSnstTestSpec describes a single hobbits-based SNST test for runHobbitsSnstTest.
type hobbitsSnstTestSpec struct {
	featureFlag string
	script      string
	extraArgs   string
	timeout     time.Duration
	testLabel   string
}

// runHobbitsSnstTest runs a hobbits SNST test (SDL or LLMB) and returns healthy, testOutputs, err.
func (m *Module) runHobbitsSnstTest(ctx workflow.Context, args *SingleNodeValidationArgs, spec *hobbitsSnstTestSpec) (healthy bool, testOutputs []*TestOutput, err error) {
	targetNode, err := validateHobbitsSnstArgs(ctx, m, args, spec.featureFlag)
	if err != nil {
		return false, nil, err
	}
	presignedPostBase64, extraPrefix, err := createHobbitsPresignedPost(ctx, m, spec.featureFlag)
	if err != nil {
		return false, nil, fmt.Errorf("%s test: %w", spec.testLabel, err)
	}
	accountArg := ""
	if args.config.HobbitsSlurmAccount != "" {
		accountArg = " --slurm-account " + quoteSSHArgument(args.config.HobbitsSlurmAccount)
	}
	cmd := buildHobbitsTestCommand(args.config.HobbitsPath,
		fmt.Sprintf("python3 %s --target-node '%s'%s --ng-validator-presigned-post '%s' --ng-validator-extra-prefix '%s' --slurm-reservation '%s'%s",
			spec.script, targetNode.Hostname, spec.extraArgs, presignedPostBase64, extraPrefix, args.config.SnstSlurmReservation, accountArg))
	execResult, err := m.ssh.ExecuteCommand(ctx, command.ExecuteCommandArgs{
		NodeID:  args.config.ScontrolNodeID,
		Command: cmd,
		Timeout: spec.timeout,
	})
	if err != nil {
		return false, nil, fmt.Errorf("failed to run %s test on scontrol node: %w", spec.testLabel, err)
	}
	if raw := extractHobbitsTestResultJSON(execResult.Stdout); len(raw) > 0 {
		testOutputs = append(testOutputs, &TestOutput{
			ResultType: TestOutputType(spec.featureFlag),
			Result:     raw,
		})
		healthy = parseHobbitsTestResultPass(raw)
	} else {
		healthy = false
	}
	return healthy, testOutputs, nil
}

const (
	hobbitsTestBeginMarker = "----TESTBEGIN---"
	hobbitsTestEndMarker   = "----TESTEND---"
)

// extractHobbitsTestResultJSON returns the JSON blob between ----TESTBEGIN--- and ----TESTEND---
// in stdout from hobbits-based SNST tests.
func extractHobbitsTestResultJSON(stdout string) json.RawMessage {
	start := strings.Index(stdout, hobbitsTestBeginMarker)
	if start < 0 {
		return nil
	}
	start += len(hobbitsTestBeginMarker)
	rest := stdout[start:]
	firstNonSpace := strings.IndexFunc(rest, func(r rune) bool { return r != '\n' && r != ' ' && r != '\t' })
	if firstNonSpace < 0 {
		return nil
	}
	start += firstNonSpace
	end := strings.Index(stdout[start:], hobbitsTestEndMarker)
	if end < 0 {
		return nil
	}
	raw := strings.TrimSpace(stdout[start : start+end])
	if len(raw) == 0 {
		return nil
	}
	return json.RawMessage(raw)
}

// parseHobbitsTestResultPass unmarshals the common result shape { "result": "PASS" } and returns true if result == "PASS".
func parseHobbitsTestResultPass(raw json.RawMessage) bool {
	var payload struct {
		Result string `json:"result"`
	}
	if err := json.Unmarshal(raw, &payload); err != nil {
		return false
	}
	return payload.Result == "PASS"
}

// validateHobbitsSnstArgs checks config and modules required for any hobbits-based SNST test and returns the target node.
// All hobbits tests use --ng-validator-presigned-post, so objectstore is required.
func validateHobbitsSnstArgs(ctx workflow.Context, m *Module, args *SingleNodeValidationArgs, featureFlag string) (*noderegistry.DatacenterNode, error) {
	if args.config.ScontrolNodeID == "" {
		return nil, fmt.Errorf("%s enabled but no scontrol node given (scontrol_node_id must be set in cluster_config)", featureFlag)
	}
	if args.config.HobbitsPath == "" {
		return nil, fmt.Errorf("%s enabled but hobbits_path is not set in cluster_config (required for hobbits SNST test)", featureFlag)
	}
	if m.ssh == nil {
		return nil, fmt.Errorf("%s enabled but ssh module is not configured (required to run hobbits SNST test on scontrol node)", featureFlag)
	}
	if args.config.SnstSlurmReservation == "" {
		return nil, fmt.Errorf("%s enabled but no Slurm reservation given (snst_slurm_reservation must be set in cluster_config)", featureFlag)
	}
	if m.objectstore == nil {
		return nil, fmt.Errorf("%s enabled but objectstore module is not configured (required for presigned post)", featureFlag)
	}
	targetNode, err := m.nodeRegistry.GetNode(ctx, string(args.nodeID))
	if err != nil {
		return nil, fmt.Errorf("failed to get target node for hobbits SNST test: %w", err)
	}
	return targetNode, nil
}

// createHobbitsPresignedPost creates a presigned post for hobbits SNST test uploads and returns base64-encoded post JSON and extra prefix (workflow run ID + test name).
func createHobbitsPresignedPost(ctx workflow.Context, m *Module, testName string) (presignedPostBase64, extraPrefix string, err error) {
	presignDuration := 168 * time.Hour
	post, err := m.objectstore.CreateWritePresignedPost(ctx, hobbitsSnstObjectStorePrefix, presignDuration)
	if err != nil {
		return "", "", fmt.Errorf("failed to create presigned post: %w", err)
	}
	postJSON, err := json.Marshal(map[string]interface{}{"url": post.URL, "fields": post.Fields})
	if err != nil {
		return "", "", fmt.Errorf("failed to marshal presigned post: %w", err)
	}
	extraPrefix = workflow.GetInfo(ctx).WorkflowExecution.RunID
	if testName != "" {
		extraPrefix = extraPrefix + "/" + testName
	}
	return base64.StdEncoding.EncodeToString(postJSON), extraPrefix, nil
}

// buildHobbitsTestCommand returns a command that cd's to hobbitsPath, sources init-repo.sh, then runs cmd.
func buildHobbitsTestCommand(hobbitsPath, cmd string) string {
	return fmt.Sprintf("cd %s && source init-repo.sh && %s", hobbitsPath, cmd)
}

// singleNodeValidationImpl orchestrates comprehensive single node validation
// Tests execute in feature_flags order with support for duplicates and full test decoupling
func singleNodeValidationImpl(ctx workflow.Context, m *Module, args *SingleNodeValidationArgs) (*SingleNodeValidationResult, error) {
	healthy := true
	if args.publishEUDResults {
		eudCount := 0
		for _, flag := range args.config.FeatureFlags {
			if flag == FeatureFlagEud {
				eudCount++
			}
		}
		if eudCount > 1 {
			return nil, fmt.Errorf("publish_eud_results requires at most one eud feature per invocation")
		}
	}

	_, err := m.validateHostPresentImpl(ctx, m, &validateHostPresentArgs{
		config: args.config,
		nodeID: args.nodeID,
	})
	if err != nil {
		return nil, fmt.Errorf("node was not present for single node validation: %w", err)
	}

	fullTestOutputs := []*TestOutput{}
	var publicationErr *dcgmPublicationError
	var unavailableErr *dcgmResultUnavailableError

	// Execute tests in feature_flags array order
	for _, featureFlag := range args.config.FeatureFlags {
		testHealthy, testOutputs, err := m.executeTestByFeatureFlag(ctx, featureFlag, args)
		if err != nil {
			if errors.As(err, &unavailableErr) && temporal.IsCanceledError(err) {
				return nil, err
			}
			var reportErr *dcgmPublicationError
			if errors.As(err, &reportErr) {
				if temporal.IsCanceledError(err) {
					return nil, err
				}
				publicationErr = reportErr
				if reportErr.result != nil {
					body, marshalErr := marshalDCGMTestOutput(reportErr.result)
					if marshalErr != nil {
						return nil, fmt.Errorf("retain unpublished DCGM result: %w", marshalErr)
					}
					fullTestOutputs = append(fullTestOutputs, &TestOutput{ResultType: "eud", Result: body})
				}
			}
			// When failFast is false (e.g. SNST/screen test), run every test and do not return early on error
			if args.failFast {
				if publicationErr != nil || unavailableErr != nil {
					break
				}
				return nil, err
			}
			healthy = false
			if reportErr != nil && reportErr.result != nil {
				// Keep one diagnostic entry; the enclosing error carries the upload failure.
				continue
			}
			errPayload, marshalErr := json.Marshal(map[string]string{"error": err.Error()})
			if marshalErr != nil {
				// Fallback to plain error if marshaling fails
				errPayload = []byte(fmt.Sprintf(`{"error": "%s"}`, err.Error()))
			}
			fullTestOutputs = append([]*TestOutput{{
				ResultType: TestOutputType(featureFlag),
				Result:     errPayload,
			}}, fullTestOutputs...)
			continue
		}

		// Successfull results are appended. Failures are prepended under the assumption that the
		// results are more relevant to understanding the state of the node.
		if testHealthy {
			fullTestOutputs = append(fullTestOutputs, testOutputs...)
		} else if len(testOutputs) > 0 {
			fullTestOutputs = append([]*TestOutput{testOutputs[0]}, fullTestOutputs...)
		}

		// Handle test failure
		if !testHealthy {
			healthy = false

			if args.failFast {
				return &SingleNodeValidationResult{
					Healthy:     healthy,
					TestOutputs: fullTestOutputs,
				}, nil
			}
		}
	}

	// Diagnostic outcomes and other suites are retained, but artifact-only
	// consumers must not aggregate a partial set after execution or publication fails.
	if unavailableErr != nil {
		result := &SingleNodeValidationResult{Healthy: false, TestOutputs: fullTestOutputs}
		return result, temporal.NewNonRetryableApplicationError(
			"DCGM diagnostic result unavailable", "DCGMResultUnavailable", unavailableErr, result)
	}
	if publicationErr != nil {
		result := &SingleNodeValidationResult{Healthy: false, TestOutputs: fullTestOutputs}
		return result, temporal.NewNonRetryableApplicationError(
			"required DCGM result publication failed", "DCGMResultPublicationFailed", publicationErr, result)
	}
	return &SingleNodeValidationResult{
		Healthy:     healthy,
		TestOutputs: fullTestOutputs,
	}, nil
}
