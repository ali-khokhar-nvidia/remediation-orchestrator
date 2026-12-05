// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runbooks

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
)

type prepareTestRunnerArgs struct {
	config *ClusterConfig
	nodeID NodeID
}

type prepareTestRunnerResult struct {
	WfrunLocation string
}

var errWfrunVersion = fmt.Errorf("wfrun exists, but version could not be verified")

func isValidWfrun(ctx workflow.Context, runbookModule *Module, nodeID NodeID, wfrunPath string, expectedVersion string) (bool, error) {
	result, err := runbookModule.command.ExecuteCommand(ctx, command.ExecuteCommandArgs{
		NodeID:  string(nodeID),
		Command: `run() { "$1" version; }; run`,
		Args:    []string{wfrunPath},
	})
	if err != nil {
		return false, fmt.Errorf("failed to check if wfrun at %s is valid: %w", wfrunPath, err)
	}
	if result.ExitCode != 0 {
		return false, nil
	}
	v := struct {
		Version string `json:"version"`
	}{}
	if err := json.Unmarshal([]byte(result.Stdout), &v); err != nil {
		// handle old event types where stdout is empty, and we checked for output of wfrun exec --help in stderr
		if result.Stdout == "" && strings.Contains(result.Stderr, "DESCRIPTION") {
			return true, errWfrunVersion
		}
		// handle old wfrun versions that output JSON to stderr instead of stdout
		if result.Stdout == "" && strings.Contains(result.Stderr, "\"version\":") {
			if stderrErr := json.Unmarshal([]byte(result.Stderr), &v); stderrErr != nil {
				return false, fmt.Errorf("Unmarshaling stderr (legacy): '%s': %w", result.Stderr, stderrErr)
			}
			// Successfully parsed JSON from stderr, check if version matches
			return v.Version == expectedVersion, nil
		}
		return false, fmt.Errorf("Unmarshaling stdout: '%s': %w", result.Stdout, err)
	}
	return v.Version == expectedVersion, nil
}

func downloadAndInstallWfrun(
	ctx workflow.Context,
	runbookModule *Module,
	nodeID NodeID,
	wfrunTempLocation string,
	wfrunLocation string,
	wfrunName string,
	wfrunVersion string,
) error {
	if runbookModule.wfrunResourceBaseURL == "" {
		return fmt.Errorf("wfrun resource base URL is not configured")
	}
	const nvcrToken = "{secret:RUNBOOKS_NVCR_TOKEN}"

	// Use versioning to maintain determinism for existing workflows
	version := workflow.GetVersion(ctx, "atomic-download-wfrun", workflow.DefaultVersion, 1)

	var result *command.ExecuteCommandResult
	var err error

	// Determine whether to use atomic download approach
	retryTogether := false
	if version == 1 {
		// Version 1: Check feature flag to decide which implementation to use
		// By default (flag disabled), uses the two-command approach (v1 behavior)
		retryTogether, err = runbookModule.featureFlags.IsEnabled(ctx, "wfrun_retry_together")
		if err != nil {
			return fmt.Errorf("failed to check wfrun_retry_together feature flag: %w", err)
		}
	}

	if retryTogether {
		// Atomic behavior: Get the signed URL and download in separate activities
		// This allows us to inspect the NGC response and provide better error messages
		// Both activities are retried together as a single unit

		// Parse the JSON response from NGC
		type ngcResponse struct {
			RequestStatus struct {
				StatusCode        string `json:"statusCode"`
				StatusDescription string `json:"statusDescription"`
				RequestID         string `json:"requestId"`
			} `json:"requestStatus"`
			URLs []string `json:"urls"`
		}

		// Retry both activities together
		var wfrunSignedURL string
		var wfRunDownloadError error
		for range 3 {
			if wfRunDownloadError != nil {
				workflow.Sleep(ctx, 10*time.Second)
			}
			// Activity 1: Get the signed URL from NGC (without jq processing)
			urlResult, urlErr := runbookModule.command.ExecuteCommand(ctx, command.ExecuteCommandArgs{
				NodeID:  string(nodeID),
				Command: `curl -s -H "Authorization: Bearer $NVCR_TOKEN" -H "Content-Type: application/json"`,
				Args:    []string{fmt.Sprintf("%s/%s/%s/files", runbookModule.wfrunResourceBaseURL, wfrunName, wfrunVersion)},
				Environment: map[string]string{
					"NVCR_TOKEN": nvcrToken,
				},
			})

			if urlErr != nil {
				wfRunDownloadError = fmt.Errorf("failed to get signed URL for wfrun: %w", urlErr)
				continue
			}

			if urlResult.ExitCode != 0 {
				wfRunDownloadError = fmt.Errorf("failed to get signed URL for wfrun: exit code %d, stderr: %s", urlResult.ExitCode, urlResult.Stderr)
				continue
			}

			// Parse the JSON response
			var ngcResp ngcResponse
			if parseErr := json.Unmarshal([]byte(urlResult.Stdout), &ngcResp); parseErr != nil {
				wfRunDownloadError = fmt.Errorf("failed to parse NGC response: %w (response: %s)", parseErr, urlResult.Stdout)
				continue
			}

			// Check for NGC API errors
			if ngcResp.RequestStatus.StatusCode != "SUCCESS" {
				wfRunDownloadError = fmt.Errorf("NGC API error: %s - %s (requestId: %s)",
					ngcResp.RequestStatus.StatusCode,
					ngcResp.RequestStatus.StatusDescription,
					ngcResp.RequestStatus.RequestID)
				continue
			}

			// Validate we have a URL
			if len(ngcResp.URLs) == 0 {
				wfRunDownloadError = fmt.Errorf("NGC response contains no download URLs (response: %s)", urlResult.Stdout)
				continue
			}

			wfrunSignedURL = ngcResp.URLs[0]
			if wfrunSignedURL == "" {
				wfRunDownloadError = fmt.Errorf("NGC response contains empty download URL")
				continue
			}

			// Activity 2: Download the wfrun binary using the signed URL
			var downloadErr error
			result, downloadErr = runbookModule.command.ExecuteCommand(ctx, command.ExecuteCommandArgs{
				NodeID:  string(nodeID),
				Command: "curl -f -v -s --retry-all-errors --retry-max-time 600 --retry-delay 15 --retry 32 -o",
				Args:    []string{wfrunTempLocation, wfrunSignedURL},
				Timeout: 700 * time.Second,
			})

			if downloadErr != nil {
				wfRunDownloadError = fmt.Errorf("failed to download wfrun from %s: %w", wfrunSignedURL, downloadErr)
				continue
			}

			if result.ExitCode != 0 {
				wfRunDownloadError = fmt.Errorf("unable to download wfrun: exit code %d, stderr: %s", result.ExitCode, result.Stderr)
				continue
			}

			// Both activities succeeded - clear error and break
			wfRunDownloadError = nil
			break
		}

		if wfRunDownloadError != nil {
			return fmt.Errorf("retry exhausted: %w", wfRunDownloadError)
		}
	} else {
		// Two-command behavior: Separate commands for getting URL and downloading
		// This is the default behavior and what existing workflows use
		var urlResult *command.ExecuteCommandResult
		urlResult, err = runbookModule.command.ExecuteCommand(ctx, command.ExecuteCommandArgs{
			NodeID:  string(nodeID),
			Command: `run() { curl -H "Authorization: Bearer $NVCR_TOKEN" -H "Content-Type: application/json" "$1" | jq -r '.urls[0]'; }; run`,
			Args:    []string{fmt.Sprintf("%s/%s/%s/files", runbookModule.wfrunResourceBaseURL, wfrunName, wfrunVersion)},
			Environment: map[string]string{
				"NVCR_TOKEN": nvcrToken,
			},
		})
		if err != nil {
			return fmt.Errorf("failed to get signed URL for wfrun: %w", err)
		}
		if urlResult.ExitCode != 0 {
			return fmt.Errorf("failed to get signed URL for wfrun: exit code %d", urlResult.ExitCode)
		}
		if urlResult.Stdout == "" {
			return fmt.Errorf("failed to get signed URL for wfrun: stdout is empty")
		}
		wfrunSignedURL := strings.TrimSpace(urlResult.Stdout)

		// Download the runner, and ensure something executable arrived.
		result, err = runbookModule.command.ExecuteCommand(ctx, command.ExecuteCommandArgs{
			NodeID:  string(nodeID),
			Command: "curl -v -s --retry-all-errors --retry-max-time 600 --retry-delay 15 --retry 32 -o",
			Args:    []string{wfrunTempLocation, wfrunSignedURL},
			Timeout: 700 * time.Second,
		})
		if err != nil {
			return fmt.Errorf("failed to download wfrun from %s: %w", wfrunSignedURL, err)
		}
		if result.ExitCode != 0 {
			return fmt.Errorf("unable to download wfrun: exit code %d", result.ExitCode)
		}
	}

	// Set executable permissions on the downloaded file
	result, err = runbookModule.command.ExecuteCommand(ctx, command.ExecuteCommandArgs{
		NodeID:  string(nodeID),
		Command: "chmod +xw",
		Args:    []string{wfrunTempLocation},
	})
	if err != nil {
		return fmt.Errorf("failed to chmod wfrun: %w", err)
	}
	if result.ExitCode != 0 {
		return fmt.Errorf("unable to chmod wfrun: exit code %d", result.ExitCode)
	}

	isValid, err := isValidWfrun(ctx, runbookModule, nodeID, wfrunTempLocation, wfrunVersion)
	if err != nil && !errors.Is(err, errWfrunVersion) {
		return fmt.Errorf("failed to verify downloaded wfrun at %s: %w", wfrunTempLocation, err)
	}
	if !isValid {
		return fmt.Errorf("unable to verify downloaded wfrun: validation failed")
	}

	// Create the directory if it doesn't exist
	_, err = runbookModule.createDirectoryImpl(ctx, runbookModule, &CreateDirectoryArgs{
		nodeID:  nodeID,
		dirPath: "/opt/bin/",
	})
	if err != nil {
		return fmt.Errorf("failed to create directory for wfrun: %w", err)
	}

	// The runner is downloaded and verified, so move it into place.
	_, err = runbookModule.command.ExecuteCommand(ctx, command.ExecuteCommandArgs{
		NodeID:  string(nodeID),
		Command: "sudo",
		Args:    []string{"mv", wfrunTempLocation, wfrunLocation},
	})
	if err != nil {
		return fmt.Errorf("failed to move wfrun from %s to %s: %w", wfrunTempLocation, wfrunLocation, err)
	}

	return nil
}

func setupWfrun(
	ctx workflow.Context,
	runbookModule *Module,
	nodeID NodeID,
	wfrunLocation string,
	artifactoryUser string,
	newArtifactoryUser string,
	wfrunVersion string,
) error {
	if artifactoryUser == "" {
		return fmt.Errorf("artifactory user is empty")
	}

	setupCmd := fmt.Sprintf(`run() { %s setup --artifactory-user="$1" --artifactory-token=$ARTIFACTORY_TOKEN --nvcr-token=$NVCR_TOKEN; }; run`, wfrunLocation)
	setupArgs := []string{artifactoryUser}
	env := map[string]string{
		"ARTIFACTORY_TOKEN": "{secret:RUNBOOKS_ARTIFACTORY_TOKEN}",
		"NVCR_TOKEN":        "{secret:RUNBOOKS_NVCR_TOKEN}",
	}

	if wfrunSupportsNewArtifactoryToken(wfrunVersion) {
		if newArtifactoryUser == "" {
			return fmt.Errorf("new artifactory user is empty")
		}
		setupCmd = fmt.Sprintf(`run() { %s setup --artifactory-user="$1" --artifactory-token=$ARTIFACTORY_TOKEN --new-artifactory-user="$2" --new-artifactory-token=$NEW_ARTIFACTORY_TOKEN --nvcr-token=$NVCR_TOKEN; }; run`, wfrunLocation)
		setupArgs = append(setupArgs, newArtifactoryUser)
		env["NEW_ARTIFACTORY_TOKEN"] = "{secret:RUNBOOKS_NEW_ARTIFACTORY_TOKEN}"
	}

	result, err := runbookModule.command.ExecuteCommand(ctx, command.ExecuteCommandArgs{
		NodeID:      string(nodeID),
		Command:     setupCmd,
		Args:        setupArgs,
		Environment: env,
		Timeout:     5 * time.Minute,
	})
	if err != nil {
		return fmt.Errorf("failed to set up wfrun working directory: %w", err)
	}
	if result.ExitCode != 0 {
		return fmt.Errorf("failed to set up wfrun working directory: exit code %d", result.ExitCode)
	}

	// Check version for logging purposes
	_, err = runbookModule.command.ExecuteCommand(ctx, command.ExecuteCommandArgs{
		NodeID:  string(nodeID),
		Command: fmt.Sprintf("%s version || echo \"wfrun version precedes versioning\"", wfrunLocation),
	})
	if err != nil {
		return fmt.Errorf("failed to check wfrun version: %w", err)
	}

	return nil
}

func prepareTestRunnerProdRunbook(ctx workflow.Context, runbookModule *Module, args *prepareTestRunnerArgs) (*prepareTestRunnerResult, error) {
	// Where things will be installed
	wfrunLocation := "/opt/bin/wfrun"

	// Generate UUID deterministically using workflow.SideEffect to avoid different UUIDs on workflow replays/retries.
	// Executions from before the SideEffect version have all finished, so they are no longer supported.
	workflow.GetVersion(ctx, "uuid-generation-with-side-effect", 1, 1)

	var tempUUID string
	encodedUUID := workflow.SideEffect(ctx, func(ctx workflow.Context) interface{} {
		return uuid.New().String()
	})
	err := encodedUUID.Get(&tempUUID)
	if err != nil {
		return nil, fmt.Errorf("failed to get UUID from side effect: %w", err)
	}

	wfrunTempLocation := fmt.Sprintf("/tmp/wfrun_%s", tempUUID)

	if args.config.WfrunArtifactName == "" {
		return nil, fmt.Errorf("wfrun artifact name is empty")
	}
	if args.config.WfrunArtifactVersion == "" {
		return nil, fmt.Errorf("wfrun artifact version is empty")
	}

	isExistingValid, existingCheckErr := isValidWfrun(ctx, runbookModule, args.nodeID, wfrunLocation, args.config.WfrunArtifactVersion)
	if existingCheckErr != nil && !errors.Is(existingCheckErr, errWfrunVersion) {
		return nil, fmt.Errorf("failed to check for existing wfrun: %w", existingCheckErr)
	}

	if !isExistingValid || errors.Is(existingCheckErr, errWfrunVersion) {
		installErr := downloadAndInstallWfrun(
			ctx,
			runbookModule,
			args.nodeID,
			wfrunTempLocation,
			wfrunLocation,
			args.config.WfrunArtifactName,
			args.config.WfrunArtifactVersion,
		)
		if installErr != nil {
			return nil, fmt.Errorf("failed to download and install wfrun: %w", installErr)
		}
	}

	// Setup the working folder and runner
	err = setupWfrun(ctx, runbookModule, args.nodeID, wfrunLocation, args.config.ArtifactoryUser, args.config.NewArtifactoryUser, args.config.WfrunArtifactVersion)
	if err != nil {
		return nil, fmt.Errorf("failed to set up wfrun working directory and artifactory credentials: %w", err)
	}

	return &prepareTestRunnerResult{
		WfrunLocation: wfrunLocation,
	}, nil
}
