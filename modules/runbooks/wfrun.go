// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runbooks

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"maps"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode"

	"go.temporal.io/sdk/workflow"
	"golang.org/x/mod/semver"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
	report "github.com/dsx-ai-factory/remediation-orchestrator/sdk/testreport"
)

var wfrunValidPlatforms = []string{
	"enroot",
	"local",
}

// Security constants for Name field validation for enterprise security requirements
const (
	// Maximum length for Name field to prevent filesystem and path issues
	maxNameLength = 200
	// Maximum combined length for upload destination to prevent S3 key length issues
	maxUploadDestLength = 240
)

const (
	metricWfrunExecAttemptTotal    = "maestro_wfrun_exec_attempt_total"
	metricWfrunExecTotal           = "maestro_wfrun_exec_total"
	metricWfrunExecDuration        = "maestro_wfrun_exec_duration"
	metricWfrunExecAttemptDuration = "maestro_wfrun_exec_attempt_duration"
	metricWfrunRetryTotal          = "maestro_wfrun_retry_total"
)

// Pattern to match safe characters in Name field: alphanumeric, hyphens, underscores, dots
var safeNamePattern = regexp.MustCompile(`^[a-zA-Z0-9._-]+$`)

// wfrunVersionAtLeast checks if the given wfrun version is at least the specified minimum version.
// This is a generic version comparison function that can be used for checking feature support.
// Returns true if wfrunVersion >= minVersion, false otherwise.
// For non-semantic versions (e.g., commit SHAs), returns false to be safe.
//
// NOTE: This function ignores pre-release suffixes (e.g., -rc1, -beta) and build metadata (e.g., +20130313144700)
// when comparing versions. For example, v4.5.21-rc1+build123 is considered equal to v4.5.21 for the purposes
// of this comparison.
//
// Examples:
//   - wfrunVersionAtLeast("v4.5.20", "v4.5.21") returns true
//   - wfrunVersionAtLeast("v4.5.18", "v4.5.21") returns false
//   - wfrunVersionAtLeast("v4.5.21-rc1", "v4.5.21") returns true (suffixes ignored)
//   - wfrunVersionAtLeast("v4.5.21+build123", "v4.5.21") returns true (build metadata ignored)
//   - wfrunVersionAtLeast("abc123", "v4.5.21") returns false (non-semantic version)
func wfrunVersionAtLeast(wfrunVersion, minVersion string) bool {
	// If either version is empty, return false
	if wfrunVersion == "" || minVersion == "" {
		return false
	}

	// Check if both versions are valid semantic versions
	if !semver.IsValid(wfrunVersion) || !semver.IsValid(minVersion) {
		return false
	}

	// Strip pre-release and build metadata before comparison
	// This is a business requirement - we want to ignore -rc1, -beta, +build123, etc.
	wfrunVersion = stripPrereleaseAndBuild(wfrunVersion)
	minVersion = stripPrereleaseAndBuild(minVersion)

	// Use semver.Compare to check if wfrunVersion >= minVersion
	// semver.Compare returns:
	//   -1 if wfrunVersion < minVersion
	//    0 if wfrunVersion == minVersion
	//    1 if wfrunVersion > minVersion
	// So we return true if the result is >= 0
	return semver.Compare(wfrunVersion, minVersion) >= 0
}

// stripPrereleaseAndBuild removes pre-release suffixes and build metadata from a version string.
// For example, "v4.5.21-rc1+build123" becomes "v4.5.21".
// Uses the semver library's own functions to identify and remove these components.
func stripPrereleaseAndBuild(version string) string {
	if version == "" || !semver.IsValid(version) {
		return version
	}

	// Get the canonical form of the version
	canonicalVer := semver.Canonical(version)

	// Strip pre-release suffix if present
	if prerelease := semver.Prerelease(canonicalVer); prerelease != "" {
		canonicalVer = strings.ReplaceAll(canonicalVer, prerelease, "")
	}

	// Strip build metadata if present
	if build := semver.Build(canonicalVer); build != "" {
		canonicalVer = strings.ReplaceAll(canonicalVer, build, "")
	}

	return canonicalVer
}

// Feature-specific version requirement constants.
// Add new constants here as new features are introduced in specific wfrun versions.
const (
	// wfrunVersionImageDownloadMaxDuration is the minimum wfrun version that supports
	// the --image-download-max-duration flag (introduced in v4.5.21).
	wfrunVersionImageDownloadMaxDuration = "v4.5.21"

	// wfrunVersionImageDownloadTimeout is the minimum wfrun version that supports
	// the --image-download-timeout flag with proper timeout handling.
	wfrunVersionImageDownloadTimeout = "v4.5.14"

	// wfrunVersionOutputPathCreation is the minimum wfrun version that supports
	// automatic output path directory creation.
	wfrunVersionOutputPathCreation = "v4.5.14"

	// wfrunVersionParseResultsOnFailure is the minimum wfrun version that supports
	// parsing results even when exit code is 1 (TEST_FAILURE).
	wfrunVersionParseResultsOnFailure = "v4.5.13"

	// wfrunVersionNewArtifactoryToken is the minimum wfrun version that supports
	// the --new-artifactory-token and --new-artifactory-user flags for the current artifact service.
	wfrunVersionNewArtifactoryToken = "v4.5.36"

	// Example for future flags:
	// wfrunVersionSomeNewFlag = "v4.5.25"
	// wfrunVersionAnotherFeature = "v4.6.0"
)

// wfrunSupportsImageDownloadMaxDuration checks if the given wfrun version supports the
// --image-download-max-duration flag. This flag was introduced in v4.5.21.
func wfrunSupportsImageDownloadMaxDuration(wfrunVersion string) bool {
	return wfrunVersionAtLeast(wfrunVersion, wfrunVersionImageDownloadMaxDuration)
}

// wfrunSupportsImageDownloadTimeout checks if the given wfrun version supports the
// --image-download-timeout flag with proper timeout handling.
func wfrunSupportsImageDownloadTimeout(wfrunVersion string) bool {
	return wfrunVersionAtLeast(wfrunVersion, wfrunVersionImageDownloadTimeout)
}

// wfrunSupportsOutputPathCreation checks if the given wfrun version supports
// automatic output path directory creation.
func wfrunSupportsOutputPathCreation(wfrunVersion string) bool {
	return wfrunVersionAtLeast(wfrunVersion, wfrunVersionOutputPathCreation)
}

// wfrunSupportsParseResultsOnFailure checks if the given wfrun version supports
// parsing results even when exit code is 1 (TEST_FAILURE).
func wfrunSupportsParseResultsOnFailure(wfrunVersion string) bool {
	return wfrunVersionAtLeast(wfrunVersion, wfrunVersionParseResultsOnFailure)
}

// wfrunSupportsNewArtifactoryToken checks if the given wfrun version supports
// the --new-artifactory-token flag for the current artifact service credentials.
func wfrunSupportsNewArtifactoryToken(wfrunVersion string) bool {
	return wfrunVersionAtLeast(wfrunVersion, wfrunVersionNewArtifactoryToken)
}

// validateNameField validates the Name field for security and safety:
// - No path traversal sequences (../, ..\, etc.)
// - No special characters that could cause shell injection
// - Reasonable length limits
// - No control characters or escape sequences
func validateNameField(name string) error {
	if name == "" {
		return nil // Empty name is allowed (backward compatibility)
	}

	// Check length limit
	if len(name) > maxNameLength {
		return fmt.Errorf("Name field too long: %d characters (max %d)", len(name), maxNameLength)
	}

	// Check for path traversal attempts
	if strings.Contains(name, "..") {
		return fmt.Errorf("Name field contains path traversal sequence: %s", name)
	}

	// Check for directory separators that could cause path issues
	if strings.ContainsAny(name, "/\\") {
		return fmt.Errorf("Name field contains directory separators: %s", name)
	}

	// Check for control characters and escape sequences
	for _, r := range name {
		if unicode.IsControl(r) {
			return fmt.Errorf("Name field contains control character: %s", name)
		}
	}

	// Check for shell-unsafe characters (allowing only alphanumeric, dots, hyphens, underscores)
	if !safeNamePattern.MatchString(name) {
		return fmt.Errorf("Name field contains unsafe characters: %s (allowed: a-z, A-Z, 0-9, ., -, _)", name)
	}

	// Additional validation: prevent names that could be problematic in different contexts
	problematicNames := []string{"con", "prn", "aux", "nul", "com1", "com2", "com3", "com4", "com5", "com6", "com7", "com8", "com9", "lpt1", "lpt2", "lpt3", "lpt4", "lpt5", "lpt6", "lpt7", "lpt8", "lpt9"}
	lowerName := strings.ToLower(name)
	for _, problematic := range problematicNames {
		if lowerName == problematic {
			return fmt.Errorf("Name field uses reserved name: %s", name)
		}
	}

	return nil
}

// WfrunOptions contains CLI options to be passed to wfrun.
// They were sourced from src/wfrun/cmd/wfrun/exec.go
// Options left empty will not be passed to wfrun.
type WfrunOptions struct {
	SkipSSHMount             bool              `wfrun:"skip-ssh-mount"`              // root-squashed NFS homes can block container startup; requires a supporting wfrun release
	Platform                 string            `wfrun:"platform"`                    // execution platform to use, one of: (local, enroot)
	Image                    string            `wfrun:"image"`                       // container image URI (required unless -squash-filepath is provided)
	ImageDownloadTimeout     time.Duration     `wfrun:"image-download-timeout"`      // timeout for enroot to use when importing an image (per attempt)
	ImageDownloadMaxDuration time.Duration     `wfrun:"image-download-max-duration"` // maximum total time for all image download attempts (default 10 minutes)
	Timeout                  time.Duration     `wfrun:"timeout"`                     // timeout to complete execution
	SquashFilepath           string            `wfrun:"squash-filepath"`             // absolute .sqsh filepath (mutually exclusive with -image)
	Command                  string            `wfrun:"command"`                     // [REQUIRED] command to execute within container
	Mounts                   []string          `wfrun:"mount"`                       // additional mount bindings in the format src:dst
	TemplateSrcDir           string            `wfrun:"template-src-dir"`            // use a directory from 'wfrun sysconf unpack' as the source of templates
	Name                     string            `wfrun:"name"`                        // name used to identify the log output directory
	OutputPath               string            `wfrun:"output-path"`                 // base path to use for all output data
	UploadDestName           string            `wfrun:"upload-dest-name"`            // name used to set an explicit upload destination
	WithSudo                 bool              `wfrun:"with-sudo"`                   // run enroot as root during start()
	NoBackoff                bool              `wfrun:"no-backoff"`                  // do not use exponential backoff for 'enroot import'
	WorkDir                  string            `wfrun:"work-dir"`                    // working directory
	RetryAttempts            int               `wfrun:"retry-attempts"`              // number of attempts for retryable errors
	RetryBackoff             time.Duration     `wfrun:"retry-backoff"`               // time to wait between attempts
	UseEnvVars               string            `wfrun:"use-env-vars"`                // comma-separated list of environment variables to use from the secrets
	IgnoreOutput             bool              // whether to ignore the output of the command (used only by Remediation Orchestrator, not passed to wfrun)
	AdditionalArgs           []string          // additional arguments to pass to the command
	EnvironmentVars          map[string]string // additional environment variables to pass to wfrun
}

func (o *WfrunOptions) Validate() error {
	if o.Platform != "" && !slices.Contains(wfrunValidPlatforms, o.Platform) {
		return fmt.Errorf("validation error: invalid platform: %s. must be one of: [%s]", o.Platform, strings.Join(wfrunValidPlatforms, ", "))
	}

	if o.SquashFilepath == "" && o.Image == "" {
		return fmt.Errorf("validation error: either -image or -squash-filepath must be provided")
	}

	if o.SquashFilepath != "" && o.Image != "" {
		return fmt.Errorf("validation error: -image and -squash-filepath are mutually exclusive")
	}

	if o.Command == "" {
		return fmt.Errorf("validation error: command is required")
	}

	// Validate ImageDownloadMaxDuration if specified
	if o.ImageDownloadMaxDuration != 0 && o.ImageDownloadMaxDuration < time.Minute {
		return fmt.Errorf("validation error: image-download-max-duration must be at least 1 minute if specified")
	}

	return nil
}

func (o *WfrunOptions) ToArgs() []string {
	args := make([]string, 0)

	optionsType := reflect.TypeOf(*o)
	for i := 0; i < optionsType.NumField(); i++ {
		field := optionsType.Field(i)
		tag := field.Tag.Get("wfrun")
		if tag == "" {
			continue
		}
		// Handle slices
		if field.Type.Kind() == reflect.Slice {
			fieldValue := reflect.ValueOf(*o).Field(i)
			// Handle empty slices
			if fieldValue.Len() == 0 {
				continue
			}
			// Convert each element to string
			for j := 0; j < fieldValue.Len(); j++ {
				args = append(args, fmt.Sprintf("-%s=%v", tag, fieldValue.Index(j).Interface()))
			}
		} else {
			fieldValue := reflect.ValueOf(*o).Field(i)
			if fieldValue.IsZero() {
				continue
			}

			var value any
			if field.Type.Kind() == reflect.String {
				strVal := fieldValue.String()
				if shouldQuote(strVal) {
					// escape any quotes and wrap in quotes
					strVal = strings.ReplaceAll(strVal, `"`, `\"`)
					strVal = `"` + strVal + `"`
				}
				value = strVal
			} else {
				value = fieldValue.Interface()
			}
			args = append(args, fmt.Sprintf("-%s=%v", tag, value))
		}
	}

	// add any additional arguments
	args = append(args, o.AdditionalArgs...)
	return args
}

// shouldQuote returns true if the string should be quoted when passed to wfrun
// as an argument value
func shouldQuote(str string) bool {
	for _, char := range str {
		if unicode.IsSpace(char) || unicode.In(char, unicode.Quotation_Mark) {
			return true
		}
	}
	return false
}

type wfrunExecArgs struct {
	nodeID  NodeID
	config  *ClusterConfig
	options WfrunOptions
}

type wfrunExecResult struct {
	// Summary of execution results from wfrun
	resultsReport *report.Report
	// Raw output from the tool wfrun executed.
	toolOutput string
}

// WfrunExec executes a command on a specified node using a container image.
// Args:
//   - ctx: The workflow context for managing the execution
//   - args: A wfrunExecArgs struct containing:
//     - nodeID: The identifier of the node where wfrun should execute
//     - config: ClusterConfig for preparing the test runner
//     - options: WfrunOptions containing the options to pass to wfrun
//
// Returns:
//   - *wfrunExecResult: A result containing the execution results report
//   - error: Any error that occurred during execution

func WfrunExec(ctx workflow.Context, runbookModule *Module, args *wfrunExecArgs) (*wfrunExecResult, error) {
	if err := args.options.Validate(); err != nil {
		return nil, err
	}

	// Security validation for Name field for enterprise security requirements
	if err := validateNameField(args.options.Name); err != nil {
		return nil, fmt.Errorf("invalid Name field: %w", err)
	}

	// Generate unique identifier for resource isolation
	uniqueId := createUniqueIdentifier(ctx, args.options.Name)

	// Set upload destination if not explicitly provided
	if args.options.UploadDestName == "" {
		testID, _ := getTestID(ctx)
		if testID != "" {
			// Use testID directly for upload destination to maintain downstream compatibility
			// Resource isolation is achieved via unique TEMPORAL_RUN_ID (working directories)
			// while upload artifacts are grouped under the same testID with unique subdirectories
			proposedDest := string(testID)

			// Validate total length for enterprise compliance and storage limits
			if len(proposedDest) > maxUploadDestLength {
				return nil, fmt.Errorf("upload destination too long: %d characters (max %d): %s",
					len(proposedDest), maxUploadDestLength, proposedDest)
			}

			args.options.UploadDestName = proposedDest
		}
	}

	// Default the output path from cluster config if not specified
	if args.options.OutputPath == "" && args.config.WfrunOutputPath != "" {
		args.options.OutputPath = args.config.WfrunOutputPath
	}

	// Set default retry configuration if not specified
	if args.options.RetryAttempts == 0 {
		args.options.RetryAttempts = 3
	}

	if args.options.RetryBackoff == 0 {
		args.options.RetryBackoff = 30 * time.Second
	}

	// Set default image download timeout if not specified
	// IMPORTANT: Only set this when BOTH conditions are met:
	// 1. The workflow version supports it (vSetDefaultImageTimeout == 1)
	// 2. The deployed wfrun binary actually supports the flag
	vSetDefaultImageTimeout := workflow.GetVersion(ctx, "wfrun_set_default_image_timeout", workflow.DefaultVersion, 1)

	// Check if the actual wfrun binary supports the timeout flag
	wfrunBinarySupportsTimeout := wfrunSupportsImageDownloadTimeout(args.config.WfrunArtifactVersion)

	switch vSetDefaultImageTimeout {
	case workflow.DefaultVersion:
		// For DefaultVersion workflows, don't set the timeout
		// to maintain backward compatibility
	case 1:
		// For new workflows, check if we need to set a default timeout
		if args.options.ImageDownloadTimeout == 0 {
			// No timeout specified - check if binary supports setting one
			if wfrunBinarySupportsTimeout {
				timeout := args.config.GetWfrunImageDownloadTimeout()
				args.options.ImageDownloadTimeout = timeout
				workflow.GetLogger(ctx).Debug("Setting default ImageDownloadTimeout",
					"timeout", args.options.ImageDownloadTimeout,
					"wfrunVersion", args.config.WfrunArtifactVersion)
			} else {
				// Binary doesn't support the flag, log that we're skipping
				workflow.GetLogger(ctx).Info("Skipping ImageDownloadTimeout - wfrun binary doesn't support it",
					"wfrunVersion", args.config.WfrunArtifactVersion,
					"workflowVersion", vSetDefaultImageTimeout)
			}
		}
	}

	// Set default image download max duration if not specified (10 minutes total for all retries)
	// IMPORTANT: Only pass this flag when BOTH conditions are met:
	// 1. The workflow version supports it (vSetImageDownloadMaxDuration == 1)
	// 2. The deployed wfrun binary actually has the flag
	vSetImageDownloadMaxDuration := workflow.GetVersion(ctx, "wfrun_set_image_download_max_duration", workflow.DefaultVersion, 1)

	// Check if the actual wfrun binary supports the flag
	wfrunBinarySupportsFlag := wfrunSupportsImageDownloadMaxDuration(args.config.WfrunArtifactVersion)

	switch vSetImageDownloadMaxDuration {
	case workflow.DefaultVersion:
		// For DefaultVersion workflows, always clear the ImageDownloadMaxDuration to ensure
		// it's not passed to any wfrun binaries
		args.options.ImageDownloadMaxDuration = 0
	case 1:
		// For new workflows, check if we should set or clear the max duration
		if args.options.ImageDownloadMaxDuration == 0 {
			// No max duration specified - check if binary supports setting one
			if wfrunBinarySupportsFlag {
				args.options.ImageDownloadMaxDuration = 10 * time.Minute
				workflow.GetLogger(ctx).Debug("Setting default ImageDownloadMaxDuration",
					"duration", args.options.ImageDownloadMaxDuration,
					"wfrunVersion", args.config.WfrunArtifactVersion)
			} else {
				// Binary doesn't support the flag, log that we're skipping
				workflow.GetLogger(ctx).Info("Skipping ImageDownloadMaxDuration - wfrun binary doesn't support it",
					"wfrunVersion", args.config.WfrunArtifactVersion,
					"workflowVersion", vSetImageDownloadMaxDuration)
			}
		} else if !wfrunBinarySupportsFlag {
			// User specified a value but binary doesn't support it - clear and warn
			workflow.GetLogger(ctx).Warn("Clearing user-specified ImageDownloadMaxDuration - wfrun binary doesn't support it",
				"requestedDuration", args.options.ImageDownloadMaxDuration,
				"wfrunVersion", args.config.WfrunArtifactVersion)
			args.options.ImageDownloadMaxDuration = 0
		}
	}

	// Create output path if specified
	// IMPORTANT: Only create the path when BOTH conditions are met:
	// 1. The workflow version supports it (vEnsureOutputPathWritable == 1)
	// 2. The deployed wfrun binary supports it (>= v4.5.14)
	if args.options.OutputPath != "" {
		vEnsureOutputPathWritable := workflow.GetVersion(ctx, "wfrun_ensure_output_path_writable", workflow.DefaultVersion, 1)

		// Check if the actual wfrun binary supports automatic path creation
		wfrunBinarySupportsPathCreation := wfrunSupportsOutputPathCreation(args.config.WfrunArtifactVersion)

		switch vEnsureOutputPathWritable {
		case workflow.DefaultVersion:
			// For DefaultVersion workflows, don't create the path
		case 1:
			// For new workflows, only create the path if the binary supports it
			if wfrunBinarySupportsPathCreation {
				_, err := runbookModule.createDirectoryImpl(ctx, runbookModule, &CreateDirectoryArgs{
					nodeID:  args.nodeID,
					dirPath: args.options.OutputPath,
				})
				if err != nil {
					return nil, fmt.Errorf("failed to create output path: %w", err)
				}
				workflow.GetLogger(ctx).Debug("Created output path",
					"path", args.options.OutputPath,
					"wfrunVersion", args.config.WfrunArtifactVersion)
			} else {
				// Binary doesn't support automatic path creation, log warning
				workflow.GetLogger(ctx).Info("Skipping output path creation - wfrun binary doesn't support it",
					"wfrunVersion", args.config.WfrunArtifactVersion,
					"workflowVersion", vEnsureOutputPathWritable)
			}
		}
	}

	totalExecStartTime := workflow.Now(ctx)
	metricsHandler := workflow.GetMetricsHandler(ctx).WithTags(map[string]string{"cluster_id": args.config.ClusterID, "name": args.options.Name})
	defer func() {
		metricsHandler.Timer(metricWfrunExecDuration).Record(workflow.Now(ctx).Sub(totalExecStartTime))
		metricsHandler.Counter(metricWfrunExecTotal).Inc(1)
	}()
	// Prepare the test runner and get the wfrun binary path
	testRunnerResult, err := runbookModule.prepareTestRunnerImpl(ctx, runbookModule, &prepareTestRunnerArgs{
		config: args.config,
		nodeID: args.nodeID,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to prepare test runner: %w", err)
	}

	wfrunBinaryPath := testRunnerResult.WfrunLocation

	workflowId := workflow.GetInfo(ctx).WorkflowExecution.ID
	runId := workflow.GetInfo(ctx).WorkflowExecution.RunID

	// Create unique run ID per wfrun execution to prevent resource conflicts
	uniqueRunId := fmt.Sprintf("%s-%s", runId, uniqueId)

	env := map[string]string{
		"TEMPORAL_WORKFLOW_ID": workflowId,
		"TEMPORAL_RUN_ID":      uniqueRunId,
	}
	// add any user-specified environment variables
	maps.Copy(env, args.options.EnvironmentVars)
	maps.Copy(env, wfrunEnvForSecrets)

	commandArgs := append([]string{"exec"}, args.options.ToArgs()...)

	// Version the retry logic to avoid replay failures
	// Old workflows (DefaultVersion) will run once without retries
	// New workflows (version 1) will use the retry loop with exponential backoff
	vWfrunInfraRetry := workflow.GetVersion(ctx, "wfrun_infra_error_retry", workflow.DefaultVersion, 1)

	// Retry loop for INFRA errors
	// INFRA errors (INFRA_TEST, INFRA_WFRUN, INFRA_IMAGE_IMPORT, etc.) are often
	// transient issues like network problems, registry unavailability, or resource
	// contention. Retrying with delays gives these issues time to resolve themselves
	// instead of immediately treating them as test failures.
	maxRetries := 1 // Default: no retries for old workflows
	if vWfrunInfraRetry == 1 {
		maxRetries = args.config.GetWfrunRetryMaxAttempts()
	}
	retryDelay := args.config.GetWfrunRetryInitialDelay()
	backoffFactor := args.config.GetWfrunRetryBackoffFactor()

	for attempt := 0; attempt < maxRetries; attempt++ {
		// Sleep before retry (except first attempt)
		// Only sleep if we're in the new version and not on the first attempt
		if vWfrunInfraRetry == 1 && attempt > 0 {
			workflow.GetLogger(ctx).Info("Retrying wfrun execution after INFRA error",
				"attempt", attempt,
				"maxRetries", maxRetries,
				"delay", retryDelay)
			if err := workflow.Sleep(ctx, retryDelay); err != nil {
				return nil, fmt.Errorf("failed to sleep before retry: %w", err)
			}
			retryDelay = time.Duration(float64(retryDelay) * backoffFactor)
		}

		attemptStartTime := workflow.Now(ctx)

		result, err := runbookModule.command.ExecuteCommand(ctx, command.ExecuteCommandArgs{
			Command:     wfrunBinaryPath,
			Args:        commandArgs,
			Environment: env,
			Timeout:     args.options.Timeout,
			NodeID:      string(args.nodeID),
		})

		attemptDuration := workflow.Now(ctx).Sub(attemptStartTime)

		if err != nil {
			// Command execution error - retry if not last attempt and we have retry logic enabled
			if vWfrunInfraRetry == 1 && attempt < maxRetries-1 {
				workflow.GetLogger(ctx).Warn("Command execution failed, will retry",
					"error", err,
					"attempt", attempt)
				metricsHandler.WithTags(map[string]string{"reason": "command_error"}).
					Counter(metricWfrunRetryTotal).Inc(1)
				continue
			}
			metricsHandler.WithTags(map[string]string{"result": "failure", "category": "command_error"}).
				Counter(metricWfrunExecAttemptTotal).Inc(1)
			return nil, err
		}

		if result.ExitCode == 0 {
			resultsReport, toolOutput, err := parseWfrunOutput(result.Stdout, args.options.IgnoreOutput)
			if err != nil {
				metricsHandler.WithTags(map[string]string{"result": "failure", "category": "parse_error"}).
					Counter(metricWfrunExecAttemptTotal).Inc(1)
				return nil, err
			}
			category := ""
			if resultsReport != nil {
				category = resultsReport.Category
			}
			mh := metricsHandler.WithTags(map[string]string{"result": "success", "category": category})
			mh.Timer(metricWfrunExecAttemptDuration).Record(attemptDuration)
			mh.Counter(metricWfrunExecAttemptTotal).Inc(1)
			return &wfrunExecResult{resultsReport: resultsReport, toolOutput: toolOutput}, nil
		}

		// Parse results on exit code 1 if supported
		// IMPORTANT: Only parse on failure when BOTH conditions are met:
		// 1. The workflow version supports it (vParseResultsOnFailure == 1)
		// 2. The deployed wfrun binary supports it
		vParseResultsOnFailure := workflow.GetVersion(ctx, "wfrun_parse_results_on_exit_code_1", workflow.DefaultVersion, 1)

		// Check if the actual wfrun binary supports parsing results on failure
		wfrunBinarySupportsParseOnFailure := wfrunSupportsParseResultsOnFailure(args.config.WfrunArtifactVersion)

		switch vParseResultsOnFailure {
		case workflow.DefaultVersion:
			// For DefaultVersion workflows, don't parse on failure
			// to maintain backward compatibility
		case 1:
			// For new workflows, check if we should parse on failure
			if result.ExitCode == 1 {
				// We have a TEST_FAILURE - check if binary supports parsing on failure
				if wfrunBinarySupportsParseOnFailure {
					// Try to parse results report even though exit code is 1
					// This handles cases where tests complete but post-processing fails
					if resultsReport, toolOutput, err := parseWfrunOutput(result.Stdout, args.options.IgnoreOutput); err == nil {
						workflow.GetLogger(ctx).Info("Parsed results despite exit code 1",
							"wfrunVersion", args.config.WfrunArtifactVersion)

						// Check if it's an INFRA error that should be retried
						// INFRA errors (INFRA_TEST, INFRA_WFRUN, INFRA_IMAGE_IMPORT, etc.) are often
						// transient issues like network problems, registry unavailability, or resource
						// contention that can resolve themselves with time.
						// Only retry if we have the retry logic enabled (version 1)
						if vWfrunInfraRetry == 1 && strings.Contains(resultsReport.Category, "INFRA_") && resultsReport.Result == "FAIL" && resultsReport.Retryable {
							if attempt < maxRetries-1 {
								workflow.GetLogger(ctx).Info("INFRA error detected, will retry",
									"category", resultsReport.Category,
									"message", resultsReport.Message,
									"attempt", attempt)
								metricsHandler.WithTags(map[string]string{"reason": "infra_error"}).
									Counter(metricWfrunRetryTotal).Inc(1)
								continue // retry INFRA errors
							}
							// Last attempt, log warning and return failure
							workflow.GetLogger(ctx).Warn("INFRA error after all retries exhausted",
								"attempts", maxRetries,
								"category", resultsReport.Category,
								"message", resultsReport.Message)
						}

						mh := metricsHandler.WithTags(map[string]string{"result": "failure", "category": resultsReport.Category})
						mh.Timer(metricWfrunExecAttemptDuration).Record(attemptDuration)
						mh.Counter(metricWfrunExecAttemptTotal).Inc(1)
						return &wfrunExecResult{resultsReport: resultsReport, toolOutput: toolOutput}, nil
					}
					// If we couldn't parse results, fall through to normal error handling
				} else {
					// Binary doesn't support parsing on failure, log that we're skipping
					workflow.GetLogger(ctx).Info("Skipping parse-on-failure - wfrun binary doesn't support it",
						"wfrunVersion", args.config.WfrunArtifactVersion,
						"workflowVersion", vParseResultsOnFailure)
				}
			}
		}

		// Failed to parse results or non-exit-code-1 failure - treat as non-retryable
		// Only INFRA errors (detected above) should trigger retries
		if errName, ok := exitCodeToErrorName[result.ExitCode]; ok {
			mh := metricsHandler.WithTags(map[string]string{"result": "failure", "category": errName})
			mh.Timer(metricWfrunExecAttemptDuration).Record(attemptDuration)
			mh.Counter(metricWfrunExecAttemptTotal).Inc(1)
			return nil, fmt.Errorf("wfrun failed with error %s (code %d)", errName, result.ExitCode)
		}
		mh := metricsHandler.WithTags(map[string]string{"result": "failure", "category": "unknown"})
		mh.Timer(metricWfrunExecAttemptDuration).Record(attemptDuration)
		mh.Counter(metricWfrunExecAttemptTotal).Inc(1)
		return nil, fmt.Errorf("wfrun failed with unknown error (code %d)", result.ExitCode)
	}

	metricsHandler.WithTags(map[string]string{"result": "failure", "category": "retries_exhausted"}).
		Counter(metricWfrunExecAttemptTotal).Inc(1)
	return nil, fmt.Errorf("exhausted all retry attempts")
}

// source: src/wfrun/wferrors/wferrors.go
var exitCodeToErrorName = map[int]string{
	1:   "TEST_FAILURE",
	2:   "IMPORT_ERROR",
	3:   "CLEANUP_ERROR",
	4:   "CLI_ERROR",
	5:   "JSON_ERROR",
	20:  "INFRA_ERROR",
	21:  "CONFIG_ERROR",
	22:  "ARTIFACTORY_ERROR",
	23:  "NVCR_ERROR",
	34:  "ENROOT_EXECUTE_ERROR",
	35:  "TIMEOUT_ERROR",
	98:  "STDOUT_LOG_ERROR",
	99:  "STDERR_LOG_ERROR",
	124: "WFRUN_TIMEOUT",
}

const resultOutputPrefix = "WFRUN_RESULTS_REPORT:"

func parseWfrunOutput(stdout string, ignoreOutput bool) (*report.Report, string, error) {
	// scan for the output line with the results report
	var reportJson string
	toolOutput := ""
	for line := range strings.Lines(stdout) {
		if strings.HasPrefix(line, resultOutputPrefix) {
			reportJson = strings.TrimPrefix(line, resultOutputPrefix)
			break
		}
		if !ignoreOutput {
			toolOutput = toolOutput + line + "\n"
		}
	}
	if reportJson == "" {
		return nil, "", fmt.Errorf("no results report JSON found in wfrun output")
	}

	parsed := &report.LegacyReport{}
	err := json.Unmarshal([]byte(reportJson), parsed)
	if err != nil {
		return nil, "", fmt.Errorf("failed to unmarshal wfrun results report: %w", err)
	}

	return (*report.Report)(parsed), toolOutput, nil
}

var wfrunEnvForSecrets = map[string]string{
	"WFRUN_AWS_ACCESS_KEY_ID":                   "{secret:RUNBOOKS_WFRUN_AWS_ACCESS_KEY_ID}",
	"WFRUN_AWS_SECRET_ACCESS_KEY":               "{secret:RUNBOOKS_WFRUN_AWS_SECRET_ACCESS_KEY}",
	"WFRUN_BUCKET_NAME":                         "{secret:RUNBOOKS_WFRUN_BUCKET_NAME}",
	"WFRUN_BUCKET_REGION":                       "{secret:RUNBOOKS_WFRUN_BUCKET_REGION}",
	"WFRUN_AWS_S3_ENDPOINT":                     "{secret:RUNBOOKS_WFRUN_AWS_S3_ENDPOINT}",
	"WFRUN_OTEL_EXPORTER_OTLP_METRICS_ENDPOINT": "{secret:RUNBOOKS_WFRUN_OTEL_EXPORTER_OTLP_METRICS_ENDPOINT}",
	"WFRUN_OTEL_EXPORTER_OTLP_TRACES_ENDPOINT":  "{secret:RUNBOOKS_WFRUN_OTEL_EXPORTER_OTLP_TRACES_ENDPOINT}",
	"WFRUN_AZURE_APP_CLIENT_SECRET":             "{secret:RUNBOOKS_WFRUN_AZURE_APP_CLIENT_SECRET}",
}

// createUniqueIdentifier creates a deterministic, unique identifier for resource
// isolation. It combines workflow/run context with an optional name to ensure
// uniqueness without relying on global state, making it safe for Temporal
// workflow replays. Used for TEMPORAL_RUN_ID generation to create unique working
// directories and socket paths. Always returns hash-only (never includes name)
// to control path length.
func createUniqueIdentifier(ctx workflow.Context, name string) string {
	workflowId := workflow.GetInfo(ctx).WorkflowExecution.ID
	runId := workflow.GetInfo(ctx).WorkflowExecution.RunID
	uniqueSource := fmt.Sprintf("%s-%s", workflowId, runId)
	if name != "" {
		uniqueSource = fmt.Sprintf("%s-%s", uniqueSource, name)
	}
	return fmt.Sprintf("%x", sha256.Sum256([]byte(uniqueSource)))[:8]
}
