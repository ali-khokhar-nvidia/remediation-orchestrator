// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package uitest

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bazelbuild/rules_go/go/runfiles"
	"github.com/lmittmann/tint"
	"github.com/neilotoole/slogt"

	"github.com/dsx-ai-factory/remediation-orchestrator/integration"
	authprofile "github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/profile"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/debug"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/docserver"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/htmlutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/onboarding"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptindexer"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/smoketeststore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/staticfiles"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store/pgxstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalindexer"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantstore"
)

// TestMain removes the databases, because Bazel keeps the files of tests that
// run without a sandbox.
func TestMain(m *testing.M) {
	code := m.Run()
	if err := os.RemoveAll(os.Getenv("TEST_TMPDIR")); err != nil {
		fmt.Fprintln(os.Stderr, "remove test files:", err)
		code = 1
	}
	os.Exit(code)
}

// TestFileMapping is the JSON structure written for Playwright to consume.
type TestFileMapping struct {
	TestFiles map[string]TestFileConfig `json:"testFiles"`
}

// TestFileConfig contains the configuration for a single test file.
type TestFileConfig struct {
	Port     int               `json:"port"`
	BaseURL  string            `json:"baseURL"`
	TestData map[string]string `json:"testData,omitempty"`
}

// playwrightPaths holds resolved paths for Playwright execution.
type playwrightPaths struct {
	nodeJS     string
	playwright string
	chromium   string
	configDir  string
}

// RunUITestsConfig holds configuration for runUITests.
type RunUITestsConfig struct {
	// BaseOptions are TestOptions applied to ALL test file environments.
	// These are applied after the default UI module configs.
	BaseOptions []integration.TestOption
}

// PlaywrightTestListOutput represents the JSON structure from `playwright test --list --reporter=json`.
type PlaywrightTestListOutput struct {
	Config struct {
		RootDir string `json:"rootDir"`
	} `json:"config"`
	Suites []PlaywrightSuite `json:"suites"`
}

// PlaywrightSuite represents a test suite (project) in Playwright's output.
type PlaywrightSuite struct {
	Title  string            `json:"title"`
	File   string            `json:"file"`
	Suites []PlaywrightSuite `json:"suites"`
	Specs  []struct {
		Title string `json:"title"`
		File  string `json:"file"`
	} `json:"specs"`
}

func testLogger(t *testing.T) *slog.Logger {
	return slogt.New(t, slogt.Factory(func(w io.Writer) slog.Handler {
		return tint.NewHandler(w, &tint.Options{Level: slog.LevelInfo})
	}))
}

// TestMaestroUI is the single entry point for running Playwright UI tests.
// It discovers all test files, creates an isolated environment for each,
// applies any registered setup functions, and runs Playwright.
func TestMaestroUI(t *testing.T) {
	logger := testLogger(t)

	previousEnableOnboardingUI := htmlutil.EnableOnboardingUI
	htmlutil.EnableOnboardingUI = true
	t.Cleanup(func() {
		htmlutil.EnableOnboardingUI = previousEnableOnboardingUI
	})

	config := RunUITestsConfig{
		BaseOptions: []integration.TestOption{
			integration.WithScript("demo.star", `
def hello():
    """Simple hello world function for testing

    Returns:
        dict: workflow result.
    """
    return {"message": "Hello from Remediation Orchestrator!"}

register_workflow(hello)
			`),
		},
	}

	// Configure frontend asset serving: dev server or production static files.
	devHost, devPort := os.Getenv("FRONTEND_DEV_SERVER_HOST"), os.Getenv("FRONTEND_DEV_SERVER_PORT")
	if devHost != "" || devPort != "" {
		if devHost == "" {
			devHost = "localhost"
		}
		if devPort == "" {
			devPort = "5173"
		}
		htmlutil.FrontendDevServerURL = fmt.Sprintf("http://%s:%s", devHost, devPort)
		t.Logf("Frontend dev server: %s", htmlutil.FrontendDevServerURL)
	} else if frontendDir := os.Getenv("FRONTEND_STATIC_DIR"); frontendDir != "" {
		resolved := rlocation(t, frontendDir)
		if real, err := filepath.EvalSymlinks(resolved); err == nil {
			resolved = real
		}
		staticfiles.StaticDir = filepath.Dir(resolved)
		t.Logf("Frontend static dir: %s", staticfiles.StaticDir)
	}

	// Resolve playwright paths
	paths := resolvePlaywrightPaths(t)

	// Single-spec mode: when UI_TEST_SPEC_FILE is set (by the per-spec Bazel target),
	// run only that one spec file instead of discovering all specs.
	var testFiles []string
	if specFile := os.Getenv("UI_TEST_SPEC_FILE"); specFile != "" {
		testFiles = []string{specFile}
		logger.Info("Single-spec mode", "spec_file", specFile)
	} else {
		// Multi-spec mode: discover which tests will actually run.
		// This respects PLAYWRIGHT_EXTRA_ARGS filters like --grep.
		var err error
		testFiles, err = listPlaywrightTests(t, logger, paths)
		if err != nil {
			t.Fatalf("Failed to list Playwright tests: %v", err)
		}
		if len(testFiles) == 0 {
			t.Fatal("No test files will be run (check PLAYWRIGHT_EXTRA_ARGS filters)")
		}
	}
	logger.Info("Will run test files", "count", len(testFiles), "files", testFiles)

	// Pre-allocate listeners to avoid port conflicts
	listeners := make(map[string]net.Listener)
	portMapping := make(map[string]int)
	for _, testFile := range testFiles {
		listener, err := net.Listen("tcp", "0.0.0.0:0")
		if err != nil {
			for _, l := range listeners {
				l.Close()
			}
			t.Fatalf("Failed to create listener for %s: %v", testFile, err)
		}
		listeners[testFile] = listener
		port := listener.Addr().(*net.TCPAddr).Port
		portMapping[testFile] = port
		logger.Info("Allocated port", "port", port, "test_file", testFile)
	}

	// Create environments in parallel. The map holds references to prevent garbage
	// collection while Playwright runs tests against them.
	var (
		environments = make(map[string]*integration.TestEnvironment)
		wg           sync.WaitGroup
		mu           sync.Mutex
	)

	for _, testFile := range testFiles {
		wg.Add(1)
		go func(tf string) {
			defer wg.Done()

			// Recover from panics in environment creation
			defer func() {
				if r := recover(); r != nil {
					t.Errorf("panic during environment creation for %s: %v", tf, r)
				}
			}()

			listener := listeners[tf]

			// Build options: base UI config + user options + listener
			// Use longer timeout in CI for stability, shorter locally for faster feedback
			timeout := 1 * time.Minute
			if os.Getenv("CI") != "" {
				timeout = 5 * time.Minute
			}
			opts := []integration.TestOption{
				integration.WithTimeout(timeout),
				withUIRoutes(),
				withStaticProvider(),
				integration.WithHTTPListener(listener),
			}
			opts = append(opts, defaultUIModuleConfigs(t)...)
			opts = append(opts, config.BaseOptions...)

			// Apply test-file-specific options BEFORE environment creation
			// This allows tests to configure modules, simulators, scripts, etc.
			if beforeSetup := GetBeforeEnvStartedSetup(tf); beforeSetup != nil {
				logger.Info("Applying beforeEnvStartedSetup", "test_file", tf)
				opts = append(opts, beforeSetup()...)
			}

			// Create the environment using existing NewTestEnvironment
			env := integration.NewTestEnvironment(t, opts...)

			// Apply test-file-specific setup AFTER environment creation
			if afterSetup := GetAfterEnvStartedSetup(tf); afterSetup != nil {
				logger.Info("Applying afterEnvStartedSetup", "test_file", tf)
				afterSetup(env)
			}

			mu.Lock()
			environments[tf] = env
			mu.Unlock()
		}(testFile)
	}
	wg.Wait()

	// Check if any environment creation failed (t.Fatalf marks test as failed)
	if t.Failed() {
		t.Fatal("One or more test environments failed to initialize - check logs above for details")
	}

	// Verify all servers are actually responding before handing off to Playwright.
	// Without this, a silently crashed server results in blank-page flakes with no signal.
	verifyServersHealthy(t, logger, environments)

	// Write the mapping file for Playwright
	mappingPath := filepath.Join(paths.configDir, "test-file-mapping.json")
	if err := writeTestFileMappingJSON(mappingPath, portMapping); err != nil {
		t.Fatalf("Failed to write mapping file: %v", err)
	}
	logger.Info("Wrote test file mapping", "path", mappingPath)

	// Run Playwright
	if err := runPlaywright(t, logger, paths, mappingPath); err != nil {
		t.Fatalf("Playwright tests failed: %v", err)
	}
}

// writeTestFileMappingJSON writes the port mapping as JSON for Playwright.
func writeTestFileMappingJSON(path string, portMapping map[string]int) error {
	mapping := TestFileMapping{
		TestFiles: make(map[string]TestFileConfig),
	}
	playwrightTestDataRegistryMu.RLock()
	dataSnapshot := make(map[string]map[string]string, len(playwrightTestDataRegistry))
	for k, v := range playwrightTestDataRegistry {
		dataSnapshot[k] = v
	}
	playwrightTestDataRegistryMu.RUnlock()
	for testFile, port := range portMapping {
		cfg := TestFileConfig{
			Port:    port,
			BaseURL: fmt.Sprintf("http://localhost:%d", port),
		}
		if data := dataSnapshot[testFile]; len(data) > 0 {
			cfg.TestData = data
		}
		mapping.TestFiles[testFile] = cfg
	}

	data, err := json.MarshalIndent(mapping, "", "  ")
	if err != nil {
		return fmt.Errorf("failed to marshal mapping: %w", err)
	}
	if err := os.WriteFile(path, data, 0o644); err != nil {
		return fmt.Errorf("failed to write mapping file: %w", err)
	}
	return nil
}

// verifyServersHealthy hits /healthz on each test environment's server to confirm
// it is actually serving before Playwright runs. Fails fast with diagnostics
// instead of letting Playwright hang on an unreachable server.
func verifyServersHealthy(t *testing.T, logger *slog.Logger, environments map[string]*integration.TestEnvironment) {
	t.Helper()
	client := &http.Client{Timeout: 2 * time.Second}
	var unhealthy []string
	for testFile, env := range environments {
		healthURL := env.ServerURL + "/healthz"
		resp, err := client.Get(healthURL)
		if err != nil {
			t.Errorf("health check failed for %s (%s): %v", testFile, healthURL, err)
			unhealthy = append(unhealthy, testFile)
			continue
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Errorf("health check returned %d for %s (%s)", resp.StatusCode, testFile, healthURL)
			unhealthy = append(unhealthy, testFile)
		} else {
			logger.Info("Server healthy", "test_file", testFile, "url", healthURL)
		}
	}
	if len(unhealthy) > 0 {
		t.Fatalf("Servers not healthy for %d spec(s): %v", len(unhealthy), unhealthy)
	}
}

// runPlaywright executes the Playwright test suite.
func runPlaywright(t *testing.T, logger *slog.Logger, paths playwrightPaths, mappingPath string) error {
	t.Helper()

	args := []string{paths.playwright, "test"}

	// In single-spec mode, pass the spec file as a positional argument.
	// Playwright matches it as a regex against test file paths.
	specFile := os.Getenv("UI_TEST_SPEC_FILE")
	if specFile != "" {
		args = append(args, specFile)
		logger.Info("Running single spec", "spec_file", specFile)
	}

	// Parse extra args from environment
	if extraArgs := os.Getenv("PLAYWRIGHT_EXTRA_ARGS"); extraArgs != "" {
		parsedArgs, err := parseShellArgs(extraArgs)
		if err != nil {
			return fmt.Errorf("failed to parse PLAYWRIGHT_EXTRA_ARGS: %w", err)
		}
		args = append(args, parsedArgs...)
		logger.Info("Playwright extra args", "args", parsedArgs)
	}

	cmd := exec.Command(paths.nodeJS, args...)
	cmd.Dir = paths.configDir

	// Environment variables
	cmdEnv := []string{
		fmt.Sprintf("PLAYWRIGHT_BROWSERS_PATH=%s/..", paths.chromium),
		fmt.Sprintf("MAESTRO_TEST_MAPPING_FILE=%s", mappingPath),
		"FORCE_COLOR=true",
		// Isolate Playwright's cache per test process. This prevent parallel runs
		// from conflicting with each other, suggested by
		// https://github.com/microsoft/playwright/issues/30577.
		// `configDir` is unique per invocation, see `isolateConfigDir`.
		fmt.Sprintf("PWTEST_CACHE_DIR=%s", filepath.Join(paths.configDir, ".pw-cache")),
	}

	// On Linux, Bazel supplies the shared libraries and the fonts that Chromium
	// loads, because the Chromium archive does not contain them.
	if sysroot := rlocation(t, os.Getenv("CHROMIUM_SYSROOT")); sysroot != "" {
		cmdEnv = append(cmdEnv,
			fmt.Sprintf("LD_LIBRARY_PATH=%s", filepath.Join(sysroot, "lib")),
			fmt.Sprintf("FONTCONFIG_FILE=%s", filepath.Join(sysroot, "etc", "fonts", "fonts.conf")),
			fmt.Sprintf("XDG_DATA_HOME=%s", filepath.Join(sysroot, "share")),
		)
	}

	// Write reports to bazel test outputs if available
	outputDir := os.Getenv("TEST_UNDECLARED_OUTPUTS_DIR")
	blobDir := filepath.Join(outputDir, "blob-report")

	if outputDir != "" {
		reportDir := filepath.Join(outputDir, "playwright-report")
		junitFile := filepath.Join(outputDir, "test-results", "test.xml")
		cmdEnv = append(cmdEnv,
			fmt.Sprintf("PLAYWRIGHT_HTML_REPORT=%s", reportDir),
			fmt.Sprintf("PLAYWRIGHT_JUNIT_OUTPUT_NAME=%s", junitFile),
		)

		// In single-spec mode, also output blob reports for later merging
		if specFile != "" {
			cmdEnv = append(cmdEnv,
				fmt.Sprintf("PLAYWRIGHT_BLOB_OUTPUT_DIR=%s", blobDir),
			)
			logger.Info("Blob report output", "path", blobDir)
		}

		logger.Info("Playwright artifacts output directory", "path", reportDir)
	}

	cmd.Env = append(os.Environ(), cmdEnv...)

	// Stream directly to stdout/stderr to preserve colors and provide real-time output
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr

	err := cmd.Run()
	if err != nil {
		// Stash blob reports so a subsequent Bazel flaky retry can recover them.
		// Bazel discards TEST_UNDECLARED_OUTPUTS_DIR from failed attempts, so we
		// save to /tmp which persists across retry attempts within the same machine.
		if specFile != "" && outputDir != "" {
			stashFlakyBlobs(logger, specFile, blobDir)
		}
		if exitErr, ok := err.(*exec.ExitError); ok {
			return fmt.Errorf("playwright tests failed with exit code %d", exitErr.ExitCode())
		}
		return fmt.Errorf("playwright tests failed: %w", err)
	}

	// On success, recover any stashed blobs from a previous failed attempt.
	if specFile != "" && outputDir != "" {
		recoverFlakyBlobs(logger, specFile, outputDir)
	}

	return nil
}

// minimalKubeconfigYAML is a stub kubeconfig for UI tests (e.g. /kubernetes/nodes).
// Same content as config_files/local_kubeconfig.yaml — localhost server, fake token.
const minimalKubeconfigYAML = `apiVersion: v1
kind: Config
clusters:
  - name: local-dev-cluster
    cluster:
      server: https://127.0.0.1:6443
contexts:
  - name: local-dev
    context:
      cluster: local-dev-cluster
      user: local-dev-user
current-context: local-dev
users:
  - name: local-dev-user
    user:
      token: fake-token-for-local-ui
`

var (
	uiTestKubeconfigPath string
	uiTestKubeconfigOnce sync.Once
)

// stubSmokeTestDispatcher is the onboarding.SmokeTestWorkflowDispatcher used by
// the UI test harness. It resolves every ScriptSmokeTest as passed without a
// Temporal round-trip. The real dispatcher runs the module's .star (e.g.
// ssh.connectivity's SSH and command-transport reachability check), which can't pass without a
// live cluster and is re-run many times by the wizard's per-step and
// pre-finalize refresh — both failing and hanging the multi-module flows. The
// wizard UI tests exercise Run Checks -> pass -> finalize mechanics, not real
// connectivity, so a synchronous pass is correct here.
type stubSmokeTestDispatcher struct{}

func (stubSmokeTestDispatcher) ExecuteScript(_ context.Context, _, _, workflowID string, _ tenant.ConfigRef, _ map[string]any) (onboarding.SmokeTestWorkflowExecution, error) {
	return onboarding.SmokeTestWorkflowExecution{
		WorkflowID: workflowID,
		RunID:      "stub-run-" + workflowID,
	}, nil
}

func (stubSmokeTestDispatcher) GetResult(_ context.Context, _, _ string, resultPtr any) (error, error) {
	// Mirror the shape connectivitySmokeReturn (and any future script smoke
	// test) decodes: a passing result. resultPtr is a *json.RawMessage.
	return nil, json.Unmarshal([]byte(`{"passed":true}`), resultPtr)
}

// defaultUIModuleConfigs returns module configurations suitable for UI testing.
// It writes a minimal kubeconfig to a temp file so /kubernetes/nodes and the
// kubernetes module work without a committed kubeconfig or absolute paths.
func defaultUIModuleConfigs(t *testing.T) []integration.TestOption {
	configPath := resolveUITestConfigPath(t)

	opts := []integration.TestOption{
		integration.WithTOMLConfigFile(configPath),
	}

	// One-time: write minimal kubeconfig for UI test (shared by all test-file envs).
	// sync.Once guarantees thread-safe execution and that uiTestKubeconfigPath is
	// visible to all callers once Do returns.
	uiTestKubeconfigOnce.Do(func() {
		dir := t.TempDir()
		path := filepath.Join(dir, "kubeconfig.yaml")
		if err := os.WriteFile(path, []byte(minimalKubeconfigYAML), 0o600); err != nil {
			t.Logf("Warning: could not write UI test kubeconfig: %v", err)
		} else {
			uiTestKubeconfigPath = path
		}
	})
	kubeconfigPath := uiTestKubeconfigPath

	if kubeconfigPath != "" {
		opts = append(opts, integration.WithModuleConfig("kubernetes", fmt.Sprintf(
			"kube_config_path = %q\nsync_nodes_interval = \"5m\"",
			kubeconfigPath,
		)))
	}

	return append(opts,
		integration.WithModuleConfig("datainsight", "enabled = true"),
	)
}

// withStaticProvider returns a TestOption that configures the manifest-backed
// static URL provider, enabling templates to resolve Vite-managed asset URLs.
func withStaticProvider() integration.TestOption {
	return func(env *integration.TestEnvironment) {
		env.Config.StaticProvider = staticfiles.GetManifestProvider()
	}
}

// withUIRoutes returns a TestOption that registers all UI-specific HTTP routes.
func withUIRoutes() integration.TestOption {
	return func(env *integration.TestEnvironment) {
		env.Config.SetupEnvBeforeServerListenHook = func(env *integration.TestEnvironment) {
			env.MaestroMux.Handle("GET /{$}", http.RedirectHandler("/script", http.StatusTemporaryRedirect))
			env.MaestroMux.HandleFunc("GET /static/{file...}", staticfiles.Serve)

			debugServer := debug.NewDebugServer(env.Logger())
			debugServer.RegisterRoutes(env.MaestroMux)

			env.MaestroMux.HandleFunc("GET /auth/profile", authprofile.Handler(env.Logger(), env.AuthMux.Authorizer()))

			ds := docserver.NewDocServer(func(*http.Request) (*scriptrt.Runtime, error) {
				return env.Runtime, nil
			})
			ds.RegisterRoutes(env.AuthMux)

			// Mirror cmd/maestro's wiring so the wizard's smoke-test
			// runner endpoints are registered: without these the
			// per-module Run Checks call would 404 and the UI test
			// would see "Failed to load resource: 404".
			//
			// Use a stub dispatcher instead of the Temporal-backed one: a
			// ScriptSmokeTest like ssh.connectivity would otherwise dispatch a
			// real cluster-wiring workflow that can't pass without nodes, and
			// the wizard re-runs it many times (per-step + pre-finalize
			// refresh), so the real path both fails and hangs the multi-module
			// flows. The stub resolves every script smoke test as passed
			// instantly, keeping these tests about wizard mechanics.
			onboardingServer := onboarding.NewServer(
				env.Logger(),
				tenantstore.NewPgxTenantStore(env.Pool),
				onboarding.WithSmokeTestStore(smoketeststore.NewPGX(env.Pool)),
				onboarding.WithSmokeTestDispatcher(stubSmokeTestDispatcher{}),
			)
			onboardingServer.RegisterRoutes(env.AuthMux, true)

			if pgxStore, ok := env.Store.(*pgxstore.PGXStore); ok {
				indexerConfig := scriptindexer.DefaultConfig()
				// Specs trigger indexing through the UI. A scheduled run would
				// replay their workflows mid-test and starve the worker.
				indexerConfig.EnableSchedules = false
				scriptindexer.New(
					context.Background(),
					pgxStore,
					pgxStore.Pool(),
					env.TemporalService.GetClient(),
					env.Runtime,
					env.Logger(),
					indexerConfig,
					env.TemporalWorker,
					env.AuthMux,
					env.TenantWorkflowExecutor,
					nil,
				)
			}

			if env.Pool != nil {
				serverStore := temporalindexer.NewServerStore(env.Pool)
				srv := temporalindexer.NewServer(serverStore, env.TemporalService.GetClient(), env.TemporalWorker.TaskQueue(), "", env.TenantWorkflowExecutor)
				srv.RegisterRoutes(env.AuthMux)
			}
		}
	}
}

// resolvePlaywrightPaths resolves all playwright-related paths from environment variables.
func resolvePlaywrightPaths(t *testing.T) playwrightPaths {
	t.Helper()

	nodeRlocation := os.Getenv("NODEJS_BINARY")
	if nodeRlocation == "" {
		t.Fatal("NODEJS_BINARY environment variable not set")
	}
	nodeJSPath := rlocation(t, nodeRlocation)

	chromiumRlocation := os.Getenv("CHROMIUM_BROWSER")
	if chromiumRlocation == "" {
		t.Fatal("CHROMIUM_BROWSER environment variable not set")
	}
	chromiumPath := rlocation(t, chromiumRlocation)

	// Resolve symlinks to get the real path to the browser.
	// This prevents macOS from creating temporary code_sign_clone entries
	// when Chromium is launched through runfiles symlinks.
	if realChromiumPath, err := filepath.EvalSymlinks(chromiumPath); err == nil {
		chromiumPath = realChromiumPath
	}

	playwrightPkgRlocation := os.Getenv("PLAYWRIGHT_NODE_MODULES_DIR")
	if playwrightPkgRlocation == "" {
		t.Fatal("PLAYWRIGHT_NODE_MODULES_DIR environment variable not set")
	}
	playwrightPkgPath := rlocation(t, playwrightPkgRlocation)

	playwrightPath := filepath.Join(playwrightPkgPath, "cli.js")
	if _, err := os.Stat(playwrightPath); err != nil {
		t.Fatalf("Playwright CLI not found at %s: %v", playwrightPath, err)
	}

	// Derive configDir from playwright package path by navigating up from the nested
	// node_modules structure. The pnpm workspace root is the repository root, so the
	// playwright package is at:
	//   .../node_modules/.aspect_rules_js/@playwright+test@1.x.x/node_modules/@playwright/test
	// We need to go up 6 levels to reach the repository root, which contains the
	// ui-test directory with playwright.config.ts
	configDir := playwrightPkgPath
	for i := 0; i < 6; i++ {
		configDir = filepath.Dir(configDir)
	}
	configDir = filepath.Join(configDir, "ui-test")

	// Resolve symlinks
	configFile := filepath.Join(configDir, "playwright.config.ts")
	if realConfigFile, err := filepath.EvalSymlinks(configFile); err == nil {
		configDir = filepath.Dir(realConfigFile)
	}

	// Verify paths exist
	for name, path := range map[string]string{
		"Node.js binary":   nodeJSPath,
		"Chromium browser": chromiumPath,
	} {
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("%s not found at %s: %v", name, path, err)
		}
	}

	// Isolate the working directory so concurrent --runs_per_test invocations
	// don't race on test-file-mapping.json, Playwright's transform cache, etc.
	configDir = isolateConfigDir(t, configDir)

	return playwrightPaths{
		nodeJS:     nodeJSPath,
		playwright: playwrightPath,
		chromium:   chromiumPath,
		configDir:  configDir,
	}
}

// isolateConfigDir creates a per-run temporary directory with symlinks to the
// shared Playwright config files. This prevents concurrent --runs_per_test
// invocations from racing on test-file-mapping.json and Playwright's internal
// TypeScript transform cache, which causes "test is not a function" errors.
func isolateConfigDir(t *testing.T, originalDir string) string {
	t.Helper()

	runDir := t.TempDir()

	entries, err := os.ReadDir(originalDir)
	if err != nil {
		t.Fatalf("Failed to read config dir %s: %v", originalDir, err)
	}
	for _, entry := range entries {
		src := filepath.Join(originalDir, entry.Name())
		dst := filepath.Join(runDir, entry.Name())
		if err := os.Symlink(src, dst); err != nil {
			t.Fatalf("Failed to symlink %s -> %s: %v", dst, src, err)
		}
	}

	return runDir
}

// listPlaywrightTests runs `playwright test --list --reporter=json` to discover
// which test files will actually be run given the current PLAYWRIGHT_EXTRA_ARGS.
// This ensures we only spin up servers for tests that will actually execute.
func listPlaywrightTests(t *testing.T, logger *slog.Logger, paths playwrightPaths) ([]string, error) {
	t.Helper()

	// Delete any stale mapping file to ensure Playwright discovers from filesystem
	staleMapping := filepath.Join(paths.configDir, "test-file-mapping.json")
	_ = os.Remove(staleMapping) // Ignore errors if it doesn't exist

	args := []string{paths.playwright, "test", "--list", "--reporter=json"}

	// Parse extra args from environment (e.g., --grep filters)
	if extraArgs := os.Getenv("PLAYWRIGHT_EXTRA_ARGS"); extraArgs != "" {
		parsedArgs, err := parseShellArgs(extraArgs)
		if err != nil {
			return nil, fmt.Errorf("failed to parse PLAYWRIGHT_EXTRA_ARGS: %w", err)
		}
		args = append(args, parsedArgs...)
		logger.Info("Listing tests with extra args", "args", parsedArgs)
	}

	cmd := exec.Command(paths.nodeJS, args...)
	cmd.Dir = paths.configDir

	// Set required environment
	// IMPORTANT: Don't set MAESTRO_TEST_MAPPING_FILE here - we want Playwright
	// to discover ALL test files from the filesystem, not from a potentially stale mapping file.
	// Clear any existing mapping file reference to force filesystem discovery.
	env := os.Environ()
	filteredEnv := make([]string, 0, len(env))
	for _, e := range env {
		if !strings.HasPrefix(e, "MAESTRO_TEST_MAPPING_FILE=") {
			filteredEnv = append(filteredEnv, e)
		}
	}
	cmd.Env = append(filteredEnv,
		fmt.Sprintf("PLAYWRIGHT_BROWSERS_PATH=%s/..", paths.chromium),
	)

	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	if err := cmd.Run(); err != nil {
		logger.Warn("playwright --list failed", "stderr", stderr.String(), "stdout", stdout.String())
		return nil, fmt.Errorf("failed to list tests: %w", err)
	}

	// The JSON reporter outputs a JSON object, but there may be other text before/after
	// Find the JSON object by looking for the opening brace
	jsonBytes := stdout.Bytes()
	startIdx := bytes.IndexByte(jsonBytes, '{')
	if startIdx == -1 {
		logger.Warn("No JSON object in playwright list output", "raw_output", stdout.String())
		return nil, fmt.Errorf("no JSON object found in playwright list output")
	}
	jsonBytes = jsonBytes[startIdx:]

	// Parse JSON output
	var output PlaywrightTestListOutput
	if err := json.Unmarshal(jsonBytes, &output); err != nil {
		logger.Warn("Failed to parse playwright list output", "raw_output", stdout.String())
		return nil, fmt.Errorf("failed to parse playwright list output: %w", err)
	}
	// Extract unique test files from the nested suite structure
	testFiles := extractTestFiles(output.Suites)
	if len(testFiles) == 0 {
		logger.Warn("No tests found in playwright list output", "raw_output", stdout.String()[:min(500, len(stdout.String()))])
	}

	return testFiles, nil
}

// extractTestFiles recursively extracts unique test file names from Playwright suites.
func extractTestFiles(suites []PlaywrightSuite) []string {
	seen := make(map[string]bool)
	var result []string

	var extract func(suites []PlaywrightSuite)
	extract = func(suites []PlaywrightSuite) {
		for _, suite := range suites {
			// Check suite file
			if suite.File != "" {
				filename := filepath.Base(suite.File)
				if strings.HasSuffix(filename, ".spec.ts") && !seen[filename] {
					seen[filename] = true
					result = append(result, filename)
				}
			}
			// Check spec files
			for _, spec := range suite.Specs {
				if spec.File != "" {
					filename := filepath.Base(spec.File)
					if strings.HasSuffix(filename, ".spec.ts") && !seen[filename] {
						seen[filename] = true
						result = append(result, filename)
					}
				}
			}
			// Recurse into nested suites
			extract(suite.Suites)
		}
	}

	extract(suites)
	return result
}

// rlocation resolves a runfiles path to an absolute path.
func rlocation(t *testing.T, rlocationPath string) string {
	if rlocationPath == "" {
		return ""
	}
	r, err := runfiles.New()
	if err != nil {
		t.Fatalf("Failed to create runfiles resolver: %v", err)
	}
	absPath, err := r.Rlocation(rlocationPath)
	if err != nil {
		t.Fatalf("Failed to resolve runfiles path %q: %v", rlocationPath, err)
	}
	return absPath
}

// resolveUITestConfigPath resolves the path to the UI test config file.
func resolveUITestConfigPath(t *testing.T) string {
	if rlocationPath := os.Getenv("UI_TEST_CONFIG"); rlocationPath != "" {
		return rlocation(t, rlocationPath)
	}

	localPath := "ui-test/ui_test_config.toml"
	if _, err := os.Stat(localPath); err == nil {
		return localPath
	}

	t.Fatal("Could not find UI test config file. Set UI_TEST_CONFIG env var or run from workspace root.")
	return ""
}

// parseShellArgs parses a shell-style argument string, respecting quotes.
func parseShellArgs(s string) ([]string, error) {
	var args []string
	var current strings.Builder
	var inSingleQuote, inDoubleQuote bool

	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c == '\'' && !inDoubleQuote:
			inSingleQuote = !inSingleQuote
		case c == '"' && !inSingleQuote:
			inDoubleQuote = !inDoubleQuote
		case c == ' ' && !inSingleQuote && !inDoubleQuote:
			if current.Len() > 0 {
				args = append(args, current.String())
				current.Reset()
			}
		default:
			current.WriteByte(c)
		}
	}

	if inSingleQuote || inDoubleQuote {
		return nil, fmt.Errorf("unclosed quote in args: %s", s)
	}

	if current.Len() > 0 {
		args = append(args, current.String())
	}

	return args, nil
}
