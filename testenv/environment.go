// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package testenv

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/moduleloader"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/authz"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptserver"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptworkflow"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/signalstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/staticurl"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporaltest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantmanager"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
	"github.com/dsx-ai-factory/remediation-orchestrator/testenv/postgres"
)

// --- Ambient feature flag helpers for integration workflows ---
type (
	getAllFeatureFlagsFromStoreArgs   struct{}
	getAllFeatureFlagsFromStoreResult struct {
		Flags map[string]bool
	}
)

type integrationActivities struct {
	store store.Store
}

type executeFunctionWorkflowFunc func(
	workflow.Context,
	*scriptrt.Script,
	string,
	*scriptrt.Args,
	map[string]*scriptrt.Script,
) (any, error)

func (ia *integrationActivities) getAllFeatureFlagsFromStore(ctx context.Context, _ getAllFeatureFlagsFromStoreArgs) (*getAllFeatureFlagsFromStoreResult, error) {
	flags, err := ia.store.GetAllFeatureFlags(ctx)
	if err != nil {
		return nil, err
	}
	return &getAllFeatureFlagsFromStoreResult{Flags: flags}, nil
}

// meterProviderMu synchronizes the critical section where a Environment sets
// the global OTEL MeterProvider and then creates modules that capture it.
// Without this, parallel test suites race on the global and a module may bind
// to a MeterProvider (and ManualReader) that belongs to a different test.
var meterProviderMu sync.Mutex

// Environment provides a complete in-process Remediation Orchestrator environment for testing
type Environment struct {
	// Test context
	ctx    context.Context
	cancel context.CancelFunc
	logger *slog.Logger

	clusterID    string
	datacenterID string

	// Core Remediation Orchestrator services - direct access to primitives
	TemporalService temporaltest.TemporalInstance

	Maestro     *core.Maestro
	Store       store.Store
	SignalStore signalstore.Client
	Pool        *pgxpool.Pool

	Runtime                *scriptrt.Runtime
	LoadedModules          *scriptrt.Modules
	ScriptServer           *scriptserver.ScriptServer
	TemporalWorker         worker.Worker
	TenantWorkflowExecutor *workflowexec.TenantExecutor

	// HTTP server for API testing
	MaestroMux   *http.ServeMux
	AuthMux      *authz.AuthorizedMux // wraps MaestroMux; set before the SetupEnvBeforeServerListenHook runs
	HTTPServer   *http.Server
	ServerURL    string
	serverClosed chan struct{}

	// Tenant management (non-nil when using real DB)
	TenantStore       tenantstore.TenantStore
	TenantManager     *tenantmanager.TenantManager
	tenantConfigTOML  string
	processDatacenter string
	processCSP        string

	// Configuration
	Config Config

	// Metrics testing
	MetricReader *sdkmetric.ManualReader // In-memory reader for OTEL metrics assertions

	// Ambient feature flags
	getAllFeatureFlagsFn           temporalutil.ExecuteActivityFunc[getAllFeatureFlagsFromStoreArgs, getAllFeatureFlagsFromStoreResult]
	executeFunctionWorkflow        executeFunctionWorkflowFunc
	executeFunctionDurableWorkflow executeFunctionWorkflowFunc

	runtimeBuilder  scriptworkflow.RuntimeBuilder
	cleanups        []func() error
	closeMu         sync.Mutex
	activityDrain   *activityDrain
	stopWorker      func()
	closed          bool
	releaseServices func() error

	callsMu sync.Mutex
	calls   []Call
}

// Call is a module function call a script made, for tests to assert on.
type Call struct {
	Name       string
	Args       []any
	Kwargs     map[string]any
	WorkflowID string
	Time       time.Time
}

// Config holds the configuration for the test environment.
type Config struct {
	TempDir    string
	PostgreSQL postgres.Config
	// StartPostgreSQL lets Go suites reuse databases. Nil means postgres.Start.
	StartPostgreSQL func(context.Context, postgres.Config) (*postgres.Instance, error)
	// TemporalServer is borrowed by Go suites that share a server. Nil owns a new server.
	TemporalServer *temporaltest.Server
	// MetricsHandler receives Temporal and script execution metrics. The caller
	// owns its lifetime; nil preserves the SDK's default metrics behavior.
	MetricsHandler client.MetricsHandler
	// TracingInterceptor is installed on the namespace client; Temporal forwards
	// its worker hooks automatically.
	// The caller owns its tracer provider/exporter and keeps them alive through Close.
	TracingInterceptor interceptor.Interceptor
	// TraceScriptFunctions opts in to function spans; requires TracingInterceptor.
	TraceScriptFunctions bool
	// Services supplies persistent dependencies for application restart tests.
	// The application borrows them and owns only its clients and runtime.
	Services *Services
	// WorkerIdentity distinguishes application instances in actual Temporal history.
	WorkerIdentity string
	Simulators     map[string]Simulator

	// Test metadata
	TestName string

	MockDB           bool // If false, uses in-memory store
	EnableTemporalUI bool // Whether to enable the Temporal UI

	// HTTP server port (0 = random port)
	HTTPPort int
	// Optional: Pre-created listener for HTTP server (avoids port race conditions)
	// If provided, HTTPPort is ignored and the listener's port is used.
	// The HTTP server takes ownership of the listener and closes it on shutdown.
	HTTPListener net.Listener

	// Context timeout (0 = use default of 120 seconds)
	Timeout time.Duration
	// ActivityDrainTimeout bounds each Close attempt while canceled handlers unwind.
	// Zero uses ten seconds; a timeout preserves resources and the Services lease.
	ActivityDrainTimeout time.Duration
	// SkipSleep advances sleeps in branches that execute script calls.
	// Background branches and timers keep their normal waits.
	SkipSleep bool
	// ActivityHook runs before every activity attempt when set.
	ActivityHook ActivityHook
	// ShortRetries keeps every activity's retry policy with every wait
	// shortened.
	ShortRetries bool
	// FastScheduling starts an owned Temporal server with
	// temporaltest.WithFastScheduling. A borrowed server keeps its own settings.
	FastScheduling bool

	// Module configuration
	RawTOMLConfig           string            // Raw TOML config string (e.g., from a file)
	RawTOMLOverrides        []string          // Deep-merged over RawTOMLConfig in order
	ModuleConfigs           map[string]string // module name -> TOML config (merged after RawTOMLConfig)
	AdditionalModuleConfigs map[string]string // module name -> additional TOML config to append (applied after simulators)

	AdditionalModules []scriptrt.ModuleOptions

	// SetupEnvBeforeServerListenHook is an optional callback to configure the environment
	// before the HTTP server starts listening. It's called after the base routes are
	// registered but before the server starts. Used by integration_ui.go to register
	// UI-specific routes without modifying this file.
	SetupEnvBeforeServerListenHook func(*Environment)
	// SetupEnvBeforeWorkerStartHook is an optional callback for tests that need to
	// register workflows or activities after modules are loaded but before the
	// Temporal worker starts polling.
	SetupEnvBeforeWorkerStartHook func(*Environment) error

	// StaticProvider is an optional static URL provider for resolving cache-busted
	// asset URLs (e.g. Vite manifest-backed). When nil, a noop lookup is used.
	StaticProvider staticurl.Provider

	// Scripts to preload
	Scripts map[string]string // script name -> script content

	// Secrets to be detected by the secrets interceptor
	Secrets map[string]string // secret name -> secret value

	// UseDynamicModuleLoading enables the dynamic module loading path.
	// When true, module config is loaded dynamically from the tenant store
	// at workflow runtime instead of being loaded statically at startup.
	UseDynamicModuleLoading bool
	// TenantWorkflowMode overrides the startup-derived execution mode for tests
	// that exercise tenant routing independently of dynamic module loading.
	TenantWorkflowMode *workflowexec.Mode
	// DynamicDefinitionOptions are passed to both dynamic activity and workflow definitions.
	DynamicDefinitionOptions []moduleloader.DynamicDefinitionOption
	ModuleLoadOptions        []moduleloader.ModuleLoadOption

	// Authorization
	Authorizer   authz.Authorizer // nil → AllowAllAuthorizer
	TestUserRole string           // non-empty → inject this role for all requests (overridable per-request via X-Test-Role header)
}

// New starts the existing Remediation Orchestrator test harness without Go testing or Bazel asset lookup.
// If initialization and cleanup fail without shared Services, a non-nil result
// is a cleanup-only handle. Retry Close on it; do not use it as an application.
func New(parent context.Context, logger *slog.Logger, cfg Config, opts ...Option) (result *Environment, resultErr error) {
	if err := parent.Err(); err != nil {
		return nil, err
	}
	timeout := cfg.Timeout
	if timeout == 0 {
		timeout = 120 * time.Second
	}
	ctx, cancel := context.WithTimeout(parent, timeout)
	env := &Environment{
		ctx: ctx, cancel: cancel, logger: logger, Config: cfg,
		MaestroMux:   http.NewServeMux(),
		serverClosed: make(chan struct{}),
	}
	initialized := false
	defer func() {
		// Fatal/Skip use Goexit, and panics do not set the returned error.
		if !initialized {
			closeErr := env.Close()
			if closeErr != nil {
				if env.releaseServices != nil {
					env.Config.Services.retainApplicationCleanup(env.Close)
				} else {
					result = env
				}
			}
			if resultErr == nil && closeErr != nil {
				logger.Error("cleanup after aborted initialization", "error", closeErr)
			}
			resultErr = errors.Join(resultErr, closeErr)
		}
	}()
	if listener := env.Config.HTTPListener; listener != nil {
		// Ownership begins before initialization, which can fail before Serve.
		env.cleanups = append(env.cleanups, func() error {
			err := listener.Close()
			if errors.Is(err, net.ErrClosed) {
				return nil
			}
			return err
		})
	}
	for _, opt := range opts {
		opt(env)
	}
	if err := env.initialize(env.clusterID, env.datacenterID); err != nil {
		return nil, err
	}
	initialized = true
	return env, nil
}

// Option configures an Environment before it initializes.
type Option func(*Environment)

// WithClusterIDTestOption sets the cluster ID the environment initializes with.
func WithClusterIDTestOption(clusterID string) Option {
	return func(env *Environment) {
		env.clusterID = clusterID
	}
}

// WithDatacenterIDTestOption sets the datacenter ID the environment initializes with.
func WithDatacenterIDTestOption(datacenterID string) Option {
	return func(env *Environment) {
		env.datacenterID = datacenterID
	}
}

// Close releases resources in reverse startup order, including failed initialization.
func (env *Environment) Close() error {
	env.closeMu.Lock()
	defer env.closeMu.Unlock()
	if env.closed {
		return nil
	}
	env.cancel()
	if env.stopWorker != nil {
		env.stopWorker()
		env.stopWorker = nil
	}
	if env.activityDrain != nil {
		timeout := env.Config.ActivityDrainTimeout
		if timeout <= 0 {
			timeout = 10 * time.Second
		}
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		err := env.activityDrain.wait(ctx)
		cancel()
		if err != nil {
			return fmt.Errorf("drain application activities: %w", err)
		}
	}
	var errs []error
	for i := len(env.cleanups) - 1; i >= 0; i-- {
		if env.cleanups[i] == nil {
			continue
		}
		if err := env.cleanups[i](); err != nil {
			errs = append(errs, err)
		} else {
			env.cleanups[i] = nil
		}
	}
	if len(errs) == 0 && env.releaseServices != nil {
		if err := env.releaseServices(); err != nil {
			errs = append(errs, err)
		} else {
			env.releaseServices = nil
		}
	}
	env.closed = len(errs) == 0
	return errors.Join(errs...)
}

func (env *Environment) RuntimeBuilder() scriptworkflow.RuntimeBuilder { return env.runtimeBuilder }
func (env *Environment) TenantConfigTOML() string                      { return env.tenantConfigTOML }

// Simulator supplies the existing loader with local configuration and an owned cleanup.
type Simulator interface {
	Start(context.Context) (moduleName, config string, cleanup func() error, err error)
}
