// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package temporaltest

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/lmittmann/tint"
	"github.com/neilotoole/slogt"
	"go.temporal.io/api/enums/v1"
	nexuspb "go.temporal.io/api/nexus/v1"
	"go.temporal.io/api/operatorservice/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/workflow"
	"go.temporal.io/server/common/authorization"
	"go.temporal.io/server/common/cluster"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/dynamicconfig"
	temporallog "go.temporal.io/server/common/log"
	temporaltag "go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/membership/static"
	servernamespace "go.temporal.io/server/common/namespace"
	sqliteplugin "go.temporal.io/server/common/persistence/sql/sqlplugin/sqlite"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/components/nexusoperations"
	sqliteschema "go.temporal.io/server/schema/sqlite"
	"go.temporal.io/server/temporal"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/freeport"
)

// TemporalInstance is an interface for interacting with a Temporal server instance
type TemporalInstance interface {
	// GetClient returns the Temporal client
	GetClient() client.Client

	// GetAddress returns the address of the Temporal server
	GetAddress() string

	// GetNamespace returns the namespace used by this instance (needed for tests)
	GetNamespace() string

	// Shutdown cleans up resources used by this instance
	Shutdown()
}

// Server holds the components of a shared Temporal server instance
type Server struct {
	// Server components
	server     temporal.Server
	serverConf *config.Config

	// Client components
	client     client.Client
	clientOpts client.Options

	// Management
	ctx       context.Context
	cancel    context.CancelFunc
	logger    *slog.Logger
	startDone chan struct{}
	startErr  error
	closeMu   sync.Mutex
	closed    bool
}

// namespaceTemporalInstance represents a Temporal instance for a specific namespace
type namespaceTemporalInstance struct {
	// Client components
	client     client.Client
	clientOpts client.Options

	// Reference to the shared server
	sharedServer *Server

	// Namespace-specific info
	namespace string
	logger    *slog.Logger
}

// Log adapters
type clientSlogAdapter struct {
	mu     sync.Mutex
	logger *slog.Logger
}

func (a *clientSlogAdapter) Debug(msg string, keyvals ...interface{}) {
	a.mu.Lock()
	defer a.mu.Unlock()

	defer func() {
		if r := recover(); r != nil {
			println("panic from slog, likely called after test ended.")
		}
	}()

	a.logger.Debug(msg, keyValsToAttrs(keyvals)...)
}

func (a *clientSlogAdapter) Info(msg string, keyvals ...interface{}) {
	a.mu.Lock()
	defer a.mu.Unlock()

	defer func() {
		if r := recover(); r != nil {
			println("panic from slog, likely called after test ended.")
		}
	}()

	a.logger.Info(msg, keyValsToAttrs(keyvals)...)
}

func (a *clientSlogAdapter) Warn(msg string, keyvals ...interface{}) {
	a.mu.Lock()
	defer a.mu.Unlock()

	defer func() {
		if r := recover(); r != nil {
			println("panic from slog, likely called after test ended.")
		}
	}()

	a.logger.Warn(msg, keyValsToAttrs(keyvals)...)
}

func (a *clientSlogAdapter) Error(msg string, keyvals ...interface{}) {
	a.mu.Lock()
	defer a.mu.Unlock()

	defer func() {
		if r := recover(); r != nil {
			println("panic from slog, likely called after test ended.")
		}
	}()

	a.logger.Error(msg, keyValsToAttrs(keyvals)...)
}

// keyValsToAttrs converts a list of alternating key/value pairs to slog.Attr
func keyValsToAttrs(keyvals []interface{}) []any {
	if len(keyvals) == 0 {
		return nil
	}

	attrs := make([]any, 0, len(keyvals)/2)
	for i := 0; i < len(keyvals); i += 2 {
		if i+1 < len(keyvals) {
			key, ok := keyvals[i].(string)
			if !ok {
				key = fmt.Sprintf("%v", keyvals[i])
			}
			attrs = append(attrs, key, keyvals[i+1])
		}
	}
	return attrs
}

// panicOnFatalLogger wraps Temporal's noop logger but converts Fatal calls
// into panics. Temporal's RPCFactory.createGRPCListener calls logger.Fatal
// when net.Listen fails, and the noop logger silently swallows it, causing a
// nil listener to be cached and later passed to grpc.(*Server).Serve -- which
// panics in an unrecoverable child goroutine. By panicking here instead, the
// failure occurs in the same goroutine as server.Start(), where our recover()
// can catch it and retry.
type panicOnFatalLogger struct {
	inner temporallog.Logger
}

func (l *panicOnFatalLogger) Debug(msg string, tags ...temporaltag.Tag) { l.inner.Debug(msg, tags...) }

func (l *panicOnFatalLogger) Info(msg string, tags ...temporaltag.Tag) { l.inner.Info(msg, tags...) }

func (l *panicOnFatalLogger) Warn(msg string, tags ...temporaltag.Tag) { l.inner.Warn(msg, tags...) }

func (l *panicOnFatalLogger) Error(msg string, tags ...temporaltag.Tag) { l.inner.Error(msg, tags...) }

func (l *panicOnFatalLogger) DPanic(msg string, tags ...temporaltag.Tag) {
	panic(fmt.Sprintf("temporal DPanic: %s", msg))
}

func (l *panicOnFatalLogger) Panic(msg string, tags ...temporaltag.Tag) {
	panic(fmt.Sprintf("temporal Panic: %s", msg))
}

func (l *panicOnFatalLogger) Fatal(msg string, tags ...temporaltag.Tag) {
	panic(fmt.Sprintf("temporal Fatal: %s", msg))
}

func (l *panicOnFatalLogger) With(tags ...temporaltag.Tag) temporallog.Logger {
	return &panicOnFatalLogger{inner: temporallog.With(l.inner, tags...)}
}

var (
	// Global shared instance
	sharedTemporal   *Server
	sharedTemporalMu sync.Mutex

	namespaceRegistrationMu sync.Mutex
)

// SetupInProcessTemporal creates a new Temporal server in-process with a SQLite backend for tests
func SetupInProcessTestTemporal(t *testing.T) *Server {
	instance, err := SetupInProcessTemporal(slogt.New(t, slogt.Factory(func(w io.Writer) slog.Handler {
		return tint.NewHandler(w, &tint.Options{Level: slog.LevelInfo})
	})))
	if err != nil {
		t.Fatalf("failed to setup Temporal server: %v", err)
	}
	return instance
}

// SetupInProcessTemporal creates a new Temporal server in-process with a SQLite backend
func SetupInProcessTemporal(logger *slog.Logger) (*Server, error) {
	return StartServer(context.Background(), logger)
}

// StartServer owns an in-process server and its SQLite state. Call Close after
// closing namespace clients and workers, including when the parent is cancelled.
func StartServer(parent context.Context, logger *slog.Logger, options ...ServerOption) (_ *Server, resultErr error) {
	if err := parent.Err(); err != nil {
		return nil, err
	}
	// Cancellation bounds startup. Once ready, the owner closes workers and
	// namespace clients before stopping their backing server.
	ctx, cancel := context.WithCancel(context.WithoutCancel(parent))
	stopStartupCancellation := context.AfterFunc(parent, cancel)
	defer stopStartupCancellation()
	instance := &Server{ctx: ctx, cancel: cancel, logger: logger}
	defer func() {
		if resultErr != nil {
			if closeErr := instance.Close(); closeErr != nil && !errors.Is(resultErr, closeErr) {
				resultErr = errors.Join(resultErr, closeErr)
			}
		}
	}()
	dbPath := filepath.Join(os.TempDir(), fmt.Sprintf("temporal-%s.db", uuid.New().String()))
	var serverAddr string

	// Enable the frontend's HTTP listener on the fifth port so the test server
	// can dispatch real Nexus requests to worker-target endpoints.
	createErr := freeport.FindN(5, func(ports []int) (retErr error) {
		defer func() {
			if r := recover(); r != nil {
				retErr = fmt.Errorf("temporal server panicked: %v", r)
			}
		}()
		if err := ctx.Err(); err != nil {
			return err
		}
		serverAddr = fmt.Sprintf("127.0.0.1:%d", ports[0])
		var err error
		instance.server, instance.serverConf, err = getTemporalServer(ctx, dbPath, ports[0], ports[1], ports[2], ports[3], ports[4], options)
		return err
	}, freeport.RetryIf(func(error) bool { return ctx.Err() == nil }))
	if createErr != nil {
		return nil, fmt.Errorf("create Temporal server: %w", createErr)
	}

	instance.startDone = make(chan struct{})
	go func() {
		defer close(instance.startDone)
		defer func() {
			if r := recover(); r != nil {
				instance.startErr = fmt.Errorf("Temporal server panicked during Start: %v", r)
			}
		}()
		instance.startErr = instance.server.Start()
	}()
	instance.clientOpts = client.Options{
		HostPort:  serverAddr,
		Namespace: "default",
		Logger:    &clientSlogAdapter{logger: logger.With("component", "temporal-client")},
	}
	backoff := 100 * time.Millisecond
	var readyErr error
	for range 30 {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		select {
		case <-instance.startDone:
			if instance.startErr != nil {
				return nil, fmt.Errorf("Temporal server Start: %w", instance.startErr)
			}
			return nil, errors.New("Temporal server stopped before becoming ready")
		default:
		}
		if instance.client == nil {
			instance.client, readyErr = client.Dial(instance.clientOpts)
		}
		if instance.client != nil {
			readyCtx, readyCancel := context.WithTimeout(ctx, time.Second)
			_, readyErr = instance.client.WorkflowService().ListNamespaces(readyCtx, &workflowservice.ListNamespacesRequest{})
			readyCancel()
			if readyErr == nil {
				if parentErr := parent.Err(); parentErr != nil {
					return nil, parentErr
				}
				logger.Info("Temporal server setup complete", "address", serverAddr)
				return instance, nil
			}
		}
		if err := waitForRetry(ctx, backoff); err != nil {
			return nil, err
		}
		backoff = min(backoff*2, 2*time.Second)
	}
	return nil, fmt.Errorf("Temporal server did not become ready: %w", readyErr)
}

func waitForRetry(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// ServerOption changes the dynamic config of a server StartServer creates.
type ServerOption func(dynamicconfig.StaticClient)

// WithFastScheduling removes the timer and dispatch delays a multi-host server
// needs. Tests that rely on Temporal's default timing must not use it.
func WithFastScheduling() ServerOption {
	return func(dynConf dynamicconfig.StaticClient) {
		// The default 1s shift delays every timer, activity retries included, by up
		// to a second; a single in-process server has no clock skew to absorb.
		dynConf[dynamicconfig.TimerProcessorMaxTimeShift.Key()] = time.Millisecond
		// At the default 20 polls a second, every workflow and activity task waits
		// up to 50ms for the history queues to hand it to matching.
		dynConf[dynamicconfig.TransferProcessorMaxPollRPS.Key()] = 100000
		dynConf[dynamicconfig.TimerProcessorMaxPollRPS.Key()] = 100000
		// A task that misses a waiting poller on a child partition is forwarded to
		// the root; when the root has no poller either, it waits 2s before retrying.
		dynConf[dynamicconfig.MatchingNumTaskqueueReadPartitions.Key()] = 1
		dynConf[dynamicconfig.MatchingNumTaskqueueWritePartitions.Key()] = 1
	}
}

type TemporalClientOption func(*client.Options)

// WithMetricsHandler routes SDK metrics to the caller-owned handler.
func WithMetricsHandler(handler client.MetricsHandler) TemporalClientOption {
	return func(o *client.Options) { o.MetricsHandler = handler }
}

// WithInterceptors appends interceptors without replacing namespace context propagation.
func WithInterceptors(interceptors ...interceptor.ClientInterceptor) TemporalClientOption {
	return func(o *client.Options) { o.Interceptors = append(o.Interceptors, interceptors...) }
}

func WithContextPropagators(propagators ...workflow.ContextPropagator) TemporalClientOption {
	return func(o *client.Options) {
		o.ContextPropagators = propagators
	}
}

// GetSharedTemporal returns a namespace-specific Temporal instance
func GetSharedTemporal(t *testing.T, options ...TemporalClientOption) TemporalInstance {
	server, err := GetSharedServer(t.Context(), slogt.New(t))
	if err != nil {
		t.Fatalf("start shared Temporal server: %v", err)
	}
	instance, err := server.NewNamespace(t.Context(), slogt.New(t), t.Name(), options...)
	if err != nil {
		t.Fatalf("create Temporal namespace: %v", err)
	}
	t.Cleanup(instance.Shutdown)
	return instance
}

// GetSharedServer preserves process-wide service sharing for the existing Go suites.
// Native callers use StartServer and own the server instead.
func GetSharedServer(ctx context.Context, logger *slog.Logger) (*Server, error) {
	sharedTemporalMu.Lock()
	defer sharedTemporalMu.Unlock()
	if sharedTemporal != nil {
		return sharedTemporal, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	server, err := StartServer(context.Background(), logger, WithFastScheduling())
	if err != nil {
		return nil, err
	}
	sharedTemporal = server
	return server, nil
}

// NewNamespace creates a client with the propagators required by its owner.
func (s *Server) NewNamespace(ctx context.Context, namespaceLogger *slog.Logger, name string, options ...TemporalClientOption) (TemporalInstance, error) {
	namespaceRegistrationMu.Lock()
	defer namespaceRegistrationMu.Unlock()
	namespace := fmt.Sprintf("test-namespace-%s", uuid.New().String())
	logger := namespaceLogger.With("namespace", namespace)
	namespaceClient, err := client.NewNamespaceClient(client.Options{
		HostPort: s.GetAddress(),
		Logger:   &clientSlogAdapter{logger: logger.With("component", "temporal-namespace-client")},
	})
	if err != nil {
		return nil, fmt.Errorf("create namespace client: %w", err)
	}
	defer namespaceClient.Close()
	registrationCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err = namespaceClient.Register(registrationCtx, &workflowservice.RegisterNamespaceRequest{
		Namespace:                        namespace,
		WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour),
		Description:                      fmt.Sprintf("Test namespace for %s", name),
	}); err != nil {
		return nil, fmt.Errorf("register namespace: %w", err)
	}
	return s.connectNamespace(ctx, namespaceLogger, namespace, options...)
}

// ConnectNamespace opens an application-owned client without creating or replacing
// a namespace. Closing it leaves the server and its durable executions intact.
func (s *Server) ConnectNamespace(ctx context.Context, logger *slog.Logger, namespace string, options ...TemporalClientOption) (TemporalInstance, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if namespace == "" {
		return nil, fmt.Errorf("existing Temporal namespace is required")
	}
	if _, err := s.client.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: namespace}); err != nil {
		return nil, fmt.Errorf("describe existing namespace: %w", err)
	}
	return s.connectNamespace(ctx, logger, namespace, options...)
}

func (s *Server) connectNamespace(ctx context.Context, namespaceLogger *slog.Logger, namespace string, options ...TemporalClientOption) (TemporalInstance, error) {
	logger := namespaceLogger.With("namespace", namespace)
	clientOpts := client.Options{
		HostPort:  s.GetAddress(),
		Namespace: namespace,
		Logger:    &clientSlogAdapter{logger: logger.With("component", "temporal-client")},
	}
	for _, option := range options {
		option(&clientOpts)
	}
	c, err := client.DialContext(ctx, clientOpts)
	if err != nil {
		return nil, fmt.Errorf("create namespace client: %w", err)
	}
	return &namespaceTemporalInstance{client: c, clientOpts: clientOpts, sharedServer: s, namespace: namespace, logger: logger}, nil
}

// CreateNexusEndpoint registers a Nexus endpoint that routes to a worker task queue.
//
// An endpoint is a cluster-wide record mapping a name to one namespace and one task
// queue; callers name the endpoint and the server does the routing. Because the
// record is cluster-wide while each test gets its own namespace, the name must be
// unique per test - two tests sharing a name would route each other's operations to
// the wrong namespace. Use NexusEndpointName to derive one.
//
// The test server accepts hyphens in endpoint names but rejects underscores;
// NexusEndpointName normalizes namespace underscores for this reason.
func CreateNexusEndpoint(t *testing.T, c client.Client, name, namespace, taskQueue string) {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	resp, err := c.OperatorService().CreateNexusEndpoint(ctx, &operatorservice.CreateNexusEndpointRequest{
		Spec: &nexuspb.EndpointSpec{
			Name: name,
			Target: &nexuspb.EndpointTarget{
				Variant: &nexuspb.EndpointTarget_Worker_{
					Worker: &nexuspb.EndpointTarget_Worker{
						Namespace: namespace,
						TaskQueue: taskQueue,
					},
				},
			},
		},
	})
	if _, exists := errors.AsType[*serviceerror.AlreadyExists](err); exists {
		t.Fatalf("Nexus endpoint %q already exists on the shared cluster; endpoint names must be unique per test", name)
	}
	if err != nil {
		t.Fatalf("create Nexus endpoint %q: %v", name, err)
	}

	// The server is shared across the whole test binary, so leaving endpoints behind
	// would leak them into later tests whose namespaces no longer exist.
	endpoint := resp.GetEndpoint()
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cleanupCancel()

		_, err := c.OperatorService().DeleteNexusEndpoint(cleanupCtx, &operatorservice.DeleteNexusEndpointRequest{
			Id:      endpoint.GetId(),
			Version: endpoint.GetVersion(),
		})
		if err != nil {
			t.Logf("Failed to delete Nexus endpoint %q: %v", name, err)
		}
	})
}

// NexusEndpointName derives a per-test endpoint name from a namespace.
//
// Test namespaces are UUID-suffixed, which already satisfies the endpoint name
// rules: hyphens are legal and a UUID ends alphanumeric. Underscores are not, so
// callers must not pass a prefix containing one.
func NexusEndpointName(prefix, namespace string) string {
	return prefix + "-" + strings.ReplaceAll(namespace, "_", "-")
}

// GetClient returns the Temporal client
func (s *Server) GetClient() client.Client {
	return s.client
}

// GetAddress returns the address of the Temporal server
func (s *Server) GetAddress() string {
	return s.clientOpts.HostPort
}

// Shutdown stops the Temporal server
func (s *Server) Shutdown() {
	if err := s.Close(); err != nil {
		s.logger.Error("Temporal shutdown failed", "error", err)
	}
}

// Close waits for the blocking server Start call to finish before closing its client.
// Its caller may retry when graceful shutdown exceeds the bounded wait.
func (s *Server) Close() error {
	s.closeMu.Lock()
	defer s.closeMu.Unlock()
	if s.closed {
		return nil
	}
	s.cancel()
	if s.startDone != nil {
		timer := time.NewTimer(10 * time.Second)
		defer timer.Stop()
		select {
		case <-s.startDone:
			if s.startErr != nil {
				if err := s.server.Stop(); err != nil {
					return errors.Join(s.startErr, err)
				}
			}
		case <-timer.C:
			return errors.New("Temporal server shutdown exceeded 10 seconds")
		}
	} else if s.server != nil {
		if err := s.server.Stop(); err != nil {
			return err
		}
	}
	if s.client != nil {
		s.client.Close()
	}
	s.closed = true
	return s.startErr
}

// GetClient returns the Temporal client for this namespace
func (n *namespaceTemporalInstance) GetClient() client.Client {
	return n.client
}

// GetAddress returns the address of the Temporal server
func (n *namespaceTemporalInstance) GetAddress() string {
	return n.clientOpts.HostPort
}

// GetNamespace returns the namespace used by this instance
func (n *namespaceTemporalInstance) GetNamespace() string {
	return n.namespace
}

// Shutdown cleans up just this namespace instance
func (n *namespaceTemporalInstance) Shutdown() {
	if n.client != nil {
		n.client.Close()
	}

	// Note: Temporal doesn't provide a direct API to delete namespaces through the client
	// For test environments, we can simply close the client and let the namespace
	// be automatically cleaned up when the test environment is destroyed

	n.logger.Info("Namespace-specific Temporal instance shutdown complete", "namespace", n.namespace)
}

// GetAvailableListener returns a TCP listener bound to an available port.
// The caller is responsible for closing the listener.
// The port can be obtained via listener.Addr().(*net.TCPAddr).Port
func GetAvailableListener() (net.Listener, error) {
	addr, err := net.ResolveTCPAddr("tcp", "0.0.0.0:0")
	if err != nil {
		return nil, err
	}

	l, err := net.ListenTCP("tcp", addr)
	if err != nil {
		return nil, err
	}

	return l, nil
}

// getTemporalServer wraps getTemporalServerInternal with retries to work
// around a race in the Temporal server where gRPC listeners can end up nil
// under heavy parallel test execution (e.g. --runs_per_test=100), causing a
// nil-pointer panic in grpc.(*Server).Serve.
func getTemporalServer(ctx context.Context, dbPath string, frontendPort, historyPort, matchingPort, workerPort, frontendHTTPPort int, options []ServerOption) (temporal.Server, *config.Config, error) {
	const maxRetries = 5
	var lastErr error
	for attempt := range maxRetries {
		server, conf, err := getTemporalServerInternal(ctx, dbPath, frontendPort, historyPort, matchingPort, workerPort, frontendHTTPPort, options)
		if err == nil {
			return server, conf, nil
		}
		if server != nil {
			server.Stop()
		}
		lastErr = err
		if attempt < maxRetries-1 {
			if retryErr := waitForRetry(ctx, min(time.Duration(100*(1<<attempt))*time.Millisecond, 2*time.Second)); retryErr != nil {
				return nil, nil, retryErr
			}
		}
	}
	return nil, nil, fmt.Errorf("getTemporalServer failed after %d attempts: %w", maxRetries, lastErr)
}

func getTemporalServerInternal(ctx context.Context, dbPath string, frontendPort, historyPort, matchingPort, workerPort, frontendHTTPPort int, options []ServerOption) (temporal.Server, *config.Config, error) {
	host := "127.0.0.1"
	namespace := "default"
	clusterName := "active"

	hostPort := fmt.Sprintf("%s:%d", host, frontendPort)

	conf := &config.Config{
		Persistence: config.Persistence{
			DefaultStore:     "sqlite-default",
			VisibilityStore:  "sqlite-default",
			NumHistoryShards: 1,
			DataStores: map[string]config.DataStore{
				"sqlite-default": {
					SQL: &config.SQL{
						PluginName: sqliteplugin.PluginName,
						ConnectAttributes: map[string]string{
							"mode":  "memory",
							"cache": "shared",
						},
						DatabaseName: dbPath,
					},
				},
			},
		},
		ClusterMetadata: &cluster.Config{
			EnableGlobalNamespace:    false,
			FailoverVersionIncrement: 10,
			MasterClusterName:        clusterName,
			CurrentClusterName:       clusterName,
			ClusterInformation: map[string]cluster.ClusterInformation{
				clusterName: {
					Enabled:                true,
					InitialFailoverVersion: int64(1),
					RPCAddress:             hostPort,
					ClusterID:              uuid.NewString(),
				},
			},
		},
		DCRedirectionPolicy: config.DCRedirectionPolicy{
			Policy: "noop",
		},
		Services: map[string]config.Service{
			"frontend": {
				RPC: config.RPC{
					GRPCPort: frontendPort,
					// Nexus dispatches worker-target operations through this listener.
					HTTPPort:        frontendHTTPPort,
					BindOnLocalHost: true,
				},
			},
			"history": {
				RPC: config.RPC{
					GRPCPort:        historyPort,
					BindOnLocalHost: true,
				},
			},
			"matching": {
				RPC: config.RPC{
					GRPCPort:        matchingPort,
					BindOnLocalHost: true,
				},
			},
			"worker": {
				RPC: config.RPC{
					GRPCPort:        workerPort,
					BindOnLocalHost: true,
				},
			},
		},
		Archival: config.Archival{
			History: config.HistoryArchival{
				State: "disabled",
			},
			Visibility: config.VisibilityArchival{
				State: "disabled",
			},
		},
		NamespaceDefaults: config.NamespaceDefaults{
			Archival: config.ArchivalNamespaceDefaults{
				History: config.HistoryArchivalNamespaceDefaults{
					State: "disabled",
				},
				Visibility: config.VisibilityArchivalNamespaceDefaults{
					State: "disabled",
				},
			},
		},
		PublicClient: config.PublicClient{
			HostPort: hostPort,
		},
	}

	customSearchAttributes := map[string]enums.IndexedValueType{
		"CreatedBy":          enums.INDEXED_VALUE_TYPE_KEYWORD,
		"ScriptWorkflowName": enums.INDEXED_VALUE_TYPE_KEYWORD,
		"Hostname":           enums.INDEXED_VALUE_TYPE_KEYWORD,
		"ClusterID":          enums.INDEXED_VALUE_TYPE_KEYWORD,
		"TenantUUID":         enums.INDEXED_VALUE_TYPE_KEYWORD,
	}

	sqliteNamespaceConfig, err := sqliteschema.NewNamespaceConfig(clusterName, namespace, false, customSearchAttributes)
	if err != nil {
		return nil, nil, err
	}

	resolver := servernamespace.NewDefaultReplicationResolverFactory()(sqliteNamespaceConfig.Detail)
	ns, err := servernamespace.FromPersistentState(sqliteNamespaceConfig.Detail, resolver)
	if err != nil {
		return nil, nil, err
	}
	attrMapper := ns.CustomSearchAttributesMapper()

	err = sqliteschema.CreateNamespaces(conf.Persistence.DataStores["sqlite-default"].SQL, sqliteNamespaceConfig)
	if err != nil {
		return nil, nil, err
	}

	authorizer, err := authorization.GetAuthorizerFromConfig(&conf.Global.Authorization)
	if err != nil {
		return nil, nil, err
	}

	logger := &panicOnFatalLogger{inner: temporallog.NewNoopLogger()}
	claimMapper, err := authorization.GetClaimMapperFromConfig(&conf.Global.Authorization, logger)
	if err != nil {
		return nil, nil, err
	}

	dynConf := make(dynamicconfig.StaticClient)
	dynConf[dynamicconfig.ForceSearchAttributesCacheRefreshOnRead.Key()] = true
	// Shorten the server's Nexus start retry delay so tests can observe retries
	// without waiting for the production interval.
	dynConf[nexusoperations.RetryPolicyInitialInterval.Key()] = 100 * time.Millisecond
	// The server runs a namespace's schedules only after this refresh. Tests use a
	// new namespace each, so at the default 2s every test would wait for it. A
	// shorter interval costs CPU, because every test process runs its own server.
	dynConf[dynamicconfig.NamespaceCacheRefreshInterval.Key()] = 100 * time.Millisecond
	// Applied last so a caller can override any of the defaults above.
	for _, option := range options {
		option(dynConf)
	}

	done := make(chan any)
	go func() {
		<-ctx.Done()
		close(done)
	}()

	server, err := temporal.NewServer(
		temporal.WithConfig(conf),
		temporal.ForServices(temporal.DefaultServices),
		temporal.WithStaticHosts(map[primitives.ServiceName]static.Hosts{
			primitives.FrontendService: static.SingleLocalHost(fmt.Sprintf("%s:%d", host, frontendPort)),
			primitives.HistoryService:  static.SingleLocalHost(fmt.Sprintf("%s:%d", host, historyPort)),
			primitives.MatchingService: static.SingleLocalHost(fmt.Sprintf("%s:%d", host, matchingPort)),
			primitives.WorkerService:   static.SingleLocalHost(fmt.Sprintf("%s:%d", host, workerPort)),
		}),
		temporal.WithLogger(logger),
		temporal.WithAuthorizer(authorizer),
		temporal.WithClaimMapper(func(*config.Config) authorization.ClaimMapper { return claimMapper }),
		temporal.WithDynamicConfigClient(dynConf),
		temporal.InterruptOn(done),
		temporal.WithSearchAttributesMapper(&attrMapper),
	)
	if err != nil {
		return nil, nil, err
	}

	return server, conf, nil
}

// TriggerScheduledWorkflowRun force triggers a workflow execution for a scheduled workflow.
// It will wait 10 seconds to get the workflow ID and run after triggering it.
// A run of the schedule already in progress queues the new one behind it.
func TriggerScheduledWorkflowRun(t *testing.T, ctx context.Context, tc client.Client, scheduleID string) client.WorkflowRun {
	t.Helper()
	run, err := TriggerScheduledWorkflow(ctx, tc, scheduleID, client.ScheduleTriggerOptions{Overlap: enums.SCHEDULE_OVERLAP_POLICY_BUFFER_ONE})
	if err != nil {
		t.Fatal(err)
	}
	return run
}

// TriggerScheduledWorkflow waits for the execution created by this trigger.
func TriggerScheduledWorkflow(ctx context.Context, tc client.Client, scheduleID string, options client.ScheduleTriggerOptions) (client.WorkflowRun, error) {
	if _, bounded := ctx.Deadline(); !bounded {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
	}
	start := time.Now()

	if err := tc.ScheduleClient().GetHandle(ctx, scheduleID).Trigger(ctx, options); err != nil {
		return nil, fmt.Errorf("failed to trigger schedule: %w", err)
	}

	var workflowID, runID string

	for {
		resp, err := tc.ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{Query: fmt.Sprintf("TemporalScheduledById = '%s'", scheduleID)})
		if err != nil {
			return nil, fmt.Errorf("failed to list workflows: %w", err)
		}

		for _, exec := range resp.Executions {
			if exec.GetStartTime().AsTime().After(start) {
				workflowID = exec.Execution.GetWorkflowId()
				runID = exec.Execution.GetRunId()
				break
			}
		}

		if workflowID != "" {
			break
		}

		if err := waitForRetry(ctx, 10*time.Millisecond); err != nil {
			return nil, err
		}
	}
	return tc.GetWorkflow(ctx, workflowID, runID), nil
}

// WaitForAnyActivityRetry waits for any activity retry in a running workflow to occur.
func WaitForAnyActivityRetry(ctx context.Context, tc client.Client, run client.WorkflowRun) error {
	start := time.Now()

	for {
		exec, err := tc.DescribeWorkflowExecution(ctx, run.GetID(), run.GetRunID())
		if err != nil {
			return fmt.Errorf("failed to describe workflow execution: %w", err)
		}

		if exec.WorkflowExecutionInfo.Status != enums.WORKFLOW_EXECUTION_STATUS_RUNNING {
			return fmt.Errorf("workflow is not running (status: %s)", exec.WorkflowExecutionInfo.Status)
		}

		for _, activity := range exec.PendingActivities {
			if activity.Attempt > 1 {
				fmt.Printf("found retry for activity %q with attempt %d\n", activity.ActivityType.GetName(), activity.Attempt)
				return nil
			}
		}

		if time.Since(start) > 10*time.Second {
			return fmt.Errorf("did not find any activity retry within 10 seconds")
		}
	}
}

// WaitForTimerStarted waits, for up to 10 seconds, for a timer started event.
func WaitForTimerStarted(ctx context.Context, tc client.Client, run client.WorkflowRun) error {
	start := time.Now()

	for {
		iter := tc.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)

		for iter.HasNext() {
			event, err := iter.Next()
			if err != nil {
				return fmt.Errorf("failed to get workflow event: %w", err)
			}
			if event.GetEventType() == enums.EVENT_TYPE_TIMER_STARTED {
				return nil
			}
		}

		if time.Since(start) > 10*time.Second {
			return fmt.Errorf("did not find any timer started event within 10 seconds")
		}
	}
}
