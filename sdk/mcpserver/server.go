// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package mcpserver

import (
	"encoding/json"
	"log/slog"
	"net/http"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/recidivism"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/authz"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/rbac"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

// jsonToolResult marshals v to JSON and returns an MCP CallToolResult with that text.
// Tool handlers that return a JSON-serializable result can use this instead of building CallToolResult themselves.
func jsonToolResult(v any) (*mcp.CallToolResult, any, error) {
	text, err := json.Marshal(v)
	if err != nil {
		return nil, nil, err
	}
	return &mcp.CallToolResult{
		Content: []mcp.Content{&mcp.TextContent{Text: string(text)}},
	}, nil, nil
}

const (
	serverName    = "maestro-mcp"
	serverVersion = "0.2.0"
)

// McpServer serves the MCP endpoint over Streamable HTTP.
type McpServer struct {
	handler http.Handler
}

// ServerOption configures the MCP server (e.g. real recidivism backend).
type ServerOption func(*serverOptions)

type serverOptions struct {
	recidivismChecker  RecidivismChecker
	nodeHistoryAdapter nodeHistoryAdapter
	nodeEventQuerier   nodeEventQuerier
	validationReader   validationReader
	workflowAnalyzer   workflowAnalyzer
	meterProvider      metric.MeterProvider
	logger             *slog.Logger
}

// WithRecidivismChecker sets the checker for recidivist_check and recidivist_check_batch.
// When nil or not set, those tools return ErrRecidivistBackendNotConfigured when called.
func WithRecidivismChecker(c RecidivismChecker) ServerOption {
	return func(o *serverOptions) {
		o.recidivismChecker = c
	}
}

// WithNodeHistoryAdapter sets the adapter for node_history and node_history_batch.
// When nil or not set, those tools return ErrNodeHistoryBackendNotConfigured when called.
func WithNodeHistoryAdapter(a nodeHistoryAdapter) ServerOption {
	return func(o *serverOptions) {
		o.nodeHistoryAdapter = a
	}
}

func WithNodeEventQuerier(q nodeEventQuerier) ServerOption {
	return func(o *serverOptions) {
		o.nodeEventQuerier = q
	}
}

func WithValidationReader(r validationReader) ServerOption {
	return func(o *serverOptions) {
		o.validationReader = r
	}
}

func WithWorkflowAnalyzer(a workflowAnalyzer) ServerOption {
	return func(o *serverOptions) {
		o.workflowAnalyzer = a
	}
}

// WithMeterProvider overrides the global OpenTelemetry provider for tool-call metrics.
func WithMeterProvider(p metric.MeterProvider) ServerOption {
	return func(o *serverOptions) {
		o.meterProvider = p
	}
}

// WithLogger overrides slog.Default for tool-call logs.
func WithLogger(l *slog.Logger) ServerOption {
	return func(o *serverOptions) {
		o.logger = l
	}
}

// ModuleRegistry provides named module lookup for wiring MCP backends.
type ModuleRegistry interface {
	GetModule(name string) (any, bool)
}

const (
	moduleNameRecidivism = "recidivism"
	moduleNameHistory    = "history"
	moduleNameScreentest = "screentest"
)

// moduleRegistryFromModules adapts *scriptrt.Modules to ModuleRegistry.
type moduleRegistryFromModules struct {
	modules *scriptrt.Modules
}

func (r moduleRegistryFromModules) GetModule(name string) (any, bool) {
	return r.modules.GetModule(name)
}

// NewModuleRegistryFromModules returns a ModuleRegistry that delegates to the given scriptrt.Modules.
func NewModuleRegistryFromModules(modules *scriptrt.Modules) ModuleRegistry {
	return moduleRegistryFromModules{modules: modules}
}

// moduleRegistryFromMap adapts the per-tenant module map produced by the
// dynamic loader to ModuleRegistry, so each tenant's MCP server wires against
// that tenant's module instances rather than the boot-time static set.
type moduleRegistryFromMap map[string]scriptrt.Module

func (r moduleRegistryFromMap) GetModule(name string) (any, bool) {
	mod, ok := r[name]
	if !ok || mod == nil {
		return nil, false
	}
	return mod, true
}

// NewModuleRegistryFromMap returns a ModuleRegistry backed by a name-to-module map.
func NewModuleRegistryFromMap(mods map[string]scriptrt.Module) ModuleRegistry {
	return moduleRegistryFromMap(mods)
}

// NewMcpServer creates an MCP server with the Streamable HTTP handler and registered tools.
// When reg is non-nil, the recidivism, history and screentest modules are looked up and wired as backends if present.
// opts set the backends that do not come from modules.
func NewMcpServer(reg ModuleRegistry, opts ...ServerOption) *McpServer {
	var o serverOptions
	for _, opt := range opts {
		opt(&o)
	}
	if reg != nil {
		var recidivismMod *recidivism.Module
		if mod, ok := reg.GetModule(moduleNameRecidivism); ok {
			if rMod, ok := mod.(*recidivism.Module); ok {
				recidivismMod = rMod
				o.recidivismChecker = NewRecidivismChecker(rMod)
			}
		}
		var historyMod *history.Module
		if mod, ok := reg.GetModule(moduleNameHistory); ok {
			if hMod, ok := mod.(*history.Module); ok {
				historyMod = hMod
			}
		}
		o.nodeHistoryAdapter = NewNodeHistoryAdapter(historyMod, recidivismMod)
		if historyMod != nil {
			o.nodeEventQuerier = historyMod
		}
		if mod, ok := reg.GetModule(moduleNameScreentest); ok {
			if sMod, ok := mod.(*screentest.Module); ok {
				o.validationReader = sMod
			}
		}
	}
	return &McpServer{handler: newStreamableHTTPHandler(o)}
}

// RegisterRoutes registers the MCP handler at /api/v1/mcp and /api/v1/mcp/.
// A nil receiver registers nothing: in dynamic mode main constructs no static
// server, and the per-tenant muxes carry the route instead.
func (s *McpServer) RegisterRoutes(m *authz.AuthorizedMux) {
	if s == nil {
		return
	}
	m.HandleScoped("/api/v1/mcp", rbac.ScopeMCPRead, s.handler)
	m.HandleScoped("/api/v1/mcp/", rbac.ScopeMCPRead, s.handler)
}

// newStreamableHTTPHandler returns an http.Handler that serves the MCP server over Streamable HTTP (SSE/JSON-RPC).
// Each MCP tool lives in its own file (e.g. recidivist_check_tool.go) and is registered here.
// When adapters are non-nil, tools use real backends; otherwise recidivist and node_history tools return ErrRecidivistBackendNotConfigured / ErrNodeHistoryBackendNotConfigured.
func newStreamableHTTPHandler(o serverOptions) http.Handler {
	server := mcp.NewServer(&mcp.Implementation{
		Name:    serverName,
		Version: serverVersion,
	}, nil)
	var toolNames []string

	// tools/list reflects the caller's module set: a tool without a backend is
	// not advertised, since assistants pick tools off the list and a listed
	// tool that can only error misleads them. On multitenant instances this
	// makes the list per tenant.
	if o.recidivismChecker != nil {
		registerTool(server, &toolNames, recidivistCheckTool, handleRecidivistCheck(o.recidivismChecker))
		registerTool(server, &toolNames, recidivistCheckBatchTool, handleRecidivistCheckBatch(o.recidivismChecker))
	}
	if o.nodeHistoryAdapter != nil {
		registerTool(server, &toolNames, nodeHistoryTool, handleNodeHistory(o.nodeHistoryAdapter))
		registerTool(server, &toolNames, nodeHistoryBatchTool, handleNodeHistoryBatch(o.nodeHistoryAdapter))
	}
	if o.nodeEventQuerier != nil {
		registerTool(server, &toolNames, nodeStatusTool, handleNodeStatus(o.nodeEventQuerier))
	}
	if o.validationReader != nil {
		registerTool(server, &toolNames, validationRunsTool, handleValidationRuns(o.validationReader))
		registerTool(server, &toolNames, validationTestResultsTool, handleValidationTestResults(o.validationReader))
		registerTool(server, &toolNames, validationRunSummariesTool, handleValidationRunSummaries(o.validationReader))
		registerTool(server, &toolNames, validationRunFailuresTool, handleValidationRunFailures(o.validationReader))
		registerTool(server, &toolNames, validationNodeGroupsTool, handleValidationNodeGroups(o.validationReader))
		registerTool(server, &toolNames, validationNodeGroupRunTool, handleValidationNodeGroupRun(o.validationReader))
	}
	if o.workflowAnalyzer != nil {
		registerTool(server, &toolNames, workflowTimelineTool, handleWorkflowTimeline(o.workflowAnalyzer))
	}

	meterProvider := o.meterProvider
	if meterProvider == nil {
		meterProvider = otel.GetMeterProvider()
	}
	// Receiving middleware also sees calls the SDK rejects during lookup or validation.
	server.AddReceivingMiddleware(newToolCallObserver(meterProvider, o.logger, toolNames).middleware)

	return newSessionGuard(mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server {
		return server
	}, &mcp.StreamableHTTPOptions{
		// Shared with the guard's binding expiry so a binding never lapses
		// before the SDK's own idle timeout closes the session.
		SessionTimeout: sessionOwnerTTL,
	}))
}

func registerTool[In, Out any](server *mcp.Server, names *[]string, tool *mcp.Tool, handler mcp.ToolHandlerFor[In, Out]) {
	mcp.AddTool(server, tool, handler)
	*names = append(*names, tool.Name)
}

// NewStreamableHTTPHandler returns an http.Handler for the MCP server (Streamable HTTP).
// Prefer using NewMcpServer() and RegisterRoutes() so MCP follows the same pattern as other servers.
func NewStreamableHTTPHandler() http.Handler {
	return newStreamableHTTPHandler(serverOptions{})
}

// NewStreamableHTTPHandlerWithOptions returns an http.Handler with the given options (e.g. mock adapters for tests).
func NewStreamableHTTPHandlerWithOptions(opts ...ServerOption) http.Handler {
	var o serverOptions
	for _, opt := range opts {
		opt(&o)
	}
	return newStreamableHTTPHandler(o)
}
