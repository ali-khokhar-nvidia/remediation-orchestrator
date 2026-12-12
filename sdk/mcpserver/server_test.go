// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package mcpserver

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/authz"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/router"
)

// mcpSessionIDHeader is the header set by the server after initialize; client must echo it on subsequent requests.
const mcpSessionIDHeader = "Mcp-Session-Id"

// expectedMCPToolNames is the single source of truth for which tools the MCP server exposes.
// When adding a new tool (in server.go), add its name here so both tools/list tests stay in sync.
var expectedMCPToolNames = []string{
	"node_history",
	"node_history_batch",
	"node_status",
	"recidivist_check",
	"recidivist_check_batch",
	"validation_node_group_run",
	"validation_node_groups",
	"validation_run_failures",
	"validation_run_summaries",
	"validation_runs",
	"validation_test_results",
	"workflow_timeline",
}

// streamableHTTPInit sends an MCP initialize request and returns the session ID from the response.
// Streamable HTTP requires initialize first; subsequent requests must include Mcp-Session-Id.
func streamableHTTPInit(t *testing.T, handler http.Handler) string {
	t.Helper()
	body := `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2024-11-05","capabilities":{},"clientInfo":{"name":"test","version":"0.0.0"}}}`
	req := httptest.NewRequest(http.MethodPost, "/api/v1/mcp", bytes.NewReader([]byte(body)))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("initialize: status = %d, body = %s", rec.Code, rec.Body.String())
	}
	sessionID := rec.Header().Get(mcpSessionIDHeader)
	if sessionID == "" {
		t.Fatalf("initialize: missing %s header", mcpSessionIDHeader)
	}
	return sessionID
}

// parseStreamableHTTPResponse extracts JSON from the response body.
// Streamable HTTP may return SSE (event: / data: lines) or raw JSON.
func parseStreamableHTTPResponse(body []byte) ([]byte, error) {
	raw := bytes.TrimSpace(body)
	if len(raw) == 0 {
		return nil, errors.New("empty response body")
	}
	// If it looks like SSE, take the first "data:" line.
	if bytes.HasPrefix(raw, []byte("event:")) || bytes.HasPrefix(raw, []byte("data:")) {
		scanner := bufio.NewScanner(bytes.NewReader(body))
		for scanner.Scan() {
			line := scanner.Text()
			if strings.HasPrefix(line, "data:") {
				data := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
				if data == "" || data == "[DONE]" {
					continue
				}
				return []byte(data), nil
			}
		}
		return nil, errors.New("no data line in SSE response")
	}
	return body, nil
}

func TestStreamableHTTPHandler_ToolsList(t *testing.T) {
	// Tools register only when their backend exists, so the full list needs
	// both backends present.
	handler := NewStreamableHTTPHandlerWithOptions(
		WithRecidivismChecker(&mockRecidivismChecker{}),
		WithNodeHistoryAdapter(&mockNodeHistoryAdapter{}),
		WithNodeEventQuerier(&mockHistoryQueryProvider{}),
		WithValidationReader(&mockValidationReader{}),
		WithWorkflowAnalyzer(&mockWorkflowAnalyzer{}),
	)
	sessionID := streamableHTTPInit(t, handler)

	body := `{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}`
	req := httptest.NewRequest(http.MethodPost, "/api/v1/mcp", bytes.NewReader([]byte(body)))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	req.Header.Set(mcpSessionIDHeader, sessionID)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Errorf("tools/list: status = %d, want 200, body = %s", rec.Code, rec.Body.String())
		return
	}
	respBody, err := parseStreamableHTTPResponse(rec.Body.Bytes())
	if err != nil {
		t.Fatalf("parse response: %v", err)
	}
	var out struct {
		Result *struct {
			Tools []struct {
				Name        string                 `json:"name"`
				Description string                 `json:"description"`
				InputSchema map[string]interface{} `json:"inputSchema"`
			} `json:"tools"`
		} `json:"result"`
	}
	if err := json.Unmarshal(respBody, &out); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if out.Result == nil {
		t.Fatal("tools/list: result is nil")
	}
	if len(out.Result.Tools) != len(expectedMCPToolNames) {
		t.Errorf("tools/list: got %d tools, want %d", len(out.Result.Tools), len(expectedMCPToolNames))
	}
	gotNames := make(map[string]bool)
	for _, tool := range out.Result.Tools {
		gotNames[tool.Name] = true
	}
	for _, name := range expectedMCPToolNames {
		if !gotNames[name] {
			t.Errorf("tools/list: missing expected tool %q", name)
		}
	}
	for i, tool := range out.Result.Tools {
		if tool.InputSchema == nil {
			t.Errorf("tools/list: tool %q (index %d) has nil inputSchema", tool.Name, i)
		}
	}
}

// TestNewMcpServer_WithNilRegistry_RegisterRoutes verifies that NewMcpServer(nil) and RegisterRoutes produce a server that serves MCP, and that with no module registry the tool list is empty: tools register only when their backend exists.
func TestNewMcpServer_WithNilRegistry_RegisterRoutes(t *testing.T) {
	httpMux := http.NewServeMux()
	mux := authz.NewAuthorizedMux(router.WithRouteTags(httpMux), nil)
	s := NewMcpServer(nil)
	s.RegisterRoutes(mux)

	sessionID := streamableHTTPInitWithHandler(t, httpMux)

	body := `{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}`
	req := httptest.NewRequest(http.MethodPost, "/api/v1/mcp", bytes.NewReader([]byte(body)))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	req.Header.Set(mcpSessionIDHeader, sessionID)
	rec := httptest.NewRecorder()
	httpMux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Errorf("tools/list: status = %d, want 200, body = %s", rec.Code, rec.Body.String())
		return
	}
	respBody, err := parseStreamableHTTPResponse(rec.Body.Bytes())
	if err != nil {
		t.Fatalf("parse response: %v", err)
	}
	var out struct {
		Result *struct {
			Tools []struct {
				Name string `json:"name"`
			} `json:"tools"`
		} `json:"result"`
	}
	if err := json.Unmarshal(respBody, &out); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if out.Result == nil {
		t.Fatal("tools/list: result is nil")
	}
	if len(out.Result.Tools) != 0 {
		names := make([]string, 0, len(out.Result.Tools))
		for _, tool := range out.Result.Tools {
			names = append(names, tool.Name)
		}
		t.Errorf("tools/list with no backends: got %v, want none (tools must not be advertised without a backend)", names)
	}
}

// streamableHTTPInitWithHandler sends MCP initialize to the given handler (e.g. http.ServeMux) and returns the session ID.
func streamableHTTPInitWithHandler(t *testing.T, handler http.Handler) string {
	t.Helper()
	body := `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2024-11-05","capabilities":{},"clientInfo":{"name":"test","version":"0.0.0"}}}`
	req := httptest.NewRequest(http.MethodPost, "/api/v1/mcp", bytes.NewReader([]byte(body)))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("initialize: status = %d, body = %s", rec.Code, rec.Body.String())
	}
	sessionID := rec.Header().Get(mcpSessionIDHeader)
	if sessionID == "" {
		t.Fatalf("initialize: missing %s header", mcpSessionIDHeader)
	}
	return sessionID
}

func TestStreamableHTTPHandler_ToolsCall_MissingIdentifier(t *testing.T) {
	handler := NewStreamableHTTPHandler()
	sessionID := streamableHTTPInit(t, handler)

	body := `{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"recidivist_check","arguments":{}}}`
	req := httptest.NewRequest(http.MethodPost, "/api/v1/mcp", bytes.NewReader([]byte(body)))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	req.Header.Set(mcpSessionIDHeader, sessionID)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	// SDK may return 400 for invalid params or 200 with result.isError
	if rec.Code != http.StatusOK && rec.Code != http.StatusBadRequest {
		t.Errorf("tools/call missing identifier: status = %d, want 200 or 400", rec.Code)
		return
	}
	if rec.Code == http.StatusBadRequest {
		return // 400 is acceptable for missing required param
	}
	// 200: accept any valid JSON response (SDK may use result.content, result.isError, or other shape)
	respBody, err := parseStreamableHTTPResponse(rec.Body.Bytes())
	if err != nil {
		t.Fatalf("parse response: %v", err)
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(respBody, &raw); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	// Any valid JSON-RPC-like response is acceptable
	if len(raw) == 0 {
		t.Errorf("tools/call missing identifier: empty JSON object")
	}
}

func TestStreamableHTTPHandler_ToolsCall_NodeHistory(t *testing.T) {
	t.Run("no adapter leaves the tool unregistered", func(t *testing.T) {
		handler := NewStreamableHTTPHandler()
		sessionID := streamableHTTPInit(t, handler)
		body := `{"jsonrpc":"2.0","id":10,"method":"tools/call","params":{"name":"node_history","arguments":{"identifier":"dgx-a100-001"}}}`
		req := httptest.NewRequest(http.MethodPost, "/api/v1/mcp", bytes.NewReader([]byte(body)))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "application/json, text/event-stream")
		req.Header.Set(mcpSessionIDHeader, sessionID)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
		}
		respBody, err := parseStreamableHTTPResponse(rec.Body.Bytes())
		if err != nil {
			t.Fatalf("parse response: %v", err)
		}
		// Unbacked tools are not registered, so the SDK reports them unknown;
		// the not-configured error remains only as the handlers' internal guard.
		if !bytes.Contains(respBody, []byte("unknown tool")) {
			t.Errorf("response should report the tool as unknown, got: %s", string(respBody))
		}
	})

	t.Run("with mock adapter returns success", func(t *testing.T) {
		mock := &mockNodeHistoryAdapter{}
		handler := NewStreamableHTTPHandlerWithOptions(WithNodeHistoryAdapter(mock))
		sessionID := streamableHTTPInit(t, handler)
		body := `{"jsonrpc":"2.0","id":10,"method":"tools/call","params":{"name":"node_history","arguments":{"identifier":"dgx-a100-001"}}}`
		req := httptest.NewRequest(http.MethodPost, "/api/v1/mcp", bytes.NewReader([]byte(body)))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "application/json, text/event-stream")
		req.Header.Set(mcpSessionIDHeader, sessionID)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
		}
		respBody, err := parseStreamableHTTPResponse(rec.Body.Bytes())
		if err != nil {
			t.Fatalf("parse response: %v", err)
		}
		var out struct {
			Result *struct {
				Content []struct {
					Text string `json:"text"`
				} `json:"content"`
			} `json:"result"`
		}
		if err := json.Unmarshal(respBody, &out); err != nil {
			t.Fatalf("decode response: %v", err)
		}
		if out.Result == nil || len(out.Result.Content) == 0 {
			t.Fatal("expected result.content with text")
		}
		var data struct {
			HostName     string `json:"host_name"`
			CurrentState string `json:"current_state"`
		}
		if err := json.Unmarshal([]byte(out.Result.Content[0].Text), &data); err != nil {
			t.Fatalf("decode node_history result: %v", err)
		}
		if data.HostName != "dgx-a100-001" {
			t.Errorf("host_name = %q, want dgx-a100-001", data.HostName)
		}
		if data.CurrentState != "HEALTHY" {
			t.Errorf("current_state = %q, want HEALTHY", data.CurrentState)
		}
	})
}

func TestStreamableHTTPHandler_ToolsCall_NodeHistoryBatch(t *testing.T) {
	t.Run("no adapter leaves the tool unregistered", func(t *testing.T) {
		handler := NewStreamableHTTPHandler()
		sessionID := streamableHTTPInit(t, handler)
		body := `{"jsonrpc":"2.0","id":11,"method":"tools/call","params":{"name":"node_history_batch","arguments":{"identifiers":["node-001","node-002"]}}}`
		req := httptest.NewRequest(http.MethodPost, "/api/v1/mcp", bytes.NewReader([]byte(body)))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "application/json, text/event-stream")
		req.Header.Set(mcpSessionIDHeader, sessionID)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
		}
		respBody, err := parseStreamableHTTPResponse(rec.Body.Bytes())
		if err != nil {
			t.Fatalf("parse response: %v", err)
		}
		// Unbacked tools are not registered, so the SDK reports them unknown;
		// the not-configured error remains only as the handlers' internal guard.
		if !bytes.Contains(respBody, []byte("unknown tool")) {
			t.Errorf("response should report the tool as unknown, got: %s", string(respBody))
		}
	})

	t.Run("with mock adapter returns success", func(t *testing.T) {
		mock := &mockNodeHistoryAdapter{}
		handler := NewStreamableHTTPHandlerWithOptions(WithNodeHistoryAdapter(mock))
		sessionID := streamableHTTPInit(t, handler)
		body := `{"jsonrpc":"2.0","id":11,"method":"tools/call","params":{"name":"node_history_batch","arguments":{"identifiers":["node-001","node-002"]}}}`
		req := httptest.NewRequest(http.MethodPost, "/api/v1/mcp", bytes.NewReader([]byte(body)))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "application/json, text/event-stream")
		req.Header.Set(mcpSessionIDHeader, sessionID)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
		}
		respBody, err := parseStreamableHTTPResponse(rec.Body.Bytes())
		if err != nil {
			t.Fatalf("parse response: %v", err)
		}
		var out struct {
			Result *struct {
				Content []struct {
					Text string `json:"text"`
				} `json:"content"`
			} `json:"result"`
		}
		if err := json.Unmarshal(respBody, &out); err != nil {
			t.Fatalf("decode response: %v", err)
		}
		if out.Result == nil || len(out.Result.Content) == 0 {
			t.Fatal("expected result.content with text")
		}
		var data struct {
			Results []struct {
				Identifier string `json:"identifier"`
				Data       struct {
					HostName string `json:"host_name"`
				} `json:"data"`
			} `json:"results"`
		}
		if err := json.Unmarshal([]byte(out.Result.Content[0].Text), &data); err != nil {
			t.Fatalf("decode node_history_batch result: %v", err)
		}
		if len(data.Results) < 2 {
			t.Errorf("len(results) = %d, want at least 2", len(data.Results))
		}
		if len(data.Results) > 0 && data.Results[0].Data.HostName != "node-001" {
			t.Errorf("results[0].data.host_name = %q, want node-001", data.Results[0].Data.HostName)
		}
		if len(data.Results) > 1 && data.Results[1].Data.HostName != "node-002" {
			t.Errorf("results[1].data.host_name = %q, want node-002", data.Results[1].Data.HostName)
		}
	})
}
