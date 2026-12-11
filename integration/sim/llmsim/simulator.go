// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package llmsim

import (
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"regexp"
	"sync"
	"testing"
)

// responseProvider abstracts how responses are retrieved
type responseProvider interface {
	// GetResponse returns the next response for the given request
	GetResponse(req LLMRequest) string
}

// LLMSimulator mocks an LLM service for testing agent workflows
type LLMSimulator struct {
	mux          *http.ServeMux
	server       *http.Server
	listener     net.Listener
	provider     responseProvider
	mu           sync.Mutex
	moduleConfig string
	models       []string
	usage        *tokenUsage
}

type tokenUsage struct {
	PromptTokens     int `json:"prompt_tokens"`
	CompletionTokens int `json:"completion_tokens"`
	TotalTokens      int `json:"total_tokens"`
}

// ChatCompletionResponse matches the Azure/OpenAI style response expected by the provider
type ChatCompletionResponse struct {
	Usage   *tokenUsage `json:"usage,omitempty"`
	Choices []struct {
		Index   int `json:"index"`
		Message struct {
			Role    string `json:"role"`
			Content string `json:"content"`
		} `json:"message"`
	} `json:"choices"`
}

// LLMMessage represents a single message in the LLM request
type LLMMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

// LLMRequest represents the structure of LLM API requests
type LLMRequest struct {
	Messages []LLMMessage `json:"messages"`
	Model    string       `json:"model"`
}

// NewLLMSimulator creates a new LLM simulator with predefined responses (sequential mode)
func NewLLMSimulator(responses []string) (*LLMSimulator, error) {
	if len(responses) == 0 {
		responses = []string{
			`{"starlark_code": "choose('HELP', 'Default response')", "reasoning": "Default reasoning"}`,
		}
	}

	sim := &LLMSimulator{
		mux:      http.NewServeMux(),
		provider: newSequentialProvider(responses),
	}
	sim.registerHandlers()

	return sim, nil
}

// LabeledResponses defines responses for a specific workflow label.
// Use this with NewLLMSimulatorWithLabels for parallel workflow execution.
type LabeledResponses struct {
	Label     string   // The workflow label to match (e.g., "dashboard-test-ok")
	Responses []string // Ordered responses for this label
}

// NewLLMSimulatorWithLabels creates an LLM simulator with label-based response routing.
// This allows parallel workflow execution by routing requests to the correct response
// queue based on the workflow label found in the prompt.
func NewLLMSimulatorWithLabels(labeled []LabeledResponses) (*LLMSimulator, error) {
	sim := &LLMSimulator{
		mux:      http.NewServeMux(),
		provider: newLabeledProvider(labeled),
	}
	sim.registerHandlers()

	return sim, nil
}

func (s *LLMSimulator) registerHandlers() {
	s.mux.HandleFunc("POST /chat/completions", s.handleChatCompletion)
	s.mux.HandleFunc("POST /v1/chat/completions", s.handleChatCompletion)
	s.mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("OK"))
	})
}

// handleChatCompletion handles LLM chat completion requests
func (s *LLMSimulator) handleChatCompletion(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()

	var req LLMRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "Invalid request body", http.StatusBadRequest)
		return
	}
	s.models = append(s.models, req.Model)

	response := s.provider.GetResponse(req)

	var resp ChatCompletionResponse
	resp.Usage = s.usage
	resp.Choices = append(resp.Choices, struct {
		Index   int `json:"index"`
		Message struct {
			Role    string `json:"role"`
			Content string `json:"content"`
		} `json:"message"`
	}{Index: 0})
	resp.Choices[0].Message.Role = "assistant"
	resp.Choices[0].Message.Content = response

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(resp)
}

// Start starts the simulator HTTP server
func (s *LLMSimulator) Start(t *testing.T) (string, error) {
	var err error
	s.listener, err = net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", fmt.Errorf("failed to create listener: %w", err)
	}

	s.server = &http.Server{
		Handler: s.mux,
	}

	go func() {
		if err := s.server.Serve(s.listener); err != nil && err != http.ErrServerClosed {
			t.Errorf("LLM simulator server error: %v", err)
		}
	}()

	address := s.listener.Addr().String()
	s.moduleConfig = fmt.Sprintf(`base_url = "http://%s/v1/"
api_key = "test-token"
default_model = "test-model"`, address)

	return address, nil
}

// GetModuleConfig returns the module configuration for connecting to this simulator
func (s *LLMSimulator) GetModuleConfig() string {
	return s.moduleConfig
}

// --- Sequential Provider ---

type sequentialProvider struct {
	responses []string
	callIndex int
}

func newSequentialProvider(responses []string) *sequentialProvider {
	return &sequentialProvider{
		responses: responses,
		callIndex: 0,
	}
}

func (p *sequentialProvider) GetResponse(_ LLMRequest) string {
	if p.callIndex < len(p.responses) {
		response := p.responses[p.callIndex]
		p.callIndex++
		return response
	}
	if len(p.responses) > 0 {
		return p.responses[len(p.responses)-1]
	}
	return "No response configured.\n\n```starlark\nchoose(\"HELP\", \"No response configured\")\n```"
}

// --- Labeled Provider ---

// labelPattern matches workflow labels in the format [label-name] in messages
// Uses a more restrictive pattern to avoid matching examples like [Your reasoning here]
// Labels must be lowercase with dashes and optional numbers, e.g., [dashboard-test-ok]
var labelPattern = regexp.MustCompile(`\[([a-z0-9-]+)\]`)

type labeledProvider struct {
	responses map[string][]string // label -> ordered responses
	indices   map[string]int      // label -> current response index
	mu        sync.Mutex
}

func newLabeledProvider(labeled []LabeledResponses) *labeledProvider {
	p := &labeledProvider{
		responses: make(map[string][]string),
		indices:   make(map[string]int),
	}
	for _, lr := range labeled {
		p.responses[lr.Label] = lr.Responses
		p.indices[lr.Label] = 0
	}
	return p
}

func (p *labeledProvider) GetResponse(req LLMRequest) string {
	p.mu.Lock()
	defer p.mu.Unlock()

	label := p.extractLabel(req)
	if label == "" {
		// Debug: dump all message content to help diagnose
		var debug string
		for i, msg := range req.Messages {
			content := msg.Content
			if len(content) > 200 {
				content = content[:200] + "..."
			}
			debug += fmt.Sprintf("msg[%d].role=%q content=%q ", i, msg.Role, content)
		}
		return fmt.Sprintf("No label found in request. Debug: %s\n\n```starlark\nchoose(\"HELP\", \"No label found in request\")\n```", debug)
	}

	responses, ok := p.responses[label]
	if !ok {
		return fmt.Sprintf("Unknown label: %s\n\n```starlark\nchoose(\"HELP\", \"Unknown label: %s\")\n```", label, label)
	}

	idx := p.indices[label]
	if idx < len(responses) {
		p.indices[label] = idx + 1
		return responses[idx]
	}
	// Fallback to last response
	return responses[len(responses)-1]
}

func (p *labeledProvider) extractLabel(req LLMRequest) string {
	for _, msg := range req.Messages {
		if matches := labelPattern.FindStringSubmatch(msg.Content); len(matches) > 1 {
			return matches[1]
		}
	}
	return ""
}
