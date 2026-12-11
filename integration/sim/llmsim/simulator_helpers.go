// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package llmsim

// SetTokenUsage supplies deterministic usage on subsequent model responses.
func (s *LLMSimulator) SetTokenUsage(input, output int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.usage = &tokenUsage{PromptTokens: input, CompletionTokens: output, TotalTokens: input + output}
}

// Stop stops the simulator
func (s *LLMSimulator) Stop() error {
	if s.server != nil {
		return s.server.Close()
	}
	return nil
}

// GetCallCount returns how many times the LLM has been called (only works for sequential provider)
func (s *LLMSimulator) GetCallCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	if sp, ok := s.provider.(*sequentialProvider); ok {
		return sp.callIndex
	}
	return 0
}

// GetModels returns observed model IDs without retaining request payloads.
func (s *LLMSimulator) GetModels() []string {
	s.mu.Lock()
	defer s.mu.Unlock()

	return append([]string(nil), s.models...)
}
