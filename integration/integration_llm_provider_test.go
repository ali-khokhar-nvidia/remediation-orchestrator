// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"fmt"
	"os"
	"testing"

	"github.com/neilotoole/slogt"
)

// This test is skipped by default because it requires credentials for a
// configured LLM endpoint.
//
// Run:
//
//	bazel test //src/maestro/integration:integration_llm_provider_test \
//	  --test_filter=TestLLMProvider_Integration \
//	  --test_output=streamed \
//	  --spawn_strategy=local \
//	  --test_env=LLM_API_KEY=<your-api-key> \
//	  --test_env=LLM_BASE_URL=<your-api-base-url>
func TestLLMProvider_Integration(t *testing.T) {
	apiKey := os.Getenv("LLM_API_KEY")
	baseURL := os.Getenv("LLM_BASE_URL")
	if apiKey == "" || baseURL == "" {
		t.Skip("LLM_API_KEY and LLM_BASE_URL must be set")
	}

	log := slogt.New(t)
	log.Info("Starting LLM provider integration test")

	scriptName := "llm_provider_test.star"
	script := `
def main_fn():
	# Test 1: Basic chat with default capability (mid)
	print("=== Test 1: Basic chat (default mid capability) ===")
	resp1 = llm.chat("Say 'hello' and nothing else.")
	print("Response: " + resp1)
	testing.assert(resp1 != "", True)
	testing.assert("hello" in resp1.lower(), True)

	# Test 2: Explicit standard capability
	print("=== Test 2: Explicit standard capability ===")
	resp2 = llm.chat("What is 2 + 2? Reply with just the number.", capability="standard")
	print("Response: " + resp2)
	testing.assert(resp2 != "", True)
	testing.assert("4" in resp2, True)

	# Test 3: Fast/cheap capability (smaller models)
	print("=== Test 3: Fast cheap capability ===")
	resp3 = llm.chat("Say 'ok' and nothing else.", capability="fast_cheap")
	print("Response: " + resp3)
	testing.assert(resp3 != "", True)

	# Test 4: High reasoning capability (should set reasoning_effort=high)
	print("=== Test 4: High reasoning capability ===")
	resp4 = llm.chat("What is the square root of 144? Reply with just the number.", capability="high_reasoning")
	print("Response: " + resp4)
	testing.assert(resp4 != "", True)
	testing.assert("12" in resp4, True)

	# Test 5: Invalid capability should fall back to defaults
	print("=== Test 5: Invalid capability fallback ===")
	resp5 = llm.chat("Say 'fallback' and nothing else.", capability="does_not_exist")
	print("Response: " + resp5)
	testing.assert(resp5 != "", True)

	# Test 6: Explicit model override
	print("=== Test 6: Explicit model override ===")
	resp6 = llm.chat("Say 'model test' and nothing else.", model="gpt-4.1")
	print("Response: " + resp6)
	testing.assert(resp6 != "", True)

	# Test 7: Multiple sequential calls
	print("=== Test 7: Multiple sequential calls ===")
	resp7 = llm.chat("Say 'first' and nothing else.", capability="standard")
	print("Response 1: " + resp7)
	resp7b = llm.chat("Say 'second' and nothing else.", capability="standard")
	print("Response 2: " + resp7b)
	testing.assert(resp7 != "", True)
	testing.assert(resp7b != "", True)

	print("=== All LLM integration tests passed! ===")

register_workflow(main_fn)
`

	env := NewTestEnvironment(t,
		WithScript(scriptName, script),
		WithModuleConfig("testing", ""),
		WithModuleConfig("history", ""),
		WithModuleConfig("llm", fmt.Sprintf(`api_key = %q
base_url = %q
default_capability = "standard"
default_model = "gpt-4.1"
# reasoning_effort is auto-set to "high" for high_reasoning capability

[capabilities]
standard = [
  "gpt-4.1",
  "gpt-4o",
]
high_reasoning = [
  "o3",
  "o4-mini",
]
fast_cheap = [
  "gpt-4.1-mini",
  "gpt-4o-mini",
]
`, apiKey, baseURL)),
	)

	wfRun := env.RunWorkflow(scriptName, "main_fn", nil)
	if err := wfRun.Get(t.Context(), nil); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}

	env.DebugWorkflow(wfRun)
}

//	bazel test //src/maestro/integration:integration_llm_provider_test \
//	  --test_filter=TestLLMProvider_Fallback \
//	  --test_output=streamed \
//	  --spawn_strategy=local \
//	  --test_env=LLM_API_KEY=<your-api-key> \
//	  --test_env=LLM_BASE_URL=<your-api-base-url>
func TestLLMProvider_Fallback(t *testing.T) {
	apiKey := os.Getenv("LLM_API_KEY")
	baseURL := os.Getenv("LLM_BASE_URL")
	if apiKey == "" || baseURL == "" {
		t.Skip("LLM_API_KEY and LLM_BASE_URL must be set")
	}

	log := slogt.New(t)
	log.Info("Starting LLM fallback integration test")

	scriptName := "llm_fallback_test.star"
	script := `
def main_fn():
	# Test fallback: first 2 models are invalid, 3rd is valid
	print("=== Test: Model fallback through invalid models ===")
	resp = llm.chat("Say 'hello'", capability="fallback_test")
	print("Response: " + resp)
	testing.assert(resp != "", True)
	print("=== Fallback test passed - successfully fell back to valid model ===")

register_workflow(main_fn)
`

	env := NewTestEnvironment(t,
		WithScript(scriptName, script),
		WithModuleConfig("testing", ""),
		WithModuleConfig("history", ""),
		WithModuleConfig("llm", fmt.Sprintf(`api_key = %q
base_url = %q
default_capability = "fallback_test"

[capabilities]
# First 2 models are intentionally invalid to test fallback behavior
fallback_test = [
  "invalid/nonexistent/model-v1",
  "also-invalid/fake/model-v2",
  "gpt-4o-mini",
]
`, apiKey, baseURL)),
	)

	wfRun := env.RunWorkflow(scriptName, "main_fn", nil)
	if err := wfRun.Get(t.Context(), nil); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}

	env.DebugWorkflow(wfRun)
}
