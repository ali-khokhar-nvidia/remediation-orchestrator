# LLM Module

The LLM module sends requests to a configured `/chat/completions` API and exposes them to workflows through `llm.chat`. The provider can be any service that implements the request and response contract expected by the module.

## Setup

See the [Fern module reference](https://github.com/dsx-ai-factory/remediation-orchestrator/blob/main/fern/pages/reference/starlark/catalog.mdx#llm) for prerequisites and minimal configuration.
Call from a workflow:

```starlark
response = llm.chat(message = "Summarize this diagnostic output...")
```

## Optional capability ladders

A single `default_model` is sufficient. Use capability ladders when you need
ordered model fallbacks:

```toml
[modules.llm]
base_url = "https://api.openai.com/v1/"
api_key = "{env:LLM_API_KEY}"
default_capability = "standard"
# reasoning_effort = "medium"

[modules.llm.capabilities]
standard = ["gpt-4.1", "gpt-4o"]
high_reasoning = ["o3", "o4-mini"]
fast_cheap = ["gpt-4.1-mini", "gpt-4o-mini"]
```

The module appends `/chat/completions` to `base_url`. An explicit model passed to `llm.chat` is tried first, followed by the configured capability ladder. The `high_reasoning` capability sets `reasoning_effort` to `high`; other capabilities use the configured value.
