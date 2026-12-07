---
sidebar_label: Using Agents
sidebar_position: 5
---

# Using the Remediation Orchestrator Agent

<a id="using-the-maestro-agent"></a>

## What Are Agents?

Agents are bounded agentic loops for running workflow actions like diagnosis, fixes, validations,
and evidence gathering. They are useful when a normal scripted workflow is too rigid: datacenter
breakfix sees novel issues all the time, and it is not practical to codify every possible
remediation branch ahead of time.

You invoke an agent from a Starlark script workflow with `agent.execute(...)`. In the usual shape,
that call starts an agent child workflow, the script waits for the child workflow result, and then
the script routes based on the returned choice.

An agent gives a script workflow a controlled amount of fuzziness. The script decides the goal, the
allowed tools, the runtime parameters, and the choices it is willing to accept. The agent then runs
for a fixed timeout and a fixed number of actions. When it has enough signal, it returns a single
choice and description so the script can go back to deterministic routing.

The safety model is intentionally narrow: agents run against a fixed tool list, read deterministic
parameters supplied by the script, and validate generated actions before execution. The LLM chooses
among declared actions; it does not get an open-ended workflow runtime.

For example, a workflow can let an agent inspect health signals, recent workflow context, and
validation output, then route based on the choice:

```starlark
result = run_agent_diagnosis(node)

if result.choice == "READY":
    return mark_ready(node)
if result.choice == "RUN_REPAIR":
    return run_repair(node, result.description)
return escalate_to_operator(node, result.description)
```

The agent is for the fuzzy middle: deciding what to inspect next, correlating evidence, trying safe
workflow actions, and selecting the next route. The surrounding script workflow still owns state
transitions, retries, ticketing, and final routing.

## How To Use One

Most script integrations follow the same shape:

1. Define the [choices](#detailed-api-contract) the script workflow understands.
2. Give the agent a small list of [Starlark tools](#tool-contract) it may call.
3. Put the node, ticket, host, or other workflow values those tools need in [`tool_params`](#param-passing-contract).
4. Call `agent.execute(...)`.
5. Route on `result.choice`.

The agent is deliberately boxed in. It cannot call arbitrary workflow functions, invent final
choices, or pass arbitrary arguments to tools. The script provides the tool list, the choice list,
and the parameter map. Tools read those parameters with `param("namespace", "key")`, so the LLM
chooses which declared tool to run but does not get to supply ad hoc tool arguments.

```starlark
def run_agent_diagnosis(node):
    choices = {
        "READY": "The resource is healthy and the workflow can continue.",
        "RUN_REPAIR": "A safe automated repair action should run next.",
        "ESCALATE": "The issue is unclear or needs manual investigation.",
    }
    tool_params = {
        "node": {
            "id": node.datacenter_node_id,
            "hostname": node.hostname,
        },
    }

    result = agent.execute(
        "Diagnose the node one tool at a time. Conclude with choose(CHOICE, DESCRIPTION).",
        choices,
        [agent_healthcheck, agent_read_context, agent_validate_state],
        tool_params,
        label = "diagnosis",
    )

    if result.choice == "READY":
        return mark_ready(node)
    if result.choice == "RUN_REPAIR":
        return run_repair(node, result.description)
    return escalate_to_operator(node, result.description)
```

The tools can be defined in the same script or loaded from a helper script. The rest of this page
explains the exact tool and parameter contracts, but you do not need much more than this shape to
read existing integrations.

Keep the first version boring: one or two non-disruptive diagnostic tools, clear choices, and a
prompt that tells the agent when to stop. Add remediation tools only after the diagnostic loop is
easy to inspect in `/system/agents`.

## Where To Watch Runs

Agent runs are visible in the Remediation Orchestrator UI under **System > Agents**:

| Route | Use |
| --- | --- |
| `/system/agents` | List and inspect individual agent runs. |
| `/dashboards/agents` | Dashboard view for agent run trends and outcomes. |
| `/system/agents/{workflowID}?run_id=...` | Detail page for a specific run. |

Use these while developing prompts and tools. They make it much easier to see what the agent tried,
what each tool returned, and why it chose the route it chose.

## Detailed API Contract

```starlark
result = agent.execute(
    prompt,
    choices,
    tools,
    tool_params,
    label = "diagnosis",
    debug_metadata = {"ticket": ticket_id},
    maestro = {"use_result": True},
)
```

`agent.execute` accepts:

| Argument | Required | Contract |
| --- | --- | --- |
| `prompt` | yes | A string telling the agent what to investigate, what matters, and when to stop. |
| `choices` | yes | A dict of final choice ID to human-readable meaning. The agent must eventually call `choose("CHOICE", "DESCRIPTION")` with one of these IDs. |
| `tools` | yes | A list of tool functions, tool names, or tool dicts. Details below. |
| `tool_params` | yes | A nested dict consumed by `param(module, key)` inside tools. All statically referenced params are validated before the child workflow starts. |
| `label` | no | Stored in `agent_runs.agent_label` and shown in `/system/agents`. Defaults to `default`. Use a stable label like `diagnosis`, `node-triage`, or `failure_handler`. |
| `debug_metadata` | no | JSON-like metadata stored with the run for later analysis. This is not added to the prompt. |
| `maestro = {"use_result": True}` | no | Generic Remediation Orchestrator call behavior. It wraps Starlark call errors in `Result`, but an agent decision of `choice == "ERROR"` is still a successful return value. |

Without `maestro = {"use_result": True}`, the return value is an `AgentWorkflowResults` object:

```starlark
result = agent.execute(prompt, choices, tools, tool_params)
print(result.choice)
print(result.description)
```

With `maestro = {"use_result": True}`, unwrap it first:

```starlark
wrapped = agent.execute(prompt, choices, tools, tool_params, maestro = {"use_result": True})
if wrapped.is_err():
    return {"choice": "ERROR", "description": "Agent call failed: %s" % wrapped.error}

result = wrapped.unwrap()
return {"choice": result.choice, "description": result.description}
```

The result fields are:

| Field | Meaning |
| --- | --- |
| `choice` | Final choice ID, or `ERROR` / `TIMEOUT` for agent-level failures. |
| `description` | Final explanation or failure message. |
| `iterations_to_choice` | Number of agent iterations used. |
| `total_errors` | Count of LLM extraction, validation, execution, or workflow errors seen by the agent loop. |
| `max_iterations_reached` | True when the agent exhausted the configured iteration limit before choosing. |

## Tool Contract

Tools are the only actions the agent can take. Each tool should represent one understandable
operation, such as "run health check", "check BMC state", "read serial console", or "power reset".
Tool names must be unique across the `tools` list.

A `tools` list item may be:

```starlark
tools = [
    agent_healthcheck,                 # function value
    {"tool": agent_power_reset, "approval_required": True},
    {
        "tool": "uptime",
        "source": 'ssh.execute(param("ssh", "host"), "uptime")',
    },
]
```

A function tool runs in the workflow that calls `agent.execute`. The agent workflow asks for a
call by the tool's name and gets back what the call printed and returned, as text. The function
runs on a copy of the caller's thread, so it sees the globals of its own file, and its module calls
are calls of the calling workflow. When the agent workflow ends while a call runs, the call is
cancelled, and `agent.execute` returns after it stops.

Function tools must obey these rules:

| Rule | Why |
| --- | --- |
| Pass the function value: defined in this script or a loaded one, nested, a closure, or a struct field. | `agent.execute` calls that value. A name string or a built-in is rejected. |
| The function must take zero arguments. | The agent calls it as `name()`. Give it runtime values through a closure. |
| The first statement must be a string literal docstring. | The docstring is included in the agent system prompt. A lambda has none. |
| Return compact Starlark values: dicts, lists, strings, numbers, booleans, or module result fields. | The tool output is fed back into the LLM and indexed. |

An inline tool whose `source` is a `def` crosses to the agent workflow as text and runs there. Its
source must define exactly one top-level `def` and must not call `load`, `getattr`, `dir`, or
`globals`.

Expression tools are for one-liners:

```starlark
tools = [
    {
        "tool": "check_uptime",
        "source": '# Check host uptime\nssh.execute(param("ssh", "host"), "uptime")',
    },
]
```

Expression tools must be a single expression statement, and that expression must be a function
call. Leading comments become the tool description. The expression is normalized and hashed; the
agent must emit the exact registered expression when it wants to call that tool.

## Tool Values

A tool without inline `source` is the function value in the `tools` list. Nothing is looked up by
name, so an alias, a function that a loaded script loads from a third script, and a function
reached through a struct field all run the function they name.

```starlark
load("agent_tools.star", "agent_healthcheck")

def run(hostname):
    def agent_uptime():
        """Read the host uptime."""
        return ssh.execute(hostname, "uptime")

    return agent.execute(prompt, choices, [agent_healthcheck, agent_uptime], tool_params)
```

Two tools with the same function name are rejected, because the agent calls a tool by its name.

## Param Passing Contract

A function tool gets runtime values from a closure, as `agent_uptime` does above. `param(...)` is
kept for compatibility, and expression tools use it. A tool reads one value with:

```starlark
value = param("module", "key")
```

`tool_params` is a two-level map:

```starlark
tool_params = {
    "node": {
        "id": serial,
        "hostname": hostname,
    },
    "ssh": {
        "host": hostname,
    },
    "ticket": {
        "key": ticket_id,
    },
}
```

The agent package scans the source of each inline tool for literal `param("module", "key")` calls
and validates that each module and key exists before the agent starts. Missing params produce an
`AgentWorkflowResults` with `choice = "ERROR"` and a validation message. A function tool that reads
a missing key fails when it runs, and the agent gets the error as the tool output.

Important restrictions:

| Restriction | Practical guidance |
| --- | --- |
| `param` takes exactly two string arguments. | Always write `param("node", "id")`, not `param(ns, key)`. |
| Static validation only sees literal module and key strings. | Dynamic param names can still fail at execution time and cost an iteration. |
| Missing modules and keys are fatal to that tool call. | Build `tool_params` in the same helper that builds the tools list. |
| Params reach expression tools through Temporal durable values. | Pass workflow-safe values. Existing scripts pass strings, booleans, lists, dicts, and structs. Function tools get the values the script passed. |
| Namespace names are just contracts. | Use names like `node`, `ssh`, `ticket`, `command`, or `validation` to make ownership obvious. |

Use `param(...)` inside helper tools, not in the top-level agent prompt. The LLM sees tool docs and
tool outputs; it does not need direct access to your Starlark variables.

## Generated Code Restrictions

Every LLM iteration must include a Markdown `starlark` code block. Remediation Orchestrator extracts that code,
validates it, then executes it.

Valid generated code:

```starlark
agent_healthcheck()
```

```starlark
ssh.execute(param("ssh", "host"), "uptime")
```

```starlark
choose("READY", "Health checks passed and validation state is safe.")
```

Invalid generated code:

```starlark
first = agent_healthcheck()
second = agent_read_context()
```

```starlark
{"health": agent_healthcheck(), "context": agent_read_context()}
```

```starlark
choose(agent_healthcheck(), "computed choice")
```

The validator enforces:

| Rule | Enforcement |
| --- | --- |
| The generated code must be one expression statement. | Assignments, loops, `if` statements, and multiple statements are rejected. |
| Function tools must be called directly by name, with no arguments. | `agent_healthcheck()` is valid. Wrapping it in another expression or passing it an argument is not. |
| Exactly one allowed tool call per iteration. | Multiple registered tool calls in the expression are rejected. |
| Expression tools must match the registered expression hash. | The model must use the exact expression shown in the tool docs. |
| `choose(...)` is the only finalizer. | The first choice should be a literal valid choice ID. Function calls inside `choose` args are rejected. |
| `load`, `getattr`, `dir`, and `globals` are forbidden. | These are rejected in generated code and in inline tool source. |

A function tool may internally do multiple Remediation Orchestrator module calls, but that is still one agent tool
from the LLM's perspective. If a tool is disruptive or multi-step, say that plainly in its
docstring and return enough structured detail for the next iteration.

## Runtime Behavior

The child workflow does this:

1. Preload function tools into a fresh Starlark REPL.
2. Build the system prompt from choices and tool docs.
3. Ask the configured LLM for one Starlark code block.
4. Validate the generated code.
5. Execute one tool, exact expression, or `choose`.
6. Feed the output or error back to the LLM.
7. Repeat until `choose`, timeout, or `max_iterations`.

Example configuration:

```toml
[modules.agent]
max_iterations = 50
workflow_timeout = "6h"
```

Defaults from `ModuleConfig`:

| Config | Default |
| --- | --- |
| `default_capability` | `standard` |
| `default_model` | Unset; the LLM module resolves its configured capability ladder or default model. |
| `max_iterations` | `20`, and values `<= 0` reset to `20`; values `> 50` reset to `50` |
| `workflow_timeout` | `4h` |

When 10 percent or less of the workflow timeout remains, the agent is told to choose immediately.
When time is exhausted, the result choice is `TIMEOUT`.

## Error Handling

There are two layers of errors:

| Error layer | What you see |
| --- | --- |
| Starlark call/runtime error from `agent.execute` itself | With `maestro = {"use_result": True}`, you get `Err(...)`. Without it, the script fails. |
| Agent-level failure represented as a decision | You get an `AgentWorkflowResults` with `choice = "ERROR"` or `choice = "TIMEOUT"`. With `use_result`, this is still `Ok(result)`. |

Handle both:

```starlark
wrapped = agent.execute(prompt, choices, tools, tool_params, maestro = {"use_result": True})
if wrapped.is_err():
    return struct(choice = "ERROR", description = "agent.execute failed: %s" % wrapped.error)

result = wrapped.unwrap()
if result.choice == "ERROR" or result.choice == "TIMEOUT":
    return struct(choice = result.choice, description = result.description)

return result
```

Inside tools, prefer `maestro = {"use_result": True}` around module calls that can fail. Convert
errors into compact dicts when the agent can learn from them. Let the tool raise only when the
error should count as a failed execution attempt.

## Observability

Each indexed run records:

| Data | Location |
| --- | --- |
| Run state, label, prompt, choices, tool list, parent workflow IDs, metadata | `agent_runs` |
| System, user, and assistant messages | `agent_messages` |
| Tool inputs, outputs, errors, and duration | `agent_tool_calls` |

The debug routes listed above are backed by this index data, so recent runs can be inspected
without going directly to Temporal history.

The module also runs `reconcile-agents` every 10 minutes to correct stale `RUNNING` rows, and
provides `hydrate-agents` to rebuild index rows from Temporal history.

Metrics emitted by the package:

| Metric | Meaning |
| --- | --- |
| `agent_choice_made_total` | Count of final choices by choice label. |
| `agent_iterations_to_choice` | Histogram of iterations before final choice. |
| `agent_iteration_errors_total` | Count of validation, execution, timeout, and extraction errors by type. |
| `agent_max_iterations_reached_total` | Count of runs that hit the iteration cap. |
| `agent_external_failures_total` | Parent-observed child workflow failures. |

## Reusable Agent Tool Patterns

Separate shared agent tools from the workflow that consumes their decisions.
The following script names are placeholders; use the corresponding scripts in
your own repository.

- A shared helper such as `shared_agent_tools.star` can define diagnostic tools,
  build a parameter profile, and expose a `run_agent_triage` function. Each
  calling workflow chooses the final-choice taxonomy to match its state machine.
- A workflow can select the tools it needs before invoking the agent and pass
  separate `command` and `http` parameter namespaces. Give each agent invocation
  a descriptive label such as `node-triage`.
- Keep diagnostic tools in a helper such as `agent_tools.star`, then explicitly
  load `run_agent_diagnosis` into the entrypoint script. Loaded tools must be
  bound into the calling script's closure to be available to the agent.
- For a small loaded-tool smoke test, define `classify_value` in `tools.star`,
  load it into the calling script, pass `[classify_value]`, and invoke
  `agent.execute` with a small parameter map.

## Recommended Shape For Production Agents

Use this structure:

```starlark
def agent_specific_check():
    """State what the tool checks, whether it is disruptive, and the return schema."""
    result = some_module.call(param("namespace", "key"), maestro = {"use_result": True})
    if result.is_err():
        return {"ok": False, "error": result.error}
    value = result.unwrap()
    return {"ok": True, "summary": value.summary}

def build_agent_params(node):
    return {
        "node": {
            "id": node.datacenter_node_id,
            "hostname": node.hostname,
        },
    }

def run_agent(node):
    choices = {
        "READY": "The resource is healthy and the workflow can continue.",
        "ESCALATE": "Automated triage cannot safely resolve this.",
    }
    prompt = (
        "Investigate the node using one tool at a time. "
        "Do not run disruptive tools until non-disruptive evidence supports them. "
        "Conclude with choose(CHOICE, DESCRIPTION)."
    )
    return agent.execute(
        prompt,
        choices,
        [agent_specific_check],
        build_agent_params(node),
        label = "node-triage",
        maestro = {"use_result": True},
    )
```

Be explicit:

- Put the choice taxonomy near the workflow code that consumes it.
- Keep tool docstrings operational, not vague. Include disruption level and return schema.
- Return structured, small outputs. Do not dump unbounded logs unless the tool is intentionally a log tool.
- Use stable `label` values so `/system/agents` and dashboards stay useful.
- Use `debug_metadata` for comparison data that humans need later but the model should not consider.
- Keep params in named namespaces and build the param map next to the tool list.
- Convert expected module failures into tool outputs with `maestro = {"use_result": True}`.

Avoid:

- Tool functions with arguments.
- Hidden dependency functions that are not explicitly loaded.
- Dynamic `param` module or key names.
- Multiple registered tool calls in one generated expression.
- Computed `choose` values.
- Returning a final choice that the surrounding FSM does not recognize.
