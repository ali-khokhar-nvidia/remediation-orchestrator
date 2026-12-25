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
| `tools` | yes | A list of tool functions or tool dicts. Details below. |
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
    agent_healthcheck,                 # function value from this script or a loaded script
    {
        "tool": "uptime",
        "source": 'ssh.execute(param("ssh", "host"), "uptime")',
    },
]
```

Function tools must obey these rules:

| Rule | Why |
| --- | --- |
| Define exactly one top-level `def` in the tool source. | The callable stays unambiguous and portable across the agent run. |
| The function must take zero arguments. | Runtime values come from `param(...)`, not function parameters. |
| The first statement must be a string literal docstring. | The docstring is included in the agent system prompt. |
| The body must not call `load`, `getattr`, `dir`, or `globals`. | These are rejected as dangerous operations. |
| Return compact Starlark values: dicts, lists, strings, numbers, booleans, or module result fields. | The tool output is fed back into the LLM and indexed. |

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

## Tool Resolution

A function carries its own source, so pass the function itself. It can come from this script or from
a script it loads, also under another name:

```starlark
load("agent_tools.star", "agent_healthcheck", check_bmc = "agent_check_bmc")

def run():
    return agent.execute(prompt, choices, [agent_healthcheck, check_bmc], tool_params)
```

The agent sees the name the function was defined with, here `agent_check_bmc`. It loads all functions into one session,
so there this name means the function in this list, also when another tool uses it. That can be another function than in
the file of that other tool, so don't mix two functions of the same name. Don't use a name that the agent has itself
either, such as `choose`, `param` or `print`. A function can only call functions that come before it in the list, and
those that are given as text with `source`, which are loaded first. An expression, such as `uptime` above, can't be
called by another tool.

To ask for approval before a tool runs, put the function in a tool dict:

```starlark
tools = [{"tool": agent_power_reset, "approval_required": True}]
```

This needs `require_approval = true` under `[modules.agent]` in the deployment's configuration. It is off by default, and
then every tool runs without asking.

`approval_required` counts for the command that the agent writes. What a tool's own code calls runs without asking, so a
tool that calls `agent_power_reset` needs it too.

Not allowed:

```starlark
def run():
    # A name alone says nothing about which function is meant.
    return agent.execute(prompt, choices, ["agent_healthcheck"], tool_params)
```

Only a function that a script, or a REPL command, defines at its top level can be a tool. A `lambda` or
a function defined inside another function cannot. A tool dict with a name needs its `source`.

## Param Passing Contract

Tools do not receive arguments. They read all runtime data through:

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

The agent package scans tool source for literal `param("module", "key")` calls and validates that
each module and key exists before the agent starts. Missing params produce an
`AgentWorkflowResults` with `choice = "ERROR"` and a validation message.

Important restrictions:

| Restriction | Practical guidance |
| --- | --- |
| `param` takes exactly two string arguments. | Always write `param("node", "id")`, not `param(ns, key)`. |
| Static validation only sees literal module and key strings. | Dynamic param names can still fail at execution time and cost an iteration. |
| Missing modules and keys are fatal to that tool call. | Build `tool_params` in the same helper that builds the tools list. |
| Params are serialized through Temporal durable values. | Pass workflow-safe values. Existing scripts pass strings, booleans, lists, dicts, and structs. |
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
| Function tools must be called directly by name. | `agent_healthcheck()` is valid. Wrapping it in another expression is not. |
| Exactly one allowed tool call per iteration. | Multiple registered tool calls in the expression are rejected. |
| Expression tools must match the registered expression hash. | The model must use the exact expression shown in the tool docs. |
| `choose(...)` is the only finalizer. | The first choice should be a literal valid choice ID. Function calls inside `choose` args are rejected. |
| `load`, `getattr`, `dir`, and `globals` are forbidden. | These are rejected in generated code and in tool source validation. |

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
  load `run_agent_diagnosis` into the entrypoint script. The helper passes its
  tools to the agent itself, so the entrypoint script doesn't load them.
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
- Tools that call a function which is not in the list of tools. The agent does not have it.
- Dynamic `param` module or key names.
- Multiple registered tool calls in one generated expression.
- Computed `choose` values.
- Returning a final choice that the surrounding FSM does not recognize.
