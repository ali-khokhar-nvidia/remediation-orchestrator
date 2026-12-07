# Agent Module

The agent module provides AI-powered workflow automation with tool execution capabilities.

**Note:** The agent module requires an LLM module to be configured. See the [LLM module documentation](../llm/README.md) for setup instructions.

## How It Works

The agent uses an LLM to:
1. Analyze a problem described in the prompt
2. Execute tools to gather information and take actions
3. Make a decision from predefined choices
4. Return the choice with a description

## Basic Usage

```starlark
result = agent.execute(prompt, choices, tools, tool_params)
```

### Parameters
- `prompt`: Description of what to investigate/fix
- `choices`: Dict of possible outcomes (key: choice ID, value: description)
- `tools`: List of tools (functions or inline expressions)
- `tool_params`: Parameters accessible to tools via `param()`

## Defining Tools

### Function Style (Recommended)
Pass functions with **no parameters**. A function tool runs in the workflow that calls
`agent.execute`, so a closure gives it runtime values:

```starlark
def make_tools(hostname):
    def check_disk():
        """Check disk usage on target system."""
        return {"disk_usage": ssh.execute(hostname, "df -h")}

    def check_memory():
        """Check memory status."""
        return {"memory": ssh.execute(hostname, "free -m")}

    return [check_disk, check_memory]

# Pass functions directly in tools list
tools = make_tools(hostname)
```

### Expression Style (For Simple Commands)
Use inline expressions for one-liners:

```starlark
tools = [
    # Function style
    check_disk,
    
    # Expression style - dict with "tool" and "source" keys
    {"tool": "uptime", "source": 'ssh.execute(param("ssh", "host"), "uptime")', "approval_required": False},
    {"tool": "hostname", "source": 'ssh.execute(param("ssh", "host"), "hostname")', "approval_required": False},
]
```

## The `param()` Builtin

The `param()` function retrieves values from the `tool_params` map you pass to `agent.execute()`. Expression tools use it. Function tools can use it too, for compatibility; a closure is simpler.

### Syntax
```starlark
value = param("module_name", "key_name")
```

### Parameter Map Structure
The `tool_params` is a nested dictionary passed as the 4th argument to `agent.execute()`:

```starlark
tool_params = {
    "module_name": {           # First level: module/namespace
        "key1": "value1",       # Second level: actual parameters
        "key2": "value2",
    },
    "another_module": {
        "setting": "value",
    }
}
```

### Example: Passing Different Parameters

```starlark
def check_service():
    """Check if a service is running."""
    # Access nested parameters
    host = param("ssh", "hostname")
    service = param("service", "name")
    timeout = param("service", "timeout")
    
    result = ssh.execute(host, "systemctl status %s" % service, timeout=timeout)
    return {"service": service, "status": result}

def main_workflow(target_host):
    tools = [check_service]
    
    # Define the parameter map - tools will access this via param()
    tool_params = {
        "ssh": {
            "hostname": target_host,
            "port": 22,
        },
        "service": {
            "name": "nginx",
            "timeout": 30,
        },
        "debug": {
            "verbose": True,
        }
    }
    
    result = agent.execute(
        "Check if nginx is running",
        {"running": "Service is active", "stopped": "Service is not running"},
        tools,
        tool_params  # This map is what param() reads from
    )
    return result
```

## Complete Example

```starlark
# Define tools - NO PARAMETERS!
def validate_host():
    """Check if host is reachable."""
    host = param\("runbooks", "hostname")
    return runbooks.validate_host_present(host)

def run_healthcheck():
    """Execute health diagnostics."""
    host = param\("runbooks", "hostname")
    cluster = param\("runbooks", "cluster_config")  # Can access any key in the module
    result = runbooks.health_check(cluster, host)
    return {"status": result.status, "message": result.message}

# Main workflow
def diagnose_issue(hostname, cluster_config):
    # Tools list - mix functions and expressions
    tools = [
        validate_host,
        run_healthcheck,
        {"tool": "check_uptime", "source": 'command.execute(param\("runbooks", "hostname"), "uptime")', "approval_required": False},
    ]
    
    # Choices for the agent
    choices = {
        "healthy": "System is operating normally",
        "needs_repair": "System requires intervention",
        "escalate": "Cannot determine issue, escalate to human",
    }
    
    # Parameters accessible via param() - structured as module -> keys
    tool_params = {
        "config": {
            "hostname": hostname,
            "cluster_config": cluster_config,
        },
        "thresholds": {
            "max_cpu": 80,
            "max_memory": 90,
        }
    }
    
    # Execute agent - passes tool_params as 4th argument
    result = agent.execute(
        "Diagnose the system issue and determine next steps",
        choices,
        tools,
        tool_params  # <-- This is what param() accesses
    )
    
    print("Decision: %s - %s" % (result.choice, result.description))
    return result
```

## Key Rules

1. **No Parameters in Tool Functions**: Tools must be parameter-free. Use a closure or `param()` to access data
2. **Function Values**: Pass the function itself. It may be defined in this script or a loaded one, nested, or reached through a struct field
3. **Return Values**: Tools should return dicts or simple values the agent can interpret
4. **Docstrings**: Add clear docstrings - the agent uses these to understand tool purpose

## Tool Parameters Pattern

```starlark
# BAD - Don't do this
def bad_tool(hostname):  # No parameters allowed!
    return ssh.execute(hostname, "ls")

# GOOD - Use a closure instead
def make_good_tool(hostname):
    def good_tool():  # No parameters
        """List the home directory."""
        return ssh.execute(hostname, "ls")
    return good_tool
```

### Approval Required (not currently in use)
Set `approval_required: true` for sensitive operations:

```starlark
tools = [
    {"tool": "reboot", "source": 'power.reboot(param("sys", "host"))', "approval_required": True},
]
```

### Tool Results
The agent receives tool results and uses them for decision-making. Structure your returns for clarity:

```starlark
def agent_nvidia_smi():
    """Query NVIDIA GPU status and visibility using nvidia-smi management interface.
    
    Lists all detected GPUs, verifies driver functionality, and checks basic GPU health.
    Exit code 0 with GPU list indicates healthy GPU subsystem.
    """
    result = command.execute(param("command", "node_id"), "nvidia-smi -L", maestro = {"use_result": True})
    if result.is_err():
        return {"exit_code": -1, "stdout": "", "stderr": "Command failed: %s" % result.unwrap_or(None)}
    res = result.unwrap()
    return {"exit_code": res.exit_code, "stdout": res.stdout, "stderr": res.stderr}
```

## Configuration

```toml
[modules.agent]
default_capability = "high_reasoning"
default_model = ""
max_iterations = 20
workflow_timeout = "4h"
require_approval = false
```

## How it works

`agent.execute` starts a child workflow that loops: generate next tool call (LLM) → validate → execute → feed output back to the LLM until it calls `choose(choice, description)` or hits limits.

The agent continues until it calls `choose(choice, description)` internally, which triggers the return of results.

## Per-run LLM overrides

You can override the configured defaults per agent run:

```starlark
agent.execute(
    prompt="...",
    choices={"OK": "done"},
    tools=[...],
    tool_params={...},
    llm_capability="fast_cheap",
)

agent.execute(
    prompt="...",
    choices={"OK": "done"},
    tools=[...],
    tool_params={...},
    llm_capability="high_reasoning",
)
```

## Agents Page

The agent module provides a page at `/system/agents` (**System > Agents**) that lets you inspect your agent runs.

The timeline dot colors are currently determined based on the tool name by rules that may need adjustment as new tools are added.
See `toolColorRules` in [`agent_ui.go`](agent_ui.go).
