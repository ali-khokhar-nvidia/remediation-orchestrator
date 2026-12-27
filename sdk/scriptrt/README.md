# ScriptRT

The `scriptrt` package is a robust Go framework designed for running, managing, and interfacing with Starlark scripts within a Go application.

## Key Features

### Script Execution
The primary functionality of the `scriptrt` package is executing Starlark scripts.

### Module Management
Modules can be specified via TOML configuration files and loaded into the Starlark environment. The runtime builds the functions of a module once, when it loads the module. A module with a `CleanupWorkflow(ctx workflow.Context) error` method gets a call each time a workflow has loaded or run its own script.

### Temporal Context Support
The `scriptrt` package integrates with Temporal's workflow context, allowing Starlark scripts to interact with Temporal workflows.

### Concurrency Safe Execution

Using `workflow.Go` from the Temporal SDK, the package ensures concurrency safety when executing functions in parallel within a Temporal workflow context.

## ArgTypes and scriptrt.Args

ArgTypes and `scriptrt.Args` are essential components of the `scriptrt` package, allowing for the definition, validation, and passing of arguments to Starlark functions from Go.

## Usage

To use the `scriptrt` package, you'll need to create a `Runtime` instance and generate a `Session` to load a Starlark script.

Here's an example:
```go
package main

import (
    "log/slog"
    "os"

    "github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
    "github.com/dsx-ai-factory/remediation-orchestrator/sdk/starvalue"
)

func main() {
    logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{}))

    script := `
def greet(name, age):
    """Prints a personalized greeting message.

    Args:
        name: string, The person's name.
        age: int, The person's age.
    """
    print("Hello, %s! You are %d years old." % (name, age))
`

    rt := scriptrt.NewRuntimeWithModules(logger, scriptrt.NewModules())

    s, err := rt.LoadScript(&scriptrt.Script{Name: "example.star", Contents: script})
    if err != nil {
        logger.Error("failed to load script", "error", err)
        return
    }

    v, err := s.GetGlobal("greet")
    if err != nil {
        logger.Error("failed to get greet function", "error", err)
        return
    }

    fn, ok := v.(*starvalue.Function)
    if !ok {
        logger.Error("greet is not a function")
        return
    }

    args, err := scriptrt.NewArgsFromMap(rt, fn, map[string]any{
        "name": "John",
        "age":  34,
    })
    if err != nil {
        logger.Error("failed to create args", "error", err)
        return
    }

    // The first argument is the workflow context. There is none outside a workflow.
    if _, err := s.Execute(nil, fn, args); err != nil {
        logger.Error("failed to execute function", "error", err)
        return
    }
}
```

This example loads a simple Starlark script that defines a greet function, creates a Runtime instance and Session, and executes the greet function with the name "John".

Note that this is just a basic example, and you can use the scriptrt package in more complex scenarios involving multiple modules, Temporal workflows, and concurrency.