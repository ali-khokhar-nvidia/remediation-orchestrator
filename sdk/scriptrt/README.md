# ScriptRT

The `scriptrt` package is a robust Go framework designed for running, managing, and interfacing with Starlark scripts within a Go application.

## Key Features

### Script Execution
The primary functionality of the `scriptrt` package is executing Starlark scripts.

### Module Management
Modules can be specified via TOML configuration files and loaded into the Starlark environment. Modules can supply `Init()` and `Cleanup()` functions that get called when a when script session is loaded.

### Temporal Context Support
The `scriptrt` package integrates with Temporal's workflow context, allowing Starlark scripts to interact with Temporal workflows.

### Concurrency Safe Execution

Using `workflow.Go` from the Temporal SDK, the package ensures concurrency safety when executing functions in parallel within a Temporal workflow context.

## ArgTypes and scriptrt.Args

ArgTypes and `scriptrt.Args` are essential components of the `scriptrt` package, allowing for the definition, validation, and passing of arguments to Starlark functions from Go.

### Load vs Exec Threads

The `scriptrt` package uses two types of threads: the load thread and the exec thread.

*   The load thread is responsible for loading the script and constructing the Starlark environment. This is used to differentiate between an out-of-band execution (i.e. executing activities outside of a temporal workflow) and execution within a workflow context.
*   The exec thread is used to execute specific functions within the script within a temporal workflow.

## Usage

To use the `scriptrt` package, you'll need to create a `Runtime` instance and generate a `Session` to load a Starlark script.

Here's an example:
```go
package main

import (
    "log/slog"

    "github.com/dsx-ai-factory/remediation-orchestrator"
    "github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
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
    print("Hello, {"+name+"}! You are "+age+" years old.")
`

    modules := scriptrt.NewModules()
    rt, err := scriptrt.NewRuntimeWithModules(logger, modules)
    if err != nil {
        logger.Error("failed to install modules", "error", err)
        return
    }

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

    fn, ok := v.(*starlark.Function)
    if !ok {
        logger.Error("greet is not a function")
        return
    }

    args, err := scriptrt.NewArgsFromMap(fn, map[string]any{
        "name": "John",
        "age": 34,
    })
    if err != nil {
        logger.Error("failed to create args", "error", err)
        return
    }

    if _, err := s.Execute(fn, args); err != nil {
        logger.Error("failed to execute function", "error", err)
        return
    }
}
```

This example loads a simple Starlark script that defines a greet function, creates a Runtime instance and Session, and executes the greet function with the name "John".

Note that this is just a basic example, and you can use the scriptrt package in more complex scenarios involving multiple modules, Temporal workflows, and concurrency.