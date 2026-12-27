---
name: maestro-go-rules
description: "Use when working on files matching **/*.go. Applies Remediation Orchestrator Go development guidelines."
---

<!-- Generated file: .agents/skills/maestro-go-rules/SKILL.md. Edit `.rules-source/` and run `bazel run //.rules-source:generate-rules`. -->

<!-- Source: .rules-source/maestro-go-rules.md -->
<a id="maestro-go-development-guidelines"></a>

# Remediation Orchestrator Go Development Guidelines

This document outlines the best practices and standards for Go development within Remediation Orchestrator, including guidelines for AI-assisted work in this repository.

## Core Principles

- Comments MUST explain "why", never "what"
  - Avoid overly verbose code comments if all they do is mention and link to logic elsewhere. This obscures the underlying code when we should prefer reading actual code, not
- Interfaces are defined at point of use, not for centralized consumption, with few exceptions
- Do not write tests with similar or duplicated coverage
- If something doesn't work, propagate the error, exit, or crash. Never use fallback logic
- Do not keep old methods around for compatibility; this is a new project with no compatibility concerns yet
  - Temporal workflow command surfaces are the exception when removing them would make recorded histories nondeterministic. Retain only the names and data shapes required for replay, and make new invocations fail without external side effects.
- Never use sleeps in tests

## Code Organization and Style

### File Structure
- Follow the [Google Go Style Guide](https://google.github.io/styleguide/go) for overall file organization
- Group imports into three blocks:
  1. Standard library
  2. Third-party packages
  3. Internal Remediation Orchestrator packages
- Place interfaces at the top of the file, followed by structs and their methods
- Keep file sizes manageable (aim for under 500 lines)
- Use meaningful package names that describe their purpose

# Handling Imports

Always use bazel formatting to clean up unused imports

```
bazel run //tools/format
```

# Writing Tests

- Always use slogt.New(t) to get a testing compatible slog logger if needed
- Never use testify/require or testify/assert
- Use dbtest.NewMaestroTestDB(t) for a migrated PostgreSQL pool backed by embedded PostgreSQL; the fixture handles cleanup automatically.
- Before writing a new mock or stub for a dependency, check the dependency's own module for an existing exported mock (e.g. `noderegistry.MockNodeRegistry`). Prefer reusing or extending that mock over redeclaring an equivalent one in the consuming package.

<a id="running-tests-in-maestro"></a>

# Running Tests in Remediation Orchestrator

## Integration Tests
Integration tests are marked with the `# gazelle:go_test file` directive in their BUILD.bazel files. These tests require special handling due to their dependencies on external services and containers.

```bash
# Run all integration tests
bazel test //integration/...
```

## Unit Tests
Unit tests are standard Go tests that don't require special setup. They can be run using bazel:

```bash
# Run all unit tests in a package
bazel test //modules/slurm:slurm_test

# Run all tests in a directory and subdirectories
bazel test //modules/...

# Run a specific test function
bazel test //modules/slurm:slurm_test \
  --test_filter=TestCreateScheduleForPopulatingNodes
```

## Test Output Options
Add these flags to get more detailed test output:

```bash
--test_output=streamed    # Stream output in real time
--test_output=errors      # Only show output for failed tests
--test_output=all        # Show output for all tests
--nocache_test_results   # Don't cache test results
--test_arg=-test.v       # Verbose test output
```

## Common Test Patterns

### Running Tests During Development
During active development, it's helpful to use these flags:
```bash
bazel test //path/to/test \
  --test_output=streamed \
  --nocache_test_results
```

### Debugging Integration Tests
For integration tests that use Temporal, you can access the Temporal UI during test execution:
1. Run the test with `--test_output=streamed`
2. Look for the "temporal ui address" in the output (e.g., `localhost:35644`)
3. Open that address in your browser to access the Temporal UI

### Naming Conventions
- Use PascalCase for exported names (types, functions, variables)
- Use camelCase for unexported names
- Use snake_case for Starlark bindings
- Avoid abbreviations unless they are widely known (e.g., `http`, `json`)
- Interface names should typically end in `-er` (e.g., `Worker`, `Handler`)

### Interface Design
```go
// GOOD
type Worker interface {
    Process(ctx context.Context) error
    Status() Status
}

// BAD - returning interface
type BadWorker interface {
    Process(ctx context.Context) interface{}
}
```

### Struct Design
```go
// GOOD
type WorkerImpl struct {
    logger *slog.Logger
    config Config
    client *http.Client
}

func NewWorker(config Config, logger *slog.Logger) (*WorkerImpl, error) {
    if err := config.Validate(); err != nil {
        return nil, err
    }
    return &WorkerImpl{
        logger: logger,
        config: config,
        client: &http.Client{},
    }, nil
}
```

## Dependency Management

### Bazel Guidelines
- Never manually edit BUILD or BUILD.bazel files except for:
  - Adding x_defs
  - Working with rules_oci container images
  - Modifying filegroup or copy_to_bin rules
- Always run the following after making changes:
  ```bash
  bazel run //tools/gazelle
  bazel run //tools/format
  ```

### Module Configuration
- Every module should have a ModuleConfig struct
- ModuleConfig must implement a Validate() method
- Use constructor functions (New*) that accept config and return concrete types
- Config values should be exposed via getter functions using workflow.SideEffect() to ensure deterministic behavior in Temporal workflows
- Whenever adding, renaming, or removing a `ModuleConfig` field, check whether the module has an onboarding form: a `ConfigDescriptor` method on the config, hand-written or generated into `form_generated.go` from a `//moduleforms:title` directive, or a non-nil `ConfigDescriptor` in its `ModuleRegistration`. If it has one, update the form in the same change:
  - For a generated form, give a new field a doc comment that starts with its Go name, or tag it `form:"-"`, then run `bazel run //tools/moduleforms` and `bazel run //tools/gazelle`. Never edit `form_generated.go` by hand
  - For a hand-written form, add, rename, or remove the corresponding `FormField` in the appropriate `FieldGroups` section
  - Make `JSONPath` exactly match the field's TOML key, including nested paths: its toml tag, or its Go name when it has none. This holds whether or not the registration sets `ParseConfig`, since the wizard submits the form as TOML and `ParseModuleTOMLInput` decodes it through toml tags. A `ParseConfig` that decodes JSON itself also needs each json tag to name the same key, which `TestJSONAndTOMLInputDecodeAlike` checks
  - Keep the field type, required state, placeholder default, label, and help text consistent with validation and runtime behavior
  - Add or update a test proving the form payload populates the intended config field and displayed defaults match runtime defaults
- Do not silently leave a new field available only through TOML when the module has an onboarding form. If the field cannot or should not be exposed there, document the reason and call it out in the change summary

```go
type ModuleConfig struct {
    Timeout time.Duration
    MaxRetries int
}

func (mc ModuleConfig) Validate() error {
    if mc.Timeout <= 0 {
        return errors.New("timeout must be positive")
    }
    return nil
}

func (mc *ModuleConfig) GetMaxRetries(ctx workflow.Context) (int, error) {
	var maxRetries int
	encoded := workflow.SideEffect(ctx, func(ctx workflow.Context) interface{} {
		return mc.MaxRetries
	})
	err := encoded.Get(&maxRetries)
	if err != nil {
		return 0, fmt.Errorf("failed to get maxRetries from SideEffect: %w", err)
	}

	return maxRetries, nil
}

func (mc *ModuleConfig) GetTimeout(ctx workflow.Context) (time.Duration, error) {
	var timeout time.Duration
	encoded := workflow.SideEffect(ctx, func(ctx workflow.Context) interface{} {
		return mc.Timeout
	})
	err := encoded.Get(&timeout)
	if err != nil {
		return 0, fmt.Errorf("failed to get timeout from SideEffect: %w", err)
	}
	return timeout, nil
}
```

## Module Navigation (UIRegistry)

Modules add sidebar navigation by implementing `tenant.UIRegistrar`. The module loader auto-discovers implementors -- no manual registration needed.

Implement `RegisterUI() *tenant.ModuleUI` on your module. See `modules/slurm/slurm.go:RegisterUI` or `modules/history/module.go:RegisterUI` for examples.

- `ModuleName` must match the module's loader registration name
- On each `NavItem`: `Order` controls sidebar position (lower = higher); ties break by ID
- Top-level `NavItem`s with `Children` render as expandable groups; leaf `NavItem`s need a `Path`
- Use `NavFilter` on `ModuleUI` for per-tenant filtering (e.g. hiding items when a feature isn't configured)
- The `UIRegistry` flows through `ModuleLoadResult` -> `router.WithRequestContext` -> `TenantContext` -> templates via `htmlutil`

## Error Handling

### Best Practices
- Return errors rather than panicking
- Use fmt.Errorf for error wrapping
- Include context in error messages
- Use custom error types for specific error conditions

```go
// GOOD
if err != nil {
    return fmt.Errorf("failed to process request: %w", err)
}

// BAD
if err != nil {
    panic(err)
}
```

## HTTP API Responses

- JSON API handlers return `error` and are registered through `httpresponse.Handler` (`sdk/httpresponse`). They do not call `http.Error` or write error bodies themselves.
- Success bodies go through `httpresponse.WriteJSON`.
- A public message is text this repository writes about the client's input, for example `invalid status filter value: "x"`. Text from a library or infrastructure error (`err.Error()` from `strconv`, `regexp`, the database or the network) is never sent. It goes in `httpresponse.Error.Cause`, with a fixed `Message` and a `LogMessage`.
- Error bodies are `httpresponse.Body`: `{"error": "...", "code": "..."}`. `httpresponse.WriteError` sends it as JSON when the request's Accept lists `application/json`, and as plain text otherwise. The nested envelope in `sdk/tenantapi` is an existing exception. Do not copy it.
- A failure whose body carries state the client acts on, such as a 409 that returns the current state of a resource, may send its own type through `httpresponse.WriteJSON` instead of returning a `httpresponse.Error`.
- Error-path tests serve the registered route with `sdk/httpresponse/httpresponsetest` and check private causes with `AssertPrivate`.

## Route Authorization

- Register application routes through `*authz.AuthorizedMux`, not by calling `router.ServeMux.HandleFunc` directly. Every non-public route must declare its required authorization scope at registration.
- Routes that intentionally bypass authorization must use `HandlePublicFunc` (or the dedicated public mux) and make the public-access decision explicit in code.

## Starlark Integration

### Binding Guidelines
- Use snake_case for all Starlark-exposed functions and variables
- Implement clear type conversions between Go and Starlark
- Document all exposed functions with examples
- Give a module a `Bindings() scriptrt.StarDict` method. ScriptRT calls it when a runtime loads the module, not for each script, and a process can build several runtimes.
- A function lists what it needs before its script arguments, and ScriptRT supplies it: `workflow.Context` to work in a workflow, `*scriptrt.Declarer` to declare an entrypoint, `*slog.Logger` to log. It never takes `*scriptrt.Session` or `*scriptrt.Runtime`.
- A module never builds a runtime of its own, except in its tests. Its constructor gets what it needs from `modules.Infra`: `infra.Maestro(w)` or `infra.MaestroCtx(ctx, w)` to start a workflow, and `infra.REPL()` to run code.
- Take Starlark's values, such as `starvalue.String`, from `sdk/starvalue`. Bazel does not let a module import the `starlark` package, which has the thread. If the build refuses the import, don't add the module to the visibility list. Add a missing value to `sdk/starvalue`, and list anything else that the function needs, such as `workflow.Context`.
- Take a script's function as `scriptrt.Function` to call it right away, or as `*scriptrt.Callback` to keep it while the script loads and run it later.
- A module does not keep anything that belongs to one script or one run. Return it to the script instead. The script can pass it to the next call, or keep it with `globals`.

```go
func (m *Module) Bindings() scriptrt.StarDict {
    return scriptrt.StarDict{
        "get_status": scriptrt.MakeStarFn(
            "Get the status of a node.",
            []scriptrt.Param{{Name: "node", Doc: "The node name."}},
            []scriptrt.Return{{Name: "status", Doc: "The node status."}},
            func(ctx workflow.Context, node string) (*NodeStatus, error) {
                return m.getStatusFn(ctx, node).Get(ctx)
            },
        ),
    }
}
```

## Testing

### Test Structure
- Use table-driven tests where appropriate
- Test both success and error cases
- Use meaningful test names that describe the scenario
- Mock external dependencies

```go
func TestWorker_Process(t *testing.T) {
    tests := []struct {
        name    string
        config  Config
        want    Result
        wantErr bool
    }{
        {
            name: "successful processing",
            config: Config{Timeout: time.Second},
            want: Result{Status: StatusSuccess},
        },
        {
            name: "timeout error",
            config: Config{Timeout: time.Nanosecond},
            wantErr: true,
        },
    }

    for _, tt := range tests {
        t.Run(tt.name, func(t *testing.T) {
            w := NewWorker(tt.config)
            got, err := w.Process(context.Background())
            if (err != nil) != tt.wantErr {
                t.Errorf("Process() error = %v, wantErr %v", err, tt.wantErr)
                return
            }
            if !tt.wantErr && !reflect.DeepEqual(got, tt.want) {
                t.Errorf("Process() = %v, want %v", got, tt.want)
            }
        })
    }
}
```

## Codex-Specific Guidelines

### Code Generation
- Let the assistant handle routine import cleanup, but always run `bazel run //tools/format` before finishing Go changes
- Prefer concrete edits over speculative scaffolding; add only the code needed for the current change
- When a refactor crosses packages or interfaces, verify the affected call sites explicitly before finalizing

### Documentation
- Write comprehensive godoc comments for exported types and functions, but keep this isolated to just godoc comments. Avoid being overly verbose in inline code comments.
- Include examples in documentation where appropriate
- Re-open rendered docs, generated files, or command output when formatting or generated content matters

### Code Navigation
- Use repo search to trace interfaces, implementations, and call sites before editing
- Utilize workspace symbol search for finding types and functions
- Verify signatures, generated artifacts, and failing paths directly from source and command output

## Common Patterns

### Context Usage
- Always pass context.Context as the first parameter to methods that perform I/O
- Respect context cancellation in long-running operations
- Add appropriate timeouts to context where needed

### Configuration
- Use TOML for configuration files
- Implement Validate() methods for all config structs
- Use strong types instead of interface{} for configuration values

### Logging
- Use slog for structured logging
- Include relevant context in log messages
- Use appropriate log levels (Debug, Info, Warn, Error)

```go
logger.Info("processing request",
    "requestID", reqID,
    "userID", userID,
    "action", action)
```
