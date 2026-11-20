<!-- Generated file: AGENTS.md. Edit `.rules-source/` and run `bazel run //.rules-source:generate-rules`. -->

# Remediation Orchestrator Instructions

## Style

- Be concise. Keep responses short and direct. Don't overwhelm with context. Let the user ask follow-up questions if they need more details.
- Prefer repo facts over guesses.
- Avoid "it's not X, it's Y" constructions.
- No hedging language ("you might want to...").
- No marketing language.
- Avoid lists of three items.
- Never use unicode emoji.

## Repository Overview

Remediation Orchestrator manages automated diagnostic and remediation workflows for infrastructure.

- `cmd/maestro/` contains the main Go service entry point; `sdk/` contains runtime and server code, and `modules/` contains integrations.
- `ui/` contains frontend code; server-rendered templates and UI handlers also live alongside their Go packages.
- `helm/` contains the NRO Helm deployment stack and the independent `nro_helm` Bazel module.
- `examples/starlark/` contains public workflow examples. Keep operator-owned workflows and private integrations in your own repository, as described in [CONTRIBUTING.md](CONTRIBUTING.md).

## Working Agreements

- Use Bazel for builds and tests. Check `MODULE.bazel`, `BUILD.bazel` files, `.bazelrc`, and `.bazel/*.bazelrc` for configuration. Commands below run from this repository root; consuming workspaces use their own Bazel root and external-module targets.
- GitHub CI workflows are defined in `.github/workflows/`. Follow [CONTRIBUTING.md](CONTRIBUTING.md) for the current contribution status, fork workflow, signed commits, DCO sign-off, and pull-request CI.
- This file and the `.claude/`, `.cursor/` and `.agents/` agent files are generated. Edit `.rules-source/` and run `bazel run //.rules-source:generate-rules`.
- Commit messages and PR titles must follow Conventional Commits.
- After adding files or changing imports, run `bazel run //tools/gazelle`.
- Use `bazel run //tools/format` when formatting or import cleanup is required. Follow neighboring code and the repository's formatters.
- Run tests for the code you changed, for example `bazel test //modules/slurm/...`. For broad changes, follow CI's test scope with `bazel test -- //... -//docs:docusaurus_test`. Build documentation changes with `bazel build //docs:build`.
- Root `//...` excludes the independent `helm/` module. Follow [helm/VALIDATION.md](helm/VALIDATION.md) for Helm checks. Some integration tests need Docker or external services; state which checks you ran and which you could not run.

### Contribution scope

Bug fixes, documentation, tests, and improvements to the runtime and public integrations are welcome. Keep changes focused on the requested work and update relevant tests and documentation. For a new module, API change, or other substantial work, follow the maintainer discussion process in [CONTRIBUTING.md](CONTRIBUTING.md).

Keep deployment-specific scripts and private integrations out of this repository. Do not submit AI-generated security policies, legal text, or license text. Report vulnerabilities privately using [SECURITY.md](SECURITY.md).

### Module lifecycle and prerequisites

Modules and named families inherit the Experimental project default. Record
only lifecycle exceptions and module guidance in
`docs/internal/modulecatalog/metadata.json`. Registrations supply the complete
inventory. Keep prerequisites and limitations explicit even when lifecycle is
inherited. Use Experimental, Stable, or Deprecated for lifecycle values. Document
prerequisites separately. Keep `Doc()` focused on the callable API. Shared metadata
supplies notices for the catalog and generated reference pages. Document required
external services, tools, credentials, and access. Explain why a module is
deprecated and whether removal is scheduled. Document any available replacements
or plans to retain the implementation as a reference.

After changing registrations or metadata, regenerate `MODULES.md` with
`bazel run //docs/cmd/genstarlarkreference -- -catalog-only -out-catalog=MODULES.md`,
refresh Fern with `bazel run //docs:sync`, and run
`bazel test //docs/internal/modulecatalog/... //docs/internal/starlarkreference/... //docs/internal/fernreference/...`.
Every registered name and family appears in the catalog, including extensions
without metadata. Missing lifecycle overrides inherit Experimental. Unknown
values fail validation. Exact registrations never inherit a matching family's
override.

### Starlark workflow development

For script-authoring patterns, see [Writing Scripts](docs/docs/guides/script-development.md). Use the [public Starlark examples](examples/starlark/) for complete workflows and [Script tests](cmd/maestroctl/SCRIPT_TESTS.md) for local testing and replay checks.

Starlark scripts use the configured module APIs. The Go examples below apply to runtime and module implementations.

### Go workflow implementation examples

These are illustrative Go fragments; surrounding functions and imports are omitted. In each preferred example, `ctx` is a `workflow.Context`.

Keep external I/O inside registered activities. In [the HTTP module](modules/http/module.go), `m` is an initialized `*Module` and `url` is the requested URL. Its `request` helper schedules the registered activity and returns its recorded result during replay.

```go
// Preferred: schedule HTTP I/O through the module's activity helper.
return m.request(ctx, m.getFn, requestActivityArgs{URL: url})
```

```go
// Discouraged: runs the activity implementation directly in workflow code.
return m.sa.Get(context.Background(), requestActivityArgs{URL: url})
```

Use the workflow clock when time affects workflow decisions, as [Slurm's node-sync workflow](modules/slurm/slurm.go) does. The wall clock can change between execution and replay. Wall-clock access belongs in activities or other code outside workflows.

```go
// Preferred: the cutoff is stable during workflow replay.
cutoff := workflow.Now(ctx).Add(-time.Minute)
```

```go
// Discouraged: the cutoff depends on when the worker replays the workflow.
cutoff := time.Now().Add(-time.Minute)
```

## Open Source Readiness

Remediation Orchestrator is maintained in this GitHub repository. Submit shared code changes through the fork and pull-request process in [CONTRIBUTING.md](CONTRIBUTING.md). Consuming workspaces track approved revisions independently.

### Assume Every Change Is Public

Comments, commit messages, test fixtures, error strings, and the code itself can all end up public. Write them for an external reader.

### Keep Confidential Material Out

Do not add non-public material to Remediation Orchestrator, not even in a comment or a test fixture:

- Unreleased hardware information
- Roadmaps we have not announced
- Partner or customer information
- Internal hostnames, service endpoints, and cluster or datacenter names
- Secrets, tokens, keys, or connection strings

When something feels borderline, treat it as non-public and raise it in review rather than working around the CI checks.

### Keep Internal Tracker References Out Of The Code

Do not put private ticket IDs or internal tracker URLs in code, comments, test names, fixtures, or error strings. An external reader cannot open the ticket, and the URL leaks an internal hostname. Say why in plain words instead:

```go
// Prefer: TODO: delete this adapter once the Kubernetes integration settles.
```

Drop an existing reference only when you are already editing that line.

### The Checks Are A Backstop

The secret scan in `.github/workflows/secret-scan.yml` cannot establish that all material is safe to publish. A successful job does not mean its alert list is empty. Review the content and findings; author defensively.

## Remediation Orchestrator Troubleshooting

When troubleshooting nodes through MCP tools or the REPL, check the modules and configuration available in the target tenant.

### Workflow decisions vs. outcomes

Agent decisions represent what an agent decided, not a completed action. The workflow continues executing after the decision and can still fail. In `examples/starlark/breakfix/example_remediation.star`, `RETURN_TO_SERVICE` leads to validation before the workflow resumes the node in Slurm. Check the subsequent workflow execution and node state before reporting success.

### Reading workflow and runbook code

When investigating why a workflow behaved a certain way, read the relevant Starlark workflow scripts and Go module code. Use the workflow execution to identify the script and version that ran. Operator-owned scripts may live outside this repository. Always check the code rather than inferring behavior from event descriptions alone.

Configured integration namespaces map to Go modules under `modules/`. For example, `ssh.bash(...)` in a script corresponds to `modules/ssh/`. If the mapping is unclear, check the tenant's module configuration and `config_files/examples/` for examples that show how Starlark namespaces bind to modules. Built-in namespaces and runtime helpers also come from `sdk/scriptrt/`.

### Node identifiers

Check each function's argument contract before passing a node identifier. Hostnames, serial numbers, and datacenter node IDs are not interchangeable. MCP node-history tools accept `identifier_type` to distinguish hostname and serial lookups; individual Starlark functions have their own contracts.

### REPL troubleshooting

When investigating node issues, offer REPL commands to inspect live state, such as node registry, BCM, or Teleport data. Available Starlark modules and their names depend on the tenant configuration. Use `help()` to list modules and `help("module.function")` to check a function's contract before constructing commands. The REPL can inspect state without waiting for a full workflow run.
