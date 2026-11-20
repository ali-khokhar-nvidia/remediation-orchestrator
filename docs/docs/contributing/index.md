---
sidebar_position: 1
---

# Contributing

This page is the entry point for working on **Remediation Orchestrator itself**: the Go service, its modules, the Starlark runtime, the frontend, and the build. If you only want to write and deploy workflow scripts against an existing Remediation Orchestrator deployment, start with [Getting Started](/docs/getting-started) and the [Guides](/docs/guides) instead.

## Where Code Lives

The most important directories:

- `cmd/maestro/` - the service entrypoint (`bazel run //cmd/maestro`).
- `modules/` - Go-backed capabilities exposed to Starlark (`ssh`, `slurm`, `bcm`, `jira`, `agent`, and many more).
- `sdk/` - core service, script runtime, stores, auth, and the frontend under `sdk/staticfiles/`.
- `integration/sim/` - service simulators.
- `docs/` - this documentation site.
- `helm/` - the Helm charts and Helmfile stack that deploy the service on Kubernetes, an independent Bazel module; see the [Helm deployment guide](/docs/deployment/helm/index).

## Set Up Your Environment

Follow `LOCAL_DEVELOPMENT.md` for the full local setup: required tools, Docker runtime options, and running the local stack. The short version:

1. Install **Bazelisk** (`brew install bazelisk`), a **Docker** runtime, **Go**, and **Node.js** (`nvm install` picks up the version in `.nvmrc`).
2. Start Remediation Orchestrator's local stack. **PostgreSQL** and **Temporal** are the required backing systems; the compose file also runs **Grafana** (traces/metrics) and **RustFS** (object storage for the optional `objectstore` module):

```bash
docker compose -f ./docker-compose.yml up
```

3. Copy `config_files/examples/local_demo.toml` to `config_files/local_config.toml` and add **only** the modules your work needs. Unused modules with missing secrets will fail startup.
4. Run the service and, for frontend work, the Vite dev server:

```bash
bazel run //cmd/maestro
bazel run //sdk/staticfiles:dev
```

Remediation Orchestrator comes up at [http://localhost:6787](http://localhost:6787), Temporal at `:8080`, and Grafana at `:3000`.

## Build With Bazel

Remediation Orchestrator builds and tests through Bazel, so you'll generally use Bazel commands rather than `go build` or `go test` directly.

```bash
# Build everything
bazel build //...

# Build or run a single target
bazel build //cmd/maestro
bazel run   //cmd/maestro
```

**Gazelle** generates the `BUILD.bazel` files, so you almost never edit them by hand. Before pushing, run this one-liner to regenerate build files, format the code, and tidy modules:

```bash
bazel run //tools/gazelle && bazel run //tools/format && bazel run @rules_go//go -- mod tidy && bazel mod tidy
```

CI's Gazelle and tidy job runs the gazelle and tidy steps and fails on any diff.

## Develop a Module

Modules are the boundary between workflow intent and external systems. They are written in Go, wrap authentication, retries, telemetry, and Temporal activity wiring, and expose workflow-safe functions to Starlark.

Follow `MODULE_DEVELOPMENT.md` for the full walkthrough. The shape of the work:

1. Create `modules/<name>/` with a config struct that implements `Validate()`.
2. Define Temporal activities and register them with `temporalutil.RegisterActivity`.
3. Implement the `scriptrt.Module` interface to expose Starlark bindings.
4. Register the module so Remediation Orchestrator can load it. In an `init.go` in its package, call `modules.RegisterConstruct` with the module's name and a constructor that builds it from its config. Step 6 of `MODULE_DEVELOPMENT.md` shows the call. Onboarding offers the module only once you also call `modules.RegisterModuleDescriptor`. Its `ParseConfig` can stay nil, and onboarding then decodes into the constructor's config through its toml tags. Put the form in a `ConfigDescriptor` method on the config, as `modules/firebird/config.go` does, or generate that method from a `//moduleforms:title` directive by running `bazel run //tools/moduleforms` and then `bazel run //tools/gazelle`.

Prefer moving reusable, cross-environment behavior into Go modules and keeping environment-specific policy in Starlark. See the [Architecture](/docs/concepts/architecture) and [Concepts](/docs/concepts) pages for that trade-off.

## Test

Run the full suite the way CI does:

```bash
bazel test //...
```

Test layers you will touch:

- **Go unit tests** live next to the code and are picked up by Gazelle as `go_test` targets.
- **Simulators** in `integration/sim/` stand in for external services, for example a Jira simulator built with `jirasim.NewJiraSimulator`. For new external integrations, `integration/sim/jirasim` is a good pattern to follow.

To scope a run to what you changed, target the specific package, for example `bazel test //modules/slurm/...`.

The application root's `//...` excludes the independent `helm/` module. Validate changes under `helm/` from that directory as [Helm validation](/docs/deployment/helm/reference/validation) describes.

## Lint and Format

Formatting is a single multi-run target that covers Go, Starlark, TypeScript, HTML, shell, and Python:

```bash
bazel run //tools/format
```

Under the hood this uses `gofumpt` (Go), `buildifier` (Starlark and `BUILD` files), `prettier` (JS/TS/HTML), `ruff` (Python), and `shfmt` (shell). CI runs the matching `//tools/format:test`, so format before pushing.

Static analysis runs at **compile time** through Bazel's `nogo` framework, including a custom ruleguard analyzer for pattern-based Go rules. Because analysis is part of the build, `bazel build //...` surfaces lint failures directly. TypeScript is additionally checked by ESLint as a Bazel lint aspect.

## Work on Scripts

If your change is a Starlark workflow rather than the service, see [Writing Scripts](../guides/script-development.md) for the scripting model, the required docstring argument and return types, and `load()` sharing.

### Managing scripts from your own repo

Teams that maintain a separate script repository can set it up with [Deploying Scripts from CI](../guides/deploying-scripts.md). Coordinate access to your target deployments with the Remediation Orchestrator platform team.
