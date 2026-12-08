# TenantManager

Loader and per-tenant resolved-artifact builder for Remediation Orchestrator tenants.

## Overview

`tenantmanager` is the orchestrator that sits between `tenantstore` (persistence), `moduleloader` (dynamic module introspection), and the rest of Remediation Orchestrator (router, REPL, integration tests). It owns the `TenantManager` struct, which fetches tenant records, parses their TOML config, and assembles a fully resolved `TenantInfo` with artifacts such as `UIRegistry`.

The package is deliberately separate from `sdk/tenant`:

- `sdk/tenant` owns **types** (`TenantContext`, `TenantInfo`, `UIRegistry`, constants). It depends on tenant data types from `tenantstore`, so it can be imported broadly without depending on orchestration packages.
- `sdk/tenantmanager` owns **orchestration**. It depends on `moduleloader` to build module-derived artifacts such as `UIRegistry`. Keeping this dependency-heavy orchestration out of `tenant` avoids import cycles back through `moduleloader → tenant`.

## What happens at load time

`TenantManager.loadTenantConfig`:

1. Fetches the active `TenantConfig` from `tenantstore.TenantStore`.
2. Parses the raw TOML into `TenantInfo.ParsedConfig` (tolerant of parse errors — stores the message in `ConfigParseError`).
3. Creates an empty `UIRegistry` on the `TenantInfo`.
4. If this is the default tenant (`tenant.DefaultTenantID`) and static modules were supplied via `WithStaticModules`, merges the compile-time module UIs.
5. If this is not the default tenant, `WithDynamicUIBuilder` is enabled, and the tenant has config, calls `moduleloader.BuildUIRegistryFromTOML` and merges the result.

Consumers read from `TenantInfo.UIRegistry` directly; tenantmanager reloads tenant config on each request.

## Construction

```go
tm := tenantmanager.NewTenantManager(
    tenantStore,
    tenantmanager.WithEnvironments(cfg.Environments),
    tenantmanager.WithStaticModules(staticModuleLoadResult.UIRegistry),
    tenantmanager.WithDynamicUIBuilder(), // optional, enables per-tenant module loading
)
```

See `cmd/maestro/app/app.go` and `integration/integration.go` for production wiring.

Available options:

- `WithEnvironments(envs)` — list of environments exposed in the environment-switcher UI.
- `WithStaticModules(reg)` — compile-time UI registry for the default tenant.
- `WithDynamicUIBuilder(opts...)` — enable non-default tenant `UIRegistry` construction from TOML via `moduleloader`.

## Consumption

Callers typically hold a `*TenantManager` and pass it to code that needs to resolve tenants:

- `router.WithRequestContext(tenantManager, ...)` — HTTP middleware that looks up the selected tenant, loads it, and injects a `*tenant.TenantContext` into the request context. The router accepts `router.TenantManager` (a minimal interface declared at the call site) so the router package stays independent of `tenantmanager`.
- `moduleloader.DynamicActivityDefinition(tenantManager, ...)` — Temporal activity handler that uses tenantmanager to fetch the right tenant's TOML when dispatching dynamic activities.
- `scriptserver.NewScriptServer(..., tenantManager.GetRuntimeConfigSnapshot, ...)` — REPL path.

## Testing

`manager_test.go` demonstrates the testing pattern:

- `newMockTenantStore` — hand-rolled in-memory `tenantstore.TenantStore` mock, no mocks framework required.
- `fakeUIModule` + `fakeUIModuleSpec` — stand-in `scriptrt.Module` that implements `tenant.UIRegistrar`, used to exercise `BuildUIRegistryFromTOML` without pulling in real module infra.

Run with:

```bash
bazel test //sdk/tenantmanager:tenantmanager_test
```
