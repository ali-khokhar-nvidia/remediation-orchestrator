# Workflow execution scope

The `workflowexec` package is Remediation Orchestrator's required entry point for starting
Temporal workflows and creating schedules. It keeps tenant-owned and global
execution in one package while exposing distinct capabilities, so ownership is
visible at each call site.

## Capabilities

| Capability | Responsibility |
| --- | --- |
| `TenantExecutor` | Resolves execution tenant ownership, applies the startup-configured tenant mode, scopes identifiers, and adds tenant propagation and visibility metadata. |
| `Global()` / `GlobalExecutor` | Starts workflows and creates schedules that are intentionally shared across tenants. Choosing this capability is the explicit declaration of global ownership. |
| Private helpers | Prepare tenant IDs and metadata and implement the schedule create-or-update lifecycle. Tenant and global schedule paths share that lifecycle after their scope-specific options have been prepared. |

Application code must choose `TenantExecutor` or `Global()` explicitly.
Missing tenant identity never selects global execution implicitly.

Use `TenantExecutor` when an execution belongs to one tenant. The executor is
constructed once with immutable process configuration; tenant identity is
resolved from each request or workflow context.

Use `Global()` only when one execution is intentionally shared by all tenants.
The global capability does not scope IDs or add tenant ownership metadata. It
preserves the supplied Temporal context and non-ID SDK options, so callers must
not attach tenant ownership to a global operation.

## Supported operations

| Operation | Tenant-owned API | Global API |
| --- | --- | --- |
| Root start | `TenantExecutor.Execute` | `Global().Execute` |
| Signal with start | `TenantExecutor.SignalWithStart` | `Global().SignalWithStart` |
| Child start | `TenantExecutor.ExecuteChild` | `Global().ExecuteChild` |
| Global-to-tenant child fan-out | `TenantExecutor.ExecuteTenantChildFromGlobal` | Not applicable |
| Scheduled workflow action | `TenantExecutor.NewScheduleAction` | `Global().NewScheduleAction` |
| Create or update schedule | `TenantExecutor.CreateOrUpdateSchedule` | `Global().CreateOrUpdateSchedule` |
| Check ownership before updating an existing schedule | `TenantExecutor.CreateOrUpdateScheduleIf` | — |
| Resolve a physical ID | `TenantExecutor.ResolveID` or `ResolveIDInWorkflow` | Not needed; global IDs are already physical |
| Scope a visibility query | `TenantExecutor.ScopeVisibilityQuery` | Not needed; global visibility is unscoped |

Business arguments remain separate from execution policy and are passed as the
variadic arguments following the workflow type.

## Tenant modes

The executor's mode is immutable process configuration. It is not propagated
through request or workflow contexts.

| Mode | Tenant selection | Physical logical ID |
| --- | --- | --- |
| Single tenant | Missing identity or the explicit default tenant resolves to the default tenant. Any other tenant is rejected. | The logical ID is unchanged for compatibility. |
| Multitenant | A complete tenant ID and UUID are required, including for the default tenant. | `<tenant-id>:<tenant-uuid>:<logical-id>` |

In multitenant mode, the default tenant is tenant-owned and scoped like every
other tenant. It is never treated as global. In single-tenant mode, preserving
unscoped default-tenant IDs avoids changing existing workflow and schedule
identity.

For now, startup maps dynamic module loading to `ModeMulti` and static module
loading to `ModeSingle` through `ModeForDynamicLoading`. This is a temporary
configuration mapping, not an architectural coupling: module loading and
tenant mode can become independent when all runtimes use dynamic loading.

Changing an existing process from `ModeSingle` to `ModeMulti` is not an
in-place ID migration. Legacy unscoped default-tenant workflows and schedules
must be drained or removed before that transition; otherwise reconciliation
can create new scoped IDs alongside the legacy IDs. Until tenant mode has
independent configuration, enabling dynamic module loading on an existing
static single-tenant instance is the same transition and has the same
precondition.

Mode validation is deferred until an execution resolves its tenant, so
constructing an executor has no execution-time side effects.

## Tenant resolution

Tenant-owned operations resolve one complete `identity.TenantIdentity` for
both tenant ID and tenant UUID. The resolver accepts a complete tenant from the
new identity context atomically. If actor identity contains only one tenant
field, the resolver ignores that partial selection and follows the legacy
routing and Temporal propagation precedence instead. It never combines one
actor tenant field with a field from the legacy fallback chain.

This migration-safe resolution keeps actor identity and execution ownership
distinct. An actor may be absent or may not yet carry tenant fields, while a
tenant-owned operation still requires a complete execution tenant in
multitenant mode.

## Identifier ownership

Tenant callers choose an `IDPolicy` rather than setting workflow IDs directly
in Temporal SDK options:

- `LogicalID(id)` requests a deterministic physical ID. It remains unchanged
  in single-tenant mode and receives the tenant prefix in multitenant mode.
- `AutoID()` leaves the workflow ID empty so Temporal can generate it.

Starlark `register_workflow(..., workflow_id=...)` callbacks return a logical,
tenant-local ID. They must not include a tenant ID or UUID prefix; the
`TenantExecutor` owns physical scoping after the callback returns.

The executor rejects IDs supplied both through the request and the underlying
Temporal SDK options. Once an ID has been resolved, passing it through
`LogicalID` again is safe because tenant physicalization is idempotent.

`SignalWithStart` requires `LogicalID`. Schedule IDs and scheduled workflow
action IDs also require `LogicalID`; schedules cannot use `AutoID`.

Global request IDs are already physical and remain unscoped. Global
signal-with-start and schedule creation require explicit IDs.

## Propagation and ownership metadata

Tenant root starts set the resolved tenant ID and UUID in the outgoing Temporal
context, workflow memo, and the `TenantUUID` search attribute. Existing memo
and search attributes are preserved. If actor identity is present, its tenant
is replaced with the resolved execution tenant before propagation.

Tenant schedules scope both the schedule ID and workflow action ID. The
schedule and its action receive `TenantUUID` visibility metadata, while the
action also receives the tenant ID and UUID memo fields used when the
scheduled workflow starts.

In multitenant mode, child starts receive the same physical ID, memo, search
attribute, tenant-context, and actor-identity treatment as root starts. In
single-tenant mode, child execution deliberately preserves the existing
Temporal command shape: it keeps the logical ID and adds no new tenant
metadata or propagated headers, which avoids nondeterminism when replaying
in-flight workflows.

## Child ownership

`ExecuteChild` inherits tenant ownership exclusively from `workflow.Context`.
Its request cannot replace the parent tenant.

A global parent that intentionally fans out into tenant-owned children uses
`ExecuteTenantChildFromGlobal`. That API accepts a complete target tenant and
rejects calls when the parent workflow context already has tenant ownership.
This exceptional scope transition is therefore explicit during code review.

`Global().ExecuteChild` is reserved for children that remain global.

## Visibility

`ScopeVisibilityQuery` appends an exact `TenantUUID` predicate in multitenant
mode. Empty queries become the tenant predicate, and a terminal `ORDER BY`
clause remains after that predicate. The helper preserves the original query
in single-tenant mode for compatibility. Callers that list tenant-owned
workflows must use this helper rather than send an unscoped Temporal visibility
query.

## Enforcement

The `workflowstartcheck` nogo analyzer rejects production uses of raw Temporal
workflow-start, child-start, and schedule APIs outside this package. Its legacy
allowlist is empty and count-based, so a new bypass fails analysis and a stale
allowance would also fail rather than becoming permanent.
