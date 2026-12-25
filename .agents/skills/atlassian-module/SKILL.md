---
name: atlassian-module
description: "Use when working on files matching modules/atlassian/**/*.*. Applies Atlassian (Jira, JSM, Assets) module structure and design considerations."
---

<!-- Generated file: .agents/skills/atlassian-module/SKILL.md. Edit `.rules-source/` and run `bazel run //.rules-source:generate-rules`. -->

<!-- Source: .rules-source/atlassian-module.md -->
# Atlassian Modules

Starlark modules for Jira, Jira Service Management (JSM), and Atlassian Assets, in `modules/atlassian/`. Paths below are relative to that folder. The folder is public, so keep examples on placeholder data (`DEMO-1`, `example.com`) and out of any real site, project, or customer.

## Layout

| Package | Role |
|---|---|
| `atlassian` (this folder) | Shared Jira REST helpers with no Starlark surface: authentication config, error mapping (`response_error.go`), ADF and wiki markup conversion, field coercion (`reconcile_fields.go`), and overrides of go-atlassian models that drop or mistype fields (`api_get_workitem.go`). |
| `jira/` | The `jira` module. All new Jira work goes here. User docs are `jira/README.md` and `jira/LEGACY_README.md`. |
| `jirasm/` | The older per-project JSM module. Kept for scripts that have not migrated; do not add features. `jira.sm.legacy` in `jira/` replaces it. `jira/LEGACY_README.md` names the differences. |
| `jsmassets/` | Standalone Assets module. `jira` also exposes Assets through `conn.assets()`. |

### Inside `jira/`

| Files | Responsibility |
|---|---|
| `jira.go`, `module_config.go` | Module entry, namespaces (`jira.open`, `jira.sm`, `jira.legacy`), connection config. |
| `connection.go`, `space.go`, `service_desk.go`, `work_type_scope.go`, `request_type_scope.go` | The scope chain: Starlark handles that narrow the target. `space()` and `service_desk()` look it up in Jira, so they only work while a workflow runs. |
| `workitem.go`, `workitem.read.go`, `workitem.write.go` | Work item handle and the `read()` / `write()` primitives. |
| `workitem_updates.go`, `config.go`, `helpers.go` | Translating revisions into one Jira update, using the fetched field metadata and edit metadata. Transition matching lives in `workitem_updates.go`. |
| `activities.go` | Activity names, the core argument and result types and registration, plus the workflow-side `execute*` helpers. `jira_sm_activities.go`, `assets_activities.go` and `transition_graph.go` register their own activities. |
| `connection_impl.go`, `client_provider.go` | Client wrapper over go-atlassian v2 and v3, and the lazy per-connection client cache. |
| `jira_sm*.go`, `jira_legacy.go` | JSM portal API activities and the `jirasm`-compatible legacy shim. |
| `assets*.go` | Assets workspace handles and activities. |
| `transition_graph.go` | `transition_graph()`, described below. |

## Design Considerations

### Workflow code versus activities

Starlark-facing methods run inside a Temporal workflow. They must stay deterministic: no network or clock access, and iterate maps with `workflow.DeterministicKeys`. Every Jira HTTP call runs in an activity, registered in `activities.go` or in a feature's own file such as `jira_sm_activities.go`, and reached through a `temporalutil.NewExecuteActivityFunc` helper.

Activity results are written to workflow history, so keep them slim. Return the fields callers need, not whole go-atlassian schemes (see `requestTypeInfo` in `jira_sm_activities.go`).

### Changing behavior that running workflows have recorded

If a change alters which activities run, or their order, gate it with `workflow.GetVersion` and a named change ID so recorded histories still replay. Existing gates include `jira-narrow-issue-fetch`, `jira-read-skip-changelog` and `jira-transform-skip-fetch`. Only `jira-read-skip-changelog` has a replay test (`jira_sm_status_replay_test.go`); add one when you add a gate.

### Errors

Wrap Jira responses with `atlassian.ErrorFromResponse`. It turns client errors (400, 401, 403, 404 and similar) into non-retryable Temporal errors; do not wrap the result with `fmt.Errorf`, or Temporal loses the non-retryable flag. When code needs to branch on a status code, inspect `resp.StatusCode` before converting the error, as `transition_graph.go` does for its 403 fallback.

### Cloud (v3) and Server/Data Center (v2)

`connectionImpl` detects the deployment type on first use and branches each call on `isV3`. v2 responses are converted to the v3 shape, and wiki markup to ADF, so the rest of the module sees one format. Some endpoints exist only in v3, such as the bulk workflows API; guard them with `client.IsV3()`.

### go-atlassian is patched

Bazel builds go-atlassian with the patches in `third_party/com_github_ctreminiom_go_atlassian_v2/`, so `go build` against the module cache fails. Build and test with Bazel. When a go-atlassian model lacks a field you need, declare a small local struct for that response; do not add a patch for a single field.

### Reads and writes are revisions

`wi.read()` and `wi.write()` exchange `messaging.Revision` values. A write translates every revision into one update before it changes anything in Jira, so a translation error, such as an unknown transition, fails the whole write with nothing sent. A field with no edit metadata is skipped with a debug log and does not fail the write. After that, `processRevisions` in `workitem.write.go` sends separate calls in a fixed order: field edit (including any transition), attachments, each comment, remote links. A failure partway leaves the earlier calls applied.

### Transitions

`transition(x)` matches `x`, ignoring case, against each available transition's name and ID and against its target status's name, ID and description. It is a no-op when the work item is already in that status. When nothing matches, it fails with `TRANSITION_NOT_FOUND` and lists the transition names Jira offered, not the statuses they lead to.

Jira only offers transitions out of the current status, so a script that walks a ticket through a chain of statuses depends on the project's workflow staying as it was. When a Jira admin renames a status or rewires the workflow, the script fails at runtime with `TRANSITION_NOT_FOUND`. Nothing in this module can catch that ahead of time; `transition_graph()` is the tool for checking a workflow by hand.

### Comment visibility

Reads and writes apply the same allow-list (`public_roles` on the connection) to restricted comments, so syncing comments between two tickets cannot leak an internal note. `private_comments=True` bypasses it. Keep the read and write filters symmetric when changing either.

### Permissions

The module only needs project-level permissions (browse, create, edit, transition, comment). `transition_graph()` is the one path that tries an endpoint needing workflow-admin permission, and it falls back when refused. Do not add features that require Jira admin rights without a fallback.

## `transition_graph()`

Returns `{status: [statuses reachable in one transition]}` for one project and issue type. Jira assigns a workflow per project and issue type, so it lives on `WorkTypeScope`, `RequestTypeScope`, and the legacy connection, not on individual work items.

On Cloud, it first reads the workflow definition with `POST /rest/api/3/workflows`, which needs permission to view workflows. Server and Data Center lack that endpoint and always probe. On Cloud, a 403 or an empty response also falls back to the probe: it lists the issue type's statuses, searches for one work item in each, and reads that work item's live status and available transitions. A work item whose live status no longer matches the search (the index lags) is skipped. The activity gives up after three attempts, since each retry reruns every request.

Treat the result as a diagnostic, not as input to automation:

- **It is expensive.** The probe path makes roughly two requests per status. Keep it off any workflow's hot path, and prefer running it from the REPL.
- **Probe results are partial.** Statuses with no work item are missing from the result. Transitions hidden by conditions on the probed work item or on the account (assignee-only, required fields) are missing too.
- **Results go stale.** The graph reflects Jira at the time of the call. A script that caches it, or branches on it in production, will break the next time someone edits the workflow.
- **Callers cannot tell which path ran.** A missing status is the only hint that the probe was used.

If production code ever needs this, add an explicit result type that reports the path taken and the unprobed statuses before relying on it.

## Testing

From the repository root, run `bazel test //modules/atlassian/jira:jira_test`.

- **Activities:** register them on a `recordingWorker`, point `basicJiraConnection` at an `httptest` server, and call the registered function directly (see `transition_graph_test.go` and `jira_sm_status_test.go`). The first request on a connection is `GET /rest/api/2/serverInfo`; answer `{"deploymentType":"Cloud"}` to get the v3 paths.
- **Workflow-side code:** use `testsuite.WorkflowTestSuite` and stub each activity with `RegisterActivityWithOptions` under `ModuleName + "/" + <activity name>`.
- **Starlark surface:** the `*ScopeAttrs` tests assert which attributes each handle exposes; update them when adding or removing a method.
