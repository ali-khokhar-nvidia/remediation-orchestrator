# jira.sm.legacy and jira.legacy

These namespaces provide a jirasm-compatible interface for migrating existing workflows. New workflows should use `jira.open()` directly.

- **`jira.sm.legacy`** — for Jira Service Management; identifies the project via numeric `service_desk_id` and `request_type_id`, which are resolved to project key and issue type via the SM API at request time
- **`jira.legacy`** — for standard Jira Cloud/on-prem; takes `project_key` and `issue_type_name` directly as strings

## Migrating from jirasm

### Configuration

**Before:**
```toml
[modules.jirasm_example]
url = "https://jira.example.com"
service_desk_id = 123
request_type_id = 456
authentication.basic.username = "automation@example.com"
authentication.basic.password = "{env:JIRA_TOKEN}"
polling_interval = "5m"
```

**After:**
```toml
[modules.jira.connections.example]
url = "https://jira.example.com"
authentication.basic.username = "automation@example.com"
authentication.basic.password = "{env:JIRA_TOKEN}"
```

`service_desk_id` and `request_type_id` move from config into the `open()` call. Bearer token auth is also supported:
```toml
[modules.jira.connections.example]
url = "https://jira.example.com"
authentication.bearer.token = "{env:JIRA_TOKEN}"
```

### Code

**Before:**
```python
ticket = jirasm_example.create_request("Summary", fields={...})
```

**After (jira.sm.legacy — keeps numeric IDs):**
```python
conn = jira.sm.legacy.open("example", 123, 456)
ticket = conn.create_request("Summary", fields={...})
```

**After (jira.legacy — uses string names directly):**
```python
conn = jira.legacy.open("example", "DEMO", "Example Support Request")
ticket = conn.create_request("Summary", fields={...})
```

All method signatures are identical between the two and match the old jirasm interface. These work differently than in jirasm:

- The `retry_timeout_fn` of `wait_for_change` must take the work item. A function without parameters fails the wait, but only when the timeout is reached.
- `wait_for_change` needs a query. With an empty one, jirasm waited for any status change. Here the wait times out.
- `query_requests` searches in the project only. jirasm also added the issue type and the request type, and returned nothing for an empty query. Here an empty query returns everything in the project.
- `start_workflow_when` searches with your query only. jirasm added the project, the issue type and the request type of the connection.
- The workflow that `start_workflow_when` starts gets a `WorkItem` of the modern interface. Call `conn.get_request(item.key)` for the ticket with the methods below.
- `ticket.transform()` isn't implemented and always fails.

### Checklist

1. Add `[modules.jira.connections.<name>]` config
2. Choose `jira.sm.legacy` (keep numeric IDs) or `jira.legacy` (translate to string names)
3. Replace `jirasm_name.` with `conn = jira.*.legacy.open(...); conn.`
4. Go through the differences above, first the parameter of every `retry_timeout_fn`
5. Test workflows in development before deploying
6. Optionally migrate to the modern revision-based interface (`jira.open()`) once stable

### Rollback

Keep the old jirasm config alongside the new jira config during migration. The legacy layer can be adopted one workflow at a time — revert the Starlark changes and the old module still works.

## Configuration Reference

Each connection under `[modules.jira.connections.<name>]` supports:

- `url` (string, required): Jira server URL
- `authentication.basic.username` / `authentication.basic.password` (basic auth)
- `authentication.bearer.token` (bearer token auth)

Per-connection defaults (project, issue type, etc.) are configured on `open()`, not in `maestro.toml`.

## API Reference

### `jira.sm.legacy.open(name, service_desk_id, request_type_id, default_create_fields={}, default_query_fields={})`

Opens a Service Management connection. Project key and issue type are resolved from the SM API at request time using the numeric IDs.

- `name` (string): connection name from config
- `service_desk_id` (int): JSM service desk ID
- `request_type_id` (int): JSM request type ID
- `default_create_fields` (dict, optional): additional default fields for `create_request()`; resolved project/issuetype take precedence
- `default_query_fields` (dict, optional): additional JQL fields prepended to `query_requests()`

Returns a `LegacyConnection`.

```python
conn = jira.sm.legacy.open("example", 123, 456)

# With additional defaults
conn = jira.sm.legacy.open("example", 123, 456,
    default_create_fields={"Priority": "Medium"},
)
```

### `jira.legacy.open(name, project_key, issue_type_name, default_create_fields={}, default_query_fields={})`

Opens a standard Jira connection with string-based project and issue type.

- `name` (string): connection name from config
- `project_key` (string): Jira project key (e.g. `"DEMO"`); prepended to all `create_request` and `query_requests` calls
- `issue_type_name` (string): issue type name (e.g. `"Story"`); used as a default in `create_request` only
- `default_create_fields` (dict, optional): additional default fields for `create_request()`; `project_key` and `issue_type_name` take precedence over same-named keys here
- `default_query_fields` (dict, optional): additional JQL fields prepended to `query_requests()`; merged with `project_key` only

Returns a `LegacyConnection`.

```python
conn = jira.legacy.open("example", "DEMO", "Example Support Request")

# With additional defaults
conn = jira.legacy.open("example", "DEMO", "Example Support Request",
    default_create_fields={"Priority": "Medium"},
)
```

To find string equivalents for numeric IDs:
- **Project key**: visible in any ticket URL (`/browse/DEMO-123` → `DEMO`) or in project settings
- **Issue type name**: shown in the project's Create dialog; must match exactly (case-sensitive)

### Connection Methods

#### `conn.create_request(summary, fields={})`

Creates a new work item. Defaults from `open()` are applied first; explicit `fields` override them.

- `summary` (string): title
- `fields` (dict, optional): field name/value pairs

Returns a `LegacyWorkItem`.

```python
ticket = conn.create_request("Example request", fields={"Category": "General", "Priority": "Medium"})
```

#### `conn.get_request(issue_key)`

Retrieves an existing work item.

- `issue_key` (string): e.g. `"PROJ-123"`

Returns a `LegacyWorkItem`.

```python
ticket = conn.get_request("DEMO-456")
```

#### `conn.query_requests(query)`

Searches for work items using JQL. Project key and any `default_query_fields` from `open()` are prepended as JQL clauses:

```
(project = "DEMO") AND <your query>
```

- `query` (string): JQL query

Returns a list of `LegacyWorkItem`.

```python
tickets = conn.query_requests('status != "CLOSED" AND assignee = currentUser()')
```

#### `conn.start_workflow_when(callback_name, workflow, query)`

Registers a workflow to run when work items match a JQL query. Must be called at registration time (top-level of a workflow script), not during workflow execution.

- `callback_name` (string): name for this registration
- `workflow` (Workflow): workflow to execute. It takes one argument, a `WorkItem` of the modern interface
- `query` (string): JQL to match, in every project that the connection can read

```python
conn.start_workflow_when("triage", handle_new_ticket, 'project = "DEMO" AND status = "Open"')
```

#### `conn.transition_graph()`

Returns a dict mapping each status in the workflow of the connection's project and issue type to a sorted list of the statuses reachable from it in one transition. Every ticket the connection creates shares this workflow. Pass those names to `ticket.transition()`, though workflow conditions can still refuse a listed transition on a given ticket. For `jira.sm.legacy`, the issue type is the one behind the request type. This call is costly and meant for exploring a workflow from the REPL; see the scopes section in [README.md](README.md) for how it works and its limits.

```python
for status, targets in conn.transition_graph().items():
    print(status, "->", targets)
```

### WorkItem Methods

#### `ticket.key`

The work item key (read-only).

#### `ticket.comment(comment)`

Adds a comment.

- `comment` (string): comment text

```python
ticket.comment("Investigating issue")
```

#### `ticket.update_custom_field(field_name_or_id, value)`

Updates a single field.

- `field_name_or_id` (string): field name or ID (e.g. `"customfield_10001"`)
- `value` (any): new value

```python
ticket.update_custom_field("Root Cause", "Memory controller failure")
```

#### `ticket.status(historical=[])`

Returns the current status. With `historical`, scans the ticket's status history from newest to oldest and returns the most recent status that matches one of the given values, or `""` if none match.

- `historical` (list[string], optional): statuses to check

```python
current = ticket.status()
past = ticket.status(historical=["TRIAGED", "IN_PROGRESS"])
```

#### `ticket.transition(state, comment, fields={})`

Transitions the work item to a new state.

- `state` (string): target state name
- `comment` (string): comment to add with the transition
- `fields` (dict, optional): fields to update during transition

```python
ticket.transition("CLOSED", "Issue resolved")
ticket.transition("IN_PROGRESS", "Starting work", fields={"Assignee": "john.doe"})
```

#### `ticket.fields(fields)`

Retrieves field values.

- `fields` (list[string]): field names

Returns a dict mapping field names to values.

```python
values = ticket.fields(["Asset Name", "Service Region"])
```

#### `ticket.attach(file, comment="")`

Attaches a file.

- `file` (File): file to attach
- `comment` (string, optional): comment to add with the attachment

```python
ticket.attach(log_file, "Attaching diagnostic logs")
```

#### `ticket.attachments()`

Returns all attachments as a list of `File` objects.

#### `ticket.comments()`

Returns all comments as a list of `Comment` objects. Each has `id`, `author`, `body`, `created`, and `public` properties.

#### `ticket.wait_for_change(query, timeout="", retry_timeout_fn=None)`

Waits for the work item to match a JQL condition.

- `query` (string): JQL condition
- `timeout` (string, optional): duration e.g. `"1h"`, `"30m"`; defaults to one week
- `retry_timeout_fn` (function, optional): called on timeout with the work item, which it must take; return `True` to retry, `False` to stop

```python
ticket.wait_for_change('status = "APPROVED"', timeout="4h")

def should_retry(work_item):
    return work_item.status() != "ABANDONED"

ticket.wait_for_change('status = "RESOLVED"', timeout="1h", retry_timeout_fn=should_retry)
```

#### `ticket.transform(template)`

Not implemented. The call always fails.

## Examples

### Create and track a ticket

```python
conn = jira.sm.legacy.open("example", 123, 456)
ticket = conn.create_request("Example request", fields={
    "Category": "General",
    "Priority": "Medium",
})

ticket.comment("Reviewing the request...")
ticket.update_custom_field("Resolution", "Completed")
ticket.transition("RESOLVED", "Request completed")
```

### Wait for operator approval

```python
conn = jira.legacy.open("example", "DEMO", "Example Support Request")
ticket = conn.create_request("Example approval request", fields={"Category": "General"})
ticket.comment("Waiting for operator review...")

ticket.wait_for_change('status = "APPROVED"', timeout="4h")

ticket.comment("Approval received, proceeding")
ticket.transition("CLOSED", "Request completed successfully")
```

## Deprecation timeline

- **Current**: Fully supported for migration
- **Future**: Marked deprecated once modern interface is broadly adopted
- **Eventually**: Removed in a major version with advance notice
