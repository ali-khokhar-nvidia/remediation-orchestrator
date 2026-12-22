# jira module

Unified Starlark API for Jira Cloud, Jira Service Management, and Atlassian Assets. One connection per Atlassian site replaces the old per-project `jirasm_*` module pattern.

## Configuration

```toml
[modules.jira]
# Optional: polling interval for wi.case_jql event sources. Default 5m.
case_jql_polling_interval = "5m"

[modules.jira.connections.NAME]
url = "https://jira.example.com"
authentication.basic.username = "svc@example.com"
authentication.basic.password = "{env:JIRA_API_TOKEN}"
```

Set `JIRA_API_TOKEN` in the worker environment before loading this configuration;
keep its value out of tracked files.

Multiple connections can be defined under `modules.jira.connections`. Pass the connection name to `jira.open()` in scripts.

## Starlark API

### Connection

`jira.open("NAME")` is the entry point. From a connection you can reach any project or service desk on that Atlassian site.

```python
conn = jira.open("NAME")

conn.workitem(query, create=[])    # fetch or create a work item
conn.workitems(jql)                # search across all projects
conn.space(key)                    # scope to a specific project
conn.service_desk(id)             # scope to a JSM service desk
conn.assets(workspace_id)         # scope to an Assets workspace
conn.info()                       # server metadata (workflow-time)
conn.find_user(email)             # look up a user by email address
conn.start_workflow_when(name, wf, query)  # register a JQL entrypoint (load-time)
```

`start_workflow_when` runs at script load time. The query is passed verbatim — write the full JQL including project and request-type clauses.

User fields such as the assignee take an account ID on Jira Cloud and a username on Server and Data Center. Jira ignores an email address in a user field, so look the user up first:

```python
user = conn.find_user("alice@example.com")
wi.write([messaging.assignment({
    "application/vnd.atlassian.jira.assignee+json": {"accountId": user.account_id},
})])  # {"name": user.name} on Server and Data Center
```

`find_user` fails when no active user, or more than one, has the address.

### Space and ServiceDesk

Use `conn.space(key)` to restrict API calls to a specific project. Any `workitem` or `workitems` call on the space searches within that project only, and `work_type` further narrows to a specific issue type for creates.

Use `conn.service_desk(id)` when you need the JSM customer portal API: creating customer-visible requests, routing by request type, or reading portal-scoped tickets. The two handles don't share methods because they expose different Jira API surfaces.

```python
space = conn.space("DEMO")
space.workitem(query, create=[])
space.workitems(jql)
space.work_type(name_or_id)   # narrow to a specific issue type
space.info()

sd = conn.service_desk(123)
sd.request(query, create=[])  # fetch or create via SM portal
sd.requests(jql)
sd.request_type(name_or_id)   # narrow to a specific request type
sd.info()
```

`service_desk(id)` accepts an int or string-of-digits. `work_type` and `request_type` accept an int id or a string name; string names resolve via API on first use.

### WorkTypeScope and RequestTypeScope

Use these to pin a default issue or request type so every create in a workflow goes to the right type without repeating it at each call site. Scopes are pure-data structs — no API call happens at construction, so they can be built at script load time.

```python
rt = conn.service_desk(123).request_type(456)
wi = rt.request("", create=[messaging.field("summary", "..."), ...])
```

A Jira project maps each issue type to one workflow, so the workflow graph lives on these scopes. `transition_graph()` maps each status to the statuses one transition away, for exploring a workflow from the REPL:

```python
rt.transition_graph()           # {"Open": ["Canceled", "In progress"], ...}
wi.work_type().transition_graph()
```

It is costly, so keep it off a workflow's hot path. On Jira Cloud, when the connection can view workflows, it reads the workflow definition in one request. On a 403, and always on Server and Data Center, which lack that endpoint, it probes instead: it lists the issue type's statuses, finds one work item in each, and reads the transitions Jira offers that work item. Probed results only include transitions the connection's account may take, and leave out statuses with no work item to probe. On either path, workflow conditions can still refuse a listed transition on a given work item.

### WorkItem

```python
wi.key                          # "DEMO-1234"
wi.read(fields=[], since=None, properties=[])  # returns [Revision]
wi.write([revisions], properties=[])           # applies state changes
wi.case_jql(jql)                # event source for waiting on state changes
wi.attachments()                # returns attachment revisions
wi.status_history()             # JSM only: returns every past status, oldest first
```

Reading and writing a work item goes through `wi.read()` and `wi.write()`. `wi.status_history()` calls Jira too, once per page of history.

`wi.read()` returns a list of `messaging.Revision` objects. Use `jira.field_value(revisions, name)` to extract a specific field. Both `fields` and `properties` accept inclusion/exclusion lists (`"-fieldname"` excludes, `"*all"` includes everything).

`wi.read(fields=["status"])` returns only the current status. On JSM projects, `wi.status_history()` returns all of them, for example to find a decision made before the request was closed:

```python
decisions = [
    r.content["text/plain"]
    for r in wi.status_history()
    if r.content["text/plain"].upper() in ("APPROVED", "REJECTED")
]
last_decision = decisions[-1] if decisions else ""
```

These are the names customers see. A request type can rename statuses, so they can differ from the names `wi.read()` returns.

### Writing state

All mutations go through `wi.write()`. Pass a list of revisions describing what to change — the module reconciles them into the right sequence of API calls.

```python
wi.write([
    jira.transition("CLOSED"),
    messaging.comment("Closing: the request is complete.", headers=jira.PUBLIC_COMMENT),
    jira.property("maestro.sync.floor", {"ts": floor_ts}),
    jira.remote_link(url, title, global_id="stable-id"),
])
```

| helper | effect |
|--------|--------|
| `jira.transition(name)` | state transition by transition or status name |
| `jira.property(name, value)` | write a Jira entity property |
| `jira.remote_link(url, title, global_id=, ...)` | create or update a remote link |
| `messaging.comment(text, headers=)` | add a comment |
| `messaging.field(name, value)` | set a field |
| `messaging.attachment(file)` | attach a file |

Comment metadata helpers:

```python
jira.PUBLIC_COMMENT                       # marks a JSM comment as customer-visible
jira.comment_visibility("Developers")     # restrict comment to a role
jira.comment_properties({"k": {"v": 1}}) # attach properties for echo detection
```

### Waiting on state changes

Use `wi.case_jql(jql)` with `patterns.select` to block a workflow until a ticket reaches a target state. This avoids manual polling loops — the poller fires a signal when the JQL matches and `patterns.select` resumes the workflow.

```python
result = patterns.select("await-%s" % wi.key, {
    wi.case_jql('status WAS "RESOLVED"'): "resolved",
    wi.case_jql('status = "CANCELLED"'):  "cancelled",
})
```

Use `status WAS` for non-reentrant states (ticket visits the state at most once) and `status =` for states a ticket can return to. Dict insertion order is the tie-break when multiple cases match on the same poll tick.

### Assets

Use Assets when you need to look up CMDB objects — to inspect their properties or pass them as field values on Jira issues.

```python
ws = conn.assets(workspace_id)
assets = ws.objects(aql)     # filter by AQL query, returns [Asset]
asset  = ws.object(id)       # fetch by numeric object id

asset.id
asset.global_id
asset.ref()                  # {"id": globalID, "objectId": id, "workspaceId": wsID}
asset.fields(fields=[])      # fetch typed field values
```

`asset.ref()` returns the dict shape Jira expects for `cmdb-object-field` type fields.

## Design

**Scope chain.** The API is a funnel: `Connection` → `Space` / `ServiceDesk` → `WorkTypeScope` / `RequestTypeScope` → `WorkItem`. Each step narrows the target without making an API call. Scripts build scopes at load time (before a workflow context exists) and only hit the network when calling leaf methods like `request()` or `read()`.

**Two primitives.** Work item state is read with `wi.read()` and changed with `wi.write()`. Both exchange `messaging.Revision` objects, the same format used across Remediation Orchestrator modules. Comments, fields, transitions, properties, and remote links are all revisions and can be composed in a single `write` call.

**case_jql poller.** `wi.case_jql(jql)` registers a signal in the signalstore keyed by `(connection, work_item_id, jql)`. A shared poller workflow evaluates all registered JQL conditions at the configured interval and fires signals to waiting workflows. This is how `patterns.select` integrates with Jira state without each workflow managing its own poll loop.

**V2/V3 auto-detection.** On first use of a connection, the module calls `serverInfo` to detect Cloud (V3) vs Server/Data Center (V2). The result is cached in a per-process sync.Map. Scripts do not need to know which API version is in use.

**Legacy shim.** `jira.legacy` and `jira.sm.legacy` expose a `jirasm`-compatible surface for scripts that have not been migrated. Both sit on top of the same connection layer as `jira.open()`. New scripts should use `jira.open()`.
