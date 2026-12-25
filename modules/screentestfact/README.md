# Fact-driven screen tests

`screentestfact` launches and tracks screen tests in response to knowledge graph facts. A callback decides whether an observation needs testing and supplies the launch settings. A registered Starlark workflow performs the test and returns its result.

The module requires PostgreSQL and Temporal. Enable it in the tenant configuration:

```toml
[modules.screentestfact]
```

## Start from a provider fact

Register a fact selector from a loaded provider. The callback decides whether the observation needs testing and supplies the test settings directly to `start_screen_test`.

The required launch arguments are `script_name`, `workflow_name`, and `context`. `launch_args` defaults to `{}` and is passed to the test workflow unchanged. `custom_workflow_id_prefix` defaults to `""`. `run_async` defaults to `False`, which waits for test completion. The latest script revision is selected when the test starts and reused on retries. The run records the calling user or workflow identity.

This example uses an illustrative provider named `inventory` exposing `inventory.facts.health`, with a `health` property containing values such as `FAILED`. Replace these with your provider's selector and properties. It assumes `diagnostics.star` contains a registered `check_provider_record(source, system_key)` workflow that performs the test.

```python
def consider_test(fact):
    """Decide whether a provider observation needs testing.

    Args:
        fact: dict[string:any], The triggering observation.

    Returns:
        any: Workflow ID if completed, or None if skipped.
    """
    if "FAILED" not in fact["properties"].get("health", []):
        screentestfact.skip(context=fact, reason="Observation does not need testing")
        return

    screentestfact.accept(context=fact, reason="Investigate failed health")
    workflow_id, run_id = screentestfact.start_screen_test(
        script_name="diagnostics.star",
        workflow_name="check_provider_record",
        context=fact,
        launch_args={
            "source": fact["source"],
            "system_key": fact["system_key"],
        },
    )
    return workflow_id

handler = register_workflow(consider_test)
screentestfact.on_fact(
    "provider_health", handler, "inventory", inventory.facts.health,
)
```

Document the parameter `fact` as `dict[string:any]`, as above. `on_fact` refuses any other type.

Register additional fact selectors with `on_fact` to consider other observations.

## Optional: save and publish a request

Use a saved request when you want to record test settings before the callback runs. `request_screen_test` saves those settings and publishes a `requested` fact; the callback can retrieve them with `get_request` before deciding whether to start the test.

The following `smoke.star` script includes a sample workflow and a callback for saved requests. Run `request_smoke_test` to submit a request.

```python
def run_test(nodes):
    """Log the requested nodes for the smoke test.

    Args:
        nodes: list[string], Requested node names.

    Returns:
        dict: The smoke test outcome.
    """
    print("Smoke test for " + ", ".join(nodes))
    return {"passed": True, "nodes": nodes}

def request_smoke_test():
    """Submit a smoke test request.

    Returns:
        string: The saved request ID.
    """
    return screentestfact.request_screen_test({
        "script_name": "smoke.star",
        "workflow_name": "run_test",
        "launch_args": {"nodes": ["node-001"]},
    })

def launch_requested_test(fact):
    """Start a requested screen test.

    Args:
        fact: dict[string:any], Matched fact and its properties.

    Returns:
        any: Workflow ID if started, or None if skipped.
    """
    request = screentestfact.get_request(fact["system_key"])
    if request == None:
        screentestfact.skip(context=fact, reason="Saved request was not found")
        return
    screentestfact.accept(context=fact, reason="Saved smoke test request found")
    workflow_id, run_id = screentestfact.start_screen_test(
        context=fact, run_async=True, **request["settings"]
    )
    return workflow_id

register_workflow(run_test)
register_workflow(request_smoke_test)
launch = register_workflow(launch_requested_test)
screentestfact.on_fact("launch", launch, "screentestfact", screentestfact.facts.requested)
```

`request_screen_test(options, custom_workflow_id_prefix="")` returns the saved request UUID. On a later poll, the registered callback receives the request fact. A publication failure returns an error and leaves the request saved.

`get_request(request_id)` returns `None` when the request is missing from the current tenant. Otherwise it returns `request_id`, `created_at`, `fact_published_at`, and a `settings` dictionary. Pass `**request["settings"]` to `start_screen_test` alongside `context`, as shown above.

## Decide whether to run a test

The callback receives `fact`, a dictionary with `source`, `name`, `system_key`, `observed_at`, and `properties`. Each property maps to a list of values. Pass this dictionary as `context` to `accept`, `skip`, and `start_screen_test`.

Call `accept` with a reason before starting a test. To skip testing, call `skip` with a reason and return from the callback. Each callback must make its decision before the ingestion deadline; see [orchestration](../orchestration/README.md) for admission behavior.

`start_screen_test` returns `(workflow_id, run_id)` for the tracking workflow. By default it waits for the test to finish and propagates execution errors to the callback.

Pass `run_async=True` to return as soon as the tracking workflow starts. The test continues after the callback finishes; later database or test failures are reported by the tracking workflow. A fact must be accepted before that workflow can create a run and execute the test.

## Check a run

Each `start_screen_test` call creates a separate run. An accepted callback can launch multiple tests. Runs are saved in `screentestfact_runs` with a UUID (`id`), timestamps, and the launch settings.

The run stores the resolved script ID, `workflow_id` and `run_id` for the tracking workflow, and `test_workflow_id` and `test_run_id` for the test. The `callback_workflow_id` links to the triggering fact through `orchestration_runs`.

Run statuses are `NOT_STARTED`, `RUNNING`, `COMPLETED`, `FAILED`, and `CANCELED`. The test's return value is stored as JSON in `outcome`, alongside any execution error. `COMPLETED` means the workflow returned normally, including when it returned `False`; the test workflow defines what its result means.

```sql
SELECT id, callback_workflow_id, status, test_workflow_id, test_run_id, outcome, error
FROM screentestfact_runs
WHERE tenant_uuid = '<tenant-uuid>'
ORDER BY created_at DESC
LIMIT 20;
```

Filter by `id` or `callback_workflow_id` to find a particular run. Its origin is the triggering fact recorded in `orchestration_runs`; when that fact is `requested`, its system key identifies the saved request.
