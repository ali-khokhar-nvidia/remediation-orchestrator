# LaunchLayer

The LaunchLayer module inspects compute instances and submits and tracks lifecycle operations through the LaunchLayer Compute API. It uses Starfleet service account OAuth credentials configured for the tenant.

## Prerequisites

- A reachable HTTPS LaunchLayer Compute API gateway with the required lifecycle actions enabled.
- An SSA client approved for the LaunchLayer organization and actions. Use the scope assigned to that client.
- Access to the SSA client secret from each worker that runs LaunchLayer activities.

## Configuration

Set the following fields in the tenant configuration wizard or in TOML. Use the
Compute gateway path before `/v1` and the organization ID that owns the instances.

```toml
[modules.launchlayer]
base_url = "https://compute.example.com/compute-api"
org_id = "example-org"
ssa_token_url = "https://identity.example.com/token"
client_id = "example-client"
client_secret = "{jsonfile:/etc/secrets/example/launchlayer:client_secret}"
scope = "example-scope"
```

Set exactly one credential source. Use `client_secret` with a secret reference
such as the JSON field above or `{env:EXAMPLE_CLIENT_SECRET}`. The tenant runtime
resolves references when it loads the configuration. For a mounted file that
contains only the secret, use `client_secret_path` instead. The SSA client
reads that file each time it requests a new token.

Restrict configuration edits to trusted administrators. Editors choose the
endpoint that receives the client secret and the gateway that receives the
bearer token. Scope SSA grants and worker access to the intended organization.
Both endpoints require HTTPS except for loopback tests and reject redirects.

## Workflow API

Use `resolve_instance` to look up the target if you have its hardware ID.
Use a new operation ID for each restart or power cycle. If the submission
outcome is uncertain, retry the same function with the same instance ID,
operation ID, and reason. LaunchLayer can return the previous result.

VMs and bare-metal instances support restart. The reason is optional.

```python
def restart_and_wait(instance_id, operation_id):
    submitted = launchlayer.restart_instance(instance_id, operation_id)
    return launchlayer.wait_for_operation(instance_id, submitted.operation_id)
```

A power cycle requires a reason and a compatible bare-metal provider.

```python
def power_cycle_and_wait(instance_id, operation_id, reason):
    submitted = launchlayer.power_cycle_instance(instance_id, operation_id, reason)
    return launchlayer.wait_for_operation(instance_id, submitted.operation_id)
```

Use `launchlayer.get_operation(instance_id, operation_id)` for a single status check.

`resolve_instance` also accepts `machine_id` instead of `serial`. It rejects ambiguous and terminating allocations.

`instance.instance_type` is the Settings catalog name. To distinguish bare metal from a VM, look up the catalog entry and check its machine type.

`wait_for_operation` returns on `SUCCEEDED`, `FAILED`, or `NEEDS_ATTENTION`. `NEEDS_ATTENTION` means the outcome is unconfirmed and needs operator review. `POWER_CYCLE` success means the provider accepted the command. Check fresh instance health before proceeding with work that requires a recovered node. The health observation includes `provider_state` when LaunchLayer reports it. For example, a host can be `Ready` while its health state is `DEGRADED`. The provider's optional `retryable` hint appears as `None` when absent.
