# Script Node Registry Populator

## Introduction
This module provides a script-based Node Registry populator.  Rather than using fixed logic to populate the registry, it allows you to register a Starlark function that will produce the node inventory.

## Configuration
Enable `scriptnoderegistrypopulator` and configure `syncnoderegistry` for periodic synchronization. The `noderegistry` and `metrics` dependencies load automatically. In `config.toml`:

```toml
[modules.scriptnoderegistrypopulator]

[modules.syncnoderegistry]
sync_interval = "2m"
populator = "script"
```

`scriptnoderegistrypopulator` has no settings. `syncnoderegistry` selects it with `populator = "script"` and schedules synchronization using `sync_interval`.

## Scripts
Add a populator function that takes no arguments and returns a list of node records.

Register the function as a workflow and as the populator. Exactly one populator entrypoint must be registered in the tenant.

Use `register_workflow` to register the function, then pass the resulting workflow to `scriptnoderegistrypopulator.set_noderegistry_populator`. The `data_source` argument is an optional display label.

See the [public inventory example](../../../examples/starlark/breakfix/example_inventory.star) for a complete return-value and registration example. Replace its inventory with your own and configure any integrations and credentials used by your function.

## Merging system node identifiers
Some modules are capable of providing extra information about their inventory.  If the script node registry is in use and it provides information with the same key, the version provided by the script will take precedence.  If you want another module to provide this info, do not set that key on identifiers.

