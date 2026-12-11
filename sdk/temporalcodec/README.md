# Temporal payload compression

Compression is enabled by default. To disable new compressed writes, set this
environment variable on the Maestro process:

```bash
export MAESTRO_TEMPORAL_PAYLOAD_COMPRESSION=false
```

Alternatively, pass `--temporal-payload-compression=false` when starting Maestro.
Explicit CLI flags override environment variables. This setting belongs to
deployment configuration, not the module TOML.

This is a process-wide Temporal client setting: it applies
to all tenants sharing that process, requires a restart, and cannot be changed by
updating a tenant's runtime module configuration. No SDK upgrade, object storage,
external config file, or separate codec service is required.

The client writes the Temporal Go SDK's zlib format. It keeps a compressed payload
only when the complete encoded payload is smaller than the original. SDK payload
conversion covers activity inputs/results, workflow inputs/results, signals,
queries, heartbeats, memos, and encoded failure details. Search attributes and
manually encoded context headers retain their existing encoding. Existing histories
are not rewritten. Compression reduces transport/storage size, not the size of the
objects held in worker memory. Incompressible data can still exceed Temporal limits. The optional [external storage safety net](../temporalstorage/README.md) offloads values that remain large after compression.

Maestro always decodes both plain and `binary/zlib` payloads, even with the setting
disabled. Replay, workflow analysis/timelines, agent history hydration, screentest
memos, and tenant memo readers decode locally. No frontend changes or HTTP codec
configuration are needed for Maestro's own views.

## Metrics

- `maestro_temporal_payload_size_bytes`
- `maestro_temporal_payload_compression_total`
- `maestro_temporal_codec_duration_seconds`
- `maestro_temporal_codec_errors_total`
- `maestro_temporal_payload_compression_enabled`

Possible `source` values: `sdk`, `history`, `http`.

The `maestro_temporal_payload_size_bytes` metric includes `activity_type` and
`workflow_type` attributes when the SDK supplies them for activity payloads.
Workflow-level and context-free payloads omit these labels.

## Temporal Web UI

For Temporal's separate UI, configure its codec endpoint as
`https://<maestro-host>/api/v1/temporal-codec`. Maestro serves the SDK protocol at
`POST .../encode`, `POST .../decode`, and `POST .../download`. These routes use
the configured authorization provider and require the `workflow:view` scope when
RBAC is enabled. When external storage is enabled, the routes require
authentication, enforced authorization, and deployment-wide `site:admin` access
because caller-supplied object references have no trusted tenant identity;
tenant-admin access alone is insufficient.

The routes accept request bodies up to 4 MiB, and the payloads in one request may
inflate to at most 32 MiB in total, including payloads read back from external
storage. Temporal Web sends one event's payloads per request, which Temporal
limits to 2 MiB by default. Workers and Maestro's own views decode without these
limits.

Use Temporal Web hosted under the same origin as Maestro (`/temporal`). Configure
the UI's `TEMPORAL_CODEC_ENDPOINT` and `TEMPORAL_CODEC_INCLUDE_CREDENTIALS=true`,
or its browser codec settings. Cross-origin access from Temporal Cloud's hosted UI
is not enabled by these routes. The endpoint is only for tools/UI: SDK clients and
workers never call it to run workflows.

References: [Temporal data converters](https://docs.temporal.io/develop/go/converters-and-encryption),
[Temporal UI environment variables](https://docs.temporal.io/references/web-ui-environment-variables).
