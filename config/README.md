<a id="maestro-configuration-system"></a>

# Remediation Orchestrator Configuration System

This package implements Remediation Orchestrator's configuration system, which supports both command-line flags and environment variables with a clear priority order.

## Configuration Priority

The configuration system follows this priority order (highest to lowest):
1. Command-line flags
2. Environment variables
3. Default values

Boolean environment variables require an explicit value:

- **True:** `1`, `t`, `T`, `true`, `TRUE`, `True`.
- **False:** `0`, `f`, `F`, `false`, `FALSE`, `False`.

For example, `export MAESTRO_TEMPORAL_PAYLOAD_COMPRESSION=true` enables compression
when Maestro starts.

Any other value, including an empty string, causes startup to fail unless an
explicit CLI flag overrides that environment variable. Unset variables leave the
defaults in place.

Boolean CLI flags can omit the value: `--temporal-payload-compression` is equivalent
to `--temporal-payload-compression=true`. To disable it explicitly, use
`--temporal-payload-compression=false`.

## Database readiness command

The NRO image includes `/bin/database-ready`, a standalone executable built from
`cmd/database-ready` with the application’s pgx dependency.
`database-ready --timeout-seconds 10` performs one authenticated
PostgreSQL `SELECT 1` using the same pgx connection-string parser as
`maestro migrate`. It reads the connection string only from
`MAESTRO_DB_CONNECTION_STRING`, which must be nonempty, and exits with status 0
on success or 1 on failure. It does not serve requests or apply migrations.

Use `database-ready --help` for usage without connecting to a database. The
`--timeout-seconds` flag accepts a positive integer (default `10`); application
configuration options below do not apply. Connection strings
and driver errors are excluded from its diagnostics.

For bounded retries, use `database-ready --wait-seconds 300 --interval-seconds 3
--timeout-seconds 10`. The total deadline clips each attempt and pause; SIGINT or
SIGTERM cancels both. Retry mode prints progress and a final readiness result.
The optional `READINESS_SECRET_NAMESPACE`, `READINESS_SECRET_NAME` and
`READINESS_SECRET_KEY` environment variables identify the Secret in deadline
diagnostics. They never contain credentials. The Helm bootstrap init container
invokes this mode directly, without a shell.

## Available Configuration Options

### Core Configuration
- `config` (env: `MAESTRO_CONFIG_FILE`)
  - Default: `config_files/local_config.toml`
  - Description: Path to the TOML config file

- `site-config` (env: `MAESTRO_SITE_CONFIG_FILE`)
  - Default: empty (no site mappings)
  - Description: Path to a separate site-wide RBAC TOML file, loaded once at startup. Requires `MAESTRO_AUTHORIZATION_PROVIDER=rbac`; otherwise, the file is ignored. Site Admin groups are optional and do not control whether site mappings apply. Invalid or unreadable enabled files fail config finalization before database migrations, including for `maestro migrate`. Restart or redeploy to apply edits.

- `temporal-uri` (env: `MAESTRO_TEMPORAL_URI`)
  - Default: "" (empty string for reasonable local dev defaults)
  - Description: URI for temporal server

- `temporal-namespace` (env: `MAESTRO_TEMPORAL_NAMESPACE`)
  - Default: "" (empty falls back to the SDK default `default`)
  - Description: Temporal namespace the client and worker use. Set to a dedicated namespace (e.g. `maestro`) on shared Temporal clusters so workflows don't collide with other tenants.

- `temporal-payload-compression` (env: `MAESTRO_TEMPORAL_PAYLOAD_COMPRESSION`)
  - Default: true
  - Description: Compress Temporal payloads when the encoded payload is smaller. Applies to all tenants in the process and requires a restart. Decoding compressed payloads is always enabled.

- `temporal-api-key` (env: `MAESTRO_TEMPORAL_API_KEY`)
  - Default: ""
  - Description: Temporal API key. When set, Remediation Orchestrator uses API key credentials and TLS for the Temporal client.

- `temporal-tls-enabled` (env: `MAESTRO_TEMPORAL_TLS_ENABLED`)
  - Default: false
  - Description: Enable mTLS for the Temporal client connection. Requires `temporal-tls-cert-file` and `temporal-tls-key-file`.

- `temporal-tls-cert-file` (env: `MAESTRO_TEMPORAL_TLS_CERT_FILE`)
  - Default: ""
  - Description: Path to the client certificate file presented to Temporal.

- `temporal-tls-key-file` (env: `MAESTRO_TEMPORAL_TLS_KEY_FILE`)
  - Default: ""
  - Description: Path to the private key file for the client certificate.

- `temporal-tls-ca-file` (env: `MAESTRO_TEMPORAL_TLS_CA_FILE`)
  - Default: ""
  - Description: Path to the CA bundle used to verify Temporal's server certificate. When omitted, the system cert pool is used.

- `temporal-tls-server-name` (env: `MAESTRO_TEMPORAL_TLS_SERVER_NAME`)
  - Default: ""
  - Description: Expected server name on Temporal's TLS certificate. Overrides the SNI derived from the host when set.

- `db-connection-string` (env: `MAESTRO_DB_CONNECTION_STRING`)
  - Default: `user=maestro password=maestro host=127.0.0.1 port=5432 dbname=maestro`
  - Description: Connection string for the Remediation Orchestrator Postgres database

- `disable-startup-schema-migrations` (env: `MAESTRO_DISABLE_STARTUP_SCHEMA_MIGRATIONS`)
  - Default: false
  - Description: Skip schema migrations during serving startup when schema execution is owned by a migration runner. The explicit `maestro migrate` command always runs migrations.

- `open-telemetry-metrics-destination` (env: `MAESTRO_OPEN_TELEMETRY_METRICS_DESTINATION`)
  - Default: `127.0.0.1:4318`
  - Description: Endpoint to send opentelemetry metrics

- `open-telemetry-traces-destination` (env: `MAESTRO_OPEN_TELEMETRY_TRACES_DESTINATION`)
  - Default: `127.0.0.1:4318`
  - Description: Endpoint to send opentelemetry traces

### Script Loading Configuration
- `load-scripts-from-folder` (env: `MAESTRO_LOAD_SCRIPTS_FROM_FOLDER`)
  - Default: ""
  - Description: Folder to load scripts from upon program startup (not recommended for production)

- `load-latest-scripts-at-startup` (env: `MAESTRO_LOAD_LATEST_SCRIPTS_AT_STARTUP`)
  - Default: ""
  - Description: Load the latest scripts at startup

### Test Data Configuration
- `require-ui-auth` (env: `MAESTRO_REQUIRE_UI_AUTH`)
  - Default: true
  - Description: Whether to require authentication for UI access

### Teleport Authentication

- `enable-teleport-auth` (env: `MAESTRO_ENABLE_TELEPORT_AUTH`)
  - Default: false
  - Description: Enable validation of the `Teleport-Jwt-Assertion` header.

- `teleport-issuer` (env: `MAESTRO_TELEPORT_ISSUER`)
  - Default: ""
  - Description: The Teleport cluster name, which must equal the JWT `iss` claim exactly, without scheme or port. Required when Teleport authentication is enabled.

- `teleport-audience` (env: `MAESTRO_TELEPORT_AUDIENCE`)
  - Default: ""
  - Description: The URI of the Teleport application that fronts the service. The JWT `aud` claim must contain it. Required when Teleport authentication is enabled.

- `teleport-jwks-url` (env: `MAESTRO_TELEPORT_JWKS_URL`)
  - Default: `https://<issuer>/.well-known/jwks.json`
  - Description: Teleport public signing-key endpoint. Set it when the Teleport proxy does not serve its keys at the default address. Must use HTTPS, or plain HTTP to `localhost`, `127.0.0.1`, `[::1]` or an in-cluster service (`*.svc` or `*.svc.cluster.local`).

See [`sdk/auth/README.md`](../sdk/auth/README.md#teleport-authentication) for validation details.

### OIDC Authentication

- `enable-oidc-auth` (env: `MAESTRO_ENABLE_OIDC_AUTH`)
  - Default: false
  - Description: Accept an OIDC bearer token that verifies against `trusted-jwt-issuers`. Enable only when a validating proxy is Remediation Orchestrator's sole ingress.

- `trusted-jwt-issuers` (env: `MAESTRO_TRUSTED_JWT_ISSUERS`)
  - Default: ""
  - Description: JSON array of `{issuer, audience, jwksUrl}` objects, one per issuer. Required when OIDC or NVProxy authentication is enabled; their tokens must verify against their issuer's entry.

See [`sdk/auth/README.md`](../sdk/auth/README.md#oidc-authentication) for verification details.

- `populate-slurm-db` (env: `MAESTRO_POPULATE_SLURM_DB`)
  - Default: false
  - Description: Populate the Slurm database with test data for UI development

- `populate-history-db` (env: `MAESTRO_POPULATE_HISTORY_DB`)
  - Default: false
  - Description: Populate the node history database with test data for UI development

- `populate-seed-type` (env: `MAESTRO_POPULATE_SEED_TYPE`)
  - Default: "" (treated as H100-style)
  - Description: When populating Slurm and/or History: `h100` (gpu-x100 / mixed CPU-GPU nodes) or `nvl72` (nvl72001-T01 rack-style for Slurm racks page). Use with `-populate-slurm-db` and/or `-populate-history-db`.

- `populate-node-count` (env: `MAESTRO_POPULATE_NODE_COUNT`)
  - Default: 0 (use per-DB counts below when 0)
  - Description: When > 0, use this node count for both Slurm and History when populating (convenience when populating both).

- `slurm-test-node-count` (env: `MAESTRO_SLURM_TEST_NODE_COUNT`)
  - Default: 250
  - Description: Number of test nodes to create when populating Slurm DB (used unless `populate-node-count` > 0)

- `history-test-node-count` (env: `MAESTRO_HISTORY_TEST_NODE_COUNT`)
  - Default: 250
  - Description: Number of nodes to create history for (used unless `populate-node-count` > 0)

### Onboarding Configuration
- `tenant-reaper-stale-after-days` (env: `MAESTRO_TENANT_REAPER_STALE_AFTER_DAYS`)
  - Default: 14
  - Description: Days a tenant may sit in the configuring state with no updates before the onboarding reaper soft-deletes it

- `tenant-reaper-interval-hours` (env: `MAESTRO_TENANT_REAPER_INTERVAL_HOURS`)
  - Default: 24
  - Description: How often, in hours, the onboarding reaper runs to soft-delete stale configuring tenants

## Usage Examples

### Using Command-line Flags
```bash
maestro --config=/path/to/config.toml --temporal-uri=temporal:7233
```

### Using Environment Variables
```bash
export MAESTRO_CONFIG_FILE=/path/to/config.toml
export MAESTRO_TEMPORAL_URI=temporal:7233
maestro
```

### Temporal Cloud
```bash
export MAESTRO_TEMPORAL_URI=<namespace>.<account>.tmprl.cloud:7233
export MAESTRO_TEMPORAL_NAMESPACE=<namespace>.<account>
export MAESTRO_TEMPORAL_API_KEY=<secret>
maestro
```

When `MAESTRO_TEMPORAL_API_KEY` is present, Remediation Orchestrator infers Temporal Cloud mode for the client connection by enabling API key credentials and TLS.

### Temporal with mTLS (self-hosted)
```bash
export MAESTRO_TEMPORAL_URI=temporal.example.com:7233
export MAESTRO_TEMPORAL_NAMESPACE=maestro
export MAESTRO_TEMPORAL_TLS_ENABLED=true
export MAESTRO_TEMPORAL_TLS_CERT_FILE=/var/secrets/temporal/certs/tls.crt
export MAESTRO_TEMPORAL_TLS_KEY_FILE=/var/secrets/temporal/certs/tls.key
export MAESTRO_TEMPORAL_TLS_CA_FILE=/var/secrets/temporal/certs/ca.crt
export MAESTRO_TEMPORAL_TLS_SERVER_NAME=temporal.example.com
maestro
```

### Local Development Setup
For local development with Docker Compose, the default values are configured to work out of the box:
```bash
# Start dependencies
docker compose -f ./docker-compose.yml up

# Start Remediation Orchestrator with default configuration
bazel run //cmd/maestro

# Start the Vite dev server for frontend work
bazel run //sdk/staticfiles:dev
```

For frontend development details (HMR, prod builds, UI tests), see [`sdk/staticfiles/README.md`](../sdk/staticfiles/README.md).

To seed Slurm and History with test data, use `-populate-slurm-db` and/or `-populate-history-db`. Add `-populate-seed-type h100` (default) or `-populate-seed-type nvl72` for topology, and optionally `-populate-node-count 500` to set node count for both. See [LOCAL_DEVELOPMENT.md](../LOCAL_DEVELOPMENT.md#populate-your-local-databases) for full examples.

## TOML Configuration File

The TOML configuration file is used to configure module-specific settings. Here's an example:

```toml
csp = "local"
datacenter = "local"
env_color = "#76b900"

[modules.jira.connections.example]
url = "https://jira.example.com"
authentication.basic.username = "jira-user@example.com"
authentication.basic.password = "{env:JIRA_TOKEN}"
```

### Environment Variable Substitution
The configuration system supports environment variable substitution in the TOML file using the format `{env:VARIABLE_NAME}`. This is useful for handling sensitive information like tokens and passwords.

## Development Guidelines

When adding new configuration options:
1. Add the option to the `Config` struct
2. Add a corresponding `configOption` in `newConfigOptions()`
3. Update this README with the new option's details
4. Consider adding validation if needed
5. Update integration tests if the option affects testing

## Temporal payload compression

The shared Temporal client compresses payloads by default. Set
`MAESTRO_TEMPORAL_PAYLOAD_COMPRESSION=false` or pass
`--temporal-payload-compression=false` to disable new compressed writes. The
setting applies to all tenants in the process and requires a restart. Explicit
CLI flags override environment variables.
See [configuration and UI setup](../sdk/temporalcodec/README.md).

## Temporal external storage

The optional [external storage safety net](../sdk/temporalstorage/README.md) uses
the process flags and environment variables below. It is disabled by default and
offloads payloads at or above 1.8 MB **after compression** to S3 or GCS. Settings apply to
all tenants and require a restart. Explicit flags override environment variables;
tenant TOML does not configure storage.

| CLI flag | Environment variable | Default |
| --- | --- | --- |
| `--temporal-external-storage-mode` | `MAESTRO_TEMPORAL_EXTERNAL_STORAGE_MODE` | `disabled` (`read-only` retrieves; `read-write` also offloads) |
| `--temporal-external-storage-backend` | `MAESTRO_TEMPORAL_EXTERNAL_STORAGE_BACKEND` | `gcs` (Google Application Default Credentials); select `s3` explicitly for S3-compatible storage |
| `--temporal-external-storage-gcs-bucket` | `MAESTRO_TEMPORAL_EXTERNAL_STORAGE_GCS_BUCKET` | Empty; required for GCS |
| `--temporal-external-storage-s3-bucket` | `MAESTRO_TEMPORAL_EXTERNAL_STORAGE_S3_BUCKET` | Empty; required for S3 |
| `--temporal-external-storage-s3-region` | `MAESTRO_TEMPORAL_EXTERNAL_STORAGE_S3_REGION` | Empty; required for S3 |
| `--temporal-external-storage-s3-endpoint` | `MAESTRO_TEMPORAL_EXTERNAL_STORAGE_S3_ENDPOINT` | Empty; uses the AWS S3 endpoint |
| `--temporal-external-storage-s3-use-path-style` | `MAESTRO_TEMPORAL_EXTERNAL_STORAGE_S3_USE_PATH_STYLE` | `false` |
| `--temporal-external-storage-payload-size-threshold-bytes` | `MAESTRO_TEMPORAL_EXTERNAL_STORAGE_PAYLOAD_SIZE_THRESHOLD_BYTES` | `1800000` (1.8 MB) |
| `--temporal-external-storage-max-payload-size-bytes` | `MAESTRO_TEMPORAL_EXTERNAL_STORAGE_MAX_PAYLOAD_SIZE_BYTES` | `52428800` (50 MiB) |

Credentials use the AWS SDK default credential chain for S3 or Google Application Default Credentials for GCS. See the linked guide for
read-only rollback, UI authorization and rollout requirements.

## Site-wide RBAC file

Set `MAESTRO_SITE_CONFIG_FILE` to a TOML file of role mappings that apply to
every tenant. It is loaded at startup when `MAESTRO_AUTHORIZATION_PROVIDER=rbac`
and uses the same mapping types as tenant RBAC:

```toml
[[rbac.group_mappings]]
group = "platform-operators"
role = "operator"

[[rbac.role_mappings]]
claim_role = "workflow-maintainer"
role = "maintainer"

[[rbac.client_mappings]]
client_id = "reporting-client"
role = "viewer"
```

Site Admin grants every scope first. Otherwise, explicit tenant mappings take
precedence over every site mapping. With no tenant match, check site groups,
then token-role claims, then authenticated application-client IDs; the first
match within each type wins. If neither configuration matches, use the tenant
default, or `no-access` when absent. An explicit `no-access` mapping counts as a
match and stops resolution at its precedence level.

Site files cannot define `default_role` or Site Admin membership. Unknown
fields, unknown roles, empty mapping keys, and duplicate keys within a mapping
type are rejected. Values match authenticated claims exactly.
