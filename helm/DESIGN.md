# NVIDIA Remediation Orchestrator Helm deployment: design

This document explains how the NVIDIA Remediation Orchestrator (NRO) Helm deployment
is structured and why. For usage, start with the [Helm overview](README.md). The
[glossary](docs/reference/stack.md#glossary) defines the terms used here, and the
[quick starts](README.md#install-the-stack) walk through installation step by step.

## Goals and non-goals

Goals:

- After the local prerequisites and image loading, one Helmfile `sync` installs a working
  stack on a fresh kind cluster, with no state file
  ([Quick start: Local K8s](docs/quick-start/local-k8s.md)).
- The same Helmfile installs the stack on a shared cluster from one state file.
- Each step waits for its dependencies within a bounded deadline. When the deadline
  passes, the step fails with a message instead of hanging.
- Infrastructure comes from maintained upstream charts at pinned versions, with
  checksums that only the Bazel tests verify ([Version pinning](#version-pinning)).
  Upstream chart fixes reach an installation only when the lock is bumped.
- The two local charts are usable with plain Helm, without Helmfile.
- The stack's own state keys take Secret names, never credentials. The stack does not
  check passthrough or `config` values for credentials, so keep credentials in Secrets
  there too.

CI checks these goals by rendering only, without a cluster. A live install needs an
authorized manual `sync` ([Limits](VALIDATION.md#limits)).

Out of scope:

- A production profile: high availability, backups, TLS between components and
  credential rotation are left to the operator.
  [Rotate credentials](docs/operations/maintenance.md#rotate-credentials) describes what
  to restart after you update a Secret.
- Installing an identity provider or proxy. `dev` uses an existing Dex, an
  authenticating proxy or Teleport.
- Publishing a container image. Users build the image from an application source
  checkout ([image build instructions](../docs/docs/deployment/images.md#build-the-nro-image)).
- Deploying workflow scripts. The charts load none. Scripts reach a tenant through the
  script bundle API.

## Known limits

These are the limits that stay with the operator today. [VALIDATION.md](VALIDATION.md)
describes validation, and its [Limits](VALIDATION.md#limits) section lists what
cluster-free checks cannot prove.

| Area | Today | Operator responsibility |
| --- | --- | --- |
| Image | this guide supplies no published image | build or supply a compatible image ([Build the NRO image](../docs/docs/deployment/images.md#build-the-nro-image)) |
| Migrations | forward only; Helm rollback cannot undo them | back up before upgrades ([Upgrade](docs/operations/maintenance.md#upgrade)); to run an older image, follow [Roll back the NRO image](docs/operations/maintenance.md#roll-back-the-nro-image) |
| Availability | one PostgreSQL instance and one Temporal replica by default. NRO uses the `Recreate` deployment strategy to avoid two NRO versions running workers and startup logic at once. Every rollout therefore stops all NRO pods before new ones start. NRO is unavailable during each upgrade, configuration change or restart, whatever the replica count | size with `postgresql.instances` (both clusters), `postgresql.storage.size`, `temporal.replicas` and `remediation-orchestrator.replicaCount`; choose `temporal.historyShards` before the first install, because it is fixed after initialization; test replicas and rollout strategy for your modules ([Operational notes](charts/remediation-orchestrator/README.md#operational-notes)) |
| Backups | disabled by default on both managed CNPG clusters | configure them through `postgresql.values` ([passthroughs](docs/configuration/environments.md#tune-the-charts-through-passthroughs)); the stack cannot restore a managed database ([Restore a database](docs/operations/maintenance.md#restore-a-database)) |
| TLS | managed Temporal and collector traffic is plaintext; managed Temporal auth `none`; external Temporal accepts `apiKey` or `mtls` | use external services where transport security is required ([Use existing backing services](docs/configuration/services.md#use-existing-backing-services)) |
| Temporal access | managed Temporal accepts no credentials, and neither the stack nor the pinned `temporal/temporal` chart renders a NetworkPolicy for its frontend; any pod that reaches `nro-temporal-frontend:7233` can call the Temporal API that runs NRO's workflows | restrict the frontend with a NetworkPolicy of your own, or use external Temporal with `apiKey` or `mtls` |
| Telemetry | the managed collector logs to the debug exporter by default | add an exporter through `telemetry.values`, or send to an external collector; to scrape metrics, refer to [Monitor the stack](docs/configuration/services.md#monitor-the-stack) |
| Proxy trust | the proxy modes rely on the cluster enforcing NetworkPolicy; without it any pod can reach port 6787 | check that peers cover only the identity layer ([Security posture](#security-posture)) |

## Architecture

At runtime, NRO uses PostgreSQL for application data and Temporal to coordinate
workflows. In the default managed stack, Temporal uses a separate PostgreSQL cluster for
workflow history and visibility data. The collector receives NRO's metrics and traces.
Bootstrap prepares the NRO database schema and Temporal prerequisites before Helmfile
installs or upgrades NRO.

This example shows managed PostgreSQL, Temporal and telemetry with `cnpg.install: true`,
as used by the local quick start. Boxes group releases by chart source. Arrows show
Helmfile `needs`, pointing from a prerequisite to the release that waits for it. They do
not show runtime traffic, installation stages or namespace boundaries.

```mermaid
flowchart TB
    accTitle: Helmfile release dependencies with managed backing services
    accDescr: Upstream charts provide the CNPG operator, two PostgreSQL clusters, Temporal and the collector. The operator precedes both database releases. Temporal waits for its database. Bootstrap waits for the NRO database and Temporal. NRO waits for bootstrap and the collector. Groups identify chart sources, not installation stages or namespaces.

    subgraph upstream["Upstream charts"]
        operator["cnpg"]
        database["nro-db"]
        temporalDatabase["nro-temporal-db"]
        temporal["nro-temporal"]
        collector["nro-collector"]
    end

    subgraph local["Local charts"]
        bootstrap["nro-bootstrap"]
        nro["remediation-orchestrator"]
    end

    operator --> database
    operator --> temporalDatabase
    temporalDatabase --> temporal
    database --> bootstrap
    temporal --> bootstrap
    bootstrap --> nro
    collector --> nro
```

The collector has no prerequisites, so Helmfile can install it in parallel with the
other releases.

With `cnpg.install: false`, the operator release and its arrows are absent. Managed
databases still verify the existing operator before installation. External backing
services have no releases in this graph. The bootstrap release remains responsible for
database migrations, so disabling the optional bootstrap Temporal Job does not remove
that release.

For more detail, refer to [Components](docs/reference/stack.md#components) for
release-to-chart names and
[Dependency and wiring](docs/reference/stack.md#dependency-and-wiring) for endpoints and
Secret references. [Backing service modes](#backing-service-modes) covers external
services, and [Version pinning](#version-pinning) covers chart versions. To inspect your
own graph, run Helmfile's `show-dag` with your environment and state file.

All releases except the CloudNativePG operator share one namespace. The NRO chart and
the bootstrap chart receive Secret names and service addresses, never credentials. The
Helmfile derives them from fixed release names, or from state for an external service.

## Server charts and upstream infrastructure

The two charts used by this module's server Helmfile cover the NRO-specific resources. They
support both local and shared installations directly:

- `remediation-orchestrator` runs the server. It consumes an existing database
  Secret, a Temporal address and optional Dex and telemetry endpoints. The chart
  generates no credentials and has no install or upgrade hooks. Its only hook is the
  `helm test` Pod, so it works equally with the managed databases here or with
  external PostgreSQL and Temporal. Schema migrations belong to the bootstrap chart
  unless `database.migrateOnStartup` is true. Plain Helm allows that option, and the
  Helmfile rejects it. Refer to
  [Database migrations](charts/remediation-orchestrator/README.md#database-migrations).
- `remediation-orchestrator-bootstrap` owns the one-time and per-upgrade work:
  the schema migration and Temporal namespace and search attributes. Keeping it
  separate gives migrations their own lifecycle and failure surface, apart from
  NRO rollouts.

The separate [Relay Agent chart](charts/remediation-orchestrator-relay-agent/README.md)
runs the data-hall Agent image. It is packaged and tested here but is not a Helmfile
stack release and never receives the server image from the server bundle macro.

PostgreSQL, Temporal and the collector come from their upstream charts, so this module
does not wrap or maintain charts of its own for them. Upstream charts track their
projects' releases, security fixes and documentation. The cost is that the stack adapts
to upstream values schemas. Each release has a small mapping template in
`helmfile/values/`, and an upstream version bump means reviewing that mapping.

## Bootstrap chart

The bootstrap chart runs up to two ordinary Kubernetes Jobs, not Helm hooks:

| Job | Waits with | Main work |
| --- | --- | --- |
| `<fullname>-migrate-<hash>` | `wait-postgres` init container: authenticated pgx `SELECT 1` through the NRO image | `/bin/maestro migrate` with the NRO image |
| `<fullname>-temporal-<hash>` | none; the script retries every Temporal command | an inline POSIX `sh` script in the admin-tools image creates or verifies the namespace and five Keyword search attributes |

The Helmfile sets the chart's fullname to the release name.

Design choices:

- **Ordinary Jobs, named by a content hash.** Each Job name ends in the first 12
  characters of a SHA-256 hash. The hash covers the rendered Job spec, its labels and
  common annotations, the namespace, the ServiceAccount settings and `runToken`. The
  spec includes the image, command, Secret references, scripts, readiness deadlines and
  intervals. A change to any of these produces a new Job, which also sidesteps the
  immutability of a Job's pod template. When nothing changes, the completed Job stays in
  place, so a repeated `sync` does not rerun it. The Jobs are visible release resources.
  Helm `waitForJobs` blocks dependents until they complete, and a failed Job stays for
  inspection because it has no TTL. Helm hooks would hide these Jobs from the release,
  complicate retries and interact poorly with rollback.
- **`runToken` reruns on demand.** Changing it renames both Jobs, for example
  after a Secret's contents change behind an unchanged name.
- **Bounded readiness.** By default, the migration Job starts with a readiness init
  container (`readiness.enabled: true`), and the bootstrap Temporal Job retries its
  commands within the same deadline. That deadline is the chart value
  `readiness.timeoutSeconds`, which Helmfile sets from the state key
  `bootstrap.readiness.timeoutSeconds` (300 s). When it expires, the container exits 1
  with a clear message. The chart refuses to render unless two sums stay below the Job's
  `activeDeadlineSeconds` (600 s): the deadline plus the migration headroom, and the
  deadline plus the Temporal command timeout. So the readiness message appears before a
  generic `DeadlineExceeded`. These dependency checks also run when the chart is
  installed without Helmfile.
- **`verify` and `manage` modes.** The chart defaults to `verify`: it only checks
  that the Temporal namespace and attributes exist with the right types, which
  suits a shared Temporal service. Helmfile sets `manage` for the managed server
  because it owns that server, and passes `temporal.management` (default `verify`)
  for an external one. In `manage` the Job creates what is missing and never changes
  an existing namespace. Conflicting attribute types fail in both modes. Rerunning is
  idempotent.
- **Shell in the server's own admin-tools image.** The Temporal script needs only a
  POSIX shell, a few base utilities and the Temporal CLI
  ([image contract](charts/remediation-orchestrator-bootstrap/README.md#images)), so it
  runs in the admin-tools image from the same Temporal release as the server, which has
  no Python. Helm passes the script inline, so editing it renames the Job without a
  ConfigMap or image build.

## Readiness gating

Five layers order the sync:

| Layer | Where | What it checks |
| --- | --- | --- |
| Helm `wait` and `waitForJobs` | `helmDefaults`, timeout from the state key `readiness.timeoutSeconds` (900 s); `nro-temporal` waits 60 s longer, as diagnostic headroom for its schema hook's deadline | Each release's workloads are ready and its Jobs complete before dependents start. |
| `wait-for-cnpg-operator` in `scripts/nro_helm/gates.py` | presync hook on each database release | The CNPG operator is installed and serving. |
| `wait-for-postgresql` in `scripts/nro_helm/gates.py` | presync hook on `nro-temporal` (Temporal database) and `nro-bootstrap` (NRO database) | Each database is ready and accepts its credentials. |
| Temporal schema hook | The `temporal/temporal` chart's schema Job, a `pre-install,pre-upgrade` hook of `nro-temporal` | Both Temporal stores are set up and updated before Helm creates or updates any Temporal server ([details](docs/configuration/services.md#temporal-schema-migration)). |
| Bootstrap readiness | the migration Job's init container and the Temporal Job's retries, in every mode | Authenticated PostgreSQL access and a reachable Temporal frontend. |

The two presync gates check these conditions:

- `wait-for-cnpg-operator`: the five CNPG CRDs are Established, the operator Deployment
  has rolled out and runs exactly `cnpg.expectedImage`, and the webhook has an endpoint
  and injected CA bundles.
- `wait-for-postgresql`: the CNPG Cluster is Ready, its Secret has `uri`, `username` and
  `password` with the expected owner, and an authenticated `SELECT 1` succeeds on each
  database from the primary pod.

A failed schema hook fails `nro-temporal` and stops the releases that need it. Plain
Helm can disable the bootstrap init container with the bootstrap chart value
`readiness.enabled: false`.

The presync gates use the same Kubernetes context as Helmfile
([Environments](docs/configuration/environments.md#environments)) and inherit
`KUBECONFIG`. Native Helmfile's `--kubeconfig` reaches Helm only, so select the
kubeconfig through `KUBECONFIG`
([Select the cluster](docs/configuration/environments.md#select-the-cluster)). The
presync gates are read-only apart from the `kubectl exec` query, unlike the schema hook,
which writes the Temporal schema. They pass the password on stdin rather than in
arguments, and the same deadline bounds them.

The gates fail earlier and more clearly than the bootstrap Jobs, and they check the
operator, which no chart can see. The Jobs' own waits keep the charts correct without
Helmfile. The Helmfile's own event hooks are presync only, and it declares no global
hook; `tests/readiness_gates.py` fails if a postsync or global hook appears. The schema
hook is a Helm resource hook, not a Helmfile event hook.

### Release decisions

| Decision | Why |
| --- | --- |
| The Temporal schema runs as the upstream chart's own `pre-install,pre-upgrade` hook of `nro-temporal` | The chart orders it before the servers and carries its own schema handling across chart upgrades, so the stack needs no separate release for it ([schema migration](docs/configuration/services.md#temporal-schema-migration)). The upstream chart owns the hook, and the stack does not fork upstream charts |
| Concurrent first starts may race to create the cluster metadata | A restarted loser reads the winner's record. Serializing the first start would need another release or Pod, so a few restarts after the first install are the accepted cost. The bootstrap Temporal Job retries its commands while the frontend restarts |
| The Temporal ServiceAccount is the chart's own hook account | A stack-owned account would need a copy of the account and a second hook account for the schema Job. A stable UID does not justify that ([the account](docs/configuration/services.md#the-temporal-serviceaccount)) |
| No `helm.sh/*` or `meta.helm.sh/*` key in `temporal.values` | Chart 1.7.0 writes `schema.jobAnnotations` after its own hook annotations, so an operator key could move the schema Job after the servers or change its deletion and ownership |
| `nro-bootstrap` stays one release | Its two Jobs are independent, so another release would add no ordering guarantee |
| `apply` is supported; `sync` recovers a failed release | helm-diff compares against the latest stored revision, including a failed one ([diff and apply](docs/operations/maintenance.md#optional-diff-and-apply)) |

## Environments and state

Environment selection and state merging decide which settings Helmfile validates and
deploys. Environments and state describes the
[state layers](docs/configuration/environments.md#state-layers) and the differences
between [environments](docs/configuration/environments.md#environments). The table
below records why these rules exist.

| Decision | Why |
| --- | --- |
| `local` pins `kubeContext: kind-remediation-orchestrator` ([overrides](docs/configuration/environments.md#environments)) | `local` installs an unauthenticated NRO and a cluster-wide operator, so it must not follow a shared current kubectl context |
| Passthroughs cannot set the keys the stack wires. Setting one fails, naming the owning state key or the reason the stack sets the value. [Tune the charts through passthroughs](docs/configuration/environments.md#tune-the-charts-through-passthroughs) lists them | State checks always see these keys. NRO and the migration Job share one image and one database, and NRO uses the Temporal namespace that bootstrap prepared. NRO cannot turn on `database.migrateOnStartup`, so the bootstrap Job stays the only migrator |
| Each managed upstream chart has its own passthrough (`cnpg.values`, `postgresql.values`, `temporal.values`, `telemetry.values`), merged last, after the stack's values | Operators can tune backups, resources and exporters without forking `helmfile/values/`. The keys the stack wires stay protected |
| Boolean state keys must be real booleans | Template truthiness would read the string `"false"` as true and, for `cnpg.install`, install an operator |
| In every environment except `local`, a state string that contains `REPLACE_ME` is rejected | A copied example fails before anything renders, on every Helmfile command, instead of at a presync gate or pod scheduling |
| The core state is checked against a JSON Schema, `helmfile/state.schema.json`, that closes every map except `auth`, `config` and the passthroughs, whose keys the charts own | Without the schema, a misspelt key would silently keep the defaults, and a wrong type would stop a template with a raw error |

Helmfile runs the schema check through a Python launcher that calls Helm's schema
validator, so native Helmfile needs Python 3.12 or later and no host pip packages.

The Helmfile validates state before it renders any release and fails closed with a
message that names the key and the fix. Namespaces come only from state, so a native
`--namespace` override fails. The rules run at two points:

- State rules run while the state renders, before any release, on every command
  including `build` and `list`. They include the release, protected-path and image
  checks of the managed-chart passthroughs.
- Chart-value rules stay in the charts, so they also hold under plain Helm. They report
  on `template`, `diff` and `sync`, but not on `build`. The Dex, Teleport and
  administrator-group rules are among them, because state supplies only a default
  `auth.mode` and passes the whole `auth` map to the NRO chart.

## Backing service modes

Operators who already run PostgreSQL and Temporal, including teams moving an existing
deployment onto this stack, must keep their data stores and workflow history. Each
service has a mode key that chooses between the managed release and an external
service.
[Use existing backing services](docs/configuration/services.md#use-existing-backing-services)
describes the keys and their usage.

| Decision | Why |
| --- | --- |
| Modes are declared in state | Rendering must stay deterministic, and it cannot probe a cluster for existing services |
| An external service's releases are omitted, never declared with `installed: false` | `installed: false` makes `sync` uninstall the release, so flipping a mode would delete a cluster that holds data. Removing a previously managed store stays a deliberate `helm uninstall` after a backup |
| Presync gates run only for managed databases | The gates check CNPG objects by name, which an external database may not have. The enabled bootstrap Jobs still wait for connectivity in every mode |
| External Temporal follows `temporal.management`, default `verify` | A shared server may forbid namespace registration. The stack owns the managed server, so that server always uses `manage` |
| `temporal.bootstrapJob: false` skips the bootstrap Temporal Job, for externally prepared Temporal in `verify` mode only ([how](docs/configuration/services.md#skip-the-bootstrap-temporal-job)) | A platform team may prepare the namespace and search attributes on a server that gives bootstrap no admin access. The managed server starts empty, and `manage` needs the Job to create what is missing, so skipping the Job is rejected in both cases |
| These keys are rejected outside the mode that reads them: `database.existingSecret`, `temporal.address`, `temporal.auth`, the telemetry endpoints, the managed charts' `*.values` passthroughs, `upstreamImages.*`, and `temporal.web` with external Temporal. The managed sizing keys, such as `temporal.replicas`, `temporal.historyShards`, `postgresql.instances` and `storageClass`, have defaults, so the stack ignores them when their release is absent | A half-finished switch of a checked key fails before anything renders, on every Helmfile command, instead of being silently ignored |
| `database.connectionStringKey` must be `uri` for the managed database; external endpoints and addresses must be `host:port` strings | CNPG only provides `uri`, and a wrong key or a non-string endpoint would render a pod that cannot start or an NRO that exports to localhost |
| `bootstrap.migrations.extraVolumes` and `extraVolumeMounts` are state keys | An external database with a private CA needs the bundle in the migration Job and its init container, not only in NRO; the NRO side already has the passthrough |

## Version pinning

`helmfile/locks/upstream.lock.json` records each upstream chart's repository,
version and archive sha256, the images the stack uses, and the tested Helm and
Helmfile versions. `//bazel/tests:lock_tools_test` keeps those tool versions equal to
the binaries Bazel pins. The Helmfile reads release chart versions from the lock, and
the Temporal, collector and bootstrap value templates read their image references from
it. A Temporal chart bump also needs a review of the values mapping in
`helmfile/values/temporal.yaml.gotmpl` and the protected paths
([procedure](VALIDATION.md#upgrade-an-upstream-chart)). The CNPG operator and
PostgreSQL images are state keys
(`cnpg.expectedImage`, `postgresql.image`), so a state file can override them.
`tests/validate.py` checks that their defaults equal the lock.

The Bazel tests verify downloaded chart archives against the lock's sha256 values and
check that every repository the Helmfile declares is https and is the one the lock pins
([Validation](VALIDATION.md)). Native Helmfile pins chart versions but does not compare
downloaded archives against this custom checksum lock.

## Bazel module

The `helm/` directory is the Bazel module `nro_helm`; [BAZEL.md](BAZEL.md) shows how to use it.

| Decision | Why |
| --- | --- |
| Native Helmfile is the operator interface; Bazel supplies tests and pinned tools | Operators deploy without Bazel using the versions in the [support matrix](docs/reference/tools.md#support-matrix). Bazel pins the versions used for regression tests |
| The tools sit in a rules_multitool hub of their own, `nro_helm_tools` | For one hub, rules_multitool merges every module's lockfile without a conflict check, applying the root module last. A shared hub would therefore let a consuming module silently replace these pins |
| A module extension downloads the upstream chart archives named in `helmfile/locks/upstream.lock.json` | Tests render offline, and Bazel refuses an archive whose sha256 differs from the lock |

## Security posture

- The stack's own state keys hold Secret names, never credentials. The stack does not
  check passthrough or `config` values, so keep credentials in Secrets there too. CNPG
  generates the managed databases' credentials. You create the Dex client Secret and
  any external database or Temporal Secrets. Charts receive Secret names and keys only.
- By default, NRO and the bootstrap Jobs run non-root (UID 10001) with a read-only root
  filesystem, dropped capabilities, `RuntimeDefault` seccomp and no service-account
  token. The optional Temporal UI nginx proxy runs as UID 101 instead, and the
  `helm test` Pod as UID 65532. `kubernetesAccess.enabled` deliberately mounts the
  NRO token for module RBAC. The security contexts accept further fields within the
  chart's checks
  ([Operational notes](charts/remediation-orchestrator/README.md#operational-notes)).
  Upstream charts keep their own security settings.
- Authorization is on by default: with the default `auth.authorizationProvider: rbac`,
  every mode except `developmentNone` enforces RBAC and requires non-empty
  `siteAdminGroups`. Setting `auth.authorizationProvider: none` turns RBAC off in any
  mode. With RBAC, deploying without administrators requires an explicit opt-in, which
  the chart prints at install
  ([Authorization](charts/remediation-orchestrator/README.md#authorization)).
- In `nvproxy`, `oidcProxy` and `teleport` modes, the identity layer in front of NRO
  authenticates users. In `teleport` mode, NRO verifies a JWT that only the Teleport
  agent is meant to present. In `nvproxy` and `oidcProxy` modes, NRO also verifies the
  forwarded token against `auth.trustedJwtIssuers`. The NRO chart requires an enabled
  NetworkPolicy with restricted peers and a ClusterIP Service. It rejects Ingress and
  requires the REPL to refuse to create or list sessions without an identity
  ([the proxy modes](charts/remediation-orchestrator/README.md#the-proxy-modes)).

  Operators must verify the effective network and proxy policy. The chart cannot prove
  that only the identity layer matches the selected peers or that the cluster enforces
  NetworkPolicy. It also cannot verify what the proxy's own policy allows.
- The Helmfile accepts unauthenticated mode only in `local`. The standalone
  chart requires the explicit acknowledgement `development.allowUnauthenticated: true`
  and refuses Ingress, HTTPRoute, external Service types and the Temporal UI proxy in
  that mode.
- Native Helmfile installs the two local charts from `charts/` in the checkout, not from
  a signed bundle. It downloads the pinned upstream chart versions without checking
  their sha256 values ([Version pinning](#version-pinning)). The managed Temporal chart
  takes image tags, not digests. Before a production sync, verify the checkout revision
  you deploy and run `bazel test //...` on it. Pin NRO with `image.digest`. Mirror the
  upstream images through `upstreamImages.*`.
- The presync gates run `kubectl` in Helmfile's kube context. In the target namespace
  they read Secrets and CNPG Clusters, wait for a Cluster to become Ready and run
  `kubectl exec` in its primary pod (`pods/exec`). In the operator namespace they check
  the operator Deployment's rollout and image and read the webhook Service's Endpoints.
  Cluster-wide they wait for the CNPG CRDs and read the mutating and validating webhook
  configurations.

## Next steps

- Look up releases, wiring and terms: [Stack reference](docs/reference/stack.md).
- Run the checks that enforce these decisions: [Validation](VALIDATION.md).
