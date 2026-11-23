# Validating the Helm deployment

Use this guide when changing the NVIDIA Remediation Orchestrator (NRO) charts,
Helmfile or Bazel integration. It explains which checks to run and where to find
failure evidence. To preview or check an installation without changing this module,
use [Native operator previews](#native-operator-previews) and the
[quick starts](README.md#install-the-stack).

Bazel runs every check in the Helm module. Run the Bazel commands below from the Helm
module root, the directory containing `helmfile/`, `charts/` and the `nro_helm`
`MODULE.bazel`. The one exception is the application probe tests, which run from the
application source root. To run every check:

```sh
# Run every cluster-free check in the module.
bazel test //...
```

This runs `//:tests` and the other test targets listed below. These offline regression
suites need no cluster. They render with real Helm and Helmfile and run selected script
regressions against fake CLIs. Bazel downloads dependencies first. The test actions then
request network blocking under Bazel sandboxing.

CI runs `bazel test //...` whenever its trigger rules select the Helm job ([CI](#ci)).
Run it before handing any change over for review, lock updates and rebases included.
Live checks, such as `helm test` and a kind `sync`, create or change cluster
resources, so run them only against a cluster you are authorized to change.

```text
//:tests                                                  offline, no cluster required
├── remediation_orchestrator_chart_test                   charts/remediation-orchestrator/ci/test.py
├── remediation_orchestrator_chart_helm3_test             the same suite with the pinned Helm 3.19.4
├── remediation_orchestrator_bootstrap_chart_test         charts/remediation-orchestrator-bootstrap/tests/test_bootstrap.py
├── remediation_orchestrator_bootstrap_chart_helm3_test   the same suite with the pinned Helm 3.19.4
├── remediation_orchestrator_relay_agent_chart_test       charts/remediation-orchestrator-relay-agent/ci/test.py
├── remediation_orchestrator_relay_agent_chart_helm3_test the same suite with Helm 3.19.4
├── readiness_gates_test                                  tests/readiness_gates.py
└── validate_test                                         tests/validate.py: Helmfile renders, state checks, lock

//bazel/tests:lock_tools_test                             lock tool versions match the pinned binaries
//bazel/tests:artifacts_test                              chart packages, chart OCI layouts, bundles and provenance
//bazel/tests:publish_test                                attest and publish launchers, an in-memory loopback registry
//bazel/private:stage_test                                declared inputs, tool staging and isolated homes
//bazel/private:chart_test                                chart versions, default bundle tags and values pinning
//scripts:process_test                                    deadlines, signals and process-group cleanup
//scripts:runtime_test                                    task contracts and credential-safe failures
//scripts:schema_check_test                               schema-check stdin, exit codes and diagnostics

helm test remediation-orchestrator                        live cluster after sync; creates a test Pod
```

A module that depends on `nro_helm` runs the same suites as `bazel test @nro_helm//:tests`,
or everything as `bazel test @nro_helm//...` ([Add the module](BAZEL.md#add-the-module)).

## Requirements

For the repository checks, Bazel provides Helm, Helmfile, jq, yq, ORAS and Cosign,
pinned in `bazel/tools.lock.json` ([Pinned tools](BAZEL.md#pinned-tools),
[support matrix](docs/reference/tools.md#support-matrix)). Docker and kind serve only the supplied kind
example of the [local quick start](docs/quick-start/local-k8s.md); the default tests need neither.
The Python suites use Bazel's pinned Python 3.12 interpreter. Bazel itself needs a few
more packages on a bare image. On a fresh Debian slim host, the minimum is
`ca-certificates`, `curl`, `g++`, `git` and `python3`. A developer machine normally has
them already.

## What each suite covers

The table below summarizes each suite. For the detailed list, read the suite's header
comment and its cases in order before adding a case
([Maintain the suites and pins](#maintain-the-suites-and-pins)).

| Suite | Covers |
| --- | --- |
| NRO chart | Offline renders of `examples/*.yaml` and the `ci/lint-*.yaml` overlays: the environment, authentication modes, exposure, NetworkPolicy peers, extension contributions and collisions, managed TOML, null overrides, deterministic output and the packaged chart |
| Bootstrap chart | Rendered Job specs, pgx command wiring, Secret and name rules, and the Temporal prerequisite script against a scripted fake CLI |
| Relay Agent chart | Disabled default, Agent image tag/digest, workload inputs, existing flags/environment keys, namespace and certificate guards, call-home identities, Vault resources and passthrough routing |
| Readiness gates | [`tests/readiness_gates.py`](tests/readiness_gates.py): Helmfile hook placement and `needs:` ordering through a fake `helm` and helm-diff, the kube context the gates receive, and the gate scripts and their secret-free messages against a fake `kubectl` |
| Runtime tasks | `scripts/*_test.py`: the bounded process runner and CLI dispatch |
| `validate.py` | Helmfile `build`, `show-dag` and `template` for `local` and `dev`, and `build` for a declared custom environment, then state and schema rejection, release and environment wiring, backing-service modes including the Temporal schema hook render contract ([`tests/nrotest/validation_services.py`](tests/nrotest/validation_services.py)), passthrough ownership, and locks and repositories. The `check_*` steps and the `tests/nrotest/cases_*.py` fixtures hold the individual cases |
| `helm test` | A live check outside `//...` ([Live check after a sync](#live-check-after-a-sync)). This is narrow core-health evidence, not integration or workflow validation |
| Artifacts | [`bazel/tests/artifacts_test.py`](bazel/tests/artifacts_test.py): package contents and metadata, renders of the image-pinned packages, repeatable bytes and OCI graphs. It also checks `oras pull` of each chart layout by tag, image pinning, provenance and bundle-writer input rejection. It runs no registry |
| Chart versions | [`bazel/private/chart_test.py`](bazel/private/chart_test.py) checks chart versions and default bundle tags. It covers release versions read from stable status and the revision annotation from `STABLE_NRO_REVISION`. It tests values pinning and the annotation with the pinned yq, without Helm |
| Attestation | `check_attestation` in [`bazel/tests/publish_test.py`](bazel/tests/publish_test.py) runs the `//:charts_bundle_attest` launcher from another working directory. It tests both directory and manifest runfiles. The cases reject managed Cosign overrides and statements or layouts that do not match the bundle. Cosign verifies a signature made with a local key |
| Publishing | [`bazel/tests/publish_test.py`](bazel/tests/publish_test.py): generated publish launchers pushing to an in-memory loopback registry. The registry refuses a manifest whose blobs or child manifests are missing. The cases cover default destinations and unchanged reruns. They pull a published chart with Helm 4 and Helm 3. Other cases cover conflicts and `--force`, a 401 on resolve, `--bundle-repository`, `--sign`, `--dry-run` and the summary JSON |

Artifact tests use generated image fixtures. They do not build the application's
`//:charts_with_image_bundle`. Signing and publish tests use throwaway local keys. Their
signing config names no services. The tests do not cover keyless or KMS signing, registry
authentication or real registries.

The offline suites render Helm resource hooks but never execute them. Validate hook
ordering, failure and cleanup, such as the Temporal schema Job, on an authorized cluster.

## Choose the checks

### Native operator previews

Native Helmfile previews need no Bazel. They support the Helm and Helmfile versions in the
[support matrix](docs/reference/tools.md#support-matrix), which for Helm is broader than
the [tested versions](#limits). Run the
cluster-free commands in [Quick start: Local K8s](docs/quick-start/local-k8s.md#preview-without-a-cluster) or
[Render, deploy and verify](docs/quick-start/shared-k8s.md#5-render-deploy-and-verify) in the shared quick start. Chart
preparation can download dependencies. These previews do not replace the regression
suites or verify archives against the custom checksum lock.

### Faster subsets while iterating

Each target runs one part of `//...`. Finish with `bazel test //...`.

| You are editing | Run |
| --- | --- |
| NRO chart templates or values | `bazel test //:remediation_orchestrator_chart_test //:remediation_orchestrator_chart_helm3_test` |
| The bootstrap chart or its Temporal script | `bazel test //:remediation_orchestrator_bootstrap_chart_test //:remediation_orchestrator_bootstrap_chart_helm3_test` |
| The Relay Agent chart | `bazel test //:remediation_orchestrator_relay_agent_chart_test //:remediation_orchestrator_relay_agent_chart_helm3_test` |
| The PostgreSQL readiness probe or its packaging | [Application probe tests](#application-probe-tests), from the application source root |
| `scripts/nro_helm/gates.py`, or hooks and `needs:` in `helmfile/helmfile.yaml.gotmpl` | `bazel test //:readiness_gates_test` |
| The Helmfile, its state, values templates or the lock | `bazel test //:validate_test` |
| A tool version or `tests/nrotest/` | `bazel test //...`, since most suites depend on them |
| Artifact rules or chart artifact targets | `bazel test //bazel/private:chart_test //bazel/tests:artifacts_test //bazel/tests:publish_test` |
| `bazel/private/launchers.bzl`, `bazel/private/attest.py`, `bazel/private/publish.py`, or a signing or publish target | `bazel test //bazel/tests:publish_test` |

The artifact rule files are:

- `bazel/defs.bzl`, `bazel/BUILD.bazel` and `bazel/oci_spec.py`
- `bazel/private/BUILD.bazel` and `bazel/private/*.bzl`
- `bazel/private/chart.*` and `bazel/private/oci.*`
- `bazel/tests/fixtures.bzl`, `bazel/tests/image_fixture.py` and `bazel/tests/support.py`

After an artifact rule change, also run `bazel build //:charts_with_image_bundle` from
the application source root. The module's tests do not build that bundle.

### Application probe tests

The PostgreSQL probe is implemented in the application image, not in `nro_helm`. From
the application source root, validate changes to `database-ready` with:

```sh
# Test the readiness probe and its command.
bazel test //internal/postgresready:postgresready_test //cmd/database-ready:database-ready_test
# Check that the image packages both executables.
bazel test //cmd/maestro:maestro_image_test
```

A module that depends on the application module uses the same labels with an
`@nv_maestro` prefix.

These tests cover pgx URI and keyword settings, authentication failures, bounded
connection/query attempts, and a real unmigrated PostgreSQL database with
`statement_timeout=60000`. The image test checks that both executables are packaged
and executable by non-root users, without requiring Docker. It is tagged `manual`
because it builds the complete application image. Run it explicitly with the command
above when you change the probe or its packaging. Rebuild the application image before
deploying a changed probe.

### Runtime image checks

Run the image check after changing `files/temporal-prerequisites.sh` or the admin-tools
image, and keep that image on the same Temporal release as the server. The check runs
the chart's Temporal script inside the image, as the Job's non-root user on a read-only
root filesystem, against a Temporal development server. It needs Docker and is not part
of `//...`. The image must meet the bootstrap chart's
[image contract](charts/remediation-orchestrator-bootstrap/README.md#images).

From the Helm module root:

```sh
# Check the script against the locked admin-tools image (needs python3).
sh charts/remediation-orchestrator-bootstrap/tests/image_smoke.sh
# Check it against another reference: a tag, a mirror or a digest.
IMAGE=registry.example.com/temporalio/admin-tools@sha256:<digest> \
  sh charts/remediation-orchestrator-bootstrap/tests/image_smoke.sh
```

Without `IMAGE`, the script reads `images.temporalAdminTools` from
`helmfile/locks/upstream.lock.json` with `python3`. It covers both modes, an unreachable
server, a missing namespace and attributes, and a search-attribute type conflict, which
must fail within 10 seconds and add no attributes. It prints one line per case and a
failure count, and exits non-zero when any case fails. Validate API-key and mTLS modes
against your own Temporal service.

Test the NRO application image separately against PostgreSQL. Cover these cases:

- authenticated `SELECT 1`
- bad credentials
- mounted TLS files, `sslrootcert=system` and `verify-full`
- retry deadlines and termination

A local kind deployment also exercises the managed PostgreSQL gate's non-TTY `psql -W`
password input and the full release ordering. Offline fakes do not establish those live
service contracts.

### Live check after a sync

After an authorized `sync`, select the cluster as described in
[Select the cluster](docs/configuration/environments.md#select-the-cluster). For the
local stack, that is `kind-remediation-orchestrator`. Before the live test, clear any
Helm context override or confirm that it selects the same cluster. Then check the
install in its namespace:

```sh
# Confirm that the current context is the deployment's cluster.
kubectl config current-context
# Run the chart's health test and print its output.
helm -n <namespace> test remediation-orchestrator --logs
```

The test Pod runs curl with `--fail-with-body` against the NRO Service's `/status` and
passes on a successful HTTP status. NRO answers 503 when its core PostgreSQL or Temporal
check is degraded, and its result can be up to ten seconds old.

## Reading failures

Each `validate.py` run writes its evidence, Helm's homes included, to a new directory
beneath `$STATE_DIR/helmfile-validation/runs/`. `STATE_DIR` defaults to `.state/` in the
checkout the suite runs from, which Git ignores. The suite prints
`Evidence: <directory>` to standard error before it runs checks. Under Bazel, the
directory is in the sandbox copy. After a failed `//:validate_test`, find it under
`validate-runs/` in
`bazel-testlogs/validate_test/test.outputs/outputs.zip`.

| Failure from | Where to look |
| --- | --- |
| The NRO chart suite | The unittest report names each failed test and its assertion; other test functions still run |
| The bootstrap chart suite | Each `test_*` reports `ok`, `FAIL` or `ERROR`, followed by details for failures |
| Any `validate.py` check | The run prints its evidence directory, `<run>` in this table, before the checks |
| Helmfile build or dependency graph | Errors appear in the terminal |
| Helmfile render | `<run>/<env>.render.log`; the rendered output is in `<run>/<env>.manifests.yaml` |
| Fail-closed checks | `<run>/missing-*.log`, and `<run>/<case>.log` for each rejected state. The Helmfile validation suite's chart-auth cases are in `auth-*.log`. Rejection failures include the captured output |
| Passthrough and `upstreamImages` checks | `<run>/pt-*` |
| Backing service mode checks | The terminal names the failed assertion; overlays, builds, renders and negative logs are `<run>/ds-*` |
| The lock | The validation suite names the chart and version with a mismatched checksum, or the pinned archives that are missing |
| Readiness gates | The terminal names the failed assertion and includes fixture logs for some failures |

[Validation messages](docs/operations/troubleshooting.md#validation-messages) explains
each message from Helmfile or the NRO chart.

## Maintain the suites and pins

### Test layout for contributors

The chart and Helmfile suites run through `tests/bazel_test.py`. They copy `helmfile/`,
`charts/`, `scripts/`, `tests/nrotest/` and the suite scripts in `tests/` into their
sandboxes and put the pinned tools first on `PATH`. They share these helpers in
`tests/nrotest/`:

| File | Provides |
| --- | --- |
| `helpers.py`, `chart.py` | Process assertions and parsed Helm manifests. yq remains the YAML oracle |
| `cache.py` | The pinned chart cache |
| `validation_helpers.py` | `Stack`, one Helmfile validation run: its evidence directory, Helmfile and query helpers |
| `validation_state.py`, `validation_services.py`, `validation_images.py` | The `check_*` steps of `validate.py` |
| `cases_*.py` | Helmfile rejection and passthrough fixtures; a comment above each table gives its column order |
| `fake_cli.py` | Fake tools shared by the bootstrap and readiness suites |

NRO chart tests live in `charts/remediation-orchestrator/ci/chart_tests/`, and bootstrap
modules live in `charts/remediation-orchestrator-bootstrap/tests/`. Existing test names
stay selectable as command-line arguments to each entrypoint. Keep render names stable,
because evidence files are named after them and assertion tables look them up by name.
The header comment of the bootstrap Temporal script (`files/temporal-prerequisites.sh`)
records the image it is pinned to, how credentials travel and what the deadline bounds.
Keep it accurate when you change the script.

### Upgrade a pinned tool

A tool version appears in more than one place, so a bump changes each of these:

1. `bazel/tools.lock.json`: the URLs and sha256 values for every platform. The `helm`
   entry is the default Helm. The `helm3` entry is the Helm 3 that the `*_helm3_test`
   chart suites and `//bazel/tests:publish_test` use.
2. For the default Helm or Helmfile, the `tools` key of `helmfile/locks/upstream.lock.json`,
   which `//bazel/tests:lock_tools_test` keeps equal to the pinned binaries.
3. The [support matrix](docs/reference/tools.md#support-matrix) in Tools and compatibility.

Then run `bazel test //...`. In that run, `artifacts_test` runs the pinned Helm, yq
and ORAS. `publish_test` runs ORAS, Cosign, Helm and Helm 3. After a Helm, jq,
ORAS or Cosign bump, also rerun the commands in
[Build and consume artifacts](docs/operations/artifacts.md).

### Upgrade an upstream chart

`validate_test` renders the pinned upstream charts without a network.
`bazel/upstream_charts.bzl` downloads each archive named in
`helmfile/locks/upstream.lock.json` and checks its `sha256`. `validate.py` then serves the
archives to Helm from a content cache and an index that lists only the pinned versions.
A chart bump changes its `version`, `url` and `sha256` in the lock, the chart's link in
[Tune the charts through passthroughs](docs/configuration/environments.md#tune-the-charts-through-passthroughs),
and, for `cnpg/cloudnative-pg`, the Kubernetes floor in the
[support matrix](docs/reference/tools.md#support-matrix).

A `temporal/temporal` bump also needs a review of `helmfile/values/temporal.yaml.gotmpl`
and the protected paths in `helmfile/values/_passthrough.tpl`. Review them against the
new chart's `values.yaml` and templates, in particular `server-job.yaml` (the schema
hook), `serviceaccount.yaml`, `_helpers.tpl` (how each component resolves its account)
and `_deprecations.tpl`. Keep the lock's `temporalServer` and `temporalAdminTools` on the
same Temporal release, and run the [runtime image checks](#runtime-image-checks) when
they change. Then run `bazel test //:validate_test`.

A `temporal/temporal` bump also changes the chart version named in `DESIGN.md`,
`docs/configuration/environments.md`, `docs/configuration/services.md` and the
support matrix. A `temporalAdminTools` bump also changes the bootstrap chart's
`adminTools.image` digest and its tag comment in `values.yaml`. Update the version in
the bootstrap chart's README, in the header of `files/temporal-prerequisites.sh` and in
the fixtures under `charts/remediation-orchestrator-bootstrap/tests/`.

## CI

The `Helm Bazel test` job in `.github/workflows/helm.yml` installs a checksum-verified
Bazelisk, runs from `helm/` and passes the flags in `NRO_BAZEL_FLAGS`. They add
`--lockfile_mode=error` and switch off the build event service, remote cache and
remote execution. To run the same command from the Helm module root in Bash or zsh,
pass each flag explicitly:

```sh
bazel test \
  --lockfile_mode=error \
  --bes_backend= \
  --remote_cache= \
  --remote_upload_local_results=false \
  --remote_executor= \
  //...
```

With `--lockfile_mode=error`, the job fails when `MODULE.bazel.lock` is stale instead of
rewriting it. After a dependency change, include the updated lock in the reviewed
changes.

A failed job uploads its command output and Bazel test logs as an artifact kept for 14
days. Consumers own their runners, images, mirror configuration, credentials and
publication jobs outside the provider. The job needs no secrets. It runs on the
`linux-amd64-cpu16` runner label, which a fork must provide or replace.

## Limits

The cluster-free checks lint and render the tested configurations and verify selected
wiring. They do not prove that a real cluster accepts the manifests. The Python suites
render with Helm's default capabilities. For Helm 4.3.0 that is Kubernetes 1.37. The three
`*_helm3_test` targets run the NRO, bootstrap and Relay Agent chart suites unchanged with the pinned
Helm 3.19.4 and that version's own default, so `//...` and CI cover all three charts with
3.19.4 and 4.3.0 only. In CI, Helmfile renders, `validate_test` and the readiness gate
tests use Helm 4.3.0 with Helmfile 1.8.1 only. No CI test renders at the Kubernetes floors
in the [support matrix](docs/reference/tools.md#support-matrix), and there is no live
cluster compatibility matrix.

Image pulls, storage provisioning, the CloudNativePG operator and network policies need
a live install, so follow a change to those with an authorized `sync` and `helm test` on
the local kind cluster, or another authorized local cluster
([Quick start: Local K8s](docs/quick-start/local-k8s.md)). NRO module
settings, TLS handshakes, Gateway route acceptance and Agent connectivity need their own
runtime checks; neither rendering nor the `/status` test proves those integrations work.

## Next steps

- Look up a message from Helmfile or a chart:
  [Validation messages](docs/operations/troubleshooting.md#validation-messages).
- Add the module to your own Bazel module: [Bazel integration](BAZEL.md).
