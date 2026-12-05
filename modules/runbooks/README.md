# Runbooks

Deprecated. Avoid new adoption. Read the [Fern module reference](https://github.com/dsx-ai-factory/remediation-orchestrator/blob/main/fern/pages/reference/starlark/catalog.mdx#runbooks) for prerequisites and deprecation guidance.

## Replay tests

The `*_replay_test.go` files in this directory include eleven optional history-based
suites for host recovery, validation, diagnostics and runner behavior. They are part
of `//modules/runbooks:runbooks_test` in the public checkout, or
`@nv_maestro//modules/runbooks:runbooks_test` from the primary monorepo root.
Each suite names its required `*_HISTORY_DIR` environment variables and skips when
they are unset. Histories are not distributed; supply matching fixtures and operator
configuration explicitly through Bazel `--test_env`. Host and validation suites
also require the expected-outcome files described in their source and have no
bundled recorder. The self-contained DCGM replay tests run without these external
histories.

## Recording histories

Three suites include opt-in recording:

| Suite and setup instructions | Recording flag |
| --- | --- |
| [Runner boundary](runner_boundary_replay_test.go) | `RUNNER_BOUNDARY_RECORD=1` |
| [Diagnostic boundary](diagnostic_boundary_replay_test.go) | `DIAGNOSTIC_BOUNDARY_RECORD=1` |
| [Legacy runner boundary](runner_boundary_legacy_replay_test.go) | `RUNNER_BOUNDARY_LEGACY_RECORD=1` |

These recorders use a local Temporal test server and fake activities; they do not
execute private tools. Follow the commands, configuration and producer
prerequisites in the linked test files. Legacy recording requires a producer
selecting the supported old version branches; setting a recording flag does not
select them.

These contributor harnesses do not generate fixtures for every suite. Use a fresh
output directory and retain the producer revision and settings. Recording current
code creates a new baseline; replaying a retained baseline tests compatibility
across revisions. Generated histories contain configuration and activity payloads
without redaction. Review them before sharing, and keep private configuration and
histories outside the public repository.

## Existing installation configuration

The public and private distributions share the cluster_config arguments, suite
selection, result envelopes and historical workflow behavior. Private executable
availability is independent of this module's build: Hobbits, wfrun, field diagnostic
binaries, diagnostic images and health-check scripts are not distributed here and
must be installed or supplied by the operator. Maestro does not reimplement them.

Configuration belongs under [modules.runbooks]. maestro_group defaults to
maestro-svc-users and can be set to the existing node-side group used for log and
runner directory creation. The BIOS POST query uses IPMI raw 0x30 0x9a. GPU reset
uses the historical ordered service list, including Fleet Intelligence and the
cluster manager; additional_services adds operator-specified services to that list.
Internal and public binaries use the same constructor and defaults.

These optional module fields fall back to the corresponding process environment
variable only when the TOML value is empty:

- healthcheck_script_path: RUNBOOKS_HEALTH_CHECK_SCRIPT_PATH
- wfrun_resource_base_url: RUNBOOKS_WFRUN_RESOURCE_BASE_URL
- gpu_field_diag_source: RUNBOOKS_GPU_FIELD_DIAG_SOURCE
- nvssvt_profile: RUNBOOKS_NVSSVT_PROFILE
- snst_prolog_script: RUNBOOKS_SNST_PROLOG_SCRIPT
- snst_llmb_nemotron_script: RUNBOOKS_SNST_LLMB_NEMOTRON_SCRIPT
- artifactory_registry_host: RUNBOOKS_ARTIFACTORY_REGISTRY_HOST
- artifactory_registry_login: RUNBOOKS_ARTIFACTORY_REGISTRY_LOGIN
- nvcr_registry_host: RUNBOOKS_NVCR_REGISTRY_HOST
- nvcr_registry_login: RUNBOOKS_NVCR_REGISTRY_LOGIN

Defaults are captured when the module is constructed. A per-call cluster_config
healthcheck_script_path or nvssvt_profile takes precedence over its module default.
Workers and replayers must receive the same stable operator defaults,
including when reconstructing old saved TOML that omitted those fields. The loader's
existing configuration/history boundary is retained; these runbooks add no new
per-operation configuration snapshot. Keep secrets as named secret references;
credential values are resolved at the activity boundary, not embedded in workflow
configuration. Each registry host gets a netrc line with its login and the
matching token secret (RUNBOOKS_ARTIFACTORY_TOKEN or RUNBOOKS_NVCR_TOKEN); an
empty host skips that line.

command, noderegistry and featureflags are required dependencies. Direct host/DCGM
and Hobbits paths require ssh; Hobbits uploads and publish_eud_results require
objectstore; diagnostic artifact uploads require filetransfer. Health checks require
the installed script. SNST and NVSSVT require their selected images, profiles and
runner configuration; Hobbits features additionally require the control node,
repository path and any reservation selected in cluster_config. MNST defaults are
under multinode_screen_test and require the configured orchestrator, images and
runtime mounts. A selected operation fails when its required inputs or dependencies
are unavailable; successful module construction alone does not validate the host.
