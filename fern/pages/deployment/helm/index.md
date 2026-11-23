---
title: Helm overview
---

NVIDIA Remediation Orchestrator (NRO) runs datacenter workflows, such as diagnostics and
break/fix remediation. Workflows are scripts written in Starlark, a small dialect of
Python. Temporal provides durable execution, so workflows can wait for external systems
or people and recover after a service restart.
NRO also serves a web UI and API for its workflows.

Deploy NRO on Kubernetes from this `helm/` directory. A chart is a Helm package of
Kubernetes resources, and each installed chart is a release. Helmfile installs the
stack's releases in order. It installs PostgreSQL, Temporal and telemetry first, from
pinned upstream charts. It then installs the bootstrap and NRO charts from this
checkout. Bootstrap Jobs prepare the NRO database schema and Temporal before Helmfile
installs or upgrades NRO.

You can also install the local charts with plain Helm. The independent
[Relay Agent chart](reference/relay-agent-chart.md) runs the
Agent in a data-hall cluster; Helmfile does not install it with the server stack.
The Bazel module `nro_helm` runs cluster-free tests and builds chart packages and OCI bundles.

The `0.1.0` NRO chart is experimental. The stack has no production profile, and
[Known limits](https://github.com/dsx-ai-factory/remediation-orchestrator/blob/main/helm/DESIGN.md#known-limits) lists what stays your responsibility.

## Get the checkout

One checkout of the public repository holds both the application source and this Helm
module:

```sh
# Clone the public repository.
git clone https://github.com/dsx-ai-factory/remediation-orchestrator.git
# Enter the Helm module root, where the deployment commands run.
cd remediation-orchestrator/helm
```

The clone root is the application source root, the directory that contains
`cmd/maestro/`. Image builds run there. Run deployment commands from its `helm/`
directory, the Helm module root, using `helmfile -f ./helmfile <args>`. The guides name
the directory each command runs in.

A copy of the Helm module obtained on its own, such as a
[Bazel module](https://github.com/dsx-ai-factory/remediation-orchestrator/blob/main/helm/BAZEL.md#add-the-module) dependency, contains no application source, so
you cannot build the NRO image from it. Use a compatible image you already have, or build
one from a separate application source checkout
([Build and publish images](../images.md)).

## Install the stack

Choose where to run NRO. Each quick start covers the whole installation: preparing the
image, installing the stack and checking the result. The local guide ends at a working
web UI, and the shared guide also verifies sign-in:

| Where | Guide |
| --- | --- |
| A disposable cluster on your machine, with no login | [Quick start: Local K8s](quick-start/local-k8s.md): commands for kind, plus instructions for k3d, minikube or another local cluster with an explicit context |
| An existing cluster other people use, with authentication and a public URL | [Quick start: Shared K8s](quick-start/shared-k8s.md): uses an existing Dex, ingress controller and registry |

## Example environments

Every Helmfile command selects an environment with `-e`. The module supplies two
examples. `local` installs an unauthenticated stack pinned to the local kind cluster.
`dev` installs an authenticated stack on your current cluster, configured by your own
state file.

Neither name is required for your own installations. Reuse `dev` with another state
file, or declare an environment of your own
([Environments and state](configuration/environments.md)).

## Already installed?

| Task | Guide |
| --- | --- |
| Change authentication, backing services or chart values | [Authentication and access](configuration/access.md), [Databases, Temporal, and telemetry](configuration/services.md), [Environments and state](configuration/environments.md) |
| Rebuild, upgrade, deploy scripts or remove a deployment | [Update and remove deployments](operations/maintenance.md) |
| Build, copy, publish, sign or verify chart packages and OCI bundles | [Build and consume artifacts](https://github.com/dsx-ai-factory/remediation-orchestrator/blob/main/helm/docs/operations/artifacts.md) |
| Diagnose a failure or a validation message | [Troubleshooting](operations/troubleshooting.md) |

## Reference

- [Tools and compatibility](https://github.com/dsx-ai-factory/remediation-orchestrator/blob/main/helm/docs/reference/tools.md): prerequisites, tool
  installation and the support matrix.
- [Stack reference](reference/stack.md): releases, wiring, glossary and
  layout.
- [Design](https://github.com/dsx-ai-factory/remediation-orchestrator/blob/main/helm/DESIGN.md): the release graph and design decisions, with known limits.
- [Application chart](reference/application-chart.md) and
  [bootstrap chart](reference/bootstrap-chart.md): plain-Helm
  usage of each server chart. The [Relay Agent chart](reference/relay-agent-chart.md)
  describes the separate Agent image and certificate prerequisites.
- [Bazel integration](https://github.com/dsx-ai-factory/remediation-orchestrator/blob/main/helm/BAZEL.md): how to add `nro_helm` to another Bazel module and use its
  targets and pinned tools, with a
  [consumer module example](https://github.com/dsx-ai-factory/remediation-orchestrator/blob/main/helm/examples/consumer-module/README.md).
- [Bazel artifact rules](https://github.com/dsx-ai-factory/remediation-orchestrator/blob/main/helm/docs/reference/bazel-rules.md): the rules for building your own
  artifacts.
- [Bundle and provenance formats](https://github.com/dsx-ai-factory/remediation-orchestrator/blob/main/helm/docs/reference/bundle-format.md): the OCI bundle layout
  and its provenance statement.
- [Bazel network use](https://github.com/dsx-ai-factory/remediation-orchestrator/blob/main/helm/docs/reference/bazel-network.md): what Bazel fetches and how to use
  a mirror.
- [Validation](https://github.com/dsx-ai-factory/remediation-orchestrator/blob/main/helm/VALIDATION.md): the cluster-free test suites.

An AI coding agent working in this checkout can load the
[NRO Helm skill](https://github.com/dsx-ai-factory/remediation-orchestrator/blob/main/helm/skills/nro-helm/SKILL.md). Its links resolve inside the checkout.
