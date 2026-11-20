# Support for NVIDIA Remediation Orchestrator

NVIDIA Remediation Orchestrator (NRO) is Experimental and intended for
evaluation. Maintainers monitor the request routes below on a best-effort
basis.

## Supported versions and environments

- Supported versions or branches: Use the latest release candidate or a
  reviewed commit on `main`.
- Supported platforms and environments: the [prerequisites](README.md#prerequisites)
  for local development: Bazelisk, Docker with Compose and Buildx, and Git.
  Module prerequisites and lifecycles are listed in the [module catalog](MODULES.md).
- Out-of-scope configurations: Custom workflows, private integrations, and fork changes are operator-maintained. Some modules may require prerequisites that are not publicly available and that NRO itself does not provide, for example, an API key to a cloud service provider API. Reports of suspected upstream defects are welcome. Follow the links below for where to submit bugs.

## Request routes

- Reproducible bugs: [bug report](https://github.com/dsx-ai-factory/remediation-orchestrator/issues/new?template=bug_report.yml)
- Usage questions: [GitHub Discussions](https://github.com/dsx-ai-factory/remediation-orchestrator/discussions)
- Feature requests: [feature request](https://github.com/dsx-ai-factory/remediation-orchestrator/issues/new?template=feature_request.yml).
  Follow [CONTRIBUTING.md](CONTRIBUTING.md) before starting substantial work.
- NVIDIA product support: through your NVIDIA account team or an applicable
  NVIDIA support agreement.

## Security vulnerabilities

Do not report security vulnerabilities through public issues, discussions, or pull requests. Follow [SECURITY.md](SECURITY.md) to report them privately.
