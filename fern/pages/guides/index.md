---
title: Guides
---

Task-oriented walkthroughs for deploying Remediation Orchestrator, writing runbooks, adding
modules, and troubleshooting workflows.

## Available Guides

- [Deploy with Helm](../deployment/helm/index.md): deploy the application and its backing services on Kubernetes, starting with a local walkthrough on kind.
- [Remediation Orchestrator Deployment Checklist](./deployment-checklist.md): an alternative to
  Helm that stands up a provider-neutral instance with PostgreSQL, Temporal, migrations,
  runtime configuration, and Day 1 verification.
- [Your First Script](./first-scripts-checklist.md):
  smoke-test the script path, write a hello-world script, push it, and run it.
- [Writing Scripts](./script-development.md): Starlark script anatomy, docstrings, `register_workflow`, `load()`, return values, and best practices.
- [Deploying Scripts from CI](./deploying-scripts.md): set up a script repository whose GitLab CI validates, plans, and deploys tenant bundles with `maestroctl`.
- [Using the Remediation Orchestrator Agent](./agent.md): invoke bounded agentic loops from Starlark script workflows for diagnosis, remediation, validation, and routing.
- [Receiving External Events](./receiving-external-events.md): trigger a Remediation Orchestrator workflow from an external event (e.g. an Alertmanager alert or other monitoring source) through the script API instead of building your own webhook receiver. Covers the request payload, authentication, and idempotency, with a worked example.
- [Handling Files](./file-handling.md): pass `File` references through Starlark script workflows, use modules and objectstore APIs to download and upload files.
- [Managing Secrets](./secrets-management.md): keep credentials out of workflow history with `{env:...}` in config, `{secret:NAME}` in module inputs, and HTTP OAuth auth profiles.
