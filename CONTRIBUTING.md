<a id="contributing-to-maestro"></a>

# Contributing to Remediation Orchestrator

We accept contributions. Everyone follows the same fork and pull request process,
including NVIDIA engineers.

All participants must follow the [Code of Conduct](CODE_OF_CONDUCT.md).

## Contribution scope

Bug fixes, documentation, tests, and improvements to the runtime and public
integrations are welcome. Small, self-contained fixes can go straight to a PR.

For a new module, API change, or other substantial work, open an issue and agree
on the scope with maintainers first. If an existing issue covers the work,
comment there with your proposed approach.

Keep deployment-specific scripts and private integrations in your own repository.
Do not include secrets, confidential information, or production data in code,
examples, logs, or discussions.

## Reporting bugs and proposing changes

Use [GitHub issues](https://github.com/dsx-ai-factory/remediation-orchestrator/issues)
for bugs and feature requests. Search existing issues first. Bug reports should
include reproduction steps, expected and actual behavior, and relevant details
from `./print_env.sh`. Review the output for sensitive information before posting.

For a feature request, explain the problem and who it affects. Include your
proposed approach and any compatibility or performance impact. Maintainers triage
issues based on impact and project scope.

Use [GitHub Discussions](https://github.com/dsx-ai-factory/remediation-orchestrator/discussions)
for usage questions.

### Issue triage and priority

[Maintainers](MAINTAINERS.md) own issue triage and prioritization. They consider
the impact on users, affected functionality, available workarounds, and fit with
the [project scope](GOVERNANCE.md#project-scope). Include those details in your
report so maintainers can assess its urgency. The `needs-triage` label marks an
issue awaiting review; it does not indicate a priority or delivery date.

Priority and scope decisions belong in the issue discussion so contributors can
understand the next step. To request reconsideration, comment on the existing
issue with new evidence of impact or a proposed approach. Maintainers can
reassess the issue as that information changes. An open issue is not a commitment
to a particular release; see the [decision process](GOVERNANCE.md#decision-making).

### Adding an integration

Start with the [module development guide](MODULE_DEVELOPMENT.md) and the
[example module](modules/example/module.go). Use this checklist when proposing
a new backend or extending an integration:

- Agree on the scope in an issue before starting substantial work. Keep
  deployment-specific policy in your own scripts and reusable integration logic
  in the module.
- Define and validate the module configuration. Document required services and
  credentials using placeholders in examples.
- Put external I/O in Temporal activities and expose workflow-safe Starlark
  functions through `scriptrt.Module`. Keep module constructors free of external
  I/O and goroutines.
- Register the constructor with `modules.RegisterConstruct` and ensure the
  module is linked into the binary. If it participates in onboarding, also call
  `modules.RegisterModuleDescriptor`, and put its form in a `ConfigDescriptor`
  method on the config, as [firebird does](modules/firebird/config.go). To
  generate that method instead, give the config a `//moduleforms:title`
  directive and run `bazel run //tools/moduleforms`, then
  `bazel run //tools/gazelle`.
- Add tests for configuration validation, successful operations, and failure
  handling. Update the module's documentation and examples, then run the
  relevant [tests and checks](#tests-and-checks).

## Development setup

Install Git and [Bazelisk](https://github.com/bazelbuild/bazelisk). Bazelisk uses
the pinned Bazel version, and Bazel downloads the build toolchains. The local
service stack also needs Docker with Compose and Buildx. See
[LOCAL_DEVELOPMENT.md](LOCAL_DEVELOPMENT.md) for setup and frontend tooling.

On macOS with Homebrew, install the command-line prerequisites and verify them:

```sh
brew install git bazelisk
git --version
bazelisk version
```

For Linux, use the Bazelisk installation instructions linked above. Docker is
needed for the local service stack and container-based integration tests; verify
that `docker compose version` and `docker buildx version` succeed before running
those examples.

Fork the repository into your GitHub account, then:

```sh
git clone https://github.com/YOUR_USERNAME/remediation-orchestrator.git
cd remediation-orchestrator
git remote add upstream https://github.com/dsx-ai-factory/remediation-orchestrator.git
git fetch upstream
git switch -c my-change upstream/main
bazelisk build //cmd/maestro
```

Create feature branches in your fork, even if you have upstream write access.
Upstream branches are reserved for maintained branches and automation.

### Tests and checks

Run tests for the code you changed:

```sh
# Example: Slurm module tests
bazelisk test //modules/slurm/...
```

For a broad change:

```sh
bazelisk build //...
bazelisk test //...
```

Root `//...` excludes the separate `helm/` module. Run Helm checks from that
directory using the [Helm validation guide](helm/VALIDATION.md).

Before pushing:

```sh
bazelisk run //tools/format

# After adding files or changing imports
bazelisk run //tools/gazelle

# For documentation changes
bazelisk build //docs:build
```

Some integration tests need Docker or external services. State which checks you
ran and which you could not run. GitHub CI runs on NVIDIA-managed runners through
`copy-pr-bot`, as described below. Contributors do not need runner credentials.

## Pull request process

1. Make the change on a branch in your fork. Keep unrelated work in separate PRs.
2. Run the relevant checks and update tests and documentation.
3. Sign and sign off your commits with `git commit -s -S`, then push to your fork.
4. Open a PR against `main`. Use a draft while the work is still in progress.

Commit messages and PR titles must follow
[Conventional Commits](https://www.conventionalcommits.org/en/v1.0.0/), for example
`fix: handle missing node metadata`.

### Pull-request CI

Dependency versions are currently frozen. CI checks dependency manifests,
lockfiles, and toolchain pins against
[`tools/dependency_freeze/baseline.json`](tools/dependency_freeze/baseline.json).
Run `python3 tools/dependency_freeze/dependency_freeze.py` before submitting a
change. The check rejects added, removed, or edited dependency inputs, including
manifest changes that leave versions unchanged. Changing the baseline requires
maintainer review of the freeze policy.

`copy-pr-bot` copies approved commits to `pull-request/<number>` in the upstream
repository. The push starts CI, and results appear on your original PR. Keep
pushing updates to your fork. Do not edit the bot's branch. The bot deletes its
branch when the PR closes or merges.

With the current [configuration](.github/copy-pr-bot.yaml), trusted users are
members of `dsx-ai-factory`. A trusted commit has a trusted author and a
GitHub-verified cryptographic signature.

| PR | How to run CI |
| --- | --- |
| Ready, with a trusted author and only trusted commits | Runs automatically. No initial reviewer is needed. |
| Draft, with only trusted commits | An organization member, including the author, can comment `/ok to test`. Marking the PR ready also starts CI. |
| Untrusted author or commits | A vetter reviews the changes and comments `/ok to test <full-head-SHA>`. Each update needs approval for its latest commit. |
| 250 or more commits | Requires vetting because the bot cannot verify the full commit list. |

A vetter is an eligible NVIDIA employee with repository write access or greater.
Use the full 40-character SHA of the latest commit when approving untrusted
changes. Approval to run CI is separate from approval to merge.

## Legal contribution requirement

Contributions use the [Apache-2.0](LICENSE) license. Third-party components keep
their own licenses. Every commit must include a DCO sign-off.

### Signing Off Your Work

We require that all contributors "sign-off" on their commits. This certifies that
the contribution is your original work, or you have rights to submit it under
the same license, or a compatible license.

Any contribution which contains commits that are not Signed-Off will not be accepted.
To sign off on a commit you simply use the --signoff (or -s) option when committing your changes:

```sh
git commit -s -m "Add cool feature."
```

This will append the following to your commit message:

```text
Signed-off-by: Your Name <your@email.com>
```

### Developer Certificate of Origin

By adding a `Signed-off-by` trailer, you certify the following
[Developer Certificate of Origin](https://developercertificate.org/):

```text
Developer Certificate of Origin
Version 1.1

Copyright (C) 2004, 2006 The Linux Foundation and its contributors.

Everyone is permitted to copy and distribute verbatim copies of this
license document, but changing it is not allowed.


Developer's Certificate of Origin 1.1

By making a contribution to this project, I certify that:

(a) The contribution was created in whole or in part by me and I
    have the right to submit it under the open source license
    indicated in the file; or

(b) The contribution is based upon previous work that, to the best
    of my knowledge, is covered under an appropriate open source
    license and I have the right under that license to submit that
    work with modifications, whether created in whole or in part
    by me, under the same open source license (unless I am
    permitted to submit under a different license), as indicated
    in the file; or

(c) The contribution was provided directly to me by some other
    person who certified (a), (b) or (c) and I have not modified
    it.

(d) I understand and agree that this project and the contribution
    are public and that a record of the contribution (including all
    personal information I submit with it, including my sign-off) is
    maintained indefinitely and may be redistributed consistent with
    this project or the open source license(s) involved.
```

Configure
[commit signing](https://docs.github.com/en/authentication/managing-commit-signature-verification)
so GitHub marks your commits as verified.

```sh
# Add the DCO sign-off (-s) and cryptographic signature (-S)
git commit -s -S

# Add both to the latest commit
git commit --amend -s -S --no-edit
```

After amending, update your fork branch. Fix any earlier commits missing
signatures or sign-offs before requesting review.

## Review process

[Maintainers](MAINTAINERS.md) and code owners review PRs. Address review comments and keep required
checks passing. A maintainer can merge through the merge queue once the PR has
the required approvals and checks. Authors do not approve their own changes.

If you are waiting for a review, comment on the PR to ask for an update. If you
are blocked or need more time, leave a short note so reviewers know where things
stand. Draft PRs are useful for work that is not ready for review.

## Governance and maintainer path

See [GOVERNANCE.md](GOVERNANCE.md) for project decisions, maintainer responsibilities,
and how to become a maintainer.

## AI-assisted contributions

You are responsible for everything you submit, including code and text produced
with AI. Read the diff, understand the code, and run the relevant tests. Proofread
PR descriptions and comments. Remove filler and treat the reviewer's time with
respect.

Do not submit AI-generated security policies, legal text, or license text.

## Security issues

Report vulnerabilities privately using [SECURITY.md](SECURITY.md). Do not put
them in a public issue or PR.
