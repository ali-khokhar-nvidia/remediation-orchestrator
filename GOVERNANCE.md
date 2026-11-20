<a id="maestro-governance"></a>

# Remediation Orchestrator Governance

Remediation Orchestrator is an NVIDIA-led project licensed under
[Apache-2.0](LICENSE). This document describes the intended governance model for
public releases. Preparing an Apache-licensed source tree does not itself
announce public availability. Earlier private-preview releases retain the
evaluation terms shipped with them.

The project starts with a lightweight governance model suited to a small
maintainer group. The model can evolve as the contributor community grows, but
changes to it follow the same public decision process described below.

## Project scope

Remediation Orchestrator provides durable meta-orchestration for long-running automation. It
combines Temporal workflows with Starlark scripts and Go modules that integrate
external systems.

The project includes the generally useful runtime, APIs, modules, development
tools, and documentation needed to build and operate Remediation Orchestrator.
Deployment-specific configuration, confidential integrations, customer data,
and NVIDIA-internal workflows are outside the public project's scope.

This governance model covers decisions about the public project's technical
direction, contributions and reviews, project roles, releases, deprecation, and
retirement. It does not replace the private handling required for security,
legal, personnel, or embargoed matters.

## Principles

- **Public by default.** Technical decisions are proposed and recorded in a
  GitHub issue or pull request that the community can access.
- **Equal contribution standards.** Internal and external contributions follow
  the same documented review and merge requirements.
- **Actionable decisions.** A rejected proposal or pull request receives a
  public explanation specific enough for the contributor to respond.
- **Safety and confidentiality.** Security vulnerabilities, private data, legal
  reviews, and embargoed work use the private processes documented in
  `SECURITY.md`. Their public outcomes are recorded when disclosure is safe.
- **Low process overhead.** Governance should clarify decisions without making
  routine maintenance unnecessarily bureaucratic.

## Roles

### Contributor

Anyone who participates constructively is a contributor. Contributions include
code, documentation, issue reports, design feedback, testing, and community
support.

Contributor is an informal participation status. It requires no appointment or
formal exit process and grants no repository permissions.

### Reviewer

Reviewers are trusted contributors with demonstrated knowledge of part of the
project. They can review changes and help triage issues, but they do not have
merge or release authority unless they are also maintainers.

An active maintainer may nominate a contributor as a reviewer in a public
GitHub issue. The nomination describes the contributor's experience and the
area they would review, and is accepted through the consensus process below.
A reviewer may step down at any time. A reviewer who has not participated in
reviews, issues, or contributions for 90 days may have the role withdrawn by
maintainer consensus after a good-faith attempt to confirm whether they intend
to return. A former reviewer may return through the same nomination process.

### Maintainer

Maintainers are responsible for the health of the project. They:

- review and merge pull requests;
- triage issues and proposals;
- maintain one or more areas of the codebase;
- participate in project and release decisions;
- enforce the Code of Conduct; and
- protect the project's security, compliance, and supply-chain requirements.

Repository permissions are the authoritative record of who currently holds
maintainer authority. They must reflect governance decisions and be updated
promptly after role changes. Repository ownership rules route reviews but do
not by themselves grant maintainer authority.

### Project lead

The active maintainers designate one of their members as project lead through a
public GitHub issue using the decision process below. The designation is
recorded in that issue, and a later change is recorded in the issue proposing
it. The project lead coordinates the maintainer group and is the final
tie-breaker while Remediation Orchestrator remains NVIDIA-led. The project lead does not replace
normal maintainer review and must explain a tie-breaking decision publicly.

The project lead may step down at any time. Active maintainers may replace or
remove the project lead through the same public decision process. The project
lead does not break a tie concerning their own role; a tied proposal to replace
or remove the project lead does not pass. A project lead who ceases to be a
maintainer also ceases to be project lead.

NVIDIA retains final authority over decisions that require action by the
copyright or trademark owner, including license changes, trademark use, legal
and export-control obligations, security embargoes, project deprecation, and a
transfer to a foundation.

## Decision making

### Routine changes

Routine implementation and documentation decisions are made through pull
request review. A pull request may merge when it meets the requirements in
`CONTRIBUTING.md`, passes required checks, and has the required code owner
approval. Authors do not approve their own changes.

### Significant changes

Architecture changes, compatibility breaks, new subsystems, governance changes,
and other decisions with broad or lasting impact begin with a public proposal.
A proposal is opened as a
[GitHub issue](https://github.com/dsx-ai-factory/remediation-orchestrator/issues/new/choose) and should
describe:

1. the problem and proposed outcome;
2. the alternatives considered;
3. compatibility, security, and operational impact; and
4. a migration or rollback plan when applicable.

Maintainers allow at least five business days for comment before deciding a
non-urgent proposal. Longer review periods are appropriate for changes that are
difficult to reverse.

### Consensus, voting, and ties

Maintainers seek lazy consensus. A proposal is accepted when no active
maintainer raises a blocking objection during its review period. A block must
include a concrete rationale and, when practical, a path to resolution.

If the objection cannot be resolved, active maintainers decide by simple
majority. More than half of the active maintainers must participate for the vote
to have quorum. Each maintainer has one vote. A tie is decided by the project
lead, who records the decision and rationale in the public proposal.

Urgent security or operational work may proceed before the normal review period
when delay would materially increase risk. The maintainer taking action records
what happened and why as soon as it is safe to do so.

### Decision records

For a routine change, the pull request discussion and its merged or closed state
are the decision record. For a significant change, the originating GitHub issue
is the canonical decision record. Before closing it, a maintainer records the
outcome and rationale and links any implementing pull requests. Decisions that
must initially remain private are recorded publicly when disclosure is safe.

## Becoming a maintainer

Maintainer status is based on sustained contribution and judgment, not NVIDIA
employment. A candidate should normally have:

- at least three months of sustained, high-quality participation;
- demonstrated knowledge of the area they would maintain;
- a record of constructive reviews and community interaction; and
- willingness and available time to perform maintainer responsibilities.

An active maintainer nominates the candidate in a public GitHub issue. The
nomination describes the candidate's contributions and proposed ownership area.
The nomination is accepted when no active maintainer raises a blocking
objection within five business days. The outcome is recorded in the nomination
issue, and repository permissions and ownership rules are updated in the same
change or immediately after it.

## Stepping down, inactivity, and removal

A maintainer may step down at any time and may be recognized as an emeritus
maintainer. Emeritus maintainers retain project credit but no merge, release, or
voting authority. They may return to active status through the maintainer
nomination process.

A maintainer who has not participated in project decisions, reviews, issues, or
releases for 90 days may be moved to emeritus status by maintainer consensus.
Before doing so, the project will make a good-faith private attempt to confirm
whether the maintainer intends to return.

A maintainer may be removed for a serious Code of Conduct violation, a security
breach, or a sustained failure to meet maintainer responsibilities. Removal for
cause requires a two-thirds vote of active maintainers, excluding the subject
of the vote. Repository access may be suspended immediately when necessary to
protect contributors, users, or the project while review is underway.

## Code of Conduct

All project spaces are governed by `CODE_OF_CONDUCT.md`. Reports follow the
private contact and enforcement process documented there. The subject of a
report does not participate in deciding its outcome.

## Releases

Remediation Orchestrator follows [Semantic Versioning](https://semver.org/). While the project is
active, maintainers target at least one scheduled minor release per quarter.
Patch releases may ship as needed for bug fixes, and security releases ship as
soon as coordinated disclosure and validation allow. The quarterly cadence is
a planning target, not a support or delivery SLA.

The `main` branch is kept releasable. Releases are produced from reviewed commits
by the project's release automation, not from an individual maintainer's local
workspace. Each release includes human-readable notes, identifies breaking
changes, and provides migration guidance when behavior or public interfaces are
not backward compatible.

A maintainer acts as release manager for each release. The release manager
coordinates scope, verifies required checks and approvals, and publishes the
release. A release manager does not bypass the normal review requirements for
their own changes.

## Deprecation and project retirement

Deprecated modules explain why they are deprecated and whether removal is
scheduled. Document any available replacements. Deprecated public interfaces
receive migration guidance. State the removal release before removing a public
interface. When practical, removal waits for the next major version.

If the project itself is retired, maintainers announce the intent publicly at
least 90 days before archival, document the reason and recommended alternatives,
and invite proposals for continued stewardship. The repository is archived
rather than deleted so existing links, forks, and history remain available.
NVIDIA retains final authority over project retirement while it owns the
project.

## Changing this document

Changes to governance use the significant-change process. A governance change
must be proposed in a public GitHub issue, remain open for comment for at least
five business days, and be approved by maintainer consensus or the voting
process above.

## References

This model is intentionally sized for the project's current maintainer
community and draws on these public standards:

- [CNCF project governance
  template](https://github.com/cncf/project-template/blob/main/GOVERNANCE.md)
- [Semantic Versioning 2.0.0](https://semver.org/)
