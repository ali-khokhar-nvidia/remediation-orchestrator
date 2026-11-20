# Guardword checks

Once enabled, the required `Guardwords` check scans the complete candidate Git tree with a
private policy catalog. Modules absent from the catalog registry are public by default;
adding a public module requires no policy lock, snapshot, or approval update.
Findings and scanner or policy failures block merging.
Outside contributions, native PR branches, and merge groups receive a generic
result. Default-branch audits and trusted contributor mirrors can include file
locations and severity, with source text and patterns withheld. The same scanner
is used by the local pre-commit hook.

The initial hosted catalog omits restricted-class rules and other explicitly
withheld rules. Private source checks before publication retain the full policy.
A passing hosted scan covers only the approved hosted catalog; expanding its
coverage requires a reviewed policy update.

Public scans apply policy exclusions within the source path namespace.
The scanner retains the reviewed lockfile, dependency, and vendor exclusions.
Public scans ignore inline `oss-allow` markers. Exceptions must be recorded in
the approved private policy; a pull request cannot waive its own findings.
The policy's `public_line_exceptions` maps severity to source-relative paths and
SHA-256 hashes of reviewed line contents without line terminators. An exception
requires the exact path, severity, and line hash; changing or copying that line
does not carry its approval. Hard guardwords and filename findings remain enforced.
It fails when input exceeds 16 MiB or 100,000 lines per blob, 256 MiB total,
50,000 files, or 10,000 findings. The scan step has an eight-minute deadline so failure reporting
can run before the controller's fifteen-minute job limit. If verification of an
identified request remains unavailable after retries, its check fails with a
generic report and the private catalog is not loaded. Runner loss or unavailable
check-reporting credentials can still prevent completion; rerun the trusted
controller for the candidate after restoring service.

## Local development

Install `pre-commit` and run `pre-commit install` in this checkout. NVIDIA developers
with catalog access should clone the private policy repository using authenticated
Git credentials, check out the approved `snapshots/<digest>` branch, and set `GUARDWORDS_POLICY_DIR`
to its absolute path. It must contain `guardwords.json` and `private-modules.json`.
Keep this checkout outside the application repository.

```sh
export GUARDWORDS_POLICY_DIR=/absolute/path/to/private-policy
pre-commit run guardwords
```

The hook reads complete changed blobs from the Git index. Unstaged edits cannot
hide staged findings. If the catalog is absent, the local hook prints a skip
notice so contributors without access can work. Malformed available policy fails
the hook. CI always requires the catalog. Public commits are visible before CI
completes; CI is a merge gate and local hooks provide earlier feedback.

The public scanner and controller regression tests use synthetic policy only:

```sh
bazel test //.github/guardwords:guardwords_git_test //.github/guardwords:guardwords_github_test
```

## Maintainer setup

1. Create a private GitHub policy repository with protected changes and reviewers.
   Keep it in the same organization as the application repository when using the
   existing publisher installation token, which covers one organization.
   The protected source publisher creates immutable `snapshots/<digest>` branches
   containing only `guardwords.json` and `private-modules.json`. Configure its
   `MAESTRO_GUARDWORDS_POLICY_REPOSITORY` and grant its publisher App Contents write
   access to the catalog. Protect `snapshots/**` and `approvals/**` against
   rewriting and deletion. Restrict creation to trusted policy publishers and
   maintainers; creating an approval authorizes a policy change.
   Historical approvals remain immutable but cannot authorize a new scan after
   their publication branch moves. Retain snapshots for retained application commits;
   there is no automatic pruning. Review rerun needs before cleanup.
   Review pre-existing catalog snapshots before granting runner access; reducing
   the current catalog does not remove entries from older snapshots.
   The projected `.github/guardwords-policy.json` contains each file's SHA-256 hash
   in `files` and a combined SHA-256 `digest` identifying the snapshot. The combined
   digest hashes sorted `<file-hash>  <filename>\n` records, with two spaces between
   the hash and filename and a final newline. Unchanged policies use
   `refs/heads/snapshots/<digest>`. Changed policies require a private transition
   approval as described below. Both paths verify the downloaded file hashes.
   Restrict updates, deletion, and recreation of the configured publication branch
   to trusted policy publishers and policy maintainers. Application contributors
   must not be able to reset it to an older approved commit.
2. Create a GitHub App installed on the application and policy repositories. Grant
   Contents read access for policy retrieval and Checks write access for application
   reporting. The controller mints separate repository-scoped installation tokens.
3. Create a `guardwords` GitHub environment. Store `GUARDWORDS_APP_PRIVATE_KEY` as
   an environment secret and restrict deployments to the protected default branch.
   This environment is used only by the trusted default-branch controller.
   Outside PR commits must first pass the existing copy-pr-bot approval flow.
   The controller verifies the approval bot ID and exact current mirrored SHA
   before accessing policy. Each new outside commit needs approval before copying;
   do not configure the bot to keep copying new outside commits without review.
4. Configure repository or environment variables:

   | Variable | Value |
   | --- | --- |
   | `GUARDWORDS_APP_ID` | App ID |
   | `GUARDWORDS_POLICY_REPOSITORY` | Private catalog as `owner/repository` |
   | `GUARDWORDS_APPROVAL_BOT_ID` | Numeric GitHub user ID of the approved copy-pr-bot installation |
   | `GUARDWORDS_POLICY_APPROVAL_BRANCH` | Maintainer-controlled publication branch; defaults to `policy/approved` |
   | `GUARDWORDS_ENABLED` | Repository-level variable: `true` enables both workflows; otherwise they remain disabled |

5. Deploy both workflows to the default branch with activation off. The source
   publisher defaults `MAESTRO_GUARDWORDS_ENABLED` to `0`, prints a warning, and
   skips catalog publication; ordinary application publishing continues. GitHub
   workflows stay disabled until the repository variable `GUARDWORDS_ENABLED`
   is `true`. Do not require `Guardwords` in this state. The source MR and
   projection scans remain active independently of these rollout switches.
6. Configure the catalog and both Apps, then set the protected source-publisher
   variable `MAESTRO_GUARDWORDS_ENABLED=1` and run publishing to seed the catalog.
   With this flag on, missing configuration or any catalog publication failure
   stops publication; the publisher never falls back to skipping. An approval
   failure after the application push leaves that candidate blocked until a successful retry.
7. Set the GitHub repository variable `GUARDWORDS_ENABLED=true`. Check the numeric
   `GUARDWORDS_APPROVAL_BOT_ID` against the actual bot before testing an approved
   mirror. An absent or incorrect ID rejects mirror requests before catalog access
   and is visible in the controller's request-validation step.
8. Validate known clean and synthetic-finding commits, a projection PR, an
   approved outside PR, and a merge group. Verify that a new public module passes
   without a policy update. Also test an unapproved policy rollback and stale
   queue requests. Verify exact candidate SHAs, generic outside/native/queue/manual
   reports, and failure behavior with an unavailable catalog or approval. Then
   require the App-owned `Guardwords` check for PRs and merge groups. Keep both switches on
   while the check is required. For rollback, remove the requirement first,
   disable the GitHub workflows, then disable catalog publication.

## Private maintainer triage

Manual dispatch always publishes a generic result, including when a maintainer
supplies an outside contributor's SHA. It does not provide a private report.
To inspect a finding, fetch that commit into a local application checkout and
check out the policy revision selected in the trusted controller run. If the candidate changes
the lock, use its approved transition rather than the default branch's older
snapshot. Run locally:

```sh
python3 -I .github/guardwords/guardwords_scan.py \
  --git-tree FULL_CANDIDATE_SHA --public-tree \
  --policy-dir "$GUARDWORDS_POLICY_DIR" --verbose
```

`--verbose` prints matching text and locations for local triage. It is rejected
when `CI` is set or JSON reporting is requested. Keep this output local; do not
publish it in checks, comments, or artifacts. The default scanner output remains
redacted.

## Trusted execution

The scanner does not run directly for fork PR events. Pushes to native repository
branches (including `oss/projection` and approved `pull-request/<number>` mirrors)
and merge groups run the unprivileged `Guardwords request` workflow. Its completion starts the controller
through `workflow_run`, using the default-branch workflow. The controller checks
request metadata through GitHub's API. Mirror requests must originate from the
configured bot and match both the live mirror branch and open PR head. Other
native branches must still point to the requested SHA. Queue requests must be
`merge_group` runs targeting the default branch and match the live queue ref.
Deleted or superseded requests are skipped without creating a check. Manual
dispatch is available to maintainers and always uses a generic report. Uploaded
request artifacts never authorize a scan.

The controller and scanner are checked out from the workflow's trusted revision.
The candidate is a separate checkout. Its lock is read from a regular Git blob at
the validated candidate SHA, so working-tree edits cannot change policy selection.
The scanner reads its Git blobs without importing code, following symlinks, or
running repository hooks or filters. Candidate scripts, Actions, and build tools
are never executed by the privileged job.

The App check starts before policy validation so catalog configuration failures
complete it with failure. Reporting retries transient API failures and retries
annotation rejection without annotations, preserving the scanner conclusion.
Failures before reporting credentials are available remain visible in Actions
and cannot produce a successful required check.

Reports attach to the exact PR head or merge-group SHA. The summary includes the
catalog snapshot and total finding count for trusted contributions; the first
50 locations are annotated. Outside contributions, native PR branches, merge
groups, and manual scans receive no locations, rule identifiers, or finding counts.
Queue reporting stays generic even when the group combines trusted and outside
contributions. Redaction alone cannot prevent catalog
probing: even pass/fail reveals information, so exact-commit approval is required.
Scanner exit codes are 0 for clean, 1 for findings, and 2 for infrastructure or
configuration errors. Only a complete clean scan produces a successful check.

## Policy updates and GitHub-only development

After activation during projection-based development, the protected publisher automatically
publishes the reviewed policy snapshot before the application tree. When its lock
differs from the current public default branch, it also creates a private ref:

```text
approvals/<application-owner>/<application-repository>/<baseline-digest>/<candidate-digest>/<publication-commit>
```

The snapshot is published first. The approval is created only after the application
push succeeds, and only when the live publication branch still points to that commit
and contains the expected lock. The ref contains exactly the candidate's two policy
files. The default-branch controller resolves the live publication branch and requires
an approval bound to that exact commit, repository, baseline, and candidate policy.
It verifies the downloaded file hashes and rechecks publication freshness before
reporting success. Failed pushes cannot create approvals, and abandoned or superseded
publications cannot authorize new scans. Thus a reviewed policy update and its new
lock can land together without executing the candidate's scanner or changing the controller first.

PR checks run on native branch pushes before queue admission. GitHub's
`merge_group` request then scans the complete combined queue commit and reports
`Guardwords` on that SHA using its approved policy. Queue changes that combine
different policy updates must produce one coherent approved lock. If the default
branch moves to a different policy while a PR waits, republish or obtain approval
from the new baseline before retrying; ordinary code-only base changes do not
invalidate an approval while its publication commit remains current.

The snapshot digest and file hashes travel together in the candidate lock.
Existing snapshot and approval refs are verified and reused, including when
another publisher creates a ref concurrently. Mismatched contents fail publication
without rewriting the ref. Superseded source publications do not create approvals.
Old snapshots and approvals remain stored, but a changed-policy scan must use the
current publication's approval. A publication failure stops the publisher. If a
request runs before its post-push approval exists, retry the controller after publication
completes. MR validation generates and checks the lock
without accessing or writing the private repository. The projection validates
that both scanner scripts and the lock survive generation unchanged.

After GitHub becomes the primary development repository, maintain the generic
scanner here and the catalog in the private GitHub repository. Reviewed catalog
changes update the snapshot digest and file hashes together in the application PR's
lock. A trusted publisher in the private catalog repository must create the snapshot
and approve its transition from the application default branch's current policy
after publishing the intended application lock to the protected `policy/approved`
branch. Keep this branch separate from `main` so a proposed lock can receive its
independent policy approval before the application PR merges.
Set `GUARDWORDS_POLICY_APPROVAL_BRANCH=policy/approved` when retiring projection;
the controller requires its current commit throughout the scan. Changing the branch
requires a trusted maintainer configuration change. Application PR workflows never receive policy-write
credentials. Retire the projection path
mapping and internal CI wrapper when the old source layout is retired.

Pulse secret-scan enforcement remains at `unverified`. Moving Pulse to `strict`
enforcement requires a hosted baseline review first; the guardword rollout
switches do not enable it.
