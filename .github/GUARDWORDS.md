# Guardword checks

Once enabled, the required `Guardwords` check scans the complete candidate Git tree with a
private policy catalog. Modules absent from the catalog registry are public by default;
adding a public module requires no policy lock, snapshot, or approval update.
PRs that inherit their policy lock from shared default-branch
history use the controller revision's approved catalog. Explicit lock edits require
a matching private transition approval. Findings and scanner or policy failures block merging.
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

The private policy repository owns catalog review and publication. Its default
branch requires independent review of the latest changes. Its publisher workflow
creates immutable, parentless two-file snapshots and matching transition approvals.
Configure that publisher using its README; land the companion application controller
and `guardwords-refresh.yml` workflow before enabling publication.

1. Protect private `snapshots/**` and `approvals/**` against rewriting and deletion.
   Restrict their creation to the trusted publisher App and policy maintainers.
   Restrict updates, deletion and recreation of the application's `policy/approved`
   branch to those actors. Historical approvals cannot authorize a scan after that
   publication branch moves. Retain snapshots and approvals needed by retained
   commits and in-flight runs; there is no automatic pruning.
2. Keep the scanner App separate from the publisher App. The scanner needs policy
   Contents read and application Checks write. It mints separate repository-scoped
   installation tokens. The publisher needs policy Contents write and application
   Contents write, Pull requests write and Actions write. Authorize its
   `policy/guardwords/**` automation branches in the application's branch rules,
   preserving the fork requirement for contributor branches.
3. Store the scanner's `GUARDWORDS_APP_PRIVATE_KEY` in the `guardwords` environment
   and restrict it to the protected default branch. Store the publisher key only in
   the private repository's protected `guardwords-publisher` environment. PR validation
   must not receive publication credentials. Outside commits continue to require
   copy-pr-bot vetting for their exact current head before automatic scanning.
4. Configure the scanner variables below. `GUARDWORDS_APPROVAL_BOT_ID` and
   `GUARDWORDS_ENABLED` must be repository-level variables: the refresh job does
   not use the scanner environment. The other variables can be repository-level
   or scoped to the scanner environment.

   | Variable | Value |
   | --- | --- |
   | `GUARDWORDS_APP_ID` | Scanner App ID |
   | `GUARDWORDS_POLICY_REPOSITORY` | Private catalog as `owner/repository` |
   | `GUARDWORDS_APPROVAL_BOT_ID` | Repository-level numeric GitHub user ID of the approved copy-pr-bot installation |
   | `GUARDWORDS_POLICY_APPROVAL_BRANCH` | Maintainer-controlled publication branch; defaults to `policy/approved` |
   | `GUARDWORDS_ENABLED` | Repository-level variable: `true` enables request, controller and refresh workflows |

5. For a new installation, deploy with activation off, configure the Apps and seed
   the reviewed snapshot and lock before enabling `GUARDWORDS_ENABLED`. On the
   private repository, configure `GUARDWORDS_PUBLISHER_APP_ID`, its environment
   secret `GUARDWORDS_PUBLISHER_APP_PRIVATE_KEY`, and then enable
   `GUARDWORDS_PUBLISHING_ENABLED=true`. Existing installations keep enforcing the
   required scanner while the publisher is rolled out; disabling publication does
   not disable scanning.
6. Validate clean and synthetic-finding commits, approved fork PRs, native policy
   PRs and merge groups. Check new public modules without policy updates, inherited
   old locks, explicit rollback approval,
   unavailable catalogs and superseded publications. Then require the App-owned
   `Guardwords` check for PRs and merge groups. Keep `GUARDWORDS_ENABLED` on while
   that check is required. To disable scanning, remove the requirement first.

The application lock contains each file's SHA-256 hash and a combined `digest`.
The digest hashes sorted `<file-hash>  <filename>\n` records, with two spaces
between hash and filename and a final newline. Active policy uses
`refs/heads/snapshots/<digest>`; explicit transitions use their private approval ref.
Both paths verify the downloaded file hashes. The application receives hashes only,
never private catalog contents.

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

## Policy updates

The private catalog repository's `Guardwords policy` workflow replaces the
projection-era publisher. A catalog PR requires independent review. New public
modules need no catalog entry or publication. Changes to existing classifications,
disclosure rules and exceptions require private review; an application PR cannot
change the reviewed catalog.

On a reviewed private default-branch update, the publisher validates the catalog,
creates its immutable two-file snapshot and prepares a lock-only application PR.
It publishes the intended lock to the protected `policy/approved` branch and
creates the matching private approval before requesting the PR's scan:

```text
approvals/<application-owner>/<application-repository>/<baseline-digest>/<candidate-digest>/<publication-commit>
```

The application receives only the two file hashes and combined digest in
`.github/guardwords-policy.json`. Private catalog contents stay in the policy
repository. The generated PR follows normal application review and merge checks.
The private repository's README documents the publisher App and one-time setup.

Publication runs only from protected private `main` with separate, scoped App
tokens. Existing snapshots and approval refs are verified and reused; their
contents cannot be rewritten or deleted. Publication is serialized, and only
older publisher-owned lock PRs are closed when superseded. Ordinary contributor
PRs and their branches are not modified.

### Refreshing existing PRs

Merging a default-branch policy lock update starts `Refresh Guardwords policy`.
It finds each open PR's current scan request and revalidates the existing
copy-pr-bot approval and exact mirror SHA, or the current native branch SHA.
Request lookup filters by branch and commit and searches subsequent pages. If
the API's 1,000-result limit is reached without an approved request, the refresh
reports failure instead of silently skipping that PR.
Unapproved fork heads receive no private-policy scan. Each recheck uses the trusted
default-branch controller and reports on the original current PR commit.

Candidate checkout includes shared history. When its lock equals the lock at the
merge base with the trusted controller revision, the PR inherited that lock and
uses the current approved snapshot. Authors do not need to change hashes or
rebase merely to pick up an approved classification. An explicit lock edit,
including a rollback, continues to require the existing repository-, baseline-
and publication-specific approval. Invalid locks, symlinks, missing history and
unverifiable approvals fail closed.

The selected policy is verified before scanning. Checks record its digest without
exposing private findings. Before every attempt to report a clean result, including
reporting retries, the controller
confirms that the default-branch policy has not changed, and that any transition's
publication is still current. A superseded scan must be refreshed.

Maintainers can rerun `Refresh Guardwords policy` on `main` to recover interrupted
refreshes. Per-PR failures are reported without stopping later PRs; the batch
still fails if any refresh could not complete. This dispatch accepts no candidate
payload; every PR is selected from
GitHub metadata and its approved request run. The refresh workflow has no catalog
credentials. Application PR jobs never receive policy-write credentials.

### Explicit policy transitions

The snapshot is published first, and the approval is created only after the
intended lock is on `policy/approved`. The controller requires that branch's exact
current commit throughout a changed-policy scan. Historical approvals cannot
authorize a superseding publication. Keep `policy/approved` separate from `main`
and restrict it to trusted policy publishers and maintainers.

If the default-branch policy changes while an explicit lock update waits, the
publisher must authorize its transition from the new baseline. Code-only changes
on the default branch do not invalidate an approval. Merge groups are scanned as
complete combined commits under the same policy selection and approval rules.

Pulse secret-scan enforcement remains at `unverified`. Moving Pulse to `strict`
enforcement requires a hosted baseline review first; the guardword rollout
switches do not enable it.
