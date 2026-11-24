# Reset selected hosts to a pipeline phase

Operators can restart part of a registered screen-test pipeline for an exact set of hosts within one topology domain.

```python
screentest.pipeline_reset_domain_to_phase(
    "my_pipeline",
    "d1r1T-[01-10],d1r1T-[16-18]",
    phase="MNST",
)
```

The arguments are `pipeline_name`, `nodes` (a Slurm hostlist), and `phase`. The phase names the **first phase to repeat**. Follow the spec's `on_pass.to` chain from that phase through the terminal phase. The graph determines execution order even when the phase list is declared in another order.

## Operator contract

For a pipeline that progresses from SNST to MNST to MRST, resetting to MNST makes prior MNST and MRST progress ineligible for the selected hosts. All suites and attempt counts in those phases start fresh. Historical runs remain available for audit. The ordinary pipeline tick still enforces placement, prerequisites, and group readiness when deciding whether to launch.

| Host before reset | Outcome |
| --- | --- |
| Still working on SNST | Keep SNST progress and finish SNST first. |
| Partway through MNST | Restart MNST, including previously passed suites. |
| At MRST or already through MRST | MNST is owed again. Preserve SNST credit. |
| No history | Succeed. The host follows the normal entry path. |

Expand the hostlist with the existing Slurm parser, collapse duplicates, and resolve every hostname to a stable node ID and a single common domain. Reject empty or malformed selections, unknown hosts, unresolved membership, mixed domains, and unknown pipelines or phases before applying any reset. Peers outside the selection keep their progress, including peers in the same rack or test group. Later ticks may dispatch peers together under the normal grouping rules.

## Approaches

**Chosen: one atomic reset.** Resolve one registered definition and apply the entire requested change in a single database transaction. The operator gets one outcome across every selected host and phase. This requires a dedicated store operation.

**Alternative: call the existing phase/test reset repeatedly.** This reuses more code, but each call commits independently, the history check can reject an unrun phase, and the current projection update only handles particular states at that phase. A failure partway through would leave a partially reset pipeline. Existing reset APIs retain their contracts. Their future deprecation is separate work.

## Implementation design

- Resolve the name within the caller's tenant to the pipeline's script and entrypoint. Registration stores raw specs per script version and digest. Pin the resolved definition for the operation. Proposed rule: start from the tenant-visible script version. Include versions serving this pipeline during a rollout or pinned for live execution. Require the applicable registered specs to agree on the phase chain and test identities for this reset. If the applicable versions cannot be established or a definition is absent or ambiguous, refuse before writing. Report the conflicting versions and phases so the operator can resolve them. First-insert timestamps do not identify which configuration is active.
- Apply cutoffs for every targeted host and affected test, including suites with no history. Match the evidence keys the tick reads: dispatch suites include the suite name, while legacy tests use the script and workflow with an empty suite selector. Record the actor, domain, phase scope, affected hosts, and workflow reset time. Reconcile the stored node state and the evidence used by the tick so its next evaluation finds the earliest phase still owed. Treat the manual restart as a fresh attempt cycle for the affected phases. A remediation exit from before the reset cannot turn a new failure into an exhausted remediation retest. Preserve all earlier credit and scope all writes to this pipeline and tenant.
- Serialize with concurrent transitions and prevent a tick using stale evidence from restoring pre-reset progress. Pin the operation identity, resolved targets, and cutoff on retry. A retry after commit must return the same logical outcome and preserve progress made since commit. The builder can choose the storage and concurrency mechanism and share lower-level helpers where their contracts fit.
- Proposed boundary: reset pipeline progress in the database. Keep physical placement under its existing owner. A host in a failure destination or graduation target may need an operator move before MNST can launch. Domain-wide threshold overrides remain in place since they may also apply to unselected peers.
- Proposed in-flight behavior: only runs planned against post-reset progress and launched after the reset count toward the affected phases for selected hosts. A delayed dispatch from a pre-reset plan cannot earn new credit. This prevents a completion from an earlier launch from immediately restoring cleared progress. This is stricter than today's single-test reset and needs an explicit acceptance case.
- Return the pipeline name, domain, ordered phases reset, unique selected hostnames, and reset time only after commit. The result confirms the reset. Pipeline execution and dispatch happen on subsequent ticks.

## Acceptance checks

Drive the new Starlark call through the binding, store, and subsequent pipeline tick. Cover mixed prior progress in one hostlist, all targets without history, a repeated range, an unknown phase or host, and a mixed-domain selection. Assert the effective results and attempts for each host and suite, including an unselected peer. Exercise first and terminal phase cutoffs and a spec declared out of execution order.

Inject a failure partway through the database work and verify rollback. Retry a committed request after a new run starts. Exercise a tick racing the reset and an old run completing after reset, including a group run shared with an unselected host. Verify a manual reset after a remediation return starts a fresh failure-routing cycle. Verify ambiguous registrations fail without writes and the historical audit trail remains readable.
