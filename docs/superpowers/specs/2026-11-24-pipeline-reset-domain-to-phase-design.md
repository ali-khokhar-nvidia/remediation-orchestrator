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

- Resolve the pipeline name within the tenant to its script and entrypoint. Use the active script ID from `tenant_visible_scripts` to scope the registry lookup. Derive the phases and suites solely from registrations for that ID, pipeline name, and entrypoint. If the active version has no matching registration, or its registrations disagree on which phases or tests the reset would cover, fail before writing. Pin the resolved definition for this operation.
- Apply cutoffs for every targeted host and affected test, including suites with no history. Match the evidence keys the tick reads: dispatch suites include the suite name, while legacy tests use the script and workflow with an empty suite selector. Record the actor, domain, phase scope, affected hosts, and workflow reset time. Reconcile the stored node state and the evidence used by the tick so its next evaluation finds the earliest phase still owed. Treat the manual restart as a fresh attempt cycle for the affected phases. A remediation exit from before the reset cannot turn a new failure into an exhausted remediation retest. Preserve all earlier credit and scope all writes to this pipeline and tenant.
- Lock existing state rows for the selected hosts in the reset transaction. For a row at the target or a successor, set both `current_phase` and `next_step` to the target, set `current_phase_status` to `DISCOVERED`, clear the current test and orchestration references, and link the state to the reset transition. A host earlier in the chain keeps its state. Leave a missing row for normal discovery. Cutoffs apply to all selected hosts.
- Use one workflow timestamp for the entire atomic reset. Reuse the original timestamp and resolved targets on activity retry. A retry after commit must return the same logical outcome and preserve progress made since commit. The builder can choose the storage and concurrency mechanism and share lower-level helpers where their contracts fit.
- Proposed boundary: reset pipeline progress in the database. Keep physical placement under its existing owner. A host in a failure destination or graduation target may need an operator move before MNST can launch. Domain-wide threshold overrides remain in place since they may also apply to unselected peers.
- Apply the existing history cutoff to each event by its `occurred_at` timestamp. Events at or after the reset count, including a completion from a run already in flight. Planning and launch times do not affect eligibility.
- Return the pipeline name, domain, ordered phases reset, unique selected hostnames, and reset time only after commit. The result confirms the reset. Pipeline execution and dispatch happen on subsequent ticks.

## Acceptance checks

Drive the new Starlark call through the binding, store, and subsequent pipeline tick. Cover mixed prior progress in one hostlist, all targets without history, a repeated range, an unknown phase or host, and a mixed-domain selection. Assert the effective results and attempts for each host and suite, including an unselected peer. Exercise first and terminal phase cutoffs and a spec declared out of execution order.

Inject a failure partway through the database work and verify rollback. Retry a committed request after a new run starts. For a group run already in flight, verify that the selected host's events before the cutoff are excluded and events exactly at or after it count. Verify the unselected peer keeps its full history. Verify a manual reset after a remediation return starts a fresh failure-routing cycle. Verify the historical audit trail remains readable.

Register two script versions with different phase chains and verify the reset uses only the active version. A phase present only in the older version is unknown. If only the older version has registered a spec, the reset fails without writes. Check that conflicting definitions within the active version also fail before writing.
