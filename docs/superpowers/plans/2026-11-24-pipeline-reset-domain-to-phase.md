# Pipeline reset to a phase implementation plan

> **For agentic workers:** Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task by task. Track progress using the checkboxes.

**Goal:** Let an operator restart selected hosts in one domain at a named phase of the active pipeline.

**Architecture:** A read activity resolves the active phase chain and its evidence keys. The workflow records that result and the resolved hosts, then schedules one write activity with one timestamp. PostgreSQL commits the test cutoffs, audit markers, and state rewind together.

**Tech stack:** Go, Starlark, Temporal, PostgreSQL, Bazel.

**Spec:** [Reset selected hosts to a pipeline phase](../specs/2026-11-24-pipeline-reset-domain-to-phase-design.md)

## Global constraints

- Use only the tenant-visible active script version. Follow passing edges from the named phase through the terminal phase.
- Select exact hosts in one domain. Missing history is valid. Keep placement and shared threshold overrides under existing ownership.
- Use event time. An event at or after the cutoff counts, including a completion from an earlier launch.
- Keep the existing reset APIs and historical audit data readable. Use the repository's Go, SQL, and touchless layer rules for implementation.

## Review focus

- A historical registration contains a phase absent from the active version (task 1).
- Two dispatch suites share a validator but only one belongs to the reset (tasks 1 and 2).
- An activity retries after the host records a newer transition (task 2).
- A previous remediation return could cause a fresh attempt cycle to park (task 3).
- A Slurm expression overlaps itself or selects hosts from different domains (task 4).

## Task 1. Resolve the active reset definition

**Files:** Registry lookup in `modules/screentest/pipeline/pipeline_registry.go`; phase and suite resolution in `modules/screentest/touchless/spec.go`; read activity in `modules/screentest/screentest_activities.go`. Extend `pipeline_registry_test.go` and `touchless/spec_test.go` in their respective packages.

- [ ] Write `TestActiveResetDefinition` and `TestResetPhasesFromSpec`. With declarations in reverse order, assert `phases("MNST") == [MNST, MRST]`. Exercise first and terminal phases, legacy suite definitions, shared-validator dispatch suites, a different tenant with the same name, and an active version with no registration. An older definition must never satisfy the lookup.
- [ ] Run `bazel test //modules/screentest/pipeline:pipeline_test //modules/screentest/touchless:touchless_test` and confirm the new cases fail before implementing the lookup.
- [ ] Define `pipeline.PhaseResetTests{Phase PhaseType, Tests []ResetTest}` and `pipeline.PhaseResetDefinition{Scope PipelineScope, Phases []PhaseResetTests}`. Join the named pipeline and its entrypoint to `tenant_visible_scripts` and to spec rows for that exact tenant and script ID. Match the spec's own pipeline name. Return all matching active definitions in one read.
- [ ] Implement `touchless.ResetPhasesFromSpec(raw map[string]any, target pipeline.PhaseType) ([]pipeline.PhaseResetTests, error)`. Share the platform-independent suite and phase parsing used by the tick. Walk passing edges and use the tick's suite selector, including the empty selector for legacy tests. Decode stored JSON with the numerical types expected by the parser. Compare candidates by ordered phases and normalized test identities within each phase. Accept differences in unrelated settings. Report an absent phase or incompatible candidates before scheduling a write.
- [ ] Expose a read activity in the screentest package returning the resolved definition. Keep touchless parsing above the pipeline store to preserve dependency direction. Run Gazelle for file or import changes, rerun both test targets, and commit the passing registry work.

## Task 2. Commit cutoffs and state in one transaction

**Files:** Add `modules/screentest/pipeline/reset_to_phase.go` and `reset_to_phase_test.go`. Extend `pipeline/store.go`, `pipeline/activities.go`, and add `schema/274_add_screentest_restart_phase.sql` (use the next free migration number at implementation time).

- [ ] Write `TestResetDomainToPhaseAtomic`. Seed earlier, target, later, and missing state rows plus an unselected peer. Assert the exact before/after state, including a target host with a passed suite. Check audit attribution, one marker per host, all test cutoffs at one timestamp, and unchanged threshold overrides. Force an error after an insert and assert that no writes survive.
- [ ] Run `bazel test //modules/screentest/pipeline:pipeline_test` and confirm the new tests expose the missing operation.
- [ ] Add nullable `restart_phase` to test cutoff rows to identify the pipeline phase each new cutoff clears. Existing rows retain their current semantics. Use the existing uniqueness key for retry-safe suite/test writes. Distinguish these records in transition-based reads in task 3.
- [ ] Implement `ResetDomainToPhase(ctx context.Context, db txBeginner, args ResetDomainToPhaseArgs) error`. Arguments carry the pinned definition, domain, sorted node IDs, hostname map, actor and reset time. Lock existing state rows in ID order. Insert every host/test cutoff without checking run history and one RESET transition per host naming the target. The existing marker key admits one marker per host and timestamp.
- [ ] For rows whose current phase belongs to the affected chain, set current phase and next step to the target, status to DISCOVERED, clear test and orchestration pointers, and point the row to its reset marker. Preserve absent and earlier rows. Use the marker's timestamp and transition ID ordering so an exact retry cannot rewind progress written later, including progress at the same timestamp. Verify a retry neither duplicates markers nor overwrites a new run.
- [ ] Expose the atomic store call through a typed pipeline activity. Surface invalid input as nonretryable and leave transient database failures retryable. Run Gazelle, the pipeline suite, and the schema checks for the migration. Commit the passing write path.

## Task 3. Make pipeline reads honor the phase boundary

**Files:** `modules/screentest/pipeline/store.go` and `store_test.go`, `modules/screentest/history/queries.go` and `queries_test.go`, and `modules/screentest/touchless/engine_walk_test.go`.

- [ ] Add regressions for a host with SNST and MRST passes before an MNST reset. Check suite status, attempt counts, participation and passed-phase reads. The next tick must find MNST owed with SNST complete. Check the selected host and an unselected peer on a shared run, including events immediately before, exactly at, and after reset.
- [ ] Exercise a manual reset after a remediation exit. An old route and retest mark must not exhaust the new failure cycle. Also exercise a normal remediation reset after a fresh route to preserve the existing return policy.
- [ ] Run `bazel test //modules/screentest/pipeline:pipeline_test //modules/screentest/history/... //modules/screentest/touchless:touchless_test` and inspect the failing assertions.
- [ ] In `GetNodeLastTransitions`, scope new cutoff rows to the transition's own phase, including the individual pass-verdict rows and filtered routing reads. Today's unconditional per-node MAX would hide earlier-phase credit. Preserve legacy row behavior. In `GetPipelineRetestMarks`, bound the retest and routing evidence by the newest applicable manual phase restart or pipeline-wide reset. Exclude the phase-restart marker itself from remediation retest credit.
- [ ] Verify existing suite and participation queries against the new rows, preserving the inclusive event-time boundary and isolation between dispatch suites. Change those queries only where the regressions demonstrate a gap. Rerun the same targets and commit.

## Task 4. Wire and exercise the operator call

**Files:** `modules/screentest/screentest.go`, `modules/screentest/screentest_reset_binding_test.go`, and `modules/screentest/touchless/README.md`.

- [ ] Extend the binding fixture with `pipeline_reset_domain_to_phase("my_pipeline", "d1r1T-[01-10],d1r1T-[16-18]", phase="MNST")`. Assert 13 unique hosts in the write activity. Verify overlapping ranges select each host once. Empty or malformed input, missing node IDs, absent topology locations, and a second domain must each produce zero calls to the write activity.
- [ ] Run `bazel test //modules/screentest:screentest_test` and confirm the binding cases fail.
- [ ] Register the binding and activities alongside existing resets. Validate provider availability, expand with the existing Slurm parser, deduplicate and sort hosts, check their batched topology locations, and use `resolveResetTargets` for stable IDs. Record the active definition as a read activity result. Pass it to the writer with the actor and one `workflow.Now(ctx)` timestamp. On success return `pipeline_name`, `domain_name`, `phases`, `reset_hostnames`, and `reset_at`.
- [ ] Add an operator example explaining the inclusive restart phase and event-time boundary. Exercise the normal binding-to-store path with a subsequent tick, including a host earlier than the target and one with no prior runs. Verify a database failure never returns success.
- [ ] Run Gazelle after file or import changes and the repo formatter as needed. Run `bazel test //modules/screentest/... //schema/...`, inspect generated changes, and commit only the feature files. Use signed, signed-off Conventional Commits throughout.
