// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package pipeline

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.temporal.io/sdk/temporal"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
)

// registryFixture is one tenant in the file's shared database, so parallel
// tests stay isolated without a database each
type registryFixture struct {
	pool   *pgxpool.Pool
	tenant string
	ctx    context.Context
}

func newRegistryFixture(t *testing.T, pool *pgxpool.Pool) *registryFixture {
	t.Helper()
	tenant := uuid.NewString()
	return &registryFixture{pool: pool, tenant: tenant, ctx: tenantcontext.WithTenantUUIDInContext(t.Context(), tenant)}
}

// script stores a script version, the row a tick's spec is recorded under
func (f *registryFixture) script(t *testing.T, name string) uuid.UUID {
	t.Helper()
	rows, err := f.pool.Query(f.ctx, `
		INSERT INTO scripts (tenant_uuid, name, contents) VALUES (@tenant_uuid, @name, @contents) RETURNING id`,
		pgx.NamedArgs{"tenant_uuid": f.tenant, "name": name, "contents": "# " + uuid.NewString()})
	if err != nil {
		t.Fatal(err)
	}
	id, err := pgx.CollectExactlyOneRow(rows, pgx.RowTo[uuid.UUID])
	if err != nil {
		t.Fatal(err)
	}
	return id
}

// tick is one live tick's registration of a spec whose one knob is knob
func tick(t *testing.T, scriptID uuid.UUID, scope PipelineScope, name, knob string) RegisterPipelineArgs {
	t.Helper()
	encoded, err := EncodeSpec(map[string]any{"name": name, "knob": knob})
	if err != nil {
		t.Fatal(err)
	}
	return RegisterPipelineArgs{Scope: scope, ScriptID: scriptID, Name: name, Spec: encoded}
}

type registeredRow struct {
	Name      string    `db:"name"`
	UpdatedAt time.Time `db:"updated_at"`
}

func (f *registryFixture) pipeline(t *testing.T, scope PipelineScope) registeredRow {
	t.Helper()
	rows, err := f.pool.Query(f.ctx, `
		SELECT name, updated_at FROM screentest_pipelines
		WHERE tenant_uuid = @tenant_uuid AND script_name = @script_name AND entrypoint_name = @entrypoint_name`,
		pgx.NamedArgs{"tenant_uuid": f.tenant, "script_name": scope.ScriptName, "entrypoint_name": scope.EntrypointName})
	if err != nil {
		t.Fatal(err)
	}
	row, err := pgx.CollectExactlyOneRow(rows, pgx.RowToStructByName[registeredRow])
	if err != nil {
		t.Fatal(err)
	}
	return row
}

// specKnobs reads every recorded spec as script_id:knob
func (f *registryFixture) specKnobs(t *testing.T) []string {
	t.Helper()
	rows, err := f.pool.Query(f.ctx, `
		SELECT script_id::text || ':' || (spec ->> 'knob') FROM screentest_pipeline_specs
		WHERE tenant_uuid = @tenant_uuid ORDER BY 1`,
		pgx.NamedArgs{"tenant_uuid": f.tenant})
	if err != nil {
		t.Fatal(err)
	}
	knobs, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatal(err)
	}
	return knobs
}

func (f *registryFixture) register(t *testing.T, args RegisterPipelineArgs) {
	t.Helper()
	if err := RegisterPipeline(f.ctx, f.pool, args); err != nil {
		t.Fatal(err)
	}
}

var registryScope = PipelineScope{ScriptName: "a.star", EntrypointName: "run"}

// one database for the file, one tenant per test
func TestPipelineRegistry(t *testing.T) {
	t.Parallel()
	pool := dbtest.NewMaestroTestDB(t)
	for name, test := range map[string]func(*testing.T, *registryFixture){
		"first tick records both rows":                       testRegisterPipelineFirstTickRecordsBothRows,
		"unchanged retick is a no-op":                        testRegisterPipelineUnchangedRetickIsANoOp,
		"records each spec it ticks with":                    testRegisterPipelineRecordsEachSpecItTicksWith,
		"updates a renamed pipeline":                         testRegisterPipelineUpdatesARenamedPipeline,
		"refuses a name another pipeline holds":              testRegisterPipelineRefusesANameAnotherPipelineHolds,
		"retry succeeds once the holder renames":             testRegisterPipelineRetrySucceedsOnceTheHolderRenames,
		"refuses an empty name":                              testRegisterPipelineRefusesAnEmptyName,
		"fails on a database fault":                          testRegisterPipelineFailsOnADatabaseFault,
		"name index refuses a second pipeline":               testPipelineNameIndexRefusesASecondPipeline,
		"two tenants register one name independently":        testRegisterPipelineTwoTenantsRegisterOneNameIndependently,
		"spec phases read the active script's spec":          testSpecPhasesReadsTheActiveScriptsSpec,
		"failed registry read is not a validation error":     testFailedRegistryReadIsNotAValidationError,
		"threshold override phases come from the spec":       testThresholdOverridePhasesComeFromTheSpec,
		"threshold override dangles against the active spec": testThresholdOverrideDanglesAgainstTheActiveSpec,
	} {
		name, test := name, test
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			test(t, newRegistryFixture(t, pool))
		})
	}
}

func testRegisterPipelineFirstTickRecordsBothRows(t *testing.T, f *registryFixture) {
	script := f.script(t, registryScope.ScriptName)
	f.register(t, tick(t, script, registryScope, "nightly", "weekday"))
	if got := f.pipeline(t, registryScope); got.Name != "nightly" {
		t.Fatalf("pipeline = %+v, want nightly", got)
	}
	if knobs := f.specKnobs(t); !slices.Equal(knobs, []string{script.String() + ":weekday"}) {
		t.Fatalf("specs = %v, want the one spec under the running script", knobs)
	}
}

// every tick registers, so an unchanged one must write nothing
func testRegisterPipelineUnchangedRetickIsANoOp(t *testing.T, f *registryFixture) {
	script := f.script(t, registryScope.ScriptName)
	args := tick(t, script, registryScope, "nightly", "weekday")
	f.register(t, args)
	before, knobsBefore := f.pipeline(t, registryScope), f.specKnobs(t)
	f.register(t, args)
	after, knobsAfter := f.pipeline(t, registryScope), f.specKnobs(t)
	if !after.UpdatedAt.Equal(before.UpdatedAt) {
		t.Errorf("updated_at moved from %v to %v on an unchanged tick", before.UpdatedAt, after.UpdatedAt)
	}
	if !slices.Equal(knobsBefore, knobsAfter) {
		t.Errorf("specs changed on an unchanged tick: %v, then %v", knobsBefore, knobsAfter)
	}
}

// a changed spec is a new spec row, under the same script version or a new one
func testRegisterPipelineRecordsEachSpecItTicksWith(t *testing.T, f *registryFixture) {
	first := f.script(t, registryScope.ScriptName)
	second := f.script(t, registryScope.ScriptName)
	f.register(t, tick(t, first, registryScope, "nightly", "weekday"))
	f.register(t, tick(t, first, registryScope, "nightly", "weekend"))
	f.register(t, tick(t, second, registryScope, "nightly", "weekday"))
	want := []string{first.String() + ":weekday", first.String() + ":weekend", second.String() + ":weekday"}
	slices.Sort(want)
	if knobs := f.specKnobs(t); !slices.Equal(knobs, want) {
		t.Fatalf("specs = %v, want %v", knobs, want)
	}
}

// renaming a pipeline updates its one row
func testRegisterPipelineUpdatesARenamedPipeline(t *testing.T, f *registryFixture) {
	script := f.script(t, registryScope.ScriptName)
	f.register(t, tick(t, script, registryScope, "nightly", "x"))
	before := f.pipeline(t, registryScope)
	f.register(t, tick(t, script, registryScope, "daily", "x"))
	if got := f.pipeline(t, registryScope); got.Name != "daily" || !got.UpdatedAt.After(before.UpdatedAt) {
		t.Fatalf("pipeline = %+v, want it renamed daily with updated_at moved past %v", got, before.UpdatedAt)
	}
}

// evidence reads select by the name alone, so a second pipeline holding it
// would read the first one's runs as its own. The index refuses the write,
// and the refusal names the holder
func testRegisterPipelineRefusesANameAnotherPipelineHolds(t *testing.T, f *registryFixture) {
	holder := PipelineScope{ScriptName: "b.star", EntrypointName: "main"}
	f.register(t, tick(t, f.script(t, holder.ScriptName), holder, "nightly", "x"))
	claimant := tick(t, f.script(t, registryScope.ScriptName), registryScope, "nightly", "x")
	err := RegisterPipeline(f.ctx, f.pool, claimant)
	var taken *PipelineNameTakenError
	if !errors.As(err, &taken) {
		t.Fatalf("error = %v, want PipelineNameTakenError", err)
	}
	want := `pipeline a.star/run: pipeline name "nightly" is already registered by b.star/main; rename one`
	if err.Error() != want {
		t.Errorf("error = %q, want %q", err, want)
	}
	if knobs := f.specKnobs(t); len(knobs) != 1 {
		t.Errorf("specs = %v, want only the holder's", knobs)
	}

	// the activity fails the tick at once: retrying cannot free the name
	_, err = NewActivities(f.pool, nil, nil).RegisterPipeline(f.ctx, claimant)
	var appErr *temporal.ApplicationError
	if !errors.As(err, &appErr) || !appErr.NonRetryable() || !strings.Contains(err.Error(), "already registered by b.star/main") {
		t.Errorf("activity error = %v, want a non-retryable refusal naming the holder", err)
	}
}

// a refused registration leaves nothing behind, so the same call succeeds
// once the holder gives the name up
func testRegisterPipelineRetrySucceedsOnceTheHolderRenames(t *testing.T, f *registryFixture) {
	holder := PipelineScope{ScriptName: "b.star", EntrypointName: "main"}
	holderScript := f.script(t, holder.ScriptName)
	f.register(t, tick(t, holderScript, holder, "nightly", "x"))
	claimant := tick(t, f.script(t, registryScope.ScriptName), registryScope, "nightly", "x")
	var taken *PipelineNameTakenError
	if err := RegisterPipeline(f.ctx, f.pool, claimant); !errors.As(err, &taken) {
		t.Fatalf("error = %v, want PipelineNameTakenError", err)
	}
	f.register(t, tick(t, holderScript, holder, "weekly", "x"))
	f.register(t, claimant)
	if got := f.pipeline(t, registryScope); got.Name != "nightly" {
		t.Fatalf("pipeline = %+v, want the claimant holding nightly", got)
	}
}

// the function is exported, so a caller that never loaded a spec could pass
// no name; a nameless pipeline would tag its runs with nothing
func testRegisterPipelineRefusesAnEmptyName(t *testing.T, f *registryFixture) {
	err := RegisterPipeline(f.ctx, f.pool, tick(t, f.script(t, registryScope.ScriptName), registryScope, "", "x"))
	if err == nil || !strings.Contains(err.Error(), "no name") {
		t.Fatalf("error = %v, want the empty name refused", err)
	}
	if knobs := f.specKnobs(t); len(knobs) != 0 {
		t.Errorf("specs = %v, want nothing recorded", knobs)
	}
}

// a database fault fails the registration, and with it the tick
func testRegisterPipelineFailsOnADatabaseFault(t *testing.T, f *registryFixture) {
	unstored := uuid.New()
	err := RegisterPipeline(f.ctx, f.pool, tick(t, unstored, registryScope, "nightly", "x"))
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "23503" {
		t.Fatalf("error = %v, want the spec row's script foreign key refused", err)
	}
	// one transaction: the pipeline row went with the spec row
	rows, err := f.pool.Query(f.ctx, `SELECT count(*) FROM screentest_pipelines WHERE tenant_uuid = @tenant_uuid`,
		pgx.NamedArgs{"tenant_uuid": f.tenant})
	if err != nil {
		t.Fatal(err)
	}
	pipelines, err := pgx.CollectExactlyOneRow(rows, pgx.RowTo[int])
	if err != nil {
		t.Fatal(err)
	}
	if pipelines != 0 {
		t.Errorf("pipelines = %d, want the failed registration rolled back whole", pipelines)
	}
}

// the schema itself refuses a second pipeline by one name, whatever writes it
func testPipelineNameIndexRefusesASecondPipeline(t *testing.T, f *registryFixture) {
	insert := func(script string) error {
		_, err := f.pool.Exec(f.ctx, `
			INSERT INTO screentest_pipelines (tenant_uuid, script_name, entrypoint_name, name)
			VALUES (@tenant_uuid, @script_name, 'run', 'nightly')`,
			pgx.NamedArgs{"tenant_uuid": f.tenant, "script_name": script})
		return err
	}
	if err := insert("a.star"); err != nil {
		t.Fatal(err)
	}
	var pgErr *pgconn.PgError
	if err := insert("b.star"); !errors.As(err, &pgErr) || pgErr.ConstraintName != "uq_screentest_pipelines_name" {
		t.Fatalf("error = %v, want uq_screentest_pipelines_name to refuse it", err)
	}
}

// a name is unique within a tenant only: another tenant's pipeline of the
// same name is neither refused nor touched
func testRegisterPipelineTwoTenantsRegisterOneNameIndependently(t *testing.T, f *registryFixture) {
	other := newRegistryFixture(t, f.pool)
	f.register(t, tick(t, f.script(t, registryScope.ScriptName), registryScope, "nightly", "mine"))
	other.register(t, tick(t, other.script(t, registryScope.ScriptName), registryScope, "nightly", "theirs"))
	for _, fixture := range []*registryFixture{f, other} {
		if got := fixture.pipeline(t, registryScope); got.Name != "nightly" {
			t.Errorf("tenant %s pipeline = %+v, want nightly", fixture.tenant, got)
		}
	}
	if mine, theirs := f.specKnobs(t), other.specKnobs(t); len(mine) != 1 || !strings.HasSuffix(mine[0], ":mine") ||
		len(theirs) != 1 || !strings.HasSuffix(theirs[0], ":theirs") {
		t.Errorf("specs = %v and %v, want each tenant's own", mine, theirs)
	}
}

// activeTenant makes the fixture's tenant a live one, so its scripts show in
// the active-script view
func (f *registryFixture) activeTenant(t *testing.T) {
	t.Helper()
	if _, err := f.pool.Exec(f.ctx, `INSERT INTO tenants (uuid, id, status) VALUES (@tenant_uuid, @id, 'active')`,
		pgx.NamedArgs{"tenant_uuid": f.tenant, "id": "registry-" + f.tenant}); err != nil {
		t.Fatal(err)
	}
}

func (f *registryFixture) registerPhases(t *testing.T, scriptID uuid.UUID, phases []SpecPhase) {
	t.Helper()
	f.register(t, RegisterPipelineArgs{
		Scope: registryScope, ScriptID: scriptID, Name: "nightly",
		Spec: testSpec(t, "nightly", phases),
	})
}

func (f *registryFixture) specPhases(t *testing.T) []SpecPhase {
	t.Helper()
	phases, err := specPhases(f.ctx, f.pool, uuid.MustParse(f.tenant), registryScope)
	if err != nil {
		t.Fatal(err)
	}
	return phases
}

func (f *registryFixture) specRecordedAt(t *testing.T, scriptID uuid.UUID, at time.Time) {
	t.Helper()
	if _, err := f.pool.Exec(f.ctx, `
		UPDATE screentest_pipeline_specs SET created_at = @created_at
		WHERE tenant_uuid = @tenant_uuid AND script_id = @script_id`,
		pgx.NamedArgs{"created_at": at, "tenant_uuid": f.tenant, "script_id": scriptID}); err != nil {
		t.Fatal(err)
	}
}

// the active script's spec answers even when an older script ticked since;
// an active script that has not ticked yet leaves the newest spec answering
func testSpecPhasesReadsTheActiveScriptsSpec(t *testing.T, f *registryFixture) {
	f.activeTenant(t)
	older := f.script(t, registryScope.ScriptName)
	active := f.script(t, registryScope.ScriptName)
	activePhases := []SpecPhase{{Name: PhaseSNST, ScopeLevel: ScopeLevelDomain}}
	olderPhases := []SpecPhase{{Name: PhaseFastInRack, ScopeLevel: ScopeLevelRack}}
	f.registerPhases(t, active, activePhases)
	f.registerPhases(t, older, olderPhases)
	// the older script's spec is the newer record, so the fallback below
	// reads it by created_at rather than by insertion order
	recordedAt := time.Date(2026, 7, 10, 12, 0, 0, 0, time.UTC)
	f.specRecordedAt(t, active, recordedAt)
	f.specRecordedAt(t, older, recordedAt.Add(time.Hour))
	if got := f.specPhases(t); !slices.Equal(got, activePhases) {
		t.Fatalf("phases = %+v, want the active script's %+v", got, activePhases)
	}
	f.script(t, registryScope.ScriptName)
	if got := f.specPhases(t); !slices.Equal(got, olderPhases) {
		t.Fatalf("phases = %+v, want the newest spec's %+v while the active script has none", got, olderPhases)
	}
}

// a failed registry read is not the caller's mistake, so it must stay
// retryable rather than read as a validation refusal
func testFailedRegistryReadIsNotAValidationError(t *testing.T, f *registryFixture) {
	f.registerPhases(t, f.script(t, registryScope.ScriptName), []SpecPhase{{Name: PhaseSNST, ScopeLevel: ScopeLevelDomain}})
	_, err := CreatePipelineDomainThresholdOverride(f.ctx, &specReads{txBeginner: f.pool}, "operator@example.com", CreatePipelineDomainThresholdOverrideArgs{
		Scope: registryScope, DomainName: "dom1", Phases: []PhaseType{PhaseSNST}, MinNodes: 1, OverrideReason: "approved", CreatedAt: time.Now(),
	})
	if err == nil || IsPipelineDomainThresholdOverrideValidationError(err) || !strings.Contains(err.Error(), "simulated spec read failure") {
		t.Fatalf("error = %v, want the failed spec read unclassified", err)
	}
}

// any phase in the spec takes an override, filed at the spec's scope level;
// a phase outside it is refused naming the spec's phases
func testThresholdOverridePhasesComeFromTheSpec(t *testing.T, f *registryFixture) {
	f.registerPhases(t, f.script(t, registryScope.ScriptName), []SpecPhase{
		{Name: PhaseSNST, ScopeLevel: ScopeLevelDomain},
		{Name: PhaseFastInRack, ScopeLevel: ScopeLevelRack},
	})
	create := func(phases ...PhaseType) (*CreatePipelineDomainThresholdOverrideResult, error) {
		return CreatePipelineDomainThresholdOverride(f.ctx, f.pool, "operator@example.com", CreatePipelineDomainThresholdOverrideArgs{
			Scope: registryScope, DomainName: "dom1", Phases: phases, MinNodes: 1, OverrideReason: "approved", CreatedAt: time.Now(),
		})
	}
	created, err := create("snst", PhaseFastInRack)
	if err != nil {
		t.Fatal(err)
	}
	levels := map[PhaseType]ScopeLevel{}
	for _, override := range created.Overrides {
		if override.Dangling {
			t.Errorf("fresh override on %s is dangling", override.Phase)
		}
		levels[override.Phase] = override.ScopeLevel
	}
	if levels[PhaseSNST] != ScopeLevelDomain || levels[PhaseFastInRack] != ScopeLevelRack {
		t.Errorf("scope levels = %v, want SNST at the domain and FAST_IN_RACK at the rack", levels)
	}
	_, err = create(PhaseMNST)
	if !IsPipelineDomainThresholdOverrideValidationError(err) || !strings.Contains(err.Error(), "its phases: SNST, FAST_IN_RACK") {
		t.Errorf("error = %v, want MNST refused naming the spec's phases", err)
	}
}

// an override dangles once the spec the active script ticks with drops its
// phase or files it at another level
func testThresholdOverrideDanglesAgainstTheActiveSpec(t *testing.T, f *registryFixture) {
	f.activeTenant(t)
	f.registerPhases(t, f.script(t, registryScope.ScriptName), []SpecPhase{
		{Name: PhaseMNST, ScopeLevel: ScopeLevelDomain},
		{Name: PhaseFastInRack, ScopeLevel: ScopeLevelRack},
	})
	if _, err := CreatePipelineDomainThresholdOverride(f.ctx, f.pool, "operator@example.com", CreatePipelineDomainThresholdOverrideArgs{
		Scope: registryScope, DomainName: "dom1", Phases: []PhaseType{PhaseMNST, PhaseFastInRack}, MinNodes: 1, OverrideReason: "approved", CreatedAt: time.Now(),
	}); err != nil {
		t.Fatal(err)
	}
	f.registerPhases(t, f.script(t, registryScope.ScriptName), []SpecPhase{
		{Name: PhaseFastInRack, ScopeLevel: ScopeLevelDomain},
	})
	active, err := GetActivePipelineDomainThresholdOverrides(f.ctx, f.pool, GetActivePipelineDomainThresholdOverridesArgs{Scope: registryScope})
	if err != nil {
		t.Fatal(err)
	}
	if len(active.Overrides) != 2 {
		t.Fatalf("overrides = %+v, want both", active.Overrides)
	}
	for _, override := range active.Overrides {
		if !override.Dangling {
			t.Errorf("override on %s at %s is not dangling against the active spec", override.Phase, override.ScopeLevel)
		}
	}
}
