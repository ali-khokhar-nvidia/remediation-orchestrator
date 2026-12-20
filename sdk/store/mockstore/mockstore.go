// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package mockstore

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"

	"github.com/google/uuid"
)

type mockTemporalRun struct {
	workflowID       string
	runID            string
	workflowType     string
	startedAt        time.Time
	parentWorkflowID *string
	parentRunID      *string
}

// mockCircuitBreakerState represents the runtime state of a circuit breaker in the mock store
type mockCircuitBreakerState struct {
	ScriptName   string
	WorkflowName string
	State        store.CircuitBreakerState
	Generation   int
	TrippedAt    *time.Time
	LastEventAt  *time.Time
	Threshold    int
	Count        int
	Interval     time.Duration
	AutoReset    bool
}

type MockStore struct {
	mu               *sync.RWMutex
	scriptGeneration int64
	// this is guaranteed to stay in creation order
	scriptNameToScripts   map[string][]*scriptrt.Script
	scriptIDToScript      map[uuid.UUID]*scriptrt.Script
	scriptIDToEntrypoints map[uuid.UUID][]*scriptrt.Entrypoint
	scriptIDToDeps        map[uuid.UUID][]scriptrt.DependencyEdge

	circuitBreakers      map[string]*mockCircuitBreakerState
	circuitBreakerEvents map[string][]time.Time

	// Track workflows separately from entrypoints
	workflows map[string]*store.Workflow

	// Feature flags
	featureFlags     map[string]bool
	featureFlagsData map[string]*store.FeatureFlag
	// Track workflow runs
	workflowRuns map[string]*store.WorkflowRun // key: workflowID+runID

	// Track REPL sessions
	replSessions map[string]*store.REPLSession // key: tenantUUID+workflowID+runID

	// Track temporal runs
	temporalRuns map[string]*mockTemporalRun // key: workflowID+runID

	// Blue-green deployment configuration
	versionConfigs map[uuid.UUID]*store.ScriptVersionConfig // key: script_id

	// Dependency health: key "dependency:cluster" -> isDown
	dependencyHealth map[string]bool
	// Counters for dependency health: key -> [failures, successes]
	dependencyCounters map[string][2]int
	// Track when is_down last changed: key -> timestamp
	dependencyLastChanged map[string]time.Time
}

type MockStoreData struct {
	Scripts         []scriptrt.Script
	CircuitBreakers []*mockCircuitBreakerState
}

func compositeKey(tenantUUID uuid.UUID, workflowID, runID string) string {
	return tenantUUID.String() + ":" + workflowID + ":" + runID
}

func featureFlagKey(tenantUUID uuid.UUID, flagName string) string {
	return tenantUUID.String() + ":" + flagName
}

// findWorkflowRun searches the workflowRuns map by (workflowID, runID).
// When tenantUUID is non-nil, only matches rows belonging to that tenant.
// When tenantUUID is nil, returns the first match for system-level lookups.
// Caller must hold ms.mu.
func (ms *MockStore) findWorkflowRun(workflowID, runID string, tenantUUID *uuid.UUID) *store.WorkflowRun {
	for _, run := range ms.workflowRuns {
		if run.WorkflowID == workflowID && run.RunID == runID {
			if tenantUUID != nil && run.TenantUUID != *tenantUUID {
				continue
			}
			return run
		}
	}
	return nil
}

func NewMockStore(data MockStoreData) *MockStore {
	ms := &MockStore{
		mu:                    &sync.RWMutex{},
		scriptNameToScripts:   make(map[string][]*scriptrt.Script),
		scriptIDToScript:      make(map[uuid.UUID]*scriptrt.Script),
		versionConfigs:        make(map[uuid.UUID]*store.ScriptVersionConfig),
		scriptIDToEntrypoints: make(map[uuid.UUID][]*scriptrt.Entrypoint),
		scriptIDToDeps:        make(map[uuid.UUID][]scriptrt.DependencyEdge),
		circuitBreakers:       make(map[string]*mockCircuitBreakerState),
		circuitBreakerEvents:  make(map[string][]time.Time),
		workflows:             make(map[string]*store.Workflow),
		featureFlags:          make(map[string]bool),
		featureFlagsData:      make(map[string]*store.FeatureFlag),
		workflowRuns:          make(map[string]*store.WorkflowRun),
		replSessions:          make(map[string]*store.REPLSession),
		temporalRuns:          make(map[string]*mockTemporalRun),
		dependencyHealth:      make(map[string]bool),
	}

	for _, script := range data.Scripts {
		ms.scriptNameToScripts[script.Name] = append(ms.scriptNameToScripts[script.Name], &script)
		ms.scriptIDToScript[script.ID] = &script
	}

	for _, cb := range data.CircuitBreakers {
		key := fmt.Sprintf("%s:%s", cb.ScriptName, cb.WorkflowName)
		ms.circuitBreakers[key] = cb
	}

	return ms
}

func (ms *MockStore) GetScript(ctx context.Context, id uuid.UUID) (*scriptrt.Script, error) {
	ms.mu.RLock()
	defer ms.mu.RUnlock()

	script, ok := ms.scriptIDToScript[id]
	if !ok || (script.ArchivedAt != nil && !script.ArchivedAt.IsZero()) {
		return nil, store.ErrRowNotFound
	}

	clone := *script
	return &clone, nil
}

func (ms *MockStore) GetAllScripts(ctx context.Context, scriptName string) ([]*scriptrt.Script, error) {
	ms.mu.RLock()
	defer ms.mu.RUnlock()

	scripts, ok := ms.scriptNameToScripts[scriptName]
	if !ok {
		return []*scriptrt.Script{}, nil
	}

	var activeScripts []*scriptrt.Script
	for _, s := range scripts {
		if s.ArchivedAt == nil || s.ArchivedAt.IsZero() {
			clone := *s
			clone.Contents = ""
			activeScripts = append(activeScripts, &clone)
		}
	}

	return activeScripts, nil
}

func (ms *MockStore) GetLatestVersionOfScript(ctx context.Context, scriptName string) (*scriptrt.Script, error) {
	ms.mu.RLock()
	defer ms.mu.RUnlock()
	return ms.getLatestVersionOfScriptLocked(scriptName)
}

// getLatestVersionOfScriptLocked is the lock-free implementation. Caller must hold mu.
func (ms *MockStore) getLatestVersionOfScriptLocked(scriptName string) (*scriptrt.Script, error) {
	scripts, ok := ms.scriptNameToScripts[scriptName]
	if !ok || len(scripts) == 0 {
		return nil, store.ErrRowNotFound
	}

	for i := range slices.Backward(scripts) {
		if scripts[i].ArchivedAt == nil || scripts[i].ArchivedAt.IsZero() {
			clone := *scripts[i]
			return &clone, nil
		}
	}
	return nil, store.ErrRowNotFound
}

func (ms *MockStore) GetAllScriptNames(ctx context.Context) ([]string, error) {
	ms.mu.RLock()
	defer ms.mu.RUnlock()

	namesMap := make(map[string]struct{})
	for name, scripts := range ms.scriptNameToScripts {
		for _, s := range scripts {
			if s.ArchivedAt == nil || s.ArchivedAt.IsZero() {
				namesMap[name] = struct{}{}
				break
			}
		}
	}

	names := make([]string, 0, len(namesMap))
	for name := range namesMap {
		names = append(names, name)
	}

	sort.Strings(names)
	return names, nil
}

func (ms *MockStore) AddNewScript(ctx context.Context, scriptName string, scriptContents string, createdBy string) (*scriptrt.Script, error) {
	newScript := scriptrt.Script{
		ID:             uuid.New(),
		CreatedAt:      time.Now(),
		Name:           scriptName,
		Contents:       scriptContents,
		ContentsSHA256: scriptrt.ContentsToHash(scriptContents),
		CreatedBy:      createdBy,
	}

	ms.mu.Lock()
	defer ms.mu.Unlock()

	ms.scriptNameToScripts[scriptName] = append(ms.scriptNameToScripts[scriptName], &newScript)
	ms.scriptGeneration++
	ms.scriptIDToScript[newScript.ID] = &newScript
	clone := newScript
	return &clone, nil
}

func (ms *MockStore) WriteScriptsAtomically(ctx context.Context, writes []store.ScriptWrite, createdBy string) ([]*scriptrt.Script, error) {
	if len(writes) == 0 {
		return []*scriptrt.Script{}, nil
	}

	ms.mu.Lock()
	scriptNameToScripts := cloneScriptNameToScripts(ms.scriptNameToScripts)
	scriptIDToScript := cloneScriptIDToScript(ms.scriptIDToScript)
	scriptIDToDeps := cloneScriptIDToDeps(ms.scriptIDToDeps)
	versionConfigs := cloneVersionConfigs(ms.versionConfigs)
	ms.mu.Unlock()

	applied := make([]*scriptrt.Script, 0, len(writes))
	batchIDs := make(map[string]uuid.UUID, len(writes))
	for _, write := range writes {
		script, err := ms.AddNewScript(ctx, write.ScriptName, write.ScriptContents, createdBy)
		if err != nil {
			ms.restoreScriptState(scriptNameToScripts, scriptIDToScript, scriptIDToDeps, versionConfigs)
			return nil, fmt.Errorf("script %q: failed to persist script: %w", write.ScriptName, err)
		}
		batchIDs[write.ScriptName] = script.ID

		edges := make([]scriptrt.DependencyEdge, len(write.DependencyEdges))
		for i, e := range write.DependencyEdges {
			edges[i] = e
			if edges[i].DependencyScriptID == uuid.Nil {
				id, ok := batchIDs[e.Name]
				if !ok {
					ms.restoreScriptState(scriptNameToScripts, scriptIDToScript, scriptIDToDeps, versionConfigs)
					return nil, fmt.Errorf("script %q: in-batch dependency %q has no resolved id", write.ScriptName, e.Name)
				}
				edges[i].DependencyScriptID = id
			}
		}

		if err := ms.InsertScriptDependencies(ctx, script.ID, edges, createdBy); err != nil {
			ms.restoreScriptState(scriptNameToScripts, scriptIDToScript, scriptIDToDeps, versionConfigs)
			return nil, fmt.Errorf("script %q: failed to persist dependencies: %w", write.ScriptName, err)
		}

		if write.LatestTrafficPercentage != nil {
			if err := ms.UpdateVersionTrafficPercentage(
				ctx,
				script.ID,
				store.ScriptVersionDesignationLatest,
				*write.LatestTrafficPercentage,
				createdBy,
			); err != nil {
				ms.restoreScriptState(scriptNameToScripts, scriptIDToScript, scriptIDToDeps, versionConfigs)
				return nil, fmt.Errorf("script %q: failed to update traffic percentage: %w", write.ScriptName, err)
			}
		}

		clone := *script
		applied = append(applied, &clone)
	}
	return applied, nil
}

func (ms *MockStore) restoreScriptState(
	scriptNameToScripts map[string][]*scriptrt.Script,
	scriptIDToScript map[uuid.UUID]*scriptrt.Script,
	scriptIDToDeps map[uuid.UUID][]scriptrt.DependencyEdge,
	versionConfigs map[uuid.UUID]*store.ScriptVersionConfig,
) {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	ms.scriptNameToScripts = scriptNameToScripts
	ms.scriptIDToScript = scriptIDToScript
	ms.scriptIDToDeps = scriptIDToDeps
	ms.versionConfigs = versionConfigs
}

func cloneScriptNameToScripts(in map[string][]*scriptrt.Script) map[string][]*scriptrt.Script {
	out := make(map[string][]*scriptrt.Script, len(in))
	for name, scripts := range in {
		clones := make([]*scriptrt.Script, 0, len(scripts))
		for _, script := range scripts {
			s := *script
			clones = append(clones, &s)
		}
		out[name] = clones
	}
	return out
}

func cloneScriptIDToScript(in map[uuid.UUID]*scriptrt.Script) map[uuid.UUID]*scriptrt.Script {
	out := make(map[uuid.UUID]*scriptrt.Script, len(in))
	for id, script := range in {
		s := *script
		out[id] = &s
	}
	return out
}

func cloneScriptIDToDeps(in map[uuid.UUID][]scriptrt.DependencyEdge) map[uuid.UUID][]scriptrt.DependencyEdge {
	out := make(map[uuid.UUID][]scriptrt.DependencyEdge, len(in))
	for id, deps := range in {
		c := append([]scriptrt.DependencyEdge(nil), deps...)
		out[id] = c
	}
	return out
}

func cloneVersionConfigs(in map[uuid.UUID]*store.ScriptVersionConfig) map[uuid.UUID]*store.ScriptVersionConfig {
	out := make(map[uuid.UUID]*store.ScriptVersionConfig, len(in))
	for id, cfg := range in {
		c := *cfg
		out[id] = &c
	}
	return out
}

func (ms *MockStore) InsertScriptDependencies(ctx context.Context, scriptID uuid.UUID, edges []scriptrt.DependencyEdge, createdBy string) error {
	ms.mu.Lock()
	defer ms.mu.Unlock()

	script, ok := ms.scriptIDToScript[scriptID]
	if !ok || (script.ArchivedAt != nil && !script.ArchivedAt.IsZero()) {
		return store.ErrRowNotFound
	}

	seen := make(map[string]struct{}, len(edges))
	var out []scriptrt.DependencyEdge
	for _, e := range edges {
		name := strings.TrimSpace(e.Name)
		if name == "" {
			continue
		}
		if _, ok := seen[name]; ok {
			continue
		}
		if e.DependencyScriptID == uuid.Nil {
			return fmt.Errorf("dependency %q for script %s has zero DependencyScriptID", name, scriptID)
		}
		depScript, ok := ms.scriptIDToScript[e.DependencyScriptID]
		if !ok || (depScript.ArchivedAt != nil && !depScript.ArchivedAt.IsZero()) {
			return fmt.Errorf("dependency %q for script %s does not match a visible script with id %s", name, scriptID, e.DependencyScriptID)
		}
		if depScript.Name != name {
			return fmt.Errorf("dependency %q for script %s points to script %q", name, scriptID, depScript.Name)
		}
		seen[name] = struct{}{}
		out = append(out, scriptrt.DependencyEdge{
			Name:               name,
			DependencyScriptID: e.DependencyScriptID,
			Resolution:         scriptrt.DependencyResolutionPinned,
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })

	// Match pgxstore behavior: empty input is a no-op (does not clear existing deps).
	if len(out) == 0 {
		return nil
	}

	ms.scriptIDToDeps[scriptID] = out
	return nil
}

func (ms *MockStore) GetScriptDependencies(ctx context.Context, scriptID uuid.UUID) ([]scriptrt.DependencyEdge, error) {
	ms.mu.RLock()
	defer ms.mu.RUnlock()

	script, ok := ms.scriptIDToScript[scriptID]
	if !ok || (script.ArchivedAt != nil && !script.ArchivedAt.IsZero()) {
		return nil, store.ErrRowNotFound
	}

	deps := ms.scriptIDToDeps[scriptID]
	out := make([]scriptrt.DependencyEdge, 0, len(deps))
	out = append(out, deps...)
	return out, nil
}

func (ms *MockStore) UpdateScriptTags(ctx context.Context, scriptID uuid.UUID, tags []string) error {
	ms.mu.Lock()
	defer ms.mu.Unlock()

	script, ok := ms.scriptIDToScript[scriptID]
	if !ok {
		return store.ErrRowNotFound
	}

	// Ensure tags is never nil - use empty array instead
	if tags == nil {
		tags = []string{}
	}

	script.Tags = tags
	return nil
}

func (ms *MockStore) ArchiveScriptsByName(ctx context.Context, scriptName string, archivedBy string) error {
	ms.mu.Lock()
	defer ms.mu.Unlock()

	scripts, found := ms.scriptNameToScripts[scriptName]
	if !found {
		return store.ErrRowNotFound
	}

	archivedAny := false
	now := time.Now()
	for _, script := range scripts {
		if script.ArchivedAt == nil || script.ArchivedAt.IsZero() {
			script.ArchivedAt = &now
			script.ArchivedBy = archivedBy
			archivedAny = true
		}
	}

	if !archivedAny {
		return store.ErrRowNotFound
	}
	ms.scriptGeneration++
	for _, script := range scripts {
		delete(ms.versionConfigs, script.ID)
	}

	// Also clean up associated workflows
	for key, workflow := range ms.workflows {
		if workflow.ScriptName == scriptName {
			delete(ms.workflows, key)
			// Also clean up any circuit breaker state for this workflow
			delete(ms.circuitBreakers, key)
			delete(ms.circuitBreakerEvents, key)
		}
	}

	return nil
}

func (ms *MockStore) GetScriptDeletionSummary(ctx context.Context, scriptName string) (*store.ScriptDeletionSummary, error) {
	ms.mu.RLock()
	defer ms.mu.RUnlock()

	if _, err := ms.getLatestVersionOfScriptLocked(scriptName); err != nil {
		return nil, err
	}

	summary := &store.ScriptDeletionSummary{
		Workflows: []store.ScriptDeletionWorkflow{},
	}
	for _, workflow := range ms.workflows {
		if workflow.ScriptName != scriptName {
			continue
		}
		summary.Workflows = append(summary.Workflows, store.ScriptDeletionWorkflow{
			WorkflowName: workflow.WorkflowName,
			Disabled:     workflow.DisabledAt != nil,
		})
	}
	sort.Slice(summary.Workflows, func(i, j int) bool {
		return summary.Workflows[i].WorkflowName < summary.Workflows[j].WorkflowName
	})

	return summary, nil
}

func (ms *MockStore) ScheduleEntrypoints(ctx context.Context, et scriptrt.EntrypointType) ([]*scriptrt.Entrypoint, int64, error) {
	ms.mu.RLock()
	defer ms.mu.RUnlock()
	return ms.latestEntrypoints(et), ms.scriptGeneration, nil
}

func (ms *MockStore) CheckScheduleCleanup(ctx context.Context, et scriptrt.EntrypointType, generation int64) error {
	ms.mu.RLock()
	defer ms.mu.RUnlock()
	if ms.scriptGeneration != generation {
		return fmt.Errorf("script generation changed from %d to %d", generation, ms.scriptGeneration)
	}
	return nil
}

func (ms *MockStore) GetLatestEntrypoints(ctx context.Context, entrypointType scriptrt.EntrypointType) ([]*scriptrt.Entrypoint, error) {
	ms.mu.RLock()
	defer ms.mu.RUnlock()
	return ms.latestEntrypoints(entrypointType), nil
}

func (ms *MockStore) latestEntrypoints(entrypointType scriptrt.EntrypointType) []*scriptrt.Entrypoint {
	// get all latest script IDs, excluding archived scripts
	scriptIDs := make([]uuid.UUID, 0)
	for _, scripts := range ms.scriptNameToScripts {
		// Find the latest non-archived script for this script name
		for i := range slices.Backward(scripts) {
			if scripts[i].ArchivedAt == nil || scripts[i].ArchivedAt.IsZero() {
				scriptIDs = append(scriptIDs, scripts[i].ID)
				break
			}
		}
	}

	// get all latest entrypoints matching the type
	entrypoints := make([]*scriptrt.Entrypoint, 0)
	for _, scriptID := range scriptIDs {
		entries, ok := ms.scriptIDToEntrypoints[scriptID]
		if !ok {
			continue
		}
		for _, e := range entries {
			if e.Type() == entrypointType {
				entrypoints = append(entrypoints, e)
			}
		}
	}

	return entrypoints
}

func (ms *MockStore) GetAllEntrypoints(ctx context.Context) ([]*store.Entrypoint, error) {
	ms.mu.RLock()
	defer ms.mu.RUnlock()

	var result []*store.Entrypoint
	seen := make(map[string]bool)

	for _, scripts := range ms.scriptNameToScripts {
		for i := range slices.Backward(scripts) {
			script := scripts[i]
			if (script.ArchivedAt != nil && !script.ArchivedAt.IsZero()) || seen[script.Name] {
				continue
			}
			seen[script.Name] = true

			if entrypoints, ok := ms.scriptIDToEntrypoints[script.ID]; ok {
				for _, e := range entrypoints {
					if e.Type() == scriptrt.EntrypointTypeHTTP {
						result = append(result, &store.Entrypoint{
							Name:   e.Name(),
							Type:   e.Type(),
							Script: script,
						})
					}
				}
			}
		}
	}

	return result, nil
}

func (ms *MockStore) GetEntrypoints(ctx context.Context, entrypointType scriptrt.EntrypointType) ([]*store.Entrypoint, error) {
	ms.mu.RLock()
	defer ms.mu.RUnlock()

	var result []*store.Entrypoint
	seen := make(map[string]bool)

	for _, scripts := range ms.scriptNameToScripts {
		for i := range slices.Backward(scripts) {
			script := scripts[i]
			if (script.ArchivedAt != nil && !script.ArchivedAt.IsZero()) || seen[script.Name] {
				continue
			}
			seen[script.Name] = true

			if entrypoints, ok := ms.scriptIDToEntrypoints[script.ID]; ok {
				for _, e := range entrypoints {
					if e.Type() == entrypointType {
						result = append(result, &store.Entrypoint{
							Name:   e.Name(),
							Type:   e.Type(),
							Script: script,
						})
					}
				}
			}
		}
	}
	return result, nil
}

func (ms *MockStore) GetEntrypointsByScriptID(ctx context.Context, scriptID uuid.UUID, entrypointType scriptrt.EntrypointType) ([]*store.Entrypoint, error) {
	ms.mu.RLock()
	defer ms.mu.RUnlock()

	script, ok := ms.scriptIDToScript[scriptID]
	if !ok || (script.ArchivedAt != nil && !script.ArchivedAt.IsZero()) {
		return []*store.Entrypoint{}, nil
	}

	result := []*store.Entrypoint{}

	if entrypoints, ok := ms.scriptIDToEntrypoints[scriptID]; ok {
		for _, e := range entrypoints {
			if e.Type() == entrypointType {
				result = append(result, &store.Entrypoint{
					Name:   e.Name(),
					Type:   e.Type(),
					Script: script,
				})
			}
		}
	}

	return result, nil
}

func (ms *MockStore) AddOrUpdateEntrypoint(ctx context.Context, e *scriptrt.Entrypoint) error {
	ms.mu.Lock()
	defer ms.mu.Unlock()

	key := e.ScriptID()
	ms.scriptGeneration++
	entrypoints, ok := ms.scriptIDToEntrypoints[key]
	if !ok {
		ms.scriptIDToEntrypoints[key] = []*scriptrt.Entrypoint{e}
		return nil
	}

	for i, existing := range entrypoints {
		if existing.Name() == e.Name() && existing.Type() == e.Type() {
			entrypoints[i] = e
			return nil
		}
	}

	ms.scriptIDToEntrypoints[key] = append(entrypoints, e)
	return nil
}

func (ms *MockStore) CheckIncrementAndTripCircuitBreaker(ctx context.Context, scriptName, workflowName string) (shouldReject, wasTripped bool, err error) {
	ms.mu.Lock()
	defer ms.mu.Unlock()

	// Get workflow configuration
	workflowKey := fmt.Sprintf("%s:%s", scriptName, workflowName)
	workflow, workflowExists := ms.workflows[workflowKey]
	if !workflowExists {
		return false, false, nil // No workflow configured
	}

	// If no circuit breaker configured, allow the request
	if workflow.CircuitBreakerThreshold == nil || workflow.CircuitBreakerInterval == nil {
		return false, false, nil
	}

	threshold := *workflow.CircuitBreakerThreshold
	interval := *workflow.CircuitBreakerInterval
	autoReset := workflow.CircuitBreakerAutoReset

	// Get or create circuit breaker state
	cb, cbExists := ms.circuitBreakers[workflowKey]
	if !cbExists {
		// Create initial circuit breaker record
		cb = &mockCircuitBreakerState{
			ScriptName:   scriptName,
			WorkflowName: workflowName,
			State:        store.CircuitBreakerStateClosed,
			Generation:   1,
			Threshold:    threshold,
			Interval:     interval,
			AutoReset:    autoReset,
		}
		ms.circuitBreakers[workflowKey] = cb
	}

	now := time.Now()
	wasTripped = cb.State == store.CircuitBreakerStateTripped

	// Check if breaker is tripped and should auto-reset
	if wasTripped {
		// Use workflow.CircuitBreakerAutoReset (from workflow config) instead of cb.AutoReset
		if cb.TrippedAt != nil && now.Sub(*cb.TrippedAt) > interval && workflow.CircuitBreakerAutoReset {
			// Auto-reset
			cb.State = store.CircuitBreakerStateClosed
			cb.Generation++
			cb.TrippedAt = nil
			cb.LastEventAt = &now
			// Clear events
			delete(ms.circuitBreakerEvents, workflowKey)
		} else {
			return true, wasTripped, nil
		}
	}

	// Count current events in the interval
	events := ms.circuitBreakerEvents[workflowKey]
	since := now.Add(-interval)

	// Filter events to only those within the current interval
	validEvents := []time.Time{}
	for _, eventTime := range events {
		if eventTime.After(since) {
			validEvents = append(validEvents, eventTime)
		}
	}
	ms.circuitBreakerEvents[workflowKey] = validEvents

	if len(validEvents) >= threshold {
		// Trip the breaker
		cb.State = store.CircuitBreakerStateTripped
		cb.TrippedAt = &now
		cb.LastEventAt = &now
		return true, wasTripped, nil
	}

	// Record the event and allow
	ms.circuitBreakerEvents[workflowKey] = append(validEvents, now)
	cb.LastEventAt = &now

	cb.Count = len(ms.circuitBreakerEvents[workflowKey])

	return false, wasTripped, nil
}

func (ms *MockStore) ResetCircuitBreaker(ctx context.Context, scriptName, workflowName string) error {
	ms.mu.Lock()
	defer ms.mu.Unlock()

	key := fmt.Sprintf("%s:%s", scriptName, workflowName)
	cb, ok := ms.circuitBreakers[key]
	if !ok {
		return store.ErrRowNotFound
	}

	cb.State = store.CircuitBreakerStateClosed
	cb.Generation++
	cb.TrippedAt = nil
	ms.circuitBreakerEvents[key] = []time.Time{} // Clear events

	return nil
}

func (ms *MockStore) GetCircuitBreakerInfo(ctx context.Context, scriptName, workflowName string) (*store.CircuitBreakerInfo, error) {
	ms.mu.RLock()
	defer ms.mu.RUnlock()

	// Get workflow configuration
	workflowKey := fmt.Sprintf("%s:%s", scriptName, workflowName)
	workflow, workflowExists := ms.workflows[workflowKey]
	if !workflowExists {
		return nil, store.ErrRowNotFound
	}

	// Get circuit breaker state (if exists)
	cb, cbExists := ms.circuitBreakers[workflowKey]

	info := store.CircuitBreakerInfo{
		ScriptName:   scriptName,
		WorkflowName: workflowName,
		State:        store.CircuitBreakerStateClosed,
		Generation:   1,
		AutoReset:    workflow.CircuitBreakerAutoReset, // Set from workflow config
	}

	// Set configuration from workflow
	if workflow.CircuitBreakerThreshold != nil {
		info.Threshold = *workflow.CircuitBreakerThreshold
	}
	if workflow.CircuitBreakerInterval != nil {
		info.Interval = *workflow.CircuitBreakerInterval
	}

	// Set state from circuit breaker (if exists)
	if cbExists {
		info.State = cb.State
		info.Generation = cb.Generation
		info.TrippedAt = cb.TrippedAt
		info.LastEventAt = cb.LastEventAt
	}

	// Count events within the interval
	if workflow.CircuitBreakerInterval != nil {
		events := ms.circuitBreakerEvents[workflowKey]
		now := time.Now()
		since := now.Add(-*workflow.CircuitBreakerInterval)
		count := 0
		for _, eventTime := range events {
			if eventTime.After(since) {
				count++
			}
		}
		info.Count = count
	}

	return &info, nil
}

func (ms *MockStore) GetAllCircuitBreakers(ctx context.Context) ([]store.CircuitBreakerInfo, error) {
	ms.mu.RLock()
	defer ms.mu.RUnlock()

	var cbs []store.CircuitBreakerInfo

	// Iterate through workflows that have circuit breaker configuration
	for workflowKey, workflow := range ms.workflows {
		if workflow.CircuitBreakerThreshold == nil || workflow.CircuitBreakerInterval == nil {
			continue // Skip workflows without circuit breakers
		}

		info := store.CircuitBreakerInfo{
			ScriptName:   workflow.ScriptName,
			WorkflowName: workflow.WorkflowName,
			State:        store.CircuitBreakerStateClosed,
			Generation:   1,
			Threshold:    *workflow.CircuitBreakerThreshold,
			Interval:     *workflow.CircuitBreakerInterval,
			AutoReset:    workflow.CircuitBreakerAutoReset, // Set from workflow config
		}

		// Get state from circuit breaker (if exists)
		if cb, cbExists := ms.circuitBreakers[workflowKey]; cbExists {
			info.State = cb.State
			info.Generation = cb.Generation
			info.TrippedAt = cb.TrippedAt
			info.LastEventAt = cb.LastEventAt
		}

		// Count events within the interval
		events := ms.circuitBreakerEvents[workflowKey]
		now := time.Now()
		since := now.Add(-info.Interval)
		count := 0
		for _, eventTime := range events {
			if eventTime.After(since) {
				count++
			}
		}
		info.Count = count

		cbs = append(cbs, info)
	}

	sort.Slice(cbs, func(i, j int) bool {
		if cbs[i].ScriptName != cbs[j].ScriptName {
			return cbs[i].ScriptName < cbs[j].ScriptName
		}
		return cbs[i].WorkflowName < cbs[j].WorkflowName
	})

	return cbs, nil
}

// Workflow Management Methods

func (ms *MockStore) UpsertWorkflow(
	ctx context.Context,
	scriptName, workflowName string,
	maxConcurrency *int,
) error {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	ms.upsertWorkflowLocked(scriptName, workflowName, maxConcurrency)
	return nil
}

func (ms *MockStore) upsertWorkflowLocked(scriptName, workflowName string, maxConcurrency *int) {
	key := fmt.Sprintf("%s:%s", scriptName, workflowName)
	now := time.Now()

	if existing, exists := ms.workflows[key]; exists {
		// Update existing workflow
		// Always update max_concurrency if provided
		if maxConcurrency != nil {
			existing.MaxConcurrency = maxConcurrency
		}
		existing.UpdatedAt = now
	} else {
		// Create new workflow
		ms.workflows[key] = &store.Workflow{
			ScriptName:     scriptName,
			WorkflowName:   workflowName,
			MaxConcurrency: maxConcurrency,
			CreatedAt:      now,
			UpdatedAt:      now,
		}
	}
}

func (ms *MockStore) SyncWorkflowsForScript(
	ctx context.Context,
	scriptID uuid.UUID,
	workflows []store.WorkflowRegistration,
) error {
	ms.mu.Lock()
	defer ms.mu.Unlock()

	script, ok := ms.scriptIDToScript[scriptID]
	if !ok {
		return nil
	}
	latest, err := ms.getLatestVersionOfScriptLocked(script.Name)
	if err != nil || latest.ID != scriptID {
		return nil
	}

	workflowNames := make(map[string]struct{}, len(workflows))
	for _, workflow := range workflows {
		workflowNames[workflow.WorkflowName] = struct{}{}
		ms.upsertWorkflowLocked(script.Name, workflow.WorkflowName, &workflow.MaxConcurrency)
	}
	for key, workflow := range ms.workflows {
		if workflow.ScriptName != script.Name {
			continue
		}
		if _, ok := workflowNames[workflow.WorkflowName]; ok {
			continue
		}
		delete(ms.circuitBreakerEvents, key)
		delete(ms.circuitBreakers, key)
		delete(ms.workflows, key)
	}
	return nil
}

func (ms *MockStore) EnableWorkflow(ctx context.Context, scriptName, workflowName string) error {
	ms.mu.Lock()
	defer ms.mu.Unlock()

	key := fmt.Sprintf("%s:%s", scriptName, workflowName)
	workflow, exists := ms.workflows[key]
	if !exists {
		return store.ErrRowNotFound
	}

	workflow.DisabledAt = nil
	workflow.UpdatedAt = time.Now()
	return nil
}

func (ms *MockStore) DisableWorkflow(ctx context.Context, scriptName, workflowName string) error {
	ms.mu.Lock()
	defer ms.mu.Unlock()

	key := fmt.Sprintf("%s:%s", scriptName, workflowName)
	workflow, exists := ms.workflows[key]
	if !exists {
		return store.ErrRowNotFound
	}

	now := time.Now()
	workflow.DisabledAt = &now
	workflow.UpdatedAt = now
	return nil
}

func (ms *MockStore) SetWorkflowPauseOnMaintenance(ctx context.Context, scriptName, workflowName string, pause bool) error {
	ms.mu.Lock()
	defer ms.mu.Unlock()

	key := fmt.Sprintf("%s:%s", scriptName, workflowName)
	workflow, exists := ms.workflows[key]
	if !exists {
		return store.ErrRowNotFound
	}

	workflow.PauseOnMaintenance = pause
	workflow.UpdatedAt = time.Now()
	return nil
}

func (ms *MockStore) BulkDisableWorkflowsForMaintenance(ctx context.Context) ([]store.WorkflowKey, error) {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	var keys []store.WorkflowKey
	for _, w := range ms.workflows {
		if w.PauseOnMaintenance && w.MaintenanceDisabledAt == nil {
			t := time.Now()
			if w.DisabledAt == nil {
				w.DisabledAt = &t
			}
			w.MaintenanceDisabledAt = &t
			w.UpdatedAt = t
			keys = append(keys, store.WorkflowKey{ScriptName: w.ScriptName, WorkflowName: w.WorkflowName})
		}
	}
	return keys, nil
}

func (ms *MockStore) BulkEnableWorkflowsForMaintenance(ctx context.Context) ([]store.WorkflowKey, error) {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	var keys []store.WorkflowKey
	for _, w := range ms.workflows {
		if w.PauseOnMaintenance && w.MaintenanceDisabledAt != nil {
			w.DisabledAt = nil
			w.MaintenanceDisabledAt = nil
			w.UpdatedAt = time.Now()
			keys = append(keys, store.WorkflowKey{ScriptName: w.ScriptName, WorkflowName: w.WorkflowName})
		}
	}
	return keys, nil
}

func (ms *MockStore) GetPauseOnMaintenanceWorkflows(ctx context.Context) ([]store.MaintenanceWorkflowRow, error) {
	ms.mu.RLock()
	defer ms.mu.RUnlock()
	var workflows []store.MaintenanceWorkflowRow
	for _, w := range ms.workflows {
		if w.PauseOnMaintenance {
			workflows = append(workflows, store.MaintenanceWorkflowRow{
				ScriptName:            w.ScriptName,
				WorkflowName:          w.WorkflowName,
				DisabledAt:            w.DisabledAt,
				MaintenanceDisabledAt: w.MaintenanceDisabledAt,
			})
		}
	}
	return workflows, nil
}

func (ms *MockStore) GetWorkflows(ctx context.Context) ([]*store.Workflow, error) {
	ms.mu.RLock()
	defer ms.mu.RUnlock()

	var workflows []*store.Workflow
	for _, w := range ms.workflows {
		// Create a copy to avoid race conditions
		workflow := *w
		workflows = append(workflows, &workflow)
	}

	// Sort for consistent ordering
	sort.Slice(workflows, func(i, j int) bool {
		if workflows[i].ScriptName != workflows[j].ScriptName {
			return workflows[i].ScriptName < workflows[j].ScriptName
		}
		return workflows[i].WorkflowName < workflows[j].WorkflowName
	})

	return workflows, nil
}

func (ms *MockStore) GetWorkflow(ctx context.Context, scriptName, workflowName string) (*store.Workflow, error) {
	ms.mu.RLock()
	defer ms.mu.RUnlock()

	key := fmt.Sprintf("%s:%s", scriptName, workflowName)
	workflow, exists := ms.workflows[key]
	if !exists {
		return nil, store.ErrRowNotFound
	}

	// Return a copy to avoid race conditions
	result := *workflow
	return &result, nil
}

func (ms *MockStore) UpdateCircuitBreakerConfig(ctx context.Context, scriptName, workflowName string, threshold *int, interval *time.Duration, autoReset bool) error {
	ms.mu.Lock()
	defer ms.mu.Unlock()

	key := fmt.Sprintf("%s:%s", scriptName, workflowName)
	workflow, exists := ms.workflows[key]
	if !exists {
		return store.ErrRowNotFound
	}

	workflow.CircuitBreakerThreshold = threshold
	workflow.CircuitBreakerInterval = interval
	workflow.CircuitBreakerAutoReset = autoReset
	workflow.UpdatedAt = time.Now()

	return nil
}

func (ms *MockStore) RemoveCircuitBreakerConfig(ctx context.Context, scriptName, workflowName string) error {
	ms.mu.Lock()
	defer ms.mu.Unlock()

	key := fmt.Sprintf("%s:%s", scriptName, workflowName)
	workflow, exists := ms.workflows[key]
	if !exists {
		return store.ErrRowNotFound
	}

	workflow.CircuitBreakerThreshold = nil
	workflow.CircuitBreakerInterval = nil
	workflow.CircuitBreakerAutoReset = true
	workflow.UpdatedAt = time.Now()

	return nil
}

// Feature Flag Methods

func (ms *MockStore) GetFeatureFlag(ctx context.Context, flagName string) (bool, error) {
	ms.mu.RLock()
	defer ms.mu.RUnlock()

	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	flag, exists := ms.featureFlagsData[featureFlagKey(tenantUUID, flagName)]
	if !exists || flag.DeletedAt != nil {
		return false, nil
	}
	return flag.FlagValue, nil
}

func (ms *MockStore) FeatureFlagExists(ctx context.Context, flagName string) (bool, error) {
	ms.mu.RLock()
	defer ms.mu.RUnlock()

	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	flag, exists := ms.featureFlagsData[featureFlagKey(tenantUUID, flagName)]
	if !exists || flag.DeletedAt != nil {
		return false, nil
	}
	return true, nil
}

func (ms *MockStore) GetAllFeatureFlags(ctx context.Context) (map[string]bool, error) {
	ms.mu.RLock()
	defer ms.mu.RUnlock()

	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)

	// Return a copy to avoid race conditions, filtering out deleted flags
	result := make(map[string]bool)
	for _, flag := range ms.featureFlagsData {
		if flag.TenantUUID == tenantUUID && flag.DeletedAt == nil {
			result[flag.FlagName] = flag.FlagValue
		}
	}
	return result, nil
}

func (ms *MockStore) GetAllFeatureFlagsWithDetails(ctx context.Context, args *store.FeatureFlagsWithDetailsArgs) (*store.FeatureFlagsWithDetailsResult, error) {
	ms.mu.RLock()
	defer ms.mu.RUnlock()

	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)

	// Filter flags (case-insensitive)
	filteredFlags := make([]*store.FeatureFlag, 0)
	for _, flag := range ms.featureFlagsData {
		// Only return non-deleted flags
		if flag.TenantUUID != tenantUUID || flag.DeletedAt != nil {
			continue
		}
		if args.ExactFlagNameFilter != "" && flag.FlagName != args.ExactFlagNameFilter {
			continue
		}
		if args.PartialFlagNameFilter != "" && !strings.Contains(strings.ToLower(flag.FlagName), strings.ToLower(args.PartialFlagNameFilter)) {
			continue
		}
		if args.PartialUpdatedByFilter != "" && !strings.Contains(strings.ToLower(flag.UpdatedBy), strings.ToLower(args.PartialUpdatedByFilter)) {
			continue
		}
		if args.IsSystem != nil && flag.IsSystem != *args.IsSystem {
			continue
		}
		filteredFlags = append(filteredFlags, flag)
	}

	// Sort by flag_name for consistent ordering (matches pgxstore ORDER BY flag_name)
	sort.Slice(filteredFlags, func(i, j int) bool {
		return filteredFlags[i].FlagName < filteredFlags[j].FlagName
	})

	total := len(filteredFlags)

	// Apply pagination
	if args.PageSize > 0 && args.Page > 0 {
		offset := (args.Page - 1) * args.PageSize
		if offset >= len(filteredFlags) {
			return &store.FeatureFlagsWithDetailsResult{Flags: []*store.FeatureFlag{}, Total: total}, nil
		}
		end := offset + args.PageSize
		if end > len(filteredFlags) {
			end = len(filteredFlags)
		}
		filteredFlags = filteredFlags[offset:end]
	}

	return &store.FeatureFlagsWithDetailsResult{Flags: filteredFlags, Total: total}, nil
}

func (ms *MockStore) SetFeatureFlag(ctx context.Context, flagName string, enabled bool) error {
	ms.mu.Lock()
	defer ms.mu.Unlock()

	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	key := featureFlagKey(tenantUUID, flagName)

	// Check if flag already exists to preserve UUID
	existingFlag, exists := ms.featureFlagsData[key]
	var id uuid.UUID
	if exists && existingFlag.DeletedAt == nil {
		id = existingFlag.ID
	} else {
		id = uuid.New()
	}

	ms.featureFlags[key] = enabled
	ms.featureFlagsData[key] = &store.FeatureFlag{
		ID:         id,
		TenantUUID: tenantUUID,
		FlagName:   flagName,
		FlagValue:  enabled,
		UpdatedBy:  "unknown",
		UpdatedAt:  time.Now(),
	}
	return nil
}

func (ms *MockStore) SetFeatureFlagWithUser(ctx context.Context, flagName string, enabled bool, updatedBy string) (*store.FeatureFlag, bool, error) {
	ms.mu.Lock()
	defer ms.mu.Unlock()

	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	key := featureFlagKey(tenantUUID, flagName)

	existingFlag, exists := ms.featureFlagsData[key]

	wasSoftDeleted := exists && existingFlag.DeletedAt != nil
	if exists && !wasSoftDeleted && existingFlag.FlagValue == enabled {
		// No-op: same value and not soft-deleted. Return the existing row
		// without advancing UpdatedAt/UpdatedBy.
		return existingFlag, false, nil
	}

	// Check if flag already exists to preserve UUID
	var id uuid.UUID
	if exists && existingFlag.DeletedAt == nil {
		id = existingFlag.ID
	} else {
		id = uuid.New()
	}

	flag := &store.FeatureFlag{
		ID:         id,
		TenantUUID: tenantUUID,
		FlagName:   flagName,
		FlagValue:  enabled,
		UpdatedBy:  updatedBy,
		UpdatedAt:  time.Now(),
		DeletedAt:  nil, // Clear deleted_at when setting a flag (un-delete)
		DeletedBy:  nil, // Clear deleted_by when setting a flag
	}
	ms.featureFlags[key] = enabled
	ms.featureFlagsData[key] = flag
	return flag, true, nil
}

func (ms *MockStore) DeleteFeatureFlag(ctx context.Context, flagName string, deletedBy string) error {
	ms.mu.Lock()
	defer ms.mu.Unlock()

	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	key := featureFlagKey(tenantUUID, flagName)

	// Soft delete: mark the flag as deleted instead of removing it
	if flag, exists := ms.featureFlagsData[key]; exists {
		if flag.IsSystem {
			return store.ErrSystemFlagNotDeletable
		}
		// Enforce CHECK constraint: deleted_at can only be set when flag_value is false
		if flag.FlagValue {
			return fmt.Errorf("failed to delete feature flag %s: constraint violation - boolean_feature_flags_deleted_only_when_disabled", flagName)
		}
		now := time.Now()
		flag.DeletedAt = &now
		flag.DeletedBy = &deletedBy
		ms.featureFlagsData[key] = flag
	}
	// Deleting a non-existent flag is a successful no-op (idempotent operation)
	return nil
}

// SetIsSystem is a test helper that marks a feature flag as a system flag.
func (ms *MockStore) SetIsSystem(ctx context.Context, flagName string, isSystem bool) {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	key := featureFlagKey(tenantUUID, flagName)
	if flag, exists := ms.featureFlagsData[key]; exists {
		flag.IsSystem = isSystem
	}
}

// Dependency Health Methods
func (ms *MockStore) SetDependencyStatus(ctx context.Context, dependencyName, clusterID string, isDown bool, failures int, successes int) error {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	key := dependencyName + ":" + clusterID

	// Track when is_down changes (matches PostgreSQL trigger behavior)
	oldIsDown, exists := ms.dependencyHealth[key]
	if !exists || oldIsDown != isDown {
		if ms.dependencyLastChanged == nil {
			ms.dependencyLastChanged = make(map[string]time.Time)
		}
		ms.dependencyLastChanged[key] = time.Now()
	}

	ms.dependencyHealth[key] = isDown
	if ms.dependencyCounters == nil {
		ms.dependencyCounters = make(map[string][2]int)
	}
	ms.dependencyCounters[key] = [2]int{failures, successes}
	return nil
}

func (ms *MockStore) GetDependencyStatus(ctx context.Context, dependencyName, clusterID string) (bool, int, int, error) {
	ms.mu.RLock()
	defer ms.mu.RUnlock()
	key := dependencyName + ":" + clusterID
	down := ms.dependencyHealth[key]
	var f, s int
	if ms.dependencyCounters != nil {
		if pair, ok := ms.dependencyCounters[key]; ok {
			f, s = pair[0], pair[1]
		}
	}
	return down, f, s, nil
}

func (ms *MockStore) ListDependencyHealth(ctx context.Context) ([]store.DependencyHealth, error) {
	ms.mu.RLock()
	defer ms.mu.RUnlock()

	var results []store.DependencyHealth
	for key, isDown := range ms.dependencyHealth {
		parts := strings.SplitN(key, ":", 2)
		if len(parts) != 2 {
			continue
		}

		failures, successes := 0, 0
		if ms.dependencyCounters != nil {
			if counters, ok := ms.dependencyCounters[key]; ok {
				failures = counters[0]
				successes = counters[1]
			}
		}

		lastChanged := time.Now()
		if ms.dependencyLastChanged != nil {
			if t, ok := ms.dependencyLastChanged[key]; ok {
				lastChanged = t
			}
		}

		results = append(results, store.DependencyHealth{
			DependencyName:       parts[0],
			ClusterID:            parts[1],
			IsDown:               isDown,
			ConsecutiveFailures:  failures,
			ConsecutiveSuccesses: successes,
			LastChangedAt:        lastChanged,
		})
	}

	// Sort for consistent ordering
	sort.Slice(results, func(i, j int) bool {
		if results[i].DependencyName != results[j].DependencyName {
			return results[i].DependencyName < results[j].DependencyName
		}
		return results[i].ClusterID < results[j].ClusterID
	})

	return results, nil
}

// InsertWorkflowRun creates a workflow run (on conflict returns existing ID)
func (ms *MockStore) InsertWorkflowRun(ctx context.Context, workflowID, runID string, scriptName string, executionMetadata json.RawMessage, startedAt time.Time, previousRunID *string, skipIndexing bool) (int64, error) {
	ms.mu.Lock()
	defer ms.mu.Unlock()

	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	key := compositeKey(tenantUUID, workflowID, runID)

	// If it already exists, return existing ID (mimic DO NOTHING)
	if existing, exists := ms.workflowRuns[key]; exists {
		return existing.ID, nil
	}

	// Create new workflow run with minimal fields
	// Use INDEXING_SKIPPED status for workflows that opt out of indexing
	status := "RUNNING"
	if skipIndexing {
		status = "INDEXING_SKIPPED"
	}

	id := int64(len(ms.workflowRuns) + 1)
	run := &store.WorkflowRun{
		ID:                id,
		TenantUUID:        tenantUUID,
		WorkflowID:        workflowID,
		RunID:             runID,
		ScriptName:        scriptName,
		ScriptSHA256:      "",
		ExecutionMetadata: executionMetadata,
		StartedAt:         startedAt,
		Status:            status,
		IndexedByVersion:  0,
		PreviousRunID:     previousRunID,
		SkipIndexing:      skipIndexing,
		CreatedAt:         time.Now(),
		UpdatedAt:         time.Now(),
	}

	ms.workflowRuns[key] = run
	return id, nil
}

func (ms *MockStore) UpdateWorkflowRunScriptID(ctx context.Context, workflowID, runID string, scriptID uuid.UUID) error {
	ms.mu.Lock()
	defer ms.mu.Unlock()

	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	run := ms.findWorkflowRun(workflowID, runID, &tenantUUID)
	if run == nil {
		return store.ErrRowNotFound
	}

	run.ScriptID = &scriptID
	return nil
}

func (ms *MockStore) UpdateSkippedWorkflowRunCompletedAt(ctx context.Context, workflowID, runID string, completedAt time.Time) error {
	ms.mu.Lock()
	defer ms.mu.Unlock()

	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	run := ms.findWorkflowRun(workflowID, runID, &tenantUUID)
	if run == nil || !run.SkipIndexing {
		return nil
	}
	run.CompletedAt = &completedAt
	run.UpdatedAt = time.Now()
	return nil
}

// GetWorkflowRun retrieves a workflow run by workflow ID and run ID
func (ms *MockStore) GetWorkflowRun(ctx context.Context, workflowID, runID string) (*store.WorkflowRun, error) {
	ms.mu.RLock()
	defer ms.mu.RUnlock()

	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	run := ms.findWorkflowRun(workflowID, runID, &tenantUUID)
	if run == nil {
		return nil, store.ErrRowNotFound
	}

	// Return a copy to avoid mutation issues
	runCopy := *run
	return &runCopy, nil
}

// GetRunningWorkflowRuns returns running workflow runs for the tenant in ctx
// (the default tenant when ctx carries none).
func (ms *MockStore) GetRunningWorkflowRuns(ctx context.Context) ([]store.WorkflowRun, error) {
	ms.mu.RLock()
	defer ms.mu.RUnlock()

	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	var runs []store.WorkflowRun
	for _, run := range ms.workflowRuns {
		if run.Status == "RUNNING" && run.TenantUUID == tenantUUID {
			runs = append(runs, *run)
		}
	}
	return runs, nil
}

func (ms *MockStore) InsertTemporalWorkflowRun(_ context.Context, workflowID, runID, workflowType string, startedAt time.Time, parentWorkflowID, parentRunID *string) error {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	key := workflowID + ":" + runID
	if _, exists := ms.temporalRuns[key]; exists {
		return nil // ON CONFLICT DO NOTHING
	}
	ms.temporalRuns[key] = &mockTemporalRun{
		workflowID:       workflowID,
		runID:            runID,
		workflowType:     workflowType,
		startedAt:        startedAt,
		parentWorkflowID: parentWorkflowID,
		parentRunID:      parentRunID,
	}
	return nil
}

func (ms *MockStore) RunInTransaction(ctx context.Context, fn func(context.Context) error) error {
	return fn(ctx)
}

// InsertREPLSession inserts a new REPL session (on conflict returns existing ID).

func (ms *MockStore) InsertREPLSession(ctx context.Context, workflowID, runID, userID, clusterID, datacenterID, sessionName string, startedAt time.Time) (int64, error) {
	ms.mu.Lock()
	defer ms.mu.Unlock()

	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	key := compositeKey(tenantUUID, workflowID, runID)
	if existing, exists := ms.replSessions[key]; exists {
		return existing.ID, nil
	}

	id := int64(len(ms.replSessions) + 1)
	var sn *string
	if sessionName != "" {
		sn = &sessionName
	}
	ms.replSessions[key] = &store.REPLSession{
		ID:           id,
		TenantUUID:   tenantUUID,
		WorkflowID:   workflowID,
		RunID:        runID,
		UserID:       userID,
		ClusterID:    clusterID,
		DatacenterID: datacenterID,
		SessionName:  sn,
		StartedAt:    startedAt,
		Status:       "RUNNING",
	}
	return id, nil
}

// UpdateREPLSessionStatus updates the status and completion time of a REPL session.
func (ms *MockStore) UpdateREPLSessionStatus(ctx context.Context, workflowID, runID, status string, completedAt *time.Time) error {
	ms.mu.Lock()
	defer ms.mu.Unlock()

	key := compositeKey(tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID), workflowID, runID)
	session, exists := ms.replSessions[key]
	if !exists {
		return store.ErrRowNotFound
	}

	session.Status = status
	session.CompletedAt = completedAt
	return nil
}

// ListREPLSessions returns REPL sessions optionally filtered by user ID.
func (ms *MockStore) ListREPLSessions(ctx context.Context, userID string) ([]*store.REPLSession, error) {
	ms.mu.RLock()
	defer ms.mu.RUnlock()

	var sessions []*store.REPLSession
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	for _, session := range ms.replSessions {
		if session.TenantUUID != tenantUUID {
			continue
		}
		if userID != "" && session.UserID != userID {
			continue
		}
		copy := *session
		sessions = append(sessions, &copy)
	}

	// Sort by started_at descending for consistent ordering
	sort.Slice(sessions, func(i, j int) bool {
		return sessions[i].StartedAt.After(sessions[j].StartedAt)
	})

	return sessions, nil
}

// GetREPLSession is a test helper that retrieves a REPL session by workflow ID and run ID.
func (ms *MockStore) GetREPLSession(ctx context.Context, workflowID, runID string) (*store.REPLSession, error) {
	ms.mu.RLock()
	defer ms.mu.RUnlock()

	key := compositeKey(tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID), workflowID, runID)
	session, exists := ms.replSessions[key]
	if !exists {
		return nil, store.ErrRowNotFound
	}

	copy := *session
	return &copy, nil
}

func (ms *MockStore) GetREPLSessionName(ctx context.Context, workflowID string) (*string, error) {
	ms.mu.RLock()
	defer ms.mu.RUnlock()

	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	for _, session := range ms.replSessions {
		if session.TenantUUID == tenantUUID && session.WorkflowID == workflowID {
			return session.SessionName, nil
		}
	}
	return nil, nil
}

func (ms *MockStore) UpdateREPLSessionName(ctx context.Context, workflowID, sessionName string) error {
	ms.mu.Lock()
	defer ms.mu.Unlock()

	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	for _, session := range ms.replSessions {
		if session.TenantUUID == tenantUUID && session.WorkflowID == workflowID {
			if sessionName == "" {
				session.SessionName = nil
			} else {
				session.SessionName = &sessionName
			}
			return nil
		}
	}
	return store.ErrRowNotFound
}
