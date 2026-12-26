// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package store_test

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/neilotoole/slogt"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store/mockstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store/pgxstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"

	_ "github.com/jackc/pgx/v5/stdlib"
)

// TestStore simply calls out to `allStoreTests` with the necessary dependencies. This way, we can run all of the store tests
// with both the mock store and the pgx store without modification to the tests themselves.
func TestStore(t *testing.T) {
	t.Run("mockstore", func(t *testing.T) {
		allStoreTests(t, func(t *testing.T, name string, testFunc func(t *testing.T, store store.Store)) {
			t.Run(name, func(t *testing.T) {
				mockStore := mockstore.NewMockStore(mockstore.MockStoreData{})
				testFunc(t, mockStore)
			})
		})
	})

	t.Run("pgxstore", func(t *testing.T) {
		logger := slogt.New(t)
		rt := scriptrt.NewRuntime(logger)

		allStoreTests(t, func(t *testing.T, name string, testFunc func(t *testing.T, store store.Store)) {
			t.Run(name, func(t *testing.T) {
				pg := dbtest.NewTestPostgres(t)
				t.Cleanup(func() {
					pg.Close()
				})

				pgxStore, stopStore, err := pgxstore.NewPGXStore(t.Context(), pg.ConnectionURL, rt, logger)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(stopStore)
				if _, seedErr := pgxStore.Pool().Exec(t.Context(), `
						INSERT INTO tenants (uuid, id, status)
						VALUES ($1, $2, 'active')`,
					tenant.DefaultTenantUUID,
					tenant.DefaultTenantID,
				); seedErr != nil {
					t.Fatalf("insert default tenant: %v", seedErr)
				}

				testFunc(t, pgxStore)
			})
		})
	})
}

type storeTestRunner func(t *testing.T, name string, testFunc func(t *testing.T, s store.Store))

func allStoreTests(t *testing.T, runTest storeTestRunner) {
	scriptTests(t, runTest)
	circuitBreakerTests(t, runTest)
	workflowTests(t, runTest)
	workflowRunTests(t, runTest)
	entrypointTests(t, runTest)
}

func scriptTests(t *testing.T, runTest storeTestRunner) {
	runTest(t, "add new script and retrieve", func(t *testing.T, s store.Store) {
		newScriptName := "script.star"
		newScriptContents := "superinvalidsyntax"
		newScript, err := s.AddNewScript(t.Context(), newScriptName, newScriptContents, store.DefaultUser)
		if err != nil {
			t.Fatal(err)
		}

		// try retrieving in multiple ways

		retrievedScript, err := s.GetScript(t.Context(), newScript.ID)
		if err != nil {
			t.Fatal(err)
		}

		assertScript(t, retrievedScript, newScriptName, newScriptContents)

		retrievedScript, err = s.GetLatestVersionOfScript(t.Context(), newScriptName)
		if err != nil {
			t.Fatal(err)
		}
		assertScript(t, retrievedScript, newScriptName, newScriptContents)
	})

	runTest(t, "add multiple scripts and retrieve all", func(t *testing.T, s store.Store) {
		scriptName := "script.star"

		script1Contents := "old contents"
		_, err := s.AddNewScript(t.Context(), scriptName, script1Contents, store.DefaultUser)
		if err != nil {
			t.Fatal(err)
		}

		script2Contents := "new contents"
		_, err = s.AddNewScript(t.Context(), scriptName, script2Contents, store.DefaultUser)
		if err != nil {
			t.Fatal(err)
		}

		retrievedScripts, err := s.GetAllScripts(t.Context(), scriptName)
		if err != nil {
			t.Fatal(err)
		}

		assertScript(t, retrievedScripts[0], scriptName, "")
		assertScript(t, retrievedScripts[1], scriptName, "")
	})

	runTest(t, "add multiple scripts and retrieve latest", func(t *testing.T, s store.Store) {
		scriptName := "script.star"

		script1Contents := "old contents"
		_, err := s.AddNewScript(t.Context(), scriptName, script1Contents, store.DefaultUser)
		if err != nil {
			t.Fatal(err)
		}

		script2Contents := "new contents"
		_, err = s.AddNewScript(t.Context(), scriptName, script2Contents, store.DefaultUser)
		if err != nil {
			t.Fatal(err)
		}

		latestScript, err := s.GetLatestVersionOfScript(t.Context(), scriptName)
		if err != nil {
			t.Fatal(err)
		}

		assertScript(t, latestScript, scriptName, script2Contents)
	})

	runTest(t, "add same contents as new version", func(t *testing.T, s store.Store) {
		scriptName := "same-contents.star"
		contents := "same contents"

		first, err := s.AddNewScript(t.Context(), scriptName, contents, store.DefaultUser)
		if err != nil {
			t.Fatal(err)
		}
		second, err := s.AddNewScript(t.Context(), scriptName, contents, store.DefaultUser)
		if err != nil {
			t.Fatal(err)
		}
		if second.ID == first.ID {
			t.Fatalf("expected a distinct script id")
		}

		latestScript, err := s.GetLatestVersionOfScript(t.Context(), scriptName)
		if err != nil {
			t.Fatal(err)
		}
		if latestScript.ID != second.ID {
			t.Fatalf("latest id mismatch: got %s, want %s", latestScript.ID, second.ID)
		}
	})

	runTest(t, "multiple script names", func(t *testing.T, s store.Store) {
		script1Name := "script1.star"
		script1Contents := "old contents"
		_, err := s.AddNewScript(t.Context(), script1Name, script1Contents, store.DefaultUser)
		if err != nil {
			t.Fatal(err)
		}

		script2Name := "script2.star"
		script2Contents := "new contents"
		_, err = s.AddNewScript(t.Context(), script2Name, script2Contents, store.DefaultUser)
		if err != nil {
			t.Fatal(err)
		}

		script1, err := s.GetLatestVersionOfScript(t.Context(), script1Name)
		if err != nil {
			t.Fatal(err)
		}
		assertScript(t, script1, script1Name, script1Contents)

		script2, err := s.GetLatestVersionOfScript(t.Context(), script2Name)
		if err != nil {
			t.Fatal(err)
		}
		assertScript(t, script2, script2Name, script2Contents)
	})

	runTest(t, "non-existent script", func(t *testing.T, s store.Store) {
		_, err := s.GetLatestVersionOfScript(t.Context(), "non-existent.star")
		if !errors.Is(err, store.ErrRowNotFound) {
			t.Fatalf("expected err to be store.ErrRowNotFound, but was %v", err)
		}

		scripts, err := s.GetAllScripts(t.Context(), "non-existent.star")
		if err != nil {
			t.Fatal(err)
		}
		if len(scripts) != 0 {
			t.Fatalf("expected no scripts, but there were %d", len(scripts))
		}
	})

	runTest(t, "hash correct", func(t *testing.T, s store.Store) {
		createdScript, err := s.AddNewScript(t.Context(), "new-script.star", "print(1+1)", store.DefaultUser)
		if err != nil {
			t.Fatal(err)
		}
		script, err := s.GetScript(t.Context(), createdScript.ID)
		if err != nil {
			t.Fatal(err)
		}

		expectedHash := "df5db25436cb819bec6de11301829284c56ab24fb6738ca0268c53245daa0346"
		if script.ContentsSHA256 != expectedHash {
			t.Fatalf("expected hash of script contents to be %s, but it was %s", expectedHash, script.ContentsSHA256)
		}
	})

	runTest(t, "get all script names", func(t *testing.T, s store.Store) {
		// Add some scripts
		scripts := []struct {
			name     string
			contents string
		}{
			{"script1.star", "contents1"},
			{"script1.star", "contents2"}, // Same name, different version
			{"script2.star", "contents3"},
			{"script3.star", "contents4"},
		}

		for _, sc := range scripts {
			_, err := s.AddNewScript(t.Context(), sc.name, sc.contents, store.DefaultUser)
			if err != nil {
				t.Fatal(err)
			}
		}

		// Get all script names
		names, err := s.GetAllScriptNames(t.Context())
		if err != nil {
			t.Fatal(err)
		}

		// Expected unique, sorted names
		want := []string{"script1.star", "script2.star", "script3.star"}
		if !reflect.DeepEqual(names, want) {
			t.Fatalf("got script names %v, want %v", names, want)
		}
	})

	runTest(t, "delete scripts by name", func(t *testing.T, s store.Store) {
		// 1. Setup: Add scripts
		scriptName1 := "delete-me.star"
		scriptName2 := "keep-me.star"
		script1V1, err := s.AddNewScript(t.Context(), scriptName1, "version 1", store.DefaultUser)
		if err != nil {
			t.Fatal(err)
		}
		script1V2, err := s.AddNewScript(t.Context(), scriptName1, "version 2", store.DefaultUser)
		if err != nil {
			t.Fatal(err)
		}
		script2V1, err := s.AddNewScript(t.Context(), scriptName2, "version 1", store.DefaultUser)
		if err != nil {
			t.Fatal(err)
		}
		if err = s.UpdateVersionTrafficPercentage(t.Context(), script1V1.ID, store.ScriptVersionDesignationStable, 40, store.DefaultUser); err != nil {
			t.Fatal(err)
		}
		if err = s.UpdateVersionTrafficPercentage(t.Context(), script2V1.ID, store.ScriptVersionDesignationLatest, 100, store.DefaultUser); err != nil {
			t.Fatal(err)
		}

		// 2. Test deleting existing script (should succeed)
		err = s.ArchiveScriptsByName(t.Context(), scriptName1, store.DefaultUser)
		if err != nil {
			t.Fatalf("expected no error deleting '%s', but got: %v", scriptName1, err)
		}
		for _, id := range []uuid.UUID{script1V1.ID, script1V2.ID} {
			if config, configErr := s.GetScriptVersionConfig(t.Context(), id); configErr == nil || config != nil {
				t.Fatalf("archived script %s still has a traffic policy: %+v, %v", id, config, configErr)
			}
		}
		if config, configErr := s.GetScriptVersionConfig(t.Context(), script2V1.ID); configErr != nil || config.TrafficPercentage != 100 {
			t.Fatalf("unrelated script's traffic policy changed: %+v, %v", config, configErr)
		}

		// 3. Verify deletion
		// Check it's gone via GetAllScriptNames
		names, err := s.GetAllScriptNames(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		wantNames := []string{scriptName2}
		if !reflect.DeepEqual(names, wantNames) {
			t.Fatalf("after delete, got script names %v, want %v", names, wantNames)
		}

		// Check GetLatest returns not found
		_, err = s.GetLatestVersionOfScript(t.Context(), scriptName1)
		if !errors.Is(err, store.ErrRowNotFound) {
			t.Fatalf("expected ErrRowNotFound for deleted script '%s', but got: %v", scriptName1, err)
		}

		// Check GetAllScripts returns empty
		deletedScripts, err := s.GetAllScripts(t.Context(), scriptName1)
		if err != nil {
			t.Fatal(err)
		}
		if len(deletedScripts) != 0 {
			t.Fatalf("expected 0 scripts for deleted name '%s', but got %d", scriptName1, len(deletedScripts))
		}

		// Check GetScript with old IDs returns not found
		_, err = s.GetScript(t.Context(), script1V1.ID)
		if !errors.Is(err, store.ErrRowNotFound) {
			t.Fatalf("expected ErrRowNotFound for deleted script ID '%s', but got: %v", script1V1.ID, err)
		}
		_, err = s.GetScript(t.Context(), script1V2.ID)
		if !errors.Is(err, store.ErrRowNotFound) {
			t.Fatalf("expected ErrRowNotFound for deleted script ID '%s', but got: %v", script1V2.ID, err)
		}

		// Check the script we didn't delete is still there
		script2Latest, err := s.GetLatestVersionOfScript(t.Context(), scriptName2)
		if err != nil {
			t.Fatal(err)
		}
		if script2Latest.ID != script2V1.ID {
			t.Fatalf("expected script '%s' to remain, but it seems changed or gone", scriptName2)
		}

		// 4. Test deleting non-existent script (should return ErrRowNotFound)
		err = s.ArchiveScriptsByName(t.Context(), "non-existent.star", store.DefaultUser)
		if !errors.Is(err, store.ErrRowNotFound) {
			t.Fatalf("expected ErrRowNotFound deleting non-existent script, but got: %v", err)
		}
	})

	runTest(t, "ArchiveScriptsByName cleans up workflows automatically", func(t *testing.T, s store.Store) {
		ctx := t.Context()
		scriptName := "workflow-script.star"
		workflowName := "test_workflow"
		threshold := 5
		interval := 1 * time.Minute
		maxConcurrency := 10

		// 1. Create a script
		_, err := s.AddNewScript(ctx, scriptName, "def fn(): pass\nwf = register_workflow(fn)", store.DefaultUser)
		if err != nil {
			t.Fatal(err)
		}

		// 2. Create a workflow with circuit breaker config
		err = s.UpsertWorkflow(ctx, scriptName, workflowName, &maxConcurrency)
		if err != nil {
			t.Fatalf("failed to upsert workflow: %v", err)
		}
		err = s.UpdateCircuitBreakerConfig(ctx, scriptName, workflowName, &threshold, &interval, true)
		if err != nil {
			t.Fatalf("failed to update circuit breaker config: %v", err)
		}

		// 3. Verify the workflow exists
		workflow, err := s.GetWorkflow(ctx, scriptName, workflowName)
		if err != nil {
			t.Fatalf("failed to get workflow: %v", err)
		}
		if workflow.ScriptName != scriptName {
			t.Fatalf("expected script name %s, got %s", scriptName, workflow.ScriptName)
		}

		// 4. Create some circuit breaker state by tripping the breaker
		for i := 0; i <= threshold; i++ {
			s.CheckIncrementAndTripCircuitBreaker(ctx, scriptName, workflowName)
		}

		// Verify the breaker is tripped
		info, err := s.GetCircuitBreakerInfo(ctx, scriptName, workflowName)
		if err != nil {
			t.Fatalf("failed to get circuit breaker info after tripping: %v", err)
		}
		if info.State != store.CircuitBreakerStateTripped {
			t.Errorf("expected breaker to be tripped, got %s", info.State)
		}

		// 5. Archive the script
		err = s.ArchiveScriptsByName(ctx, scriptName, store.DefaultUser)
		if err != nil {
			t.Fatal(err)
		}

		// 6. Verify script is archived
		_, err = s.GetLatestVersionOfScript(ctx, scriptName)
		if !errors.Is(err, store.ErrRowNotFound) {
			t.Errorf("expected script to be archived, but got: %v", err)
		}

		// 7. Verify workflows are automatically cleaned up
		_, err = s.GetWorkflow(ctx, scriptName, workflowName)
		if !errors.Is(err, store.ErrRowNotFound) {
			t.Errorf("expected workflow to be automatically deleted, got: %v", err)
		}

		// 8. Verify circuit breaker info is automatically cleaned up
		_, err = s.GetCircuitBreakerInfo(ctx, scriptName, workflowName)
		if !errors.Is(err, store.ErrRowNotFound) {
			t.Errorf("expected circuit breaker info to be automatically deleted, got: %v", err)
		}
	})

	runTest(t, "ArchiveScriptsByName cleans up multiple workflows for script", func(t *testing.T, s store.Store) {
		ctx := t.Context()
		scriptName := "cleanup-test.star"
		workflowName1 := "workflow1"
		workflowName2 := "workflow2"
		otherScriptName := "other-script.star"
		otherWorkflowName := "other_workflow"
		threshold := 3
		interval := 30 * time.Second
		maxConcurrency := 5

		// 1. Create the scripts first
		_, err := s.AddNewScript(ctx, scriptName, "def fn1(): pass\ndef fn2(): pass", store.DefaultUser)
		if err != nil {
			t.Fatalf("failed to add script: %v", err)
		}
		_, err = s.AddNewScript(ctx, otherScriptName, "def other_fn(): pass", store.DefaultUser)
		if err != nil {
			t.Fatalf("failed to add other script: %v", err)
		}

		// 2. Create multiple workflows for the test script
		err = s.UpsertWorkflow(ctx, scriptName, workflowName1, &maxConcurrency)
		if err != nil {
			t.Fatalf("failed to upsert workflow1: %v", err)
		}
		err = s.UpdateCircuitBreakerConfig(ctx, scriptName, workflowName1, &threshold, &interval, true)
		if err != nil {
			t.Fatalf("failed to update circuit breaker config for workflow1: %v", err)
		}

		err = s.UpsertWorkflow(ctx, scriptName, workflowName2, &maxConcurrency)
		if err != nil {
			t.Fatalf("failed to upsert workflow2: %v", err)
		}
		err = s.UpdateCircuitBreakerConfig(ctx, scriptName, workflowName2, &threshold, &interval, true)
		if err != nil {
			t.Fatalf("failed to update circuit breaker config for workflow2: %v", err)
		}

		// 3. Create a workflow for a different script (should not be affected)
		err = s.UpsertWorkflow(ctx, otherScriptName, otherWorkflowName, &maxConcurrency)
		if err != nil {
			t.Fatalf("failed to upsert other workflow: %v", err)
		}
		err = s.UpdateCircuitBreakerConfig(ctx, otherScriptName, otherWorkflowName, &threshold, &interval, true)
		if err != nil {
			t.Fatalf("failed to update circuit breaker config for other workflow: %v", err)
		}

		// 4. Create some circuit breaker state by tripping the breakers
		for i := 0; i <= threshold; i++ {
			s.CheckIncrementAndTripCircuitBreaker(ctx, scriptName, workflowName1)
			s.CheckIncrementAndTripCircuitBreaker(ctx, scriptName, workflowName2)
		}

		// 5. Verify all workflows exist before cleanup
		workflows, err := s.GetWorkflows(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if len(workflows) != 3 {
			t.Fatalf("expected 3 workflows before cleanup, got %d", len(workflows))
		}

		// 6. Verify circuit breaker info exists
		info1, err := s.GetCircuitBreakerInfo(ctx, scriptName, workflowName1)
		if err != nil {
			t.Fatalf("failed to get circuit breaker info for workflow1: %v", err)
		}
		if info1.State != store.CircuitBreakerStateTripped {
			t.Errorf("expected workflow1 breaker to be tripped, got %s", info1.State)
		}

		// 7. Archive the script - this should automatically clean up all its workflows
		err = s.ArchiveScriptsByName(ctx, scriptName, store.DefaultUser)
		if err != nil {
			t.Fatalf("failed to archive script: %v", err)
		}

		// 8. Verify all workflows for the script are gone
		_, err = s.GetWorkflow(ctx, scriptName, workflowName1)
		if !errors.Is(err, store.ErrRowNotFound) {
			t.Errorf("expected workflow1 to be automatically deleted, got: %v", err)
		}
		_, err = s.GetWorkflow(ctx, scriptName, workflowName2)
		if !errors.Is(err, store.ErrRowNotFound) {
			t.Errorf("expected workflow2 to be automatically deleted, got: %v", err)
		}

		// 9. Verify circuit breaker info is gone
		_, err = s.GetCircuitBreakerInfo(ctx, scriptName, workflowName1)
		if !errors.Is(err, store.ErrRowNotFound) {
			t.Errorf("expected circuit breaker info for workflow1 to be automatically deleted, got: %v", err)
		}

		// 10. Verify other script's workflow is unaffected
		otherWorkflow, err := s.GetWorkflow(ctx, otherScriptName, otherWorkflowName)
		if err != nil {
			t.Fatalf("other script's workflow should still exist: %v", err)
		}
		if otherWorkflow.ScriptName != otherScriptName {
			t.Errorf("other workflow's script name changed: expected %s, got %s", otherScriptName, otherWorkflow.ScriptName)
		}

		// 11. Verify GetWorkflows returns the other workflow
		workflows, err = s.GetWorkflows(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if len(workflows) != 1 {
			t.Fatalf("expected 1 workflow after cleanup, got %d", len(workflows))
		}
		if workflows[0].ScriptName != otherScriptName {
			t.Errorf("remaining workflow should be from other script, got %s", workflows[0].ScriptName)
		}
	})

	runTest(t, "UpdateVersionTrafficPercentage updates traffic percentages", func(t *testing.T, s store.Store) {
		ctx := t.Context()
		scriptName := "update_traffic_percentage_test.star"

		// Add first script version
		script1, err := s.AddNewScript(ctx, scriptName, "def wf1(): pass\nregister_workflow(wf1)", "test-user")
		if err != nil {
			t.Fatalf("Failed to add script v1: %v", err)
		}

		// Test 1: Invalid percentage (negative)
		err = s.UpdateVersionTrafficPercentage(ctx, script1.ID, store.ScriptVersionDesignationStable, -10, "test-user")
		if err == nil || !strings.Contains(err.Error(), "invalid percentage") {
			t.Errorf("Expected invalid percentage error for -10, got: %v", err)
		}

		// Test 2: Invalid percentage (> 100)
		err = s.UpdateVersionTrafficPercentage(ctx, script1.ID, store.ScriptVersionDesignationStable, 150, "test-user")
		if err == nil || !strings.Contains(err.Error(), "invalid percentage") {
			t.Errorf("Expected invalid percentage error for 150, got: %v", err)
		}

		// Test 3: Script not found
		nonExistentID := uuid.New()
		err = s.UpdateVersionTrafficPercentage(ctx, nonExistentID, store.ScriptVersionDesignationStable, 50, "test-user")
		if err == nil || !strings.Contains(err.Error(), "script not found") {
			t.Errorf("Expected script not found error, got: %v", err)
		}

		// Test 4: Set v1 as latest=100 (first version)
		// This is needed ONLY in tests because all scripts in the database are automatically set as latest=100 when the migration is run.
		err = s.UpdateVersionTrafficPercentage(ctx, script1.ID, store.ScriptVersionDesignationLatest, 100, "test-user")
		if err != nil {
			t.Fatalf("Failed to set v1 as latest 100%%: %v", err)
		}

		stable, latest, err := s.GetStableAndLatestVersions(ctx, scriptName)
		if err != nil {
			t.Fatalf("Failed to get versions: %v", err)
		}

		if stable != nil {
			t.Errorf("Expected no stable version when only one version exists, got %v", stable)
		}
		if latest == nil || latest.Script.ID != script1.ID {
			t.Errorf("Expected v1 to be marked as latest")
		}
		if latest != nil && latest.Config.TrafficPercentage != 100 {
			t.Errorf("Expected latest traffic 100%%, got %d%%", latest.Config.TrafficPercentage)
		}

		// Test 4b: Cannot set latest to <100% when there's no stable (would leave traffic unaccounted)
		err = s.UpdateVersionTrafficPercentage(ctx, script1.ID, store.ScriptVersionDesignationLatest, 50, "test-user")
		if err == nil || !strings.Contains(err.Error(), "complement version not found") {
			t.Errorf("Expected error when setting latest <100%% with no stable, got: %v", err)
		}

		// Verify v1 is still latest=100
		stable, latest, err = s.GetStableAndLatestVersions(ctx, scriptName)
		if err != nil {
			t.Fatalf("Failed to get versions after failed update: %v", err)
		}
		if stable != nil {
			t.Errorf("Expected no stable version, got %v", stable)
		}
		if latest == nil || latest.Config.TrafficPercentage != 100 {
			t.Errorf("Expected latest still at 100%% after failed update, got %v", latest)
		}

		// Test 5: Add second version and set it as latest=100 (replaces v1 in config)
		script2, err := s.AddNewScript(ctx, scriptName, "def wf2(): pass\nregister_workflow(wf2)", "test-user")
		if err != nil {
			t.Fatalf("Failed to add script v2: %v", err)
		}

		err = s.UpdateVersionTrafficPercentage(ctx, script2.ID, store.ScriptVersionDesignationLatest, 100, "test-user")
		if err != nil {
			t.Fatalf("Failed to set v2 as latest 100%%: %v", err)
		}

		// Test 6: Set v1 as stable=70% (v2 latest becomes 30% as complement)
		err = s.UpdateVersionTrafficPercentage(ctx, script1.ID, store.ScriptVersionDesignationStable, 70, "test-user")
		if err != nil {
			t.Fatalf("Failed to set v1 as stable 70%%: %v", err)
		}

		stable, latest, err = s.GetStableAndLatestVersions(ctx, scriptName)
		if err != nil {
			t.Fatalf("Failed to get versions after setting latest: %v", err)
		}

		if stable == nil || stable.Script.ID != script1.ID {
			t.Errorf("Expected stable to be v1")
		}
		if stable.Config.TrafficPercentage != 70 {
			t.Errorf("Expected stable traffic 70%% (complement of 30%%), got %d%%", stable.Config.TrafficPercentage)
		}
		if latest == nil || latest.Script.ID != script2.ID {
			t.Errorf("Expected latest to be v2")
		}
		if latest.Config.TrafficPercentage != 30 {
			t.Errorf("Expected latest traffic 30%%, got %d%%", latest.Config.TrafficPercentage)
		}

		// Test 7: Update stable percentage (latest should adjust)
		err = s.UpdateVersionTrafficPercentage(ctx, script1.ID, store.ScriptVersionDesignationStable, 80, "test-user")
		if err != nil {
			t.Fatalf("Failed to update stable to 80%%: %v", err)
		}

		stable, latest, err = s.GetStableAndLatestVersions(ctx, scriptName)
		if err != nil {
			t.Fatalf("Failed to get versions after updating stable: %v", err)
		}

		if stable.Config.TrafficPercentage != 80 {
			t.Errorf("Expected stable traffic 80%%, got %d%%", stable.Config.TrafficPercentage)
		}
		if latest.Config.TrafficPercentage != 20 {
			t.Errorf("Expected latest traffic 20%% (complement of 80%%), got %d%%", latest.Config.TrafficPercentage)
		}

		// Test 8: Set stable to 100% (latest should get 0%)
		err = s.UpdateVersionTrafficPercentage(ctx, script1.ID, store.ScriptVersionDesignationStable, 100, "test-user")
		if err != nil {
			t.Fatalf("Failed to set stable to 100%%: %v", err)
		}

		stable, latest, err = s.GetStableAndLatestVersions(ctx, scriptName)
		if err != nil {
			t.Fatalf("Failed to get versions after stable 100%%: %v", err)
		}

		if stable.Config.TrafficPercentage != 100 {
			t.Errorf("Expected stable traffic 100%%, got %d%%", stable.Config.TrafficPercentage)
		}
		if latest == nil || latest.Config.TrafficPercentage != 0 {
			t.Errorf("Expected latest traffic 0%%, got latest=%v", latest)
		}

		// Test 9: Set latest to 100% (stable should get 0%)
		err = s.UpdateVersionTrafficPercentage(ctx, script2.ID, store.ScriptVersionDesignationLatest, 100, "test-user")
		if err != nil {
			t.Fatalf("Failed to set latest to 100%%: %v", err)
		}

		stable, latest, err = s.GetStableAndLatestVersions(ctx, scriptName)
		if err != nil {
			t.Fatalf("Failed to get versions after latest 100%%: %v", err)
		}

		if stable == nil || stable.Config.TrafficPercentage != 0 {
			t.Errorf("Expected stable traffic 0%%, got stable=%v", stable)
		}
		if latest.Config.TrafficPercentage != 100 {
			t.Errorf("Expected latest traffic 100%%, got %d%%", latest.Config.TrafficPercentage)
		}

		// Test 10: Verify updated_by and updated_at are set
		if stable.Config.UpdatedBy != "test-user" {
			t.Errorf("Expected updated_by to be 'test-user', got %s", stable.Config.UpdatedBy)
		}
		if latest.Config.UpdatedBy != "test-user" {
			t.Errorf("Expected updated_by to be 'test-user', got %s", latest.Config.UpdatedBy)
		}
		if stable.Config.UpdatedAt.IsZero() {
			t.Error("Expected stable updated_at to be set")
		}
		if latest.Config.UpdatedAt.IsZero() {
			t.Error("Expected latest updated_at to be set")
		}
	})

	runTest(t, "UpdateScriptTags updates script tags", func(t *testing.T, s store.Store) {
		ctx := t.Context()
		scriptName := "update_tags_test.star"
		tags := []string{"tag1", "tag2"}

		// Add script
		script, err := s.AddNewScript(ctx, scriptName, "def wf1(): pass\nregister_workflow(wf1)", store.DefaultUser)
		if err != nil {
			t.Fatalf("Failed to add script: %v", err)
		}

		// Test 1: Update tags
		err = s.UpdateScriptTags(ctx, script.ID, tags)
		if err != nil {
			t.Fatalf("Failed to update tags: %v", err)
		}

		// Test 2: Get script and verify tags
		script, err = s.GetScript(ctx, script.ID)
		if err != nil {
			t.Fatalf("Failed to get script: %v", err)
		}
		if !reflect.DeepEqual(script.Tags, tags) {
			t.Errorf("Expected tags to be %v, got %v", tags, script.Tags)
		}
	})

	runTest(t, "script dependency persistence (insert + get)", func(t *testing.T, s store.Store) {
		ctx := t.Context()

		script, err := s.AddNewScript(ctx, "root.star", "x = 1\n", store.DefaultUser)
		if err != nil {
			t.Fatalf("failed to add script: %v", err)
		}

		depA, err := s.AddNewScript(ctx, "a.star", "x = 1\n", store.DefaultUser)
		if err != nil {
			t.Fatalf("failed to add a.star: %v", err)
		}
		depB, err := s.AddNewScript(ctx, "b.star", "x = 2\n", store.DefaultUser)
		if err != nil {
			t.Fatalf("failed to add b.star: %v", err)
		}
		depC, err := s.AddNewScript(ctx, "c.star", "x = 3\n", store.DefaultUser)
		if err != nil {
			t.Fatalf("failed to add c.star: %v", err)
		}

		err = s.InsertScriptDependencies(ctx, script.ID, []scriptrt.DependencyEdge{
			{Name: "b.star", DependencyScriptID: depB.ID},
			{Name: "a.star", DependencyScriptID: depA.ID},
			{Name: "c.star", DependencyScriptID: depC.ID},
		}, store.DefaultUser)
		if err != nil {
			t.Fatalf("failed to insert deps: %v", err)
		}

		deps, err := s.GetScriptDependencies(ctx, script.ID)
		if err != nil {
			t.Fatalf("failed to get deps: %v", err)
		}
		want := []scriptrt.DependencyEdge{
			{Name: "a.star", DependencyScriptID: depA.ID, Resolution: scriptrt.DependencyResolutionPinned},
			{Name: "b.star", DependencyScriptID: depB.ID, Resolution: scriptrt.DependencyResolutionPinned},
			{Name: "c.star", DependencyScriptID: depC.ID, Resolution: scriptrt.DependencyResolutionPinned},
		}
		if !reflect.DeepEqual(deps, want) {
			t.Fatalf("deps mismatch: got %v, want %v", deps, want)
		}

		// Empty input should be a no-op and should not clear existing rows.
		err = s.InsertScriptDependencies(ctx, script.ID, nil, store.DefaultUser)
		if err != nil {
			t.Fatalf("failed to insert empty deps: %v", err)
		}
		deps2, err := s.GetScriptDependencies(ctx, script.ID)
		if err != nil {
			t.Fatalf("failed to get deps: %v", err)
		}
		if !reflect.DeepEqual(deps2, want) {
			t.Fatalf("deps mismatch after empty insert: got %v, want %v", deps2, want)
		}
	})

	runTest(t, "script dependency extension constraint (pgxstore only)", func(t *testing.T, s store.Store) {
		// The SQL schema enforces dependency_script_name like '%.star'. The mockstore doesn't.
		if _, ok := s.(*pgxstore.PGXStore); !ok {
			t.Skip("pgxstore-only constraint test")
		}

		ctx := t.Context()
		script, err := s.AddNewScript(ctx, "root.star", "x = 1\n", store.DefaultUser)
		if err != nil {
			t.Fatalf("failed to add script: %v", err)
		}
		dep, err := s.AddNewScript(ctx, "not_a_star.txt", "x = 1\n", store.DefaultUser)
		if err != nil {
			t.Fatalf("failed to add dep script: %v", err)
		}

		err = s.InsertScriptDependencies(ctx, script.ID, []scriptrt.DependencyEdge{
			{Name: "not_a_star.txt", DependencyScriptID: dep.ID},
		}, store.DefaultUser)
		if err == nil {
			t.Fatalf("expected error inserting invalid dependency extension, got nil")
		}
	})

	runTest(t, "script dependency id must match name", func(t *testing.T, s store.Store) {
		ctx := t.Context()
		script, err := s.AddNewScript(ctx, "root.star", "x = 1\n", store.DefaultUser)
		if err != nil {
			t.Fatalf("failed to add script: %v", err)
		}
		dep, err := s.AddNewScript(ctx, "actual.star", "x = 1\n", store.DefaultUser)
		if err != nil {
			t.Fatalf("failed to add dep script: %v", err)
		}

		err = s.InsertScriptDependencies(ctx, script.ID, []scriptrt.DependencyEdge{
			{Name: "expected.star", DependencyScriptID: dep.ID},
		}, store.DefaultUser)
		if err == nil {
			t.Fatalf("expected error inserting mismatched dependency id and name")
		}
	})
}

func circuitBreakerTests(t *testing.T, runTest storeTestRunner) {
	runTest(t, "circuit breaker lifecycle with workflows", func(t *testing.T, s store.Store) {
		ctx := t.Context()
		scriptName := "test.star"
		workflowName := "test_workflow"
		threshold := 5
		interval := 1 * time.Minute
		autoReset := true
		maxConcurrency := 10

		// 0. Create a script first
		_, err := s.AddNewScript(ctx, scriptName, "def test_workflow(): pass", store.DefaultUser)
		if err != nil {
			t.Fatalf("failed to add script: %v", err)
		}

		// 1. Set up workflow with circuit breaker config
		err = s.UpsertWorkflow(ctx, scriptName, workflowName, &maxConcurrency)
		if err != nil {
			t.Fatalf("failed to upsert workflow: %v", err)
		}
		err = s.UpdateCircuitBreakerConfig(ctx, scriptName, workflowName, &threshold, &interval, autoReset)
		if err != nil {
			t.Fatalf("failed to update circuit breaker config: %v", err)
		}

		// 2. Get the circuit breaker info
		info, err := s.GetCircuitBreakerInfo(ctx, scriptName, workflowName)
		if err != nil {
			t.Fatalf("failed to get circuit breaker info: %v", err)
		}
		if info.State != store.CircuitBreakerStateClosed {
			t.Errorf("expected state to be CLOSED, got %s", info.State)
		}
		if info.Generation != 1 {
			t.Errorf("expected generation to be 1, got %d", info.Generation)
		}
		if info.Threshold != threshold {
			t.Errorf("expected threshold to be %d, got %d", threshold, info.Threshold)
		}
		if info.Interval != interval {
			t.Errorf("expected interval to be %v, got %v", interval, info.Interval)
		}
		if info.Count != 0 {
			t.Errorf("expected count to be 0, got %d", info.Count)
		}

		// 3. Test CheckIncrementAndTripCircuitBreaker - should not trip initially
		for i := 0; i < threshold; i++ {
			shouldReject, wasTripped, cbErr := s.CheckIncrementAndTripCircuitBreaker(ctx, scriptName, workflowName)
			if cbErr != nil {
				t.Fatalf("failed to check circuit breaker on attempt %d: %v", i+1, cbErr)
			}
			if shouldReject {
				t.Fatalf("circuit breaker should not have tripped on attempt %d", i+1)
			}
			if wasTripped {
				t.Fatalf("expected the check to report a closed breaker on attempt %d", i+1)
			}
		}

		// 4. The next call should trip the breaker
		shouldReject, wasTripped, err := s.CheckIncrementAndTripCircuitBreaker(ctx, scriptName, workflowName)
		if err != nil {
			t.Fatalf("failed to check circuit breaker on trip attempt: %v", err)
		}
		if !shouldReject {
			t.Error("circuit breaker should have tripped")
		}
		if wasTripped {
			t.Error("expected the tripping check to report a closed breaker")
		}

		// 5. Verify it's tripped
		info, err = s.GetCircuitBreakerInfo(ctx, scriptName, workflowName)
		if err != nil {
			t.Fatalf("failed to get circuit breaker info after trip: %v", err)
		}
		if info.State != store.CircuitBreakerStateTripped {
			t.Errorf("expected state to be TRIPPED, got %s", info.State)
		}
		if info.TrippedAt == nil {
			t.Error("expected TrippedAt to be set")
		}
		if info.Count != threshold {
			t.Errorf("expected count to be %d, got %d", threshold, info.Count)
		}

		// 6. Reset the breaker
		err = s.ResetCircuitBreaker(ctx, scriptName, workflowName)
		if err != nil {
			t.Fatalf("failed to reset circuit breaker: %v", err)
		}

		// 7. Verify it's reset
		resetInfo, err := s.GetCircuitBreakerInfo(ctx, scriptName, workflowName)
		if err != nil {
			t.Fatalf("failed to get circuit breaker info after reset: %v", err)
		}
		if resetInfo.State != store.CircuitBreakerStateClosed {
			t.Errorf("expected state to be CLOSED after reset, got %s", resetInfo.State)
		}
		if resetInfo.TrippedAt != nil {
			t.Error("expected TrippedAt to be nil after reset")
		}
		if resetInfo.Generation <= 1 {
			t.Error("expected generation to increment after reset")
		}
		if resetInfo.Count != 0 {
			t.Errorf("expected count to be 0, got %d", resetInfo.Count)
		}

		// 8. Test that we can use the breaker again after reset
		shouldReject, wasTripped, err = s.CheckIncrementAndTripCircuitBreaker(ctx, scriptName, workflowName)
		if err != nil {
			t.Fatalf("failed to check circuit breaker after reset: %v", err)
		}
		if shouldReject {
			t.Error("circuit breaker should not reject after reset")
		}
		if wasTripped {
			t.Error("expected the check after a manual reset to report a closed breaker")
		}
	})

	runTest(t, "circuit breaker auto reset configuration updates", func(t *testing.T, s store.Store) {
		ctx := t.Context()
		scriptName := "update_test.star"
		workflowName := "auto_reset_update_workflow"
		threshold := 2
		longInterval := 10 * time.Minute // Long interval so events never expire during tripping
		tinyInterval := time.Nanosecond  // Tiny interval to simulate "time has passed" without sleeping
		maxConcurrency := 10

		// 0. Create a script first
		_, err := s.AddNewScript(ctx, scriptName, "def auto_reset_update_workflow(): pass", store.DefaultUser)
		if err != nil {
			t.Fatalf("failed to add script: %v", err)
		}

		// 1. Create workflow with auto_reset: true and a long interval
		err = s.UpsertWorkflow(ctx, scriptName, workflowName, &maxConcurrency)
		if err != nil {
			t.Fatalf("failed to create workflow: %v", err)
		}
		err = s.UpdateCircuitBreakerConfig(ctx, scriptName, workflowName, &threshold, &longInterval, true)
		if err != nil {
			t.Fatalf("failed to update circuit breaker config: %v", err)
		}

		// 2. Verify auto_reset is true
		info, err := s.GetCircuitBreakerInfo(ctx, scriptName, workflowName)
		if err != nil {
			t.Fatalf("failed to get circuit breaker info: %v", err)
		}
		if !info.AutoReset {
			t.Error("expected AutoReset to be true initially")
		}

		// 3. Trip the circuit breaker (long interval ensures events don't expire under load)
		for i := 0; i <= threshold; i++ {
			s.CheckIncrementAndTripCircuitBreaker(ctx, scriptName, workflowName)
		}

		// 4. Verify it's tripped
		info, err = s.GetCircuitBreakerInfo(ctx, scriptName, workflowName)
		if err != nil {
			t.Fatalf("failed to get circuit breaker info after trip: %v", err)
		}
		if info.State != store.CircuitBreakerStateTripped {
			t.Errorf("expected state to be TRIPPED, got %s", info.State)
		}
		if !info.AutoReset {
			t.Error("expected AutoReset to still be true")
		}

		// 5. Update to auto_reset=false and shrink the interval so it appears expired.
		// This simulates "time has passed" without sleeping.
		err = s.UpdateCircuitBreakerConfig(ctx, scriptName, workflowName, &threshold, &tinyInterval, false)
		if err != nil {
			t.Fatalf("failed to update circuit breaker config: %v", err)
		}

		// 6. Verify auto_reset configuration is immediately updated
		info, err = s.GetCircuitBreakerInfo(ctx, scriptName, workflowName)
		if err != nil {
			t.Fatalf("failed to get circuit breaker info after update: %v", err)
		}
		if info.AutoReset {
			t.Error("expected AutoReset to be false after update")
		}
		if info.State != store.CircuitBreakerStateTripped {
			t.Errorf("expected state to still be TRIPPED, got %s", info.State)
		}

		// 7. Even though the interval has "passed" (tiny interval), auto_reset=false
		// should keep it tripped.
		shouldReject, wasTripped, err := s.CheckIncrementAndTripCircuitBreaker(ctx, scriptName, workflowName)
		if err != nil {
			t.Fatalf("failed to check circuit breaker after interval: %v", err)
		}
		if !shouldReject {
			t.Error("circuit breaker should still reject requests since auto_reset is false")
		}
		if !wasTripped {
			t.Error("expected the check to report that it found the breaker tripped")
		}

		// 8. Verify it's still tripped
		info, err = s.GetCircuitBreakerInfo(ctx, scriptName, workflowName)
		if err != nil {
			t.Fatalf("failed to get circuit breaker info: %v", err)
		}
		if info.State != store.CircuitBreakerStateTripped {
			t.Errorf("expected state to still be TRIPPED, got %s", info.State)
		}
		if info.AutoReset {
			t.Error("expected AutoReset to remain false")
		}

		// 9. Now flip auto_reset back to true (keeping tiny interval).
		// The next check should auto-reset since interval has passed and auto_reset=true.
		err = s.UpdateCircuitBreakerConfig(ctx, scriptName, workflowName, &threshold, &tinyInterval, true)
		if err != nil {
			t.Fatalf("failed to update circuit breaker config: %v", err)
		}

		// 10. Verify auto_reset is immediately true again
		info, err = s.GetCircuitBreakerInfo(ctx, scriptName, workflowName)
		if err != nil {
			t.Fatalf("failed to get circuit breaker info after re-enable: %v", err)
		}
		if !info.AutoReset {
			t.Error("expected AutoReset to be true after re-enabling")
		}

		// 11. Verify auto-reset works: interval has passed and auto_reset=true
		shouldReject, wasTripped, err = s.CheckIncrementAndTripCircuitBreaker(ctx, scriptName, workflowName)
		if err != nil {
			t.Fatalf("failed to check circuit breaker after re-enable: %v", err)
		}
		if shouldReject {
			t.Error("circuit breaker should have auto-reset and allowed the request")
		}
		if !wasTripped {
			t.Error("expected the auto-reset check to report that it found the breaker tripped")
		}

		// 12. Verify it's now closed
		info, err = s.GetCircuitBreakerInfo(ctx, scriptName, workflowName)
		if err != nil {
			t.Fatalf("failed to get final circuit breaker info: %v", err)
		}
		if info.State != store.CircuitBreakerStateClosed {
			t.Errorf("expected state to be CLOSED after auto-reset, got %s", info.State)
		}
	})

	runTest(t, "circuit breaker concurrent stress test", func(t *testing.T, s store.Store) {
		if _, ok := s.(*pgxstore.PGXStore); !ok {
			t.Skip("concurrent circuit breaker test requires pgxstore")
		}

		ctx := t.Context()
		scriptName := "concurrent_test.star"
		workflowName := "concurrent_workflow"
		threshold := 5
		interval := 1 * time.Minute
		maxConcurrency := 10

		_, err := s.AddNewScript(ctx, scriptName, "def concurrent_workflow(): pass", store.DefaultUser)
		if err != nil {
			t.Fatalf("failed to add script: %v", err)
		}
		err = s.UpsertWorkflow(ctx, scriptName, workflowName, &maxConcurrency)
		if err != nil {
			t.Fatalf("failed to upsert workflow: %v", err)
		}
		err = s.UpdateCircuitBreakerConfig(ctx, scriptName, workflowName, &threshold, &interval, false)
		if err != nil {
			t.Fatalf("failed to update circuit breaker config: %v", err)
		}

		const goroutines = 20
		type result struct {
			rejected   bool
			wasTripped bool
			err        error
		}
		results := make(chan result, goroutines)

		var wg sync.WaitGroup
		wg.Add(goroutines)
		for i := 0; i < goroutines; i++ {
			go func() {
				defer wg.Done()
				rejected, wasTripped, err := s.CheckIncrementAndTripCircuitBreaker(ctx, scriptName, workflowName)
				results <- result{rejected: rejected, wasTripped: wasTripped, err: err}
			}()
		}
		wg.Wait()
		close(results)

		var allowed, rejected, trips int
		for r := range results {
			if r.err != nil {
				t.Fatalf("unexpected error: %v", r.err)
			}
			if r.rejected {
				rejected++
			} else {
				allowed++
			}
			if r.rejected && !r.wasTripped {
				trips++
			}
		}

		if allowed != threshold {
			t.Errorf("expected exactly %d allowed calls, got %d (rejected %d)", threshold, allowed, rejected)
		}
		if rejected != goroutines-threshold {
			t.Errorf("expected exactly %d rejected calls, got %d", goroutines-threshold, rejected)
		}
		if trips != 1 {
			t.Errorf("expected exactly 1 call to trip the breaker, got %d", trips)
		}
	})
}

func workflowTests(t *testing.T, runTest storeTestRunner) {
	runTest(t, "workflow management", testWorkflowManagement)
	runTest(t, "sync workflows for script", testSyncWorkflowsForScript)
	runTest(t, "workflow archiving behavior", testWorkflowArchivingBehavior)
}

func assertScript(t *testing.T, gotScript *scriptrt.Script, wantedName, wantedContents string) {
	t.Helper()
	if gotScript.Name != wantedName {
		t.Fatalf("expected new script name to be %s, but it was %s", wantedName, gotScript.Name)
	}
	if gotScript.Contents != wantedContents {
		t.Fatalf("expected new script contents to be %s, but it was %s", wantedContents, gotScript.Contents)
	}
}

// Test workflow management
func testWorkflowManagement(t *testing.T, s store.Store) {
	ctx := context.Background()
	scriptName := "test-script"
	workflowName := "test-workflow"
	threshold := 5
	interval := 30 * time.Second
	autoReset := true
	maxConcurrency := 10

	// Create a script first
	_, err := s.AddNewScript(ctx, scriptName, "def test_workflow(): pass", store.DefaultUser)
	if err != nil {
		t.Fatalf("failed to add script: %v", err)
	}

	// Test UpsertWorkflow with circuit breaker
	err = s.UpsertWorkflow(ctx, scriptName, workflowName, &maxConcurrency)
	if err != nil {
		t.Fatalf("failed to upsert workflow: %v", err)
	}
	err = s.UpdateCircuitBreakerConfig(ctx, scriptName, workflowName, &threshold, &interval, autoReset)
	if err != nil {
		t.Fatalf("failed to update circuit breaker config: %v", err)
	}

	// Test GetWorkflow
	workflow, err := s.GetWorkflow(ctx, scriptName, workflowName)
	if err != nil {
		t.Fatalf("failed to get workflow: %v", err)
	}
	if workflow.ScriptName != scriptName {
		t.Fatalf("expected script name to be %s, but got %s", scriptName, workflow.ScriptName)
	}
	if workflow.WorkflowName != workflowName {
		t.Fatalf("expected workflow name to be %s, but got %s", workflowName, workflow.WorkflowName)
	}
	if workflow.CircuitBreakerThreshold == nil || *workflow.CircuitBreakerThreshold != threshold {
		t.Fatalf("expected circuit breaker threshold to be %d, but got %v", threshold, workflow.CircuitBreakerThreshold)
	}
	if workflow.CircuitBreakerInterval == nil || *workflow.CircuitBreakerInterval != interval {
		t.Fatalf("expected circuit breaker interval to be %v, but got %v", interval, workflow.CircuitBreakerInterval)
	}
	if workflow.MaxConcurrency == nil || *workflow.MaxConcurrency != maxConcurrency {
		t.Fatalf("expected max concurrency to be %d, but got %v", maxConcurrency, workflow.MaxConcurrency)
	}
	if workflow.DisabledAt != nil {
		t.Fatalf("expected disabledAt to be nil, but got %v", workflow.DisabledAt)
	}

	// Test GetWorkflows
	workflows, err := s.GetWorkflows(ctx)
	if err != nil {
		t.Fatalf("failed to get workflows: %v", err)
	}
	if len(workflows) != 1 {
		t.Fatalf("expected 1 workflow, but got %d", len(workflows))
	}
	if workflows[0].ScriptName != scriptName {
		t.Fatalf("expected script name to be %s, but got %s", scriptName, workflows[0].ScriptName)
	}
	if workflows[0].WorkflowName != workflowName {
		t.Fatalf("expected workflow name to be %s, but got %s", workflowName, workflows[0].WorkflowName)
	}

	// Test DisableWorkflow
	err = s.DisableWorkflow(ctx, scriptName, workflowName)
	if err != nil {
		t.Fatalf("failed to disable workflow: %v", err)
	}

	workflow, err = s.GetWorkflow(ctx, scriptName, workflowName)
	if err != nil {
		t.Fatalf("failed to get workflow: %v", err)
	}
	if workflow.DisabledAt == nil {
		t.Fatalf("expected disabledAt to be set")
	}

	// Test EnableWorkflow
	err = s.EnableWorkflow(ctx, scriptName, workflowName)
	if err != nil {
		t.Fatalf("failed to enable workflow: %v", err)
	}

	workflow, err = s.GetWorkflow(ctx, scriptName, workflowName)
	if err != nil {
		t.Fatalf("failed to get workflow: %v", err)
	}
	if workflow.DisabledAt != nil {
		t.Fatalf("expected disabledAt to be nil")
	}

	// Test UpsertWorkflow without circuit breaker
	err = s.UpsertWorkflow(ctx, scriptName, "simple-workflow", &maxConcurrency)
	if err != nil {
		t.Fatalf("failed to upsert workflow: %v", err)
	}

	simpleWorkflow, err := s.GetWorkflow(ctx, scriptName, "simple-workflow")
	if err != nil {
		t.Fatalf("failed to get simple workflow: %v", err)
	}
	if simpleWorkflow.CircuitBreakerThreshold != nil {
		t.Fatalf("expected circuit breaker threshold to be nil")
	}
	if simpleWorkflow.CircuitBreakerInterval != nil {
		t.Fatalf("expected circuit breaker interval to be nil")
	}
	if simpleWorkflow.MaxConcurrency == nil || *simpleWorkflow.MaxConcurrency != maxConcurrency {
		t.Fatalf("expected max concurrency to be %d, but got %v", maxConcurrency, simpleWorkflow.MaxConcurrency)
	}

	// Test GetWorkflow not found
	_, err = s.GetWorkflow(ctx, "nonexistent", "workflow")
	if !errors.Is(err, store.ErrRowNotFound) {
		t.Fatalf("expected ErrRowNotFound for nonexistent workflow, but got: %v", err)
	}
}

func testSyncWorkflowsForScript(t *testing.T, s store.Store) {
	ctx := t.Context()
	const (
		scriptName      = "sync-workflows.star"
		otherScriptName = "other-workflows.star"
		keepName        = "keep"
		removeName      = "remove"
		newName         = "new"
		otherName       = "other"
	)

	script, addScriptErr := s.AddNewScript(ctx, scriptName, "version one", store.DefaultUser)
	if addScriptErr != nil {
		t.Fatal(addScriptErr)
	}
	if _, err := s.AddNewScript(ctx, otherScriptName, "other", store.DefaultUser); err != nil {
		t.Fatal(err)
	}

	initialMaxConcurrency := 2
	for _, workflowName := range []string{keepName, removeName} {
		if err := s.UpsertWorkflow(ctx, scriptName, workflowName, &initialMaxConcurrency); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.UpsertWorkflow(ctx, otherScriptName, otherName, &initialMaxConcurrency); err != nil {
		t.Fatal(err)
	}

	threshold := 2
	interval := time.Minute
	if err := s.UpdateCircuitBreakerConfig(ctx, scriptName, keepName, &threshold, &interval, true); err != nil {
		t.Fatal(err)
	}
	if err := s.UpdateCircuitBreakerConfig(ctx, scriptName, removeName, &threshold, &interval, true); err != nil {
		t.Fatal(err)
	}
	for i := 0; i <= threshold; i++ {
		if _, _, err := s.CheckIncrementAndTripCircuitBreaker(ctx, scriptName, keepName); err != nil {
			t.Fatal(err)
		}
		if _, _, err := s.CheckIncrementAndTripCircuitBreaker(ctx, scriptName, removeName); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.SetWorkflowPauseOnMaintenance(ctx, scriptName, keepName, true); err != nil {
		t.Fatal(err)
	}
	if _, err := s.BulkDisableWorkflowsForMaintenance(ctx); err != nil {
		t.Fatal(err)
	}

	keepMaxConcurrency := 9
	newMaxConcurrency := 4
	if err := s.SyncWorkflowsForScript(ctx, script.ID, []store.WorkflowRegistration{
		{WorkflowName: keepName, MaxConcurrency: keepMaxConcurrency},
		{WorkflowName: newName, MaxConcurrency: newMaxConcurrency},
	}); err != nil {
		t.Fatal(err)
	}

	keep, getKeepErr := s.GetWorkflow(ctx, scriptName, keepName)
	if getKeepErr != nil {
		t.Fatal(getKeepErr)
	}
	if keep.MaxConcurrency == nil || *keep.MaxConcurrency != keepMaxConcurrency {
		t.Fatalf("keep max concurrency = %v, want %d", keep.MaxConcurrency, keepMaxConcurrency)
	}
	if keep.DisabledAt == nil || keep.MaintenanceDisabledAt == nil || !keep.PauseOnMaintenance {
		t.Fatalf("keep operator state was not preserved: %+v", keep)
	}
	if keep.CircuitBreakerThreshold == nil || *keep.CircuitBreakerThreshold != threshold ||
		keep.CircuitBreakerInterval == nil || *keep.CircuitBreakerInterval != interval ||
		!keep.CircuitBreakerAutoReset {
		t.Fatalf("keep circuit breaker configuration was not preserved: %+v", keep)
	}
	keepBreaker, getKeepBreakerErr := s.GetCircuitBreakerInfo(ctx, scriptName, keepName)
	if getKeepBreakerErr != nil {
		t.Fatal(getKeepBreakerErr)
	}
	if keepBreaker.State != store.CircuitBreakerStateTripped {
		t.Fatalf("keep circuit breaker state = %s, want %s", keepBreaker.State, store.CircuitBreakerStateTripped)
	}

	if _, err := s.GetWorkflow(ctx, scriptName, removeName); !errors.Is(err, store.ErrRowNotFound) {
		t.Fatalf("removed workflow error = %v, want ErrRowNotFound", err)
	}
	if _, err := s.GetCircuitBreakerInfo(ctx, scriptName, removeName); !errors.Is(err, store.ErrRowNotFound) {
		t.Fatalf("removed circuit breaker error = %v, want ErrRowNotFound", err)
	}
	newWorkflow, getNewErr := s.GetWorkflow(ctx, scriptName, newName)
	if getNewErr != nil {
		t.Fatal(getNewErr)
	}
	if newWorkflow.DisabledAt != nil || newWorkflow.CircuitBreakerThreshold != nil || newWorkflow.PauseOnMaintenance {
		t.Fatalf("new workflow inherited operator state: %+v", newWorkflow)
	}
	if _, err := s.GetWorkflow(ctx, otherScriptName, otherName); err != nil {
		t.Fatalf("other script workflow was changed: %v", err)
	}

	latest, addLatestErr := s.AddNewScript(ctx, scriptName, "version two", store.DefaultUser)
	if addLatestErr != nil {
		t.Fatal(addLatestErr)
	}
	if err := s.SyncWorkflowsForScript(ctx, script.ID, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := s.GetWorkflow(ctx, scriptName, keepName); err != nil {
		t.Fatalf("superseded script removed current workflows: %v", err)
	}

	if err := s.SyncWorkflowsForScript(ctx, latest.ID, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := s.GetWorkflow(ctx, scriptName, keepName); !errors.Is(err, store.ErrRowNotFound) {
		t.Fatalf("empty workflow set error = %v, want ErrRowNotFound", err)
	}
	if _, err := s.GetWorkflow(ctx, scriptName, newName); !errors.Is(err, store.ErrRowNotFound) {
		t.Fatalf("empty workflow set retained new workflow: %v", err)
	}
	if _, err := s.GetWorkflow(ctx, otherScriptName, otherName); err != nil {
		t.Fatalf("empty workflow set changed other script: %v", err)
	}
}

func workflowRunTests(t *testing.T, runTest storeTestRunner) {
	runTest(t, "workflow run upsert and retrieve", func(t *testing.T, s store.Store) {
		ctx := context.Background()

		// Test insert - use InsertWorkflowRun for initial workflow run
		startTime := time.Now()
		id, err := s.InsertWorkflowRun(
			ctx,
			"test-workflow-id",
			"test-run-id",
			"pending-analysis",
			json.RawMessage(`{"cluster": "test"}`),
			startTime,
			nil,
			false, // skipIndexing
		)
		if err != nil {
			t.Fatalf("Failed to insert workflow run: %v", err)
		}

		if id == 0 {
			t.Error("Expected ID to be set after insert")
		}

		// Test retrieve
		retrieved, err := s.GetWorkflowRun(ctx, "test-workflow-id", "test-run-id")
		if err != nil {
			t.Fatalf("Failed to get workflow run: %v", err)
		}

		if retrieved.ScriptName != "pending-analysis" {
			t.Errorf("Expected script name 'pending-analysis', got %s", retrieved.ScriptName)
		}
		if retrieved.WorkflowID != "test-workflow-id" {
			t.Errorf("Expected workflow ID 'test-workflow-id', got %s", retrieved.WorkflowID)
		}
		if retrieved.RunID != "test-run-id" {
			t.Errorf("Expected run ID 'test-run-id', got %s", retrieved.RunID)
		}
		if retrieved.Status != "RUNNING" {
			t.Errorf("Expected status 'RUNNING', got %s", retrieved.Status)
		}
	})

	runTest(t, "skipped workflow run completion time", func(t *testing.T, s store.Store) {
		ctx := context.Background()
		wfID, runID := "skip-idx-wf", "skip-idx-run"
		started := time.Now().UTC().Add(-2 * time.Minute).Truncate(time.Millisecond)
		if _, err := s.InsertWorkflowRun(ctx, wfID, runID, "x.star", json.RawMessage(`{}`), started, nil, true); err != nil {
			t.Fatalf("InsertWorkflowRun: %v", err)
		}
		skipRun, err := s.GetWorkflowRun(ctx, wfID, runID)
		if err != nil {
			t.Fatalf("GetWorkflowRun: %v", err)
		}
		if skipRun.Status != "INDEXING_SKIPPED" || !skipRun.SkipIndexing {
			t.Fatalf("expected INDEXING_SKIPPED + skip_indexing, got status=%q skip=%v", skipRun.Status, skipRun.SkipIndexing)
		}
		completed := started.Add(90 * time.Second)
		err = s.UpdateSkippedWorkflowRunCompletedAt(ctx, wfID, runID, completed)
		if err != nil {
			t.Fatalf("UpdateSkippedWorkflowRunCompletedAt: %v", err)
		}
		skipRun, err = s.GetWorkflowRun(ctx, wfID, runID)
		if err != nil {
			t.Fatalf("GetWorkflowRun after update: %v", err)
		}
		if skipRun.CompletedAt == nil || !skipRun.CompletedAt.Equal(completed) {
			t.Fatalf("expected completed_at=%v, got %v", completed, skipRun.CompletedAt)
		}
	})

	runTest(t, "workflow run with continue-as-new linkage", func(t *testing.T, s store.Store) {
		ctx := context.Background()

		// Insert original workflow run
		originalRunID := "original-run-id"
		_, err := s.InsertWorkflowRun(
			ctx,
			"linked-workflow",
			originalRunID,
			"test-script.star",
			json.RawMessage(`{"reason": "initial"}`),
			time.Now(),
			nil,   // No previous run
			false, // skipIndexing
		)
		if err != nil {
			t.Fatalf("Failed to insert original run: %v", err)
		}

		// Insert continued workflow run that links to the original
		continuedRunID := "continued-run-id"
		_, err = s.InsertWorkflowRun(
			ctx,
			"linked-workflow", // Same workflow ID
			continuedRunID,    // Different run ID
			"test-script.star",
			json.RawMessage(`{"reason": "restart"}`),
			time.Now(),
			&originalRunID, // Links to original
			false,          // skipIndexing
		)
		if err != nil {
			t.Fatalf("Failed to insert continued run: %v", err)
		}

		// Verify the linkage
		retrieved, err := s.GetWorkflowRun(ctx, "linked-workflow", continuedRunID)
		if err != nil {
			t.Fatalf("Failed to get continued run: %v", err)
		}

		if retrieved.PreviousRunID == nil {
			t.Error("Expected PreviousRunID to be set")
		} else if *retrieved.PreviousRunID != originalRunID {
			t.Errorf("Expected previous run ID %s, got %s", originalRunID, *retrieved.PreviousRunID)
		}

		// Verify original run is still accessible
		originalRetrieved, err := s.GetWorkflowRun(ctx, "linked-workflow", originalRunID)
		if err != nil {
			t.Fatalf("Failed to get original run: %v", err)
		}

		if originalRetrieved.PreviousRunID != nil {
			t.Errorf("Expected original run to have no previous, got %v", originalRetrieved.PreviousRunID)
		}
	})

	runTest(t, "workflow run not found", func(t *testing.T, s store.Store) {
		ctx := context.Background()

		// Test retrieving non-existent workflow run
		_, err := s.GetWorkflowRun(ctx, "non-existent-workflow", "non-existent-run")
		if !errors.Is(err, store.ErrRowNotFound) {
			t.Fatalf("Expected ErrRowNotFound for non-existent workflow run, but got: %v", err)
		}
	})

	runTest(t, "workflow run tenant isolation", func(t *testing.T, s store.Store) {
		tenantA := uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
		tenantB := uuid.MustParse("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb")
		ctxA := tenant.NewContext(context.Background(), &tenant.TenantContext{SelectedTenants: []uuid.UUID{tenantA}})
		ctxB := tenant.NewContext(context.Background(), &tenant.TenantContext{SelectedTenants: []uuid.UUID{tenantB}})

		_, err := s.InsertWorkflowRun(ctxA, "wf-tenant-a", "run-a", "script-a", json.RawMessage(`{}`), time.Now(), nil, false)
		if err != nil {
			t.Fatalf("Failed to insert tenant A run: %v", err)
		}
		_, err = s.InsertWorkflowRun(ctxB, "wf-tenant-b", "run-b", "script-b", json.RawMessage(`{}`), time.Now(), nil, false)
		if err != nil {
			t.Fatalf("Failed to insert tenant B run: %v", err)
		}

		// Tenant A can see its own run
		run, err := s.GetWorkflowRun(ctxA, "wf-tenant-a", "run-a")
		if err != nil {
			t.Fatalf("Tenant A should see own run: %v", err)
		}
		if run.TenantUUID != tenantA {
			t.Errorf("Expected tenant UUID %v, got %v", tenantA, run.TenantUUID)
		}

		// Tenant A cannot see tenant B's run
		_, err = s.GetWorkflowRun(ctxA, "wf-tenant-b", "run-b")
		if !errors.Is(err, store.ErrRowNotFound) {
			t.Errorf("Tenant A should not see tenant B's run, got: %v", err)
		}

		// Nil context resolves to default tenant, so it cannot see tenant-scoped rows.
		_, err = s.GetWorkflowRun(context.Background(), "wf-tenant-a", "run-a")
		if !errors.Is(err, store.ErrRowNotFound) {
			t.Errorf("Nil context should not see tenant A's run, got: %v", err)
		}
		_, err = s.GetWorkflowRun(context.Background(), "wf-tenant-b", "run-b")
		if !errors.Is(err, store.ErrRowNotFound) {
			t.Errorf("Nil context should not see tenant B's run, got: %v", err)
		}
	})

	runTest(t, "workflow run insert uses tenant from context", func(t *testing.T, s store.Store) {
		tenantUUID := uuid.MustParse("cccccccc-cccc-cccc-cccc-cccccccccccc")
		ctxTenant := tenant.NewContext(context.Background(), &tenant.TenantContext{SelectedTenants: []uuid.UUID{tenantUUID}})

		_, err := s.InsertWorkflowRun(ctxTenant, "wf-ctx-tenant", "run-ctx", "script-ctx", json.RawMessage(`{}`), time.Now(), nil, false)
		if err != nil {
			t.Fatalf("Failed to insert run: %v", err)
		}

		// Retrieve with the same tenant context to verify the stored tenant UUID.
		run, err := s.GetWorkflowRun(ctxTenant, "wf-ctx-tenant", "run-ctx")
		if err != nil {
			t.Fatalf("Failed to get run: %v", err)
		}
		if run.TenantUUID != tenantUUID {
			t.Errorf("Expected stored tenant UUID %v, got %v", tenantUUID, run.TenantUUID)
		}
	})

	runTest(t, "workflow run same tenant conflict returns existing ID", func(t *testing.T, s store.Store) {
		// Insert with nil context (gets default tenant)
		firstID, err := s.InsertWorkflowRun(context.Background(), "wf-conflict", "run-conflict", "script-conflict", json.RawMessage(`{}`), time.Now(), nil, false)
		if err != nil {
			t.Fatalf("Failed to insert first run: %v", err)
		}

		// Insert same (workflow_id, run_id) with same tenant context (nil = default)
		conflictID, err := s.InsertWorkflowRun(context.Background(), "wf-conflict", "run-conflict", "script-conflict", json.RawMessage(`{}`), time.Now(), nil, false)
		if err != nil {
			t.Fatalf("Conflict path should succeed: %v", err)
		}

		if conflictID != firstID {
			t.Errorf("Conflict path should return original ID %d, got %d", firstID, conflictID)
		}
	})

	runTest(t, "update scoped to tenant does not affect other tenants", func(t *testing.T, s store.Store) {
		tenantA := uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
		tenantB := uuid.MustParse("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb")
		ctxA := tenant.NewContext(context.Background(), &tenant.TenantContext{SelectedTenants: []uuid.UUID{tenantA}})
		ctxB := tenant.NewContext(context.Background(), &tenant.TenantContext{SelectedTenants: []uuid.UUID{tenantB}})

		// Use different (workflow_id, run_id) per tenant to avoid hitting the old
		// UNIQUE(workflow_id, run_id) constraint that still exists before MR3.
		_, err := s.InsertWorkflowRun(ctxA, "wf-scope-a", "run-1", "script-a", json.RawMessage(`{}`), time.Now(), nil, false)
		if err != nil {
			t.Fatalf("Failed to insert tenant A run: %v", err)
		}
		_, err = s.InsertWorkflowRun(ctxB, "wf-scope-b", "run-1", "script-b", json.RawMessage(`{}`), time.Now(), nil, false)
		if err != nil {
			t.Fatalf("Failed to insert tenant B run: %v", err)
		}

		// UpdateWorkflowRunScriptID with tenant A context
		scriptID := uuid.New()
		err = s.UpdateWorkflowRunScriptID(ctxA, "wf-scope-a", "run-1", scriptID)
		if err != nil {
			t.Fatalf("Failed to update script ID: %v", err)
		}

		// Verify tenant A's row was updated
		runA, err := s.GetWorkflowRun(ctxA, "wf-scope-a", "run-1")
		if err != nil {
			t.Fatalf("Failed to get tenant A run: %v", err)
		}
		if runA.ScriptID == nil || *runA.ScriptID != scriptID {
			t.Errorf("Tenant A script_id should be %v, got %v", scriptID, runA.ScriptID)
		}

		// Verify tenant B's row was NOT updated
		runB, err := s.GetWorkflowRun(ctxB, "wf-scope-b", "run-1")
		if err != nil {
			t.Fatalf("Failed to get tenant B run: %v", err)
		}
		if runB.ScriptID != nil {
			t.Errorf("Tenant B script_id should be nil, got %v", runB.ScriptID)
		}
	})
	runTest(t, "workflow run different tenant creates separate row", func(t *testing.T, s store.Store) {
		tenantUUID := uuid.MustParse("dddddddd-dddd-dddd-dddd-dddddddddddd")
		ctxTenant := tenant.NewContext(context.Background(), &tenant.TenantContext{SelectedTenants: []uuid.UUID{tenantUUID}})
		ctxDefault := context.Background()

		firstID, err := s.InsertWorkflowRun(ctxDefault, "wf-cross", "run-cross", "script-cross", json.RawMessage(`{}`), time.Now(), nil, false)
		if err != nil {
			t.Fatalf("Failed to insert default-tenant run: %v", err)
		}

		secondID, err := s.InsertWorkflowRun(ctxTenant, "wf-cross", "run-cross", "script-cross", json.RawMessage(`{}`), time.Now(), nil, false)
		if err != nil {
			t.Fatalf("Different tenant insert should succeed: %v", err)
		}

		if secondID == firstID {
			t.Errorf("Different tenant should create a new row, got same ID %d", firstID)
		}

		run1, err := s.GetWorkflowRun(ctxDefault, "wf-cross", "run-cross")
		if err != nil {
			t.Fatalf("Failed to get default-tenant run: %v", err)
		}
		if run1.TenantUUID != tenant.DefaultTenantUUID {
			t.Errorf("Default-tenant run: got TenantUUID %v, want %v", run1.TenantUUID, tenant.DefaultTenantUUID)
		}

		run2, err := s.GetWorkflowRun(ctxTenant, "wf-cross", "run-cross")
		if err != nil {
			t.Fatalf("Failed to get custom tenant run: %v", err)
		}
		if run2.TenantUUID != tenantUUID {
			t.Errorf("Custom tenant run: got TenantUUID %v, want %v", run2.TenantUUID, tenantUUID)
		}
	})

	runTest(t, "get running workflow runs", func(t *testing.T, s store.Store) {
		tenantA := uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
		tenantB := uuid.MustParse("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb")
		ctxA := tenantcontext.WithTenantUUIDInContext(t.Context(), tenantA.String())
		ctxB := tenantcontext.WithTenantUUIDInContext(t.Context(), tenantB.String())
		ctxDefault := tenantcontext.WithTenantUUIDInContext(t.Context(), tenant.DefaultTenantUUID.String())

		for _, row := range []struct {
			ctx        context.Context
			workflowID string
			skip       bool
		}{
			{ctx: ctxA, workflowID: "running-a"},
			{ctx: ctxB, workflowID: "running-b"},
			{ctx: ctxDefault, workflowID: "running-default"},
			{ctx: ctxA, workflowID: "not-running-a", skip: true},
		} {
			if _, err := s.InsertWorkflowRun(row.ctx, row.workflowID, "run-1", "script.star", json.RawMessage(`{}`), time.Now(), nil, row.skip); err != nil {
				t.Fatalf("InsertWorkflowRun(%q) failed: %v", row.workflowID, err)
			}
		}

		assertWorkflowIDs := func(ctx context.Context, want ...string) {
			t.Helper()
			runs, err := s.GetRunningWorkflowRuns(ctx)
			if err != nil {
				t.Fatalf("GetRunningWorkflowRuns failed: %v", err)
			}
			got := make(map[string]bool, len(runs))
			for _, run := range runs {
				got[run.WorkflowID] = true
				if run.Status != "RUNNING" {
					t.Errorf("workflow %q status = %q, want RUNNING", run.WorkflowID, run.Status)
				}
			}
			if len(got) != len(want) {
				t.Fatalf("workflow IDs = %v, want %v", got, want)
			}
			for _, workflowID := range want {
				if !got[workflowID] {
					t.Errorf("workflow IDs = %v, missing %q", got, workflowID)
				}
			}
		}

		assertWorkflowIDs(ctxA, "running-a")
		assertWorkflowIDs(ctxB, "running-b")
		assertWorkflowIDs(ctxDefault, "running-default")
		// A tenant-less context scopes to the default tenant instead of
		// widening to every tenant's runs.
		assertWorkflowIDs(t.Context(), "running-default")
	})
}

// Helper function for creating time pointers in tests
func timePtr(t time.Time) *time.Time {
	return &t
}

func entrypointTests(t *testing.T, runTest storeTestRunner) {
	runTest(t, "non-existent script ID returns empty slice", func(t *testing.T, s store.Store) {
		ctx := t.Context()
		nonExistentID := uuid.New()

		entrypoints, err := s.GetEntrypointsByScriptID(ctx, nonExistentID, scriptrt.EntrypointTypeSchedule)
		if err != nil {
			t.Fatalf("expected no error for non-existent script, got: %v", err)
		}
		if entrypoints == nil {
			t.Fatal("expected non-nil slice, got nil")
		}
		if len(entrypoints) != 0 {
			t.Fatalf("expected empty slice for non-existent script, got %d entrypoints", len(entrypoints))
		}
	})

	runTest(t, "archived script returns empty slice", func(t *testing.T, s store.Store) {
		ctx := t.Context()
		scriptName := "archived-script.star"
		scriptContents := "def workflow(): pass"

		// Create script
		script, err := s.AddNewScript(ctx, scriptName, scriptContents, store.DefaultUser)
		if err != nil {
			t.Fatalf("failed to add script: %v", err)
		}

		// Archive it
		err = s.ArchiveScriptsByName(ctx, scriptName, store.DefaultUser)
		if err != nil {
			t.Fatalf("failed to archive script: %v", err)
		}

		// Query for entrypoints
		entrypoints, err := s.GetEntrypointsByScriptID(ctx, script.ID, scriptrt.EntrypointTypeSchedule)
		if err != nil {
			t.Fatalf("expected no error for archived script, got: %v", err)
		}
		if entrypoints == nil {
			t.Fatal("expected non-nil slice, got nil")
		}
		if len(entrypoints) != 0 {
			t.Fatalf("expected empty slice for archived script, got %d entrypoints", len(entrypoints))
		}
	})

	runTest(t, "valid script with no entrypoints returns empty slice", func(t *testing.T, s store.Store) {
		ctx := t.Context()
		scriptName := "no-entrypoints.star"
		scriptContents := "def workflow(): pass"

		// Create script (entrypoints not registered in store unit tests)
		script, err := s.AddNewScript(ctx, scriptName, scriptContents, store.DefaultUser)
		if err != nil {
			t.Fatalf("failed to add script: %v", err)
		}

		// Query for entrypoints
		entrypoints, err := s.GetEntrypointsByScriptID(ctx, script.ID, scriptrt.EntrypointTypeSchedule)
		if err != nil {
			t.Fatalf("expected no error, got: %v", err)
		}
		if entrypoints == nil {
			t.Fatal("expected non-nil slice, got nil")
		}
		if len(entrypoints) != 0 {
			t.Fatalf("expected empty slice (no entrypoints registered), got %d entrypoints", len(entrypoints))
		}
	})

	runTest(t, "script versioning - different versions can be queried independently", func(t *testing.T, s store.Store) {
		ctx := t.Context()
		scriptName := "versioned-script.star"

		// Create version 1
		script1, err := s.AddNewScript(ctx, scriptName, "def workflow_v1(): pass", store.DefaultUser)
		if err != nil {
			t.Fatalf("failed to add script v1: %v", err)
		}

		// Create version 2 with same name
		script2, err := s.AddNewScript(ctx, scriptName, "def workflow_v2(): pass", store.DefaultUser)
		if err != nil {
			t.Fatalf("failed to add script v2: %v", err)
		}

		// Query for v1 entrypoints
		entrypoints1, err := s.GetEntrypointsByScriptID(ctx, script1.ID, scriptrt.EntrypointTypeSchedule)
		if err != nil {
			t.Fatalf("failed to query v1 entrypoints: %v", err)
		}
		if entrypoints1 == nil {
			t.Fatal("expected non-nil slice for v1")
		}

		// Query for v2 entrypoints
		entrypoints2, err := s.GetEntrypointsByScriptID(ctx, script2.ID, scriptrt.EntrypointTypeSchedule)
		if err != nil {
			t.Fatalf("failed to query v2 entrypoints: %v", err)
		}
		if entrypoints2 == nil {
			t.Fatal("expected non-nil slice for v2")
		}

		// Both should return non-nil slices (can query each version independently)
	})
}

// Test workflow archiving behavior - ensures workflows are properly filtered when scripts are archived
func testWorkflowArchivingBehavior(t *testing.T, s store.Store) {
	ctx := context.Background()
	scriptName := "test-archiving-script"
	workflowName := "test-archiving-workflow"
	maxConcurrency := 10

	// 1. Add a script and attach a workflow to it
	_, err := s.AddNewScript(ctx, scriptName, "def test_workflow(): pass", store.DefaultUser)
	if err != nil {
		t.Fatalf("failed to add first script: %v", err)
	}

	// Attach workflow to the script
	err = s.UpsertWorkflow(ctx, scriptName, workflowName, &maxConcurrency)
	if err != nil {
		t.Fatalf("failed to upsert workflow: %v", err)
	}

	// 2. Add another version of same script with same name
	_, err = s.AddNewScript(ctx, scriptName, "def test_workflow(): pass # updated version", store.DefaultUser)
	if err != nil {
		t.Fatalf("failed to add second script version: %v", err)
	}

	// Verify we have 2 script versions
	allScripts, err := s.GetAllScripts(ctx, scriptName)
	if err != nil {
		t.Fatalf("failed to get all scripts: %v", err)
	}
	if len(allScripts) != 2 {
		t.Fatalf("expected 2 script versions, got %d", len(allScripts))
	}

	// 3. Ensure GetWorkflows returns only one result and verify all properties match
	workflows, err := s.GetWorkflows(ctx)
	if err != nil {
		t.Fatalf("failed to get workflows: %v", err)
	}
	if len(workflows) != 1 {
		t.Fatalf("expected 1 workflow, got %d", len(workflows))
	}

	workflow := workflows[0]
	if workflow.ScriptName != scriptName {
		t.Fatalf("expected script name %s, got %s", scriptName, workflow.ScriptName)
	}
	if workflow.WorkflowName != workflowName {
		t.Fatalf("expected workflow name %s, got %s", workflowName, workflow.WorkflowName)
	}

	// 4. Ensure GetWorkflow also returns that result
	singleWorkflow, err := s.GetWorkflow(ctx, scriptName, workflowName)
	if err != nil {
		t.Fatalf("failed to get single workflow: %v", err)
	}
	if singleWorkflow.ScriptName != scriptName {
		t.Fatalf("expected script name %s, got %s", scriptName, singleWorkflow.ScriptName)
	}
	if singleWorkflow.WorkflowName != workflowName {
		t.Fatalf("expected workflow name %s, got %s", workflowName, singleWorkflow.WorkflowName)
	}

	// 5. Archive the script
	err = s.ArchiveScriptsByName(ctx, scriptName, store.DefaultUser)
	if err != nil {
		t.Fatalf("failed to archive script: %v", err)
	}

	// 6. Ensure GetWorkflows returns none
	workflows, err = s.GetWorkflows(ctx)
	if err != nil {
		t.Fatalf("failed to get workflows after archiving: %v", err)
	}
	if len(workflows) != 0 {
		t.Fatalf("expected 0 workflows after archiving, got %d", len(workflows))
	}

	// 7. Ensure GetWorkflow returns none
	_, err = s.GetWorkflow(ctx, scriptName, workflowName)
	if !errors.Is(err, store.ErrRowNotFound) {
		t.Fatalf("expected ErrRowNotFound for archived script workflow, got: %v", err)
	}
}
