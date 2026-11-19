// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/bazelbuild/rules_go/go/runfiles"

	"github.com/dsx-ai-factory/remediation-orchestrator/integration/sim/s3rustfssim"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/results"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
)

// loadSchemaExample loads complete synthetic examples to exercise nested result parsing.
func loadSchemaExample(t *testing.T, filename string) []byte {
	t.Helper()

	rf, err := runfiles.New()
	if err != nil {
		t.Fatalf("Failed to initialize runfiles: %v", err)
	}

	path, err := rf.Rlocation(filepath.Join("nv_maestro", "validation", "schemas", "1.0.2", "examples", filename))
	if err != nil {
		t.Fatalf("Failed to locate %s: %v", filename, err)
	}

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("Failed to read %s: %v", filename, err)
	}

	return data
}

// loadV3ResultsExample loads a 3.0.0 results example from the schema runfiles.
func loadV3ResultsExample(t *testing.T, filename string) []byte {
	t.Helper()

	rf, err := runfiles.New()
	if err != nil {
		t.Fatalf("Failed to initialize runfiles: %v", err)
	}

	path, err := rf.Rlocation(filepath.Join("nv_maestro", "validation", "schemas", "3.0.0", "examples", "results", filename))
	if err != nil {
		t.Fatalf("Failed to locate %s: %v", filename, err)
	}

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("Failed to read %s: %v", filename, err)
	}

	return data
}

// withScreentestResultsModules returns standard module configuration for screentest results integration tests.
// Tests should add their WithScript and testing module config before calling this helper.
func withScreentestResultsModules() []TestOption {
	return []TestOption{
		WithModuleConfig("screentest", ""),
		WithModuleConfig("slurm", `
sync_interval = "5m"
breakfix_batch_size = 5
scontrol_node_tag = "scontrol-host"
managed_cluster_ids = ["test-cluster"]`),
		WithModuleConfig("history", ""),
		WithModuleConfig("noderegistry", ""),
		WithModuleConfig("command", `execution_method = "ssh"
default_timeout = "1m"`),
		WithModuleConfig("ssh", `
user = "testuser"
password = "testpassword"
allow_insecure_host_key = true`),
	}
}

// TestScreentestResults_ParseSNSTPassed tests parsing a successful SNST result
func TestScreentestResults_ParseSNSTPassed(t *testing.T) {
	t.Parallel()

	// Use minimal valid SNST data to avoid workflow parameter size limits
	// Larger schema examples are exercised separately through the disk file source.
	minimalSNSTData := `{
		"id": "550e8400-e29b-41d4-a716-446655440001",
		"schema_version": "1.0.2",
		"date_time": 1609459200,
		"name": "SNST Test",
		"passed": true,
		"workflow": "screen_test",
		"members": ["host1.example.com"],
		"results": {
			"artifacts/test1/results.json": {"result": "PASS", "category": "HEALTH", "message": "Test passed"},
			"artifacts/test2/results.json": {"result": "PASS", "category": "HEALTH", "message": "Test passed"}
		},
		"extended_results": {}
	}`

	script := `
def test_parse_snst_passed():
    """Test parsing a successful SNST result

    Returns:
        any: workflow result.
    """
    # Create file with minimal SNST data (unique filename to avoid test collision)
    file = testing.create_file("test1_snst_passed.json", """` + minimalSNSTData + `""")

    # Parse and store
    result = screentest.parse_results(file)

    testing.assert(result.is_overall_passed, True)
    # Note: 2 tests because we have 2 entries in "results" dict
    testing.assert(result.passed_test_count, 2)
    testing.assert(result.failed_test_count, 0)
    testing.assert(len(result.failed_hostnames), 0)
    if result.summary_id <= 0:
        fail("Expected valid summary_id, got %d" % result.summary_id)

    return result

register_workflow(test_parse_snst_passed)
`

	env := NewTestEnvironment(t,
		append([]TestOption{
			WithScript("test.star", script),
			WithModuleConfig("testing", "register_memory_file_source = true"),
		}, withScreentestResultsModules()...)...,
	)

	// Create FK constraint entry in screentest_runs
	_, err := env.Pool.Exec(t.Context(), `
		INSERT INTO screentest_runs (tenant_uuid, workflow_id, run_id, script_name, entrypoint_name, node_selection, max_parallel_tests, requested_by)
		VALUES ($1, 'wf-001', 'integration-test-snst-001', 'test.star', 'test_parse_snst_passed', '{}'::jsonb, 1, 'test-user')
	`, tenant.DefaultTenantUUID)
	if err != nil {
		t.Fatal(err)
	}

	// Run workflow (data is embedded in script, no parameters needed)
	workflowRun := env.RunWorkflow("test.star", "test_parse_snst_passed", nil)
	err = workflowRun.Get(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}

	// Verify integration: Starlark API → Activity → Database
	// (Unit tests validate detailed field values)
	// Use workflow's run_id since parse_results now extracts it from context
	var testType string
	err = env.Pool.QueryRow(t.Context(), `
		SELECT test_type FROM screentest_run_summaries
		WHERE run_id = $1
	`, workflowRun.GetRunID()).Scan(&testType)
	if err != nil {
		t.Fatal(err)
	}

	if testType != "SNST" {
		t.Errorf("expected test_type=SNST (single node detection), got %s", testType)
	}
}

// TestScreentestResults_ParseMNSTFailed tests parsing a failed MNST result
func TestScreentestResults_ParseMNSTFailed(t *testing.T) {
	t.Parallel()

	// Use minimal valid MNST failed data
	minimalMNSTFailData := `{
		"id": "550e8400-e29b-41d4-a716-446655440002",
		"schema_version": "1.0.2",
		"date_time": 1609459200,
		"name": "MNST Test",
		"passed": false,
		"workflow": "screen_test",
		"members": ["host1.example.com", "host2.example.com"],
		"failed_members": ["host1.example.com"],
		"results": {
			"artifacts/test1/results.json": {"result": "FAIL", "category": "HEALTH", "message": "Test failed"},
			"artifacts/test2/results.json": {"result": "PASS", "category": "HEALTH", "message": "Test passed"}
		},
		"extended_results": {
			"artifacts/test1/extended_results.json": {
				"test_suites": [{"nodes": ["host1", "host2"], "passed": false}]
			}
		}
	}`

	script := `
def test_parse_mnst_failed():
    """Test parsing a failed MNST result

    Returns:
        any: workflow result.
    """
    file = testing.create_file("test2_mnst_failed.json", """` + minimalMNSTFailData + `""")
    result = screentest.parse_results(file)

    # Verify parsing succeeded even though test failed
    testing.assert(result.is_overall_passed, False)
    if result.failed_test_count <= 0:
        fail("Expected some failed tests")
    if len(result.failed_hostnames) <= 0:
        fail("Expected failed hosts")
    if len(result.failed_tests) <= 0:
        fail("Expected failed test names")
    if result.summary_id <= 0:
        fail("Expected valid summary_id")

    return result

register_workflow(test_parse_mnst_failed)
`

	env := NewTestEnvironment(t,
		append([]TestOption{
			WithScript("test.star", script),
			WithModuleConfig("testing", "register_memory_file_source = true"),
		}, withScreentestResultsModules()...)...,
	)

	_, err := env.Pool.Exec(t.Context(), `
		INSERT INTO screentest_runs (tenant_uuid, workflow_id, run_id, script_name, entrypoint_name, node_selection, max_parallel_tests, requested_by)
		VALUES ($1, 'wf-002', 'integration-test-mnst-002', 'test.star', 'test_parse_mnst_failed', '{}'::jsonb, 1, 'test-user')
	`, tenant.DefaultTenantUUID)
	if err != nil {
		t.Fatal(err)
	}

	workflowRun := env.RunWorkflow("test.star", "test_parse_mnst_failed", nil)
	err = workflowRun.Get(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}

	// Verify summary shows failure
	var summary struct {
		OverallPassed bool
		TotalTests    int
		FailedTests   int
		TestType      string
	}
	err = env.Pool.QueryRow(t.Context(), `
		SELECT overall_passed, total_tests, failed_tests, test_type
		FROM screentest_run_summaries WHERE run_id = $1
	`, workflowRun.GetRunID()).Scan(&summary.OverallPassed, &summary.TotalTests, &summary.FailedTests, &summary.TestType)
	if err != nil {
		t.Fatal(err)
	}

	if summary.OverallPassed {
		t.Errorf("expected overall failure, got OverallPassed=true")
	}
	if summary.TotalTests <= 0 {
		t.Errorf("expected tests to be recorded, got TotalTests=%d", summary.TotalTests)
	}
	if summary.FailedTests <= 0 {
		t.Errorf("expected failed tests, got FailedTests=%d", summary.FailedTests)
	}
	if summary.TestType != "MNST" {
		t.Errorf("expected TestType=MNST, got %s", summary.TestType)
	}
}

// TestScreentestResults_Idempotency tests that parsing is idempotent
func TestScreentestResults_Idempotency(t *testing.T) {
	t.Parallel()

	minimalData := `{
		"id": "550e8400-e29b-41d4-a716-446655440003",
		"schema_version": "1.0.2",
		"date_time": 1609459200,
		"name": "Idempotency Test",
		"passed": true,
		"workflow": "screen_test",
		"members": ["host1.example.com"],
		"results": {
			"artifacts/test1/results.json": {"result": "PASS", "category": "HEALTH", "message": "Test passed"}
		},
		"extended_results": {}
	}`

	script := `
def test_idempotency():
    """Test that parsing the same data twice is idempotent

    Returns:
        any: workflow result.
    """
    file = testing.create_file("test3_idempotency.json", """` + minimalData + `""")

    # Parse twice with same run_id
    result1 = screentest.parse_results(file)
    result2 = screentest.parse_results(file)

    # Should return same summary_id (UPSERT)
    testing.assert(result1.summary_id, result2.summary_id)

    # Results should be identical
    testing.assert(result1.is_overall_passed, result2.is_overall_passed)
    testing.assert(result1.total_test_count, result2.total_test_count)

    return result2

register_workflow(test_idempotency)
`

	env := NewTestEnvironment(t,
		append([]TestOption{
			WithScript("test.star", script),
			WithModuleConfig("testing", "register_memory_file_source = true"),
		}, withScreentestResultsModules()...)...,
	)

	workflowRun := env.RunWorkflow("test.star", "test_idempotency", nil)
	err := workflowRun.Get(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}

	// Verify only one summary exists (UPSERT should update, not insert)
	// Use workflow's actual run_id from context
	var count int
	err = env.Pool.QueryRow(t.Context(),
		`SELECT COUNT(*) FROM screentest_run_summaries WHERE run_id = $1`,
		workflowRun.GetRunID()).Scan(&count)
	if err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Errorf("expected exactly one summary (UPSERT should update, not insert), got %d", count)
	}

	// Verify result count hasn't changed (idempotent behavior)
	var resultCount int
	err = env.Pool.QueryRow(t.Context(), `
		SELECT COUNT(*)
		FROM screentest_run_results r
		JOIN screentest_run_summaries s ON r.summary_id = s.id
		WHERE s.run_id = $1
	`, workflowRun.GetRunID()).Scan(&resultCount)
	if err != nil {
		t.Fatal(err)
	}
	if resultCount != 1 {
		t.Errorf("expected idempotent behavior: same result count after 2 parses, got %d", resultCount)
	}
}

// TestScreentestResults_ParseError tests handling of malformed data
func TestScreentestResults_ParseError(t *testing.T) {
	t.Parallel()

	script := `
def test_parse_error():
    """Test that parse errors fail the workflow with clear error"""
    # Create malformed JSON
    file = testing.create_file("malformed.json", "{ invalid json }")

    # This should fail the workflow with non-retryable error
    result = screentest.parse_results(file)

    # Should not reach here - workflow should fail above
    fail("Expected workflow to fail on parse error")

register_workflow(test_parse_error)
`

	env := NewTestEnvironment(t,
		append([]TestOption{
			WithScript("test.star", script),
			WithModuleConfig("testing", "register_memory_file_source = true"),
		}, withScreentestResultsModules()...)...,
	)

	_, err := env.Pool.Exec(t.Context(), `
		INSERT INTO screentest_runs (tenant_uuid, workflow_id, run_id, script_name, entrypoint_name, node_selection, max_parallel_tests, requested_by)
		VALUES ($1, 'wf-004', 'integration-test-error-004', 'test.star', 'test_parse_error', '{}'::jsonb, 1, 'test-user')
	`, tenant.DefaultTenantUUID)
	if err != nil {
		t.Fatal(err)
	}

	workflowRun := env.RunWorkflow("test.star", "test_parse_error", nil)
	err = workflowRun.Get(t.Context(), nil)

	// Expect workflow to fail with parse error
	if err == nil {
		t.Fatal("Expected workflow to fail with parse error, but it succeeded")
	}

	// Verify error message contains "parse" or "ParseError"
	errMsg := err.Error()
	if !strings.Contains(strings.ToLower(errMsg), "parse") {
		t.Errorf("Expected error message to contain 'parse', got: %s", errMsg)
	}

	// Verify no summary was created for failed parse
	var count int
	err = env.Pool.QueryRow(t.Context(),
		`SELECT COUNT(*) FROM screentest_run_summaries WHERE run_id = 'integration-test-error-004'`).Scan(&count)
	if err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Errorf("expected no summary for failed parse, got %d", count)
	}
}

// TestScreentestResults_SchemaSNST covers the complete single-node example, including nested diagnostics.
func TestScreentestResults_SchemaSNST(t *testing.T) {
	t.Parallel()

	syntheticData := loadSchemaExample(t, "snst_passed.json")

	// Write to temp file for disk file source
	tempDir := t.TempDir()
	tempFile := filepath.Join(tempDir, "snst_passed.json")
	if err := os.WriteFile(tempFile, syntheticData, 0o644); err != nil {
		t.Fatal(err)
	}

	script := `
def test_schema_snst():
    """Parse a complete synthetic single-node result

    Returns:
        any: workflow result.
    """
    # Read synthetic data from disk file source
    file = testing.read_file("test_files_disk", "` + tempFile + `")

    # Parse and store (identical to production workflow)
    result = screentest.parse_results(file)

    if result.summary_id <= 0:
        fail("Expected valid summary_id, got %d" % result.summary_id)
    if result.total_test_count <= 0:
        fail("Expected tests to be recorded, got total_tests=%d" % result.total_test_count)

    # Verify it correctly identified as SNST (single node) with passing results
    testing.assert(result.is_overall_passed, True)

    # Verify counts are consistent for passing test
    if result.passed_test_count != result.total_test_count:
        fail("Expected all tests passed, got passed=%d total=%d" % (result.passed_test_count, result.total_test_count))
    if result.failed_test_count != 0:
        fail("Expected no failed tests, got %d" % result.failed_test_count)

    # Verify no failures recorded
    if len(result.failed_hostnames) > 0:
        fail("Expected no failed hostnames, got %s" % result.failed_hostnames)
    if len(result.failed_tests) > 0:
        fail("Expected no failed tests, got %s" % result.failed_tests)

    return result

register_workflow(test_schema_snst)
`

	env := NewTestEnvironment(t,
		append([]TestOption{
			WithScript("test.star", script),
			WithModuleConfig("testing", `
register_memory_file_source = true
register_disk_file_source = true`),
		}, withScreentestResultsModules()...)...,
	)

	// Create FK constraint entry
	_, err := env.Pool.Exec(t.Context(), `
		INSERT INTO screentest_runs (tenant_uuid, workflow_id, run_id, script_name, entrypoint_name, node_selection, max_parallel_tests, requested_by)
		VALUES ($1, 'wf-schema-snst', 'schema-snst-001', 'test.star', 'test_schema_snst', '{}'::jsonb, 1, 'test-user')
	`, tenant.DefaultTenantUUID)
	if err != nil {
		t.Fatal(err)
	}

	// Run workflow with synthetic data
	workflowRun := env.RunWorkflow("test.star", "test_schema_snst", nil)
	err = workflowRun.Get(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}

	// Verify database contains the parsed synthetic results
	var summary struct {
		OverallPassed bool
		TotalTests    int
		PassedTests   int
		TestType      string
	}
	err = env.Pool.QueryRow(t.Context(), `
		SELECT overall_passed, total_tests, passed_tests, test_type
		FROM screentest_run_summaries
		WHERE run_id = $1
	`, workflowRun.GetRunID()).Scan(&summary.OverallPassed, &summary.TotalTests, &summary.PassedTests, &summary.TestType)
	if err != nil {
		t.Fatal(err)
	}

	// Verify the schema example parsed correctly
	if !summary.OverallPassed {
		t.Error("expected overall_passed=true for synthetic SNST passed example")
	}
	if summary.TotalTests <= 0 {
		t.Errorf("expected tests to be recorded, got total_tests=%d", summary.TotalTests)
	}
	if summary.PassedTests != summary.TotalTests {
		t.Errorf("expected all tests passed, got passed=%d total=%d", summary.PassedTests, summary.TotalTests)
	}
	if summary.TestType != "SNST" {
		t.Errorf("expected test_type=SNST, got %s", summary.TestType)
	}
}

// TestScreentestResults_SchemaMNST covers the complete multi-node example, including pairwise failures.
func TestScreentestResults_SchemaMNST(t *testing.T) {
	t.Parallel()

	syntheticData := loadSchemaExample(t, "mnst_failed.json")

	// Write to temp file for disk file source
	tempDir := t.TempDir()
	tempFile := filepath.Join(tempDir, "mnst_failed.json")
	if err := os.WriteFile(tempFile, syntheticData, 0o644); err != nil {
		t.Fatal(err)
	}

	script := `
def test_schema_mnst():
    """Parse a complete synthetic multi-node result with failed nodes

    Returns:
        any: workflow result.
    """
    # Read synthetic data from disk file source
    file = testing.read_file("test_files_disk", "` + tempFile + `")

    # Parse and store
    result = screentest.parse_results(file)

    if result.summary_id <= 0:
        fail("Expected valid summary_id, got %d" % result.summary_id)
    if result.total_test_count <= 0:
        fail("Expected tests to be recorded, got total_tests=%d" % result.total_test_count)

    # Verify it correctly identified as MNST (multi-node) with failed results
    testing.assert(result.is_overall_passed, False)
    if result.failed_test_count <= 0:
        fail("Expected failed tests to be recorded, got %d" % result.failed_test_count)

    # Verify counts are consistent
    if result.passed_test_count + result.failed_test_count != result.total_test_count:
        fail("Count mismatch: passed=%d + failed=%d != total=%d" % (result.passed_test_count, result.failed_test_count, result.total_test_count))

    # Verify failures were recorded
    if len(result.failed_hostnames) == 0:
        fail("Expected failed hostnames to be recorded")
    if len(result.failed_tests) == 0:
        fail("Expected failed test names to be recorded")

    return result

register_workflow(test_schema_mnst)
`

	env := NewTestEnvironment(t,
		append([]TestOption{
			WithScript("test.star", script),
			WithModuleConfig("testing", `
register_memory_file_source = true
register_disk_file_source = true`),
		}, withScreentestResultsModules()...)...,
	)

	// Create FK constraint entry
	_, err := env.Pool.Exec(t.Context(), `
		INSERT INTO screentest_runs (tenant_uuid, workflow_id, run_id, script_name, entrypoint_name, node_selection, max_parallel_tests, requested_by)
		VALUES ($1, 'wf-schema-mnst', 'schema-mnst-001', 'test.star', 'test_schema_mnst', '{}'::jsonb, 1, 'test-user')
	`, tenant.DefaultTenantUUID)
	if err != nil {
		t.Fatal(err)
	}

	// Run workflow with synthetic data
	workflowRun := env.RunWorkflow("test.star", "test_schema_mnst", nil)
	err = workflowRun.Get(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}

	// Verify database contains the parsed synthetic results
	var summary struct {
		OverallPassed bool
		TotalTests    int
		FailedTests   int
		TestType      string
	}
	err = env.Pool.QueryRow(t.Context(), `
		SELECT overall_passed, total_tests, failed_tests, test_type
		FROM screentest_run_summaries
		WHERE run_id = $1
	`, workflowRun.GetRunID()).Scan(&summary.OverallPassed, &summary.TotalTests, &summary.FailedTests, &summary.TestType)
	if err != nil {
		t.Fatal(err)
	}

	// Verify the schema example parsed correctly (this is a failed example)
	if summary.OverallPassed {
		t.Error("expected overall_passed=false for synthetic MNST failed example")
	}
	if summary.TotalTests <= 0 {
		t.Errorf("expected tests to be recorded, got total_tests=%d", summary.TotalTests)
	}
	if summary.FailedTests <= 0 {
		t.Errorf("expected failed tests to be recorded, got failed_tests=%d", summary.FailedTests)
	}
	if summary.TestType != "MNST" {
		t.Errorf("expected test_type=MNST, got %s", summary.TestType)
	}
}

// TestScreentestResults_ParseV3MNSTBisection parses a 3.0.0 multi-node record end to end.
func TestScreentestResults_ParseV3MNSTBisection(t *testing.T) {
	t.Parallel()

	data := loadV3ResultsExample(t, "veracity_mnst_bisection.json")

	tempFile := filepath.Join(t.TempDir(), "veracity_mnst_bisection.json")
	if err := os.WriteFile(tempFile, data, 0o644); err != nil {
		t.Fatal(err)
	}

	script := `
def test_parse_v3_mnst():
    """Parse a 3.0.0 multi-node bisection result.

    Returns:
        any: parsed bisection result.
    """
    file = testing.read_file("test_files_disk", "` + tempFile + `")

    result = screentest.parse_results(file)

    if result.summary_id <= 0:
        fail("Expected valid summary_id, got %d" % result.summary_id)
    testing.assert(result.is_overall_passed, False)
    testing.assert(result.failed_test_count, 5)
    testing.assert(result.failed_tests, ["multinccl"])
    testing.assert(result.failed_hostnames, ["n-07"])

    return result

register_workflow(test_parse_v3_mnst)
`

	env := NewTestEnvironment(t,
		append([]TestOption{
			WithScript("test.star", script),
			WithModuleConfig("testing", `
register_memory_file_source = true
register_disk_file_source = true`),
		}, withScreentestResultsModules()...)...,
	)

	_, err := env.Pool.Exec(t.Context(), `
		INSERT INTO screentest_runs (tenant_uuid, workflow_id, run_id, script_name, entrypoint_name, node_selection, max_parallel_tests, requested_by)
		VALUES ($1, 'wf-v3-mnst', 'v3-mnst-001', 'test.star', 'test_parse_v3_mnst', '{}'::jsonb, 1, 'test-user')
	`, tenant.DefaultTenantUUID)
	if err != nil {
		t.Fatal(err)
	}

	workflowRun := env.RunWorkflow("test.star", "test_parse_v3_mnst", nil)
	if err = workflowRun.Get(t.Context(), nil); err != nil {
		t.Fatal(err)
	}

	var summaryID int64
	var testType, schemaVersion string
	err = env.Pool.QueryRow(t.Context(), `
		SELECT id, test_type, schema_version
		FROM screentest_run_summaries
		WHERE run_id = $1
	`, workflowRun.GetRunID()).Scan(&summaryID, &testType, &schemaVersion)
	if err != nil {
		t.Fatal(err)
	}
	if testType != "MNST" {
		t.Errorf("expected test_type=MNST, got %s", testType)
	}
	if schemaVersion != "3.0.0" {
		t.Errorf("expected schema_version=3.0.0, got %s", schemaVersion)
	}

	var resultRows int
	err = env.Pool.QueryRow(t.Context(), `
		SELECT count(*) FROM screentest_run_results WHERE summary_id = $1
	`, summaryID).Scan(&resultRows)
	if err != nil {
		t.Fatal(err)
	}
	if resultRows != 8 {
		t.Errorf("expected 8 screentest_run_results rows, got %d", resultRows)
	}
}

// TestScreentestResults_WithS3RustFSSimulator runs the S3-dependent tests against a single RustFS
// container. Grouping them avoids starting three separate simulators, which was slow and caused flakiness.
func TestScreentestResults_WithS3RustFSSimulator(t *testing.T) {
	t.Parallel()
	s3rustfssimulator, err := s3rustfssim.NewS3RustFSSimulator(t, "objectstore", "configured-results", []string{"maestro", "hobbits"})
	if err != nil {
		t.Fatal(err)
	}
	t.Run("ParseResults_FullResultPath", func(t *testing.T) {
		t.Parallel()
		testScreentestResults_ParseResults_FullResultPath(t, s3rustfssimulator)
	})
	t.Run("ReparseResults", func(t *testing.T) {
		t.Parallel()
		testScreentestResults_ReparseResults(t, s3rustfssimulator)
	})
	t.Run("ReparseResults_EmptyResultPathError", func(t *testing.T) {
		t.Parallel()
		testScreentestResults_ReparseResults_EmptyResultPathError(t, s3rustfssimulator)
	})
	t.Run("ReparseResults_NonS3ResultPath", func(t *testing.T) {
		t.Parallel()
		testScreentestResults_ReparseResults_NonS3ResultPath(t, s3rustfssimulator)
	})
	t.Run("ValidationConfiguredLifecycle", func(t *testing.T) {
		testValidationConfiguredObjectstoreLifecycle(t, s3rustfssimulator)
	})
}

func testValidationConfiguredObjectstoreLifecycle(t *testing.T, s3rustfssimulator *s3rustfssim.S3RustFSSimulator) {
	const scriptName = "validation_configured_objectstore.star"
	const target = "00000000-0000-4000-8000-000000000010"
	const expectedKey = "validation/results/integration-snst/" + target + "/1700000000/combined_results.json"
	const script = `
def exercise():
    """Run the workflow.

    Returns:
        bool: workflow result.
    """
    marker = "configured-validation-result"
    source_json = """{"result":"PASS","category":"SCREEN_TEST","message":"%s","shoreline":{"node_id":"example-node","cluster_name":"example-cluster","notebook_id":"example-notebook","notebook_run_id":"example-run"},"wfrun":{"name":"example-test","image":"example.invalid/screen-test:1","command":"/opt/bin/example-test","version":"1","start":"2023-11-14T22:13:20Z","end":"2023-11-14T22:14:20Z","timings":[],"trace":"example-trace"},"raw_result":{"marker":"%s"}}""" % (marker, marker)
    source = testing.create_file("artifacts/example/results.json", source_json)

    first = validation.aggregate_results_to_file(
        [source],
        "integration-snst",
        "example-workflow",
        "` + target + `",
        ["example-node"],
    )
    second = validation.aggregate_results_to_file(
        [source],
        "integration-snst",
        "example-workflow",
        "` + target + `",
        ["example-node"],
    )

    testing.assert("` + expectedKey + `", first.results_file.name)
    testing.assert(first.results_file.name, second.results_file.name)
    testing.assert("ObjectStoreFileSource", second.results_file.file_source)
    persisted = testing.read_file_content(second.results_file)
    testing.assert(True, marker in persisted)
    testing.assert(True, '"schema_version": "1.0.2"' in persisted)
    testing.assert(True, '"shoreline"' in persisted)

    configured_request = objectstore.create_read_only_presigned_request(second.results_file.name)
    testing.assert(True, "configured-results" in configured_request.url)

    legacy_source = testing.create_file("legacy.txt", marker)
    objectstore.upload_file(legacy_source, "s3://maestro/legacy-coexistence")
    legacy_file = objectstore.get_file("s3://maestro/legacy-coexistence/legacy.txt")
    testing.assert(marker, testing.read_file_content(legacy_file))
    legacy_request = objectstore.create_read_only_presigned_request("s3://maestro/legacy-coexistence/legacy.txt")
    testing.assert(True, "maestro" in legacy_request.url)

    parsed = screentest.parse_results(second.results_file)
    reparsed = screentest.reparse_results(temporal.run_id())
    testing.assert(True, parsed.is_overall_passed)
    testing.assert(True, reparsed.is_overall_passed)
    testing.assert(parsed.total_test_count, reparsed.total_test_count)
    return True

register_workflow(exercise)
`

	// Validation is statically loaded in production. Objectstore's tenant isolation is
	// covered separately, so this lifecycle uses the default tenant and production module shape.
	env := NewTestEnvironment(t,
		append([]TestOption{
			WithScript(scriptName, script),
			WithSimulator("s3", s3rustfssimulator),
			WithModuleConfig("validation", ""),
			WithModuleConfig("temporal", ""),
			WithModuleConfig("testing", "register_memory_file_source = true"),
		}, withScreentestResultsModules()...)...,
	)

	run := env.RunWorkflow(scriptName, "exercise", nil)
	if run == nil {
		t.Fatal("workflow was rejected")
	}
	if err := run.Get(t.Context(), nil); err != nil {
		t.Fatalf("workflow: %v", err)
	}

	var resultPath, schemaVersion string
	if err := env.Pool.QueryRow(t.Context(), `
			SELECT result_path, schema_version
			FROM screentest_run_summaries
			WHERE tenant_uuid = $1 AND run_id = $2
		`, tenant.DefaultTenantUUID, run.GetRunID()).Scan(&resultPath, &schemaVersion); err != nil {
		t.Fatalf("query stored summary: %v", err)
	}
	if resultPath != "s3://configured-results/"+expectedKey {
		t.Errorf("result_path = %q, want configured bucket identity", resultPath)
	}
	if schemaVersion != "1.0.2" {
		t.Errorf("schema_version = %q, want 1.0.2", schemaVersion)
	}
}

func testScreentestResults_ParseResults_FullResultPath(t *testing.T, s3rustfssimulator *s3rustfssim.S3RustFSSimulator) {
	bucketName := "maestro"
	resultPath := fmt.Sprintf("s3://%s/validation/results/dummy-directory/results.json", bucketName)

	data := `{
		"id": "550e8400-e29b-41d4-a716-446655440001",
		"schema_version": "1.0.2",
		"date_time": 1609459200,
		"name": "SNST Test",
		"passed": true,
		"workflow": "screen_test",
		"members": ["host1.example.com"],
		"results": {
			"artifacts/test1/results.json": {"result": "PASS", "category": "HEALTH", "message": "Test passed"},
			"artifacts/test2/results.json": {"result": "PASS", "category": "HEALTH", "message": "Test passed"}
		},
		"extended_results": {}
	}`

	script := `
def test_parse_results_full_result_path():
    """Verify that result_path is stored as the full S3 URI.

    Returns:
        any: workflow result.
    """
    # Create the file
    file = testing.create_file("results.json", """` + data + `""")

	# aggregate_results_to_file calls objectstore's create_file function
    # aggregate_results_to_file calls objectstore's create_file function
    # which is the combination of upload_file and get_file

    # Upload the file to the object store
    objectstore.upload_file(file, "s3://` + bucketName + `/validation/results/dummy-directory")

    # Get the file from the object store
    results_file = objectstore.get_file("` + resultPath + `")

    # Parse the file
    result = screentest.parse_results(results_file)

    return result

register_workflow(test_parse_results_full_result_path)
`
	env := NewTestEnvironment(t,
		append([]TestOption{
			WithScript("test.star", script),
			WithModuleConfig("testing", "register_memory_file_source = true"),
			WithSimulator("s3", s3rustfssimulator),
		}, withScreentestResultsModules()...)...,
	)

	_, err := env.Pool.Exec(t.Context(), `
		INSERT INTO screentest_runs (tenant_uuid, workflow_id, run_id, script_name, entrypoint_name, node_selection, max_parallel_tests, requested_by)
		VALUES ($1, 'wf-001', 'run-id', 'test.star', 'test_parse_results_full_result_path', '{}'::jsonb, 1, 'test-user')
	`, tenant.DefaultTenantUUID)
	if err != nil {
		t.Fatal(err)
	}

	workflowRun := env.RunWorkflow("test.star", "test_parse_results_full_result_path", nil)
	err = workflowRun.Get(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}

	// verify the result is updated in the screentest_run_summaries table
	var summary struct {
		ResultPath    string
		TestType      string
		OverallPassed bool
		TotalTests    int
		PassedTests   int
		FailedTests   int
		TestTimestamp time.Time
		SchemaVersion string
	}
	err = env.Pool.QueryRow(t.Context(), `
		SELECT result_path, test_type, overall_passed, total_tests, passed_tests, failed_tests, test_timestamp, schema_version
		FROM screentest_run_summaries
		WHERE run_id = $1
	`, workflowRun.GetRunID()).Scan(&summary.ResultPath, &summary.TestType, &summary.OverallPassed, &summary.TotalTests, &summary.PassedTests, &summary.FailedTests, &summary.TestTimestamp, &summary.SchemaVersion)
	if err != nil {
		t.Fatal(err)
	}
	if summary.ResultPath != resultPath {
		t.Errorf("expected result path to be %s, got %s", resultPath, summary.ResultPath)
	}
	if summary.TestType != "SNST" {
		t.Errorf("expected test type to be SNST, got %s", summary.TestType)
	}
	if !summary.OverallPassed {
		t.Errorf("expected overall passed to be true, got false")
	}
	if summary.TotalTests != 2 {
		t.Errorf("expected total tests to be 2, got %d", summary.TotalTests)
	}
	if summary.PassedTests != 2 {
		t.Errorf("expected passed tests to be 2, got %d", summary.PassedTests)
	}
	if summary.FailedTests != 0 {
		t.Errorf("expected failed tests to be 0, got %d", summary.FailedTests)
	}
	if summary.SchemaVersion != "1.0.2" {
		t.Errorf("expected schema version to be 1.0.2, got %s", summary.SchemaVersion)
	}
}

func testScreentestResults_ReparseResults(t *testing.T, s3rustfssimulator *s3rustfssim.S3RustFSSimulator) {
	runID := t.Name()
	resultPath := "s3://hobbits/validation/results/integration-test-snst-001/epoch/combined_results.json"

	data := `{
		"id": "550e8400-e29b-41d4-a716-446655440001",
		"schema_version": "1.0.2",
		"date_time": 1609459200,
		"name": "SNST Test",
		"passed": true,
		"workflow": "screen_test",
		"members": ["host1.example.com"],
		"results": {
			"artifacts/test1/results.json": {"result": "PASS", "category": "HEALTH", "message": "Test passed"},
			"artifacts/test2/results.json": {"result": "PASS", "category": "HEALTH", "message": "Test passed"}
		},
		"extended_results": {}
	}`

	script := `
def test_reparse_results():
    """Test that parse on demand shows similar results to parse results

    Returns:
        any: workflow result.
    """
    # Create the file
    file = testing.create_file("combined_results.json", """` + data + `""")
    # Upload the file to the object store
    objectstore.upload_file(file, "s3://hobbits/validation/results/integration-test-snst-001/epoch")
    # Reparse the file
    result = screentest.reparse_results("` + runID + `")

    return result

register_workflow(test_reparse_results)
`
	env := NewTestEnvironment(t,
		append([]TestOption{
			WithScript("test.star", script),
			WithModuleConfig("testing", "register_memory_file_source = true"),
			WithSimulator("s3", s3rustfssimulator),
		}, withScreentestResultsModules()...)...,
	)

	_, err := env.Pool.Exec(t.Context(), `
		INSERT INTO screentest_runs (tenant_uuid, workflow_id, run_id, script_name, entrypoint_name, node_selection, max_parallel_tests, requested_by)
		VALUES ($1, 'wf-001', $2, 'test.star', 'test_reparse_results', '{}'::jsonb, 1, 'test-user')
	`, tenant.DefaultTenantUUID, runID)
	if err != nil {
		t.Fatal(err)
	}

	// insert the result path into the screentest_run_summaries table first so that the reparse_results function can find it
	// this test result is incorrect, so reparse_results should correct it
	_, err = env.Pool.Exec(t.Context(), `
		INSERT INTO screentest_run_summaries (tenant_uuid, run_id, result_path, test_type, overall_passed, total_tests, passed_tests, failed_tests, test_timestamp, schema_version)
		VALUES ($1, $2, $3, 'SNST', false, 1, 1, 0, NOW(), '1.0.2')
	`, tenant.DefaultTenantUUID, runID, resultPath)
	if err != nil {
		t.Fatal(err)
	}

	workflowRun := env.RunWorkflow("test.star", "test_reparse_results", nil)
	err = workflowRun.Get(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}

	store := results.NewStore(env.Pool, nil)
	summary, err := store.GetScreentestRunSummary(t.Context(), runID)
	if err != nil {
		t.Fatal(err)
	}
	if summary.ResultPath != resultPath {
		t.Errorf("expected result path to be %s, got %s", resultPath, summary.ResultPath)
	}
	if summary.TestType != "SNST" {
		t.Errorf("expected test type to be SNST, got %s", summary.TestType)
	}
	if !summary.OverallPassed {
		t.Errorf("expected overall passed to be true, got false")
	}
	if summary.TotalTests != 2 {
		t.Errorf("expected total tests to be 2, got %d", summary.TotalTests)
	}
	if summary.PassedTests != 2 {
		t.Errorf("expected passed tests to be 2, got %d", summary.PassedTests)
	}
	if summary.FailedTests != 0 {
		t.Errorf("expected failed tests to be 0, got %d", summary.FailedTests)
	}
	if summary.SchemaVersion != "1.0.2" {
		t.Errorf("expected schema version to be 1.0.2, got %s", summary.SchemaVersion)
	}
}

func testScreentestResults_ReparseResults_EmptyResultPathError(t *testing.T, s3rustfssimulator *s3rustfssim.S3RustFSSimulator) {
	runID := t.Name()
	script := `
def test_reparse_results_error():
    """Test that reparse_results fails when result_path is empty

    Returns:
        any: workflow result.
    """
    result = screentest.reparse_results("` + runID + `")
    return result

register_workflow(test_reparse_results_error)
`

	env := NewTestEnvironment(t,
		append([]TestOption{
			WithScript("test.star", script),
			WithModuleConfig("testing", "register_memory_file_source = true"),
			WithSimulator("s3", s3rustfssimulator),
		}, withScreentestResultsModules()...)...,
	)

	_, err := env.Pool.Exec(t.Context(), `
		INSERT INTO screentest_runs (tenant_uuid, workflow_id, run_id, script_name, entrypoint_name, node_selection, max_parallel_tests, requested_by)
		VALUES ($1, 'wf-001', $2, 'test.star', 'screen_test_test_reparse_results_error', '{}'::jsonb, 1, 'test-user')
	`, tenant.DefaultTenantUUID, runID)
	if err != nil {
		t.Fatal(err)
	}

	// insert a result path that is empty so that the reparse_results function will fail
	_, err = env.Pool.Exec(t.Context(), `
		INSERT INTO screentest_run_summaries (tenant_uuid, run_id, result_path, test_type, overall_passed, total_tests, passed_tests, failed_tests, test_timestamp, schema_version)
		VALUES ($1, $2, $3, 'MNST', false, 1, 1, 0, NOW(), '1.0.2')
	`, tenant.DefaultTenantUUID, runID, "")
	if err != nil {
		t.Fatal(err)
	}

	workflowRun := env.RunWorkflow("test.star", "test_reparse_results_error", nil)
	err = workflowRun.Get(t.Context(), nil)
	if err == nil {
		t.Fatal("expected workflow to fail, but it succeeded")
	}

	// expect the error message to contain "result path is empty"
	if !strings.Contains(strings.ToLower(err.Error()), "result path is empty") {
		t.Errorf("expected error message to contain 'result path is empty', got %s", err.Error())
	}
}

func testScreentestResults_ReparseResults_NonS3ResultPath(t *testing.T, s3rustfssimulator *s3rustfssim.S3RustFSSimulator) {
	runID := t.Name()

	// Stored result_path is non-S3; reparse normalizes to s3://maestro/... and fetches from there.
	resultPath := "validation/results/integration-test-snst-001/epoch/combined_results.json"
	minimalSNSTData := `{
		"id": "550e8400-e29b-41d4-a716-446655440001",
		"schema_version": "1.0.2",
		"date_time": 1609459200,
		"name": "SNST Test",
		"passed": true,
		"workflow": "screen_test",
		"members": ["host1.example.com"],
		"results": {
			"artifacts/test1/results.json": {"result": "PASS", "category": "HEALTH", "message": "Test passed"},
			"artifacts/test2/results.json": {"result": "PASS", "category": "HEALTH", "message": "Test passed"}
		},
		"extended_results": {}
	}`

	script := `
def test_reparse_results_non_s3_result_path():
    """Test that a non-S3 result_path is normalized to s3://maestro/... and reparse succeeds.

    Returns:
        any: workflow result.
    """
    file = testing.create_file("combined_results.json", """` + minimalSNSTData + `""")
    objectstore.upload_file(file, "s3://maestro/validation/results/integration-test-snst-001/epoch")
    result = screentest.reparse_results("` + runID + `")
    return result

register_workflow(test_reparse_results_non_s3_result_path)
`
	env := NewTestEnvironment(t,
		append([]TestOption{
			WithScript("test.star", script),
			WithModuleConfig("testing", "register_memory_file_source = true"),
			WithSimulator("s3", s3rustfssimulator),
		}, withScreentestResultsModules()...)...,
	)

	_, err := env.Pool.Exec(t.Context(), `
		INSERT INTO screentest_runs (tenant_uuid, workflow_id, run_id, script_name, entrypoint_name, node_selection, max_parallel_tests, requested_by)
		VALUES ($1, 'wf-001', $2, 'test.star', 'test_reparse_results_non_s3_result_path', '{}'::jsonb, 1, 'test-user')
	`, tenant.DefaultTenantUUID, runID)
	if err != nil {
		t.Fatal(err)
	}

	_, err = env.Pool.Exec(t.Context(), `
		INSERT INTO screentest_run_summaries (tenant_uuid, run_id, result_path, test_type, overall_passed, total_tests, passed_tests, failed_tests, test_timestamp, schema_version)
		VALUES ($1, $2, $3, 'SNST', false, 1, 1, 0, NOW(), '1.0.2')
	`, tenant.DefaultTenantUUID, runID, resultPath)
	if err != nil {
		t.Fatal(err)
	}

	workflowRun := env.RunWorkflow("test.star", "test_reparse_results_non_s3_result_path", nil)
	err = workflowRun.Get(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}

	store := results.NewStore(env.Pool, nil)
	summary, err := store.GetScreentestRunSummary(t.Context(), runID)
	if err != nil {
		t.Fatal(err)
	}
	if summary.ResultPath != "s3://maestro/"+resultPath {
		t.Errorf("expected result path to be %s, got %s", "s3://maestro/"+resultPath, summary.ResultPath)
	}
}
