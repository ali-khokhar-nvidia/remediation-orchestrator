// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scripttest

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/neilotoole/slogt"
	"go.temporal.io/api/workflowservice/v1"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporaltest"
	"github.com/dsx-ai-factory/remediation-orchestrator/testenv/postgres"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

func TestMain(m *testing.M) {
	if len(os.Args) > 1 && os.Args[1] == "__script-test-case" {
		if len(os.Args) == 10 && os.Args[4] == "test_crash_postgres" {
			_, err := postgres.Start(context.Background(), postgres.Config{TempDir: os.Args[6], BinariesPath: os.Args[7]})
			if err != nil {
				fmt.Fprintln(os.Stderr, err)
				os.Exit(1)
			}
			fmt.Fprintln(os.Stdout, "database started before worker crash")
			os.Exit(23)
		}
		if len(os.Args) > 4 && os.Args[4] == "test_crash" {
			os.Exit(23)
		}
		ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer cancel()
		if len(os.Args) > 4 && os.Args[4] == "test_wait_for_cancellation" {
			<-ctx.Done()
			os.Exit(1)
		}
		preparePostgreSQL := func(context.Context, io.Writer) error {
			// Preparing twice would violate the shared template's synchronization.
			marker, err := os.OpenFile(filepath.Join(os.Args[8], "prepared"), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
			if err != nil {
				return err
			}
			return marker.Close()
		}
		if err := Worker(ctx, os.Args[2:], os.Stderr, nil, preparePostgreSQL); err != nil {
			os.Exit(1)
		}
		os.Exit(0)
	}
	os.Exit(m.Run())
}

// temporalServer is never stopped, because each stop waits a second. It ends
// with the test process.
var temporalServer = sync.OnceValues(func() (*temporaltest.Server, error) {
	return temporaltest.StartServer(context.Background(), slog.New(slog.DiscardHandler), temporaltest.WithFastScheduling())
})

// sharedExecution runs a case's environments on the server all tests share.
func sharedExecution(t *testing.T, root string) Execution {
	t.Helper()
	server, err := temporalServer()
	if err != nil {
		t.Fatal(err)
	}
	return Execution{Root: root, Directory: t.TempDir(), TemporalServer: server, Log: io.Discard}
}

func TestRunPostgresIsolationAndCrashCleanup(t *testing.T) {
	root := t.TempDir()
	casesDir := t.TempDir()
	t.Setenv("TMPDIR", casesDir)
	assets, err := dbtest.PostgresConfig(false)
	if err != nil {
		t.Fatal(err)
	}
	writeFixture(t, root, "maestro-repository.yaml", "schema_version: 1\n")
	writeFixture(t, root, "_shared/shared_example.star", "VALUE = 42\n")
	writeFixture(t, root, "deployments/example/tenants/team/maestro.yaml", "schema_version: 1\n")
	writeFixture(t, root, "deployments/example/tenants/team/scripts/example.star", "load(\"shared_example.star\", \"VALUE\")\ndef answer():\n    return VALUE\n")
	writeFixture(t, root, "template_registry.bzl", `TEMPLATE_NAMES = ["generated"]
VARIANTS_DEFAULT = ["team"]
TEMPLATE_VARIANTS = {}
VARIANT_SCRIPT_DIRS = {"team": "deployments/example/tenants/team/scripts"}
`)
	writeFixture(t, root, "_configs/generated-default.config.star", "GENERATED_VALUE = 7\n")
	writeFixture(t, root, "_templates/generated.template.star", "def value():\n    return GENERATED_VALUE\n")
	writeFixture(t, root, "tests/database_test.star", `load("maestro_test", "test", "assert")
def scenario():
    env = test.environment(manifest="deployments/example/tenants/team/maestro.yaml")
    assert.eq(env.call("generated.star", "value").value, 7)
    env.sql.execute("create table test_marker (value bigint)")
    assert.eq(env.sql.execute("insert into test_marker values (@value)", args={"value": 42}), 1)
    assert.eq(env.sql.query("select value from test_marker"), [{"value": 42}])
    env.sql.execute("create table test_ids (id uuid, optional_id uuid, ids uuid[])")
    identifier = "123e4567-e89b-12d3-a456-426614174000"
    env.sql.execute("insert into test_ids values (@id::uuid, NULL, ARRAY[@id::uuid, NULL])", args={"id": identifier})
    assert.eq(env.sql.query("select id, optional_id, ids from test_ids"), [{"id": identifier, "optional_id": None, "ids": [identifier, None]}])
    scalars = env.sql.query("select 9007199254740993::bigint as integer, 42.0::double precision as floating, true as boolean, 'text'::text as string, NULL::bigint as absent")[0]
    assert.eq(scalars, {"integer": 9007199254740993, "floating": 42.0, "boolean": True, "string": "text", "absent": None})
    assert.eq([type(scalars[name]) for name in ["integer", "floating", "boolean", "string", "absent"]], ["int", "float", "bool", "string", "NoneType"])
    assert.eq(scalars.keys(), ["integer", "floating", "boolean", "string", "absent"])
    assert.fails(lambda: env.sql.query("select * from missing_table"), "run query")
    call = env.call("example.star", "answer")
    assert.eq(call.value, 42)
    call.replay()
def test_one():
    scenario()
def test_two():
    scenario()
def test_crash_postgres():
    pass
`)
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	var output strings.Builder
	err = Run(t.Context(), Options{Root: root, Jobs: 2, Executable: executable, PostgreSQLBinaries: assets.BinariesPath}, &output)
	if err == nil || !strings.Contains(err.Error(), "1 of 3") ||
		!strings.Contains(output.String(), "database started before worker crash") ||
		!strings.Contains(output.String(), "exit status 23") {
		t.Fatalf("%v\n%s", err, output.String())
	}
	entries, err := os.ReadDir(casesDir)
	if err != nil || len(entries) != 0 {
		t.Fatalf("case-owned processes/data were not cleaned: %v, %v\n%s", entries, err, output.String())
	}
}

func TestOwnedPostgresCleanupFailure(t *testing.T) {
	root := t.TempDir()
	writeFixture(t, root, "maestro-postgres-case/data/postmaster.pid", "1\n")
	if err := stopOwnedPostgres(root, filepath.Join(root, "missing-binaries")); err == nil {
		t.Fatal("cleanup failure ignored")
	}
	if _, err := os.Stat(filepath.Join(root, "maestro-postgres-case/data/postmaster.pid")); err != nil {
		t.Fatal("cleanup removed data after failing to stop PostgreSQL", err)
	}
}

func TestExecuteAssertionsAndLoading(t *testing.T) {
	root := t.TempDir()
	writeFixture(t, root, "helpers.star", "def answer():\n    return 42\n")
	writeFixture(t, root, "tests/example_test.star", `load("maestro_test", "assert")
load("helpers.star", "answer")
def test_ok():
    assert.eq(answer(), 42)
def test_assertion():
    assert.eq(1, 2)
def test_failure():
    fail("expected")
`)
	opts := Execution{Root: root, Directory: t.TempDir()}
	for _, name := range []string{"test_ok", "test_assertion", "test_failure"} {
		err := Execute(t.Context(), Case{File: "tests/example_test.star", Name: name, Timeout: time.Second}, opts)
		if (err == nil) != (name == "test_ok") {
			t.Fatalf("%s: %v", name, err)
		}
	}
}

func TestRunCallbackReportsErrorBeforeReleasingTurn(t *testing.T) {
	var output strings.Builder
	state := &execution{Execution: Execution{Log: &output}, turn: make(chan struct{}, 1)}
	state.turn <- struct{}{}
	err := state.runCallback(t.Context(), "callback", func(thread *starlark.Thread) error {
		_, err := starlark.ExecFileOptions(fileOptions, thread, "callback.star", "print(\"callback output\")\nfail(\"callback failed\")\n", nil)
		return err
	}, func(err error) error {
		if len(state.turn) != 0 {
			t.Error("callback released its turn before recording the error")
		}
		var evalErr *starlark.EvalError
		if errors.As(err, &evalErr) {
			t.Error("callback error was not converted to a backtrace")
		}
		state.Error(err)
		return fmt.Errorf("callback: %w", err)
	})
	if err == nil || !strings.Contains(err.Error(), "callback.star:2") || !strings.Contains(err.Error(), "callback failed") {
		t.Fatalf("callback error = %v, want source location and failure", err)
	}
	if len(state.assertions) != 1 || len(state.turn) != 1 || output.String() != "callback output\n" {
		t.Fatalf("assertions = %v, turn tokens = %d, output = %q", state.assertions, len(state.turn), output.String())
	}
}

func TestExecuteCannotCreateEnvironmentWhileLoading(t *testing.T) {
	root := t.TempDir()
	writeFixture(t, root, "bad_test.star", `load("maestro_test", "test")
env = test.environment(mock_db=True, scripts={"x.star": "x = 1"})
def test_bad():
    pass
`)
	err := Execute(t.Context(), Case{File: "bad_test.star", Name: "test_bad", Timeout: time.Second}, Execution{Root: root, Directory: t.TempDir()})
	if err == nil || !strings.Contains(err.Error(), "during module loading") {
		t.Fatalf("%v", err)
	}
}

func TestEnvironmentHTTPUsesLoopback(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	state := &execution{Execution: Execution{Directory: t.TempDir()}, ctx: ctx, logger: slogt.New(t)}
	scripts := starlark.NewDict(1)
	if err := scripts.SetKey(starlark.String("example.star"), starlark.String("VALUE = 42\n")); err != nil {
		t.Fatal(err)
	}
	_, err := state.environment(nil, nil, nil, []starlark.Tuple{
		{starlark.String("mock_db"), starlark.True},
		{starlark.String("scripts"), scripts},
	})
	if err != nil {
		t.Fatal(err)
	}
	env := state.environments[0]
	t.Cleanup(func() {
		if closeErr := env.Close(); closeErr != nil {
			t.Error(closeErr)
		}
	})
	address := strings.TrimPrefix(env.ServerURL, "http://")
	host, _, err := net.SplitHostPort(address)
	if err != nil || !net.ParseIP(host).IsLoopback() {
		t.Fatalf("test HTTP listener is not loopback: %s (%v)", address, err)
	}
	client := &http.Client{Timeout: 5 * time.Second}
	response, err := client.Get(env.ServerURL + "/api/v1/script/example.star")
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("local script API returned %s", response.Status)
	}
	if closeErr := env.Close(); closeErr != nil {
		t.Fatal(closeErr)
	}
	if connection, dialErr := net.DialTimeout("tcp", address, time.Second); dialErr == nil {
		connection.Close()
		t.Fatal("test HTTP listener remained open after cleanup")
	}
}

func TestExecuteRealRuntimeAndReplay(t *testing.T) {
	root := t.TempDir()
	writeFixture(t, root, "runtime_test.star", `load("maestro_test", "test", "assert")
def test_runtime():
    env = test.environment(mock_db=True, scripts={"example.star": """
def answer():
    return 42
def numbers():
    return [42, 9007199254740993, -9007199254740993,
            9223372036854775807, 18446744073709551615,
            18446744073709551616, -18446744073709551616,
            42.0, 1.25, True, "text", None,
            {"nested": [9007199254740993, 42.0, 18446744073709551616]}]
def broken():
    return 1 // 0
"""})
    call = env.call("example.star", "answer")
    assert.eq(call.value, 42)
    assert.eq(type(call.value), "int")
    assert.eq(range(call.value)[-1], 41)
    assert.true(call.workflow_id != "")
    call.replay()
    numbers = env.call("example.star", "numbers")
    expected = [42, 9007199254740993, -9007199254740993,
                9223372036854775807, 18446744073709551615,
                18446744073709551616, -18446744073709551616,
                42.0, 1.25, True, "text", None,
                {"nested": [9007199254740993, 42.0, 18446744073709551616]}]
    assert.eq(numbers.value, expected)
    assert.eq([type(v) for v in numbers.value], [type(v) for v in expected])
    assert.eq([type(v) for v in numbers.value[-1]["nested"]], ["int", "float", "int"])
    numbers.replay()
    assert.fails(lambda: env.call("example.star", "broken"), "floored division by zero")
    assert.fails(lambda: env.sql.query("select 1"), "PostgreSQL-backed")
    env.close()
`)
	opts := sharedExecution(t, root)
	namespaces := func() int {
		response, err := opts.TemporalServer.GetClient().WorkflowService().ListNamespaces(t.Context(), &workflowservice.ListNamespacesRequest{PageSize: 1000})
		if err != nil {
			t.Fatal(err)
		}
		return len(response.Namespaces)
	}
	before := namespaces()
	err := Execute(t.Context(), Case{File: "runtime_test.star", Name: "test_runtime", Timeout: time.Minute}, opts)
	if err != nil {
		t.Fatal(err)
	}
	if got := namespaces() - before; got != 1 {
		t.Fatalf("the environment added %d namespaces to the shared server, want 1", got)
	}
}

func TestRunReportsFailuresCrashesAndIsolation(t *testing.T) {
	root := t.TempDir()
	writeFixture(t, root, "tests/example_test.star", `load("maestro_test", "assert")
values = []
def test_one():
    assert.eq(len(values), 0)
def test_two():
    assert.eq(len(values), 0)
def test_bad():
    assert.eq(1, 2)
def test_crash():
    pass
`)
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	report := filepath.Join(root, "results.xml")
	var output strings.Builder
	err = Run(t.Context(), Options{Root: root, Jobs: 2, Executable: executable, JUnit: report}, &output)
	if err == nil || !strings.Contains(err.Error(), "2 of 4") {
		t.Fatalf("%v\n%s", err, output.String())
	}
	for _, want := range []string{"Discovered tests: 4; files: 1", "FAIL tests/example_test.star::test_bad", "Tests: 2 passed, 2 failed"} {
		if !strings.Contains(output.String(), want) {
			t.Fatalf("missing %q in output:\n%s", want, output.String())
		}
	}
	contents, err := os.ReadFile(report)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(contents), `failures="2"`) || !strings.Contains(output.String(), "PASS tests/example_test.star::test_one") {
		t.Fatal(string(contents), output.String())
	}
}

func TestRunStreamsResultsBeforeSuiteFinishes(t *testing.T) {
	root := t.TempDir()
	// Buffered output makes the waiting case time out instead of being cancelled.
	writeFixture(t, root, "tests/progress_test.star", `def test_fast():
    pass
def test_wait_for_cancellation():
    pass
`)
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	reader, writer := io.Pipe()
	defer reader.Close()
	done := make(chan error, 1)
	go func() {
		err := Run(ctx, Options{Root: root, Jobs: 2, Timeout: 15 * time.Second, Executable: executable}, writer)
		_ = writer.Close()
		done <- err
	}()
	var output strings.Builder
	scanner := bufio.NewScanner(reader)
	for scanner.Scan() {
		line := scanner.Text()
		fmt.Fprintln(&output, line)
		if strings.HasPrefix(line, "PASS tests/progress_test.star::test_fast ") {
			cancel()
		}
	}
	if err := scanner.Err(); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err == nil || !strings.Contains(err.Error(), "1 of 2 script tests failed") {
		t.Fatalf("%v\n%s", err, output.String())
	}
	for _, want := range []string{"Discovered tests: 2; files: 1", "FILE tests/progress_test.star", "FAIL tests/progress_test.star::test_wait_for_cancellation", context.Canceled.Error(), "Tests: 1 passed, 1 failed"} {
		if !strings.Contains(output.String(), want) {
			t.Fatalf("missing %q in output:\n%s", want, output.String())
		}
	}
	if strings.Contains(output.String(), "RUN  ") {
		t.Fatalf("unexpected test-start output:\n%s", output.String())
	}
	t.Log(output.String())
}

func TestRunTimesOutAndWritesReport(t *testing.T) {
	root := t.TempDir()
	writeFixture(t, root, "tests/loop_test.star", "def test_loop():\n    for i in range(1000000000):\n        pass\n")
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	report := filepath.Join(root, "results.xml")
	err = Run(t.Context(), Options{Root: root, Jobs: 1, Timeout: 200 * time.Millisecond, Executable: executable, JUnit: report}, io.Discard)
	if err == nil {
		t.Fatal("timeout passed")
	}
	contents, err := os.ReadFile(report)
	if err != nil || !strings.Contains(string(contents), "deadline exceeded") {
		t.Fatalf("%s: %v", contents, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	result := runCaseProcess(ctx, Options{Root: root, Executable: executable}, "", Case{File: "tests/loop_test.star", Name: "test_loop", Timeout: time.Second})
	if result.Error != context.Canceled.Error() {
		t.Fatalf("%+v", result)
	}
}

func TestExecuteRejectsEscapingHelperAndLoadCycles(t *testing.T) {
	root := t.TempDir()
	outside := t.TempDir()
	writeFixture(t, outside, "helper.star", "x = 1\n")
	if err := os.Symlink(filepath.Join(outside, "helper.star"), filepath.Join(root, "helper.star")); err != nil {
		t.Fatal(err)
	}
	writeFixture(t, root, "escape_test.star", "load(\"helper.star\", \"x\")\ndef test_bad():\n    pass\n")
	opts := Execution{Root: root, Directory: t.TempDir()}
	if err := Execute(t.Context(), Case{File: "escape_test.star", Name: "test_bad", Timeout: time.Second}, opts); err == nil {
		t.Fatal("escaping helper loaded")
	}
	writeFixture(t, root, "cycle_test.star", "load(\"cycle_test.star\", \"test_bad\")\ndef test_bad():\n    pass\n")
	if err := Execute(t.Context(), Case{File: "cycle_test.star", Name: "test_bad", Timeout: time.Second}, opts); err == nil {
		t.Fatal("load cycle passed")
	}
	if err := Execute(t.Context(), Case{File: "missing.star", Name: "test_bad", Timeout: time.Second}, opts); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("%v", err)
	}
}
