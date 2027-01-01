// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scripttest

import (
	"crypto/tls"
	"strings"
	"testing"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/moduleloader"
)

func TestEnvironmentManifestScripts(t *testing.T) {
	root := t.TempDir()
	writeFixture(t, root, "maestro-repository.yaml", "schema_version: 1\n")
	writeFixture(t, root, "deployments/example/tenants/team/maestro.yaml", "schema_version: 1\nscripts:\n  exclude: ['**/__tests__/**']\n")
	writeFixture(t, root, "deployments/example/tenants/team/scripts/example.star", "def answer():\n    return 42\n")
	writeFixture(t, root, "deployments/example/tenants/team/scripts/plans/nested.star", "def nested():\n    '''Return a value.\n\n    Returns:\n        int: nested result.\n    '''\n    return 6\n\nregister_workflow(nested)\n")
	writeFixture(t, root, "template_registry.bzl", `TEMPLATE_NAMES = ["generated"]
VARIANTS_DEFAULT = ["team"]
TEMPLATE_VARIANTS = {}
VARIANT_SCRIPT_DIRS = {"team": "deployments/example/tenants/team/scripts"}
`)
	writeFixture(t, root, "_configs/generated-default.config.star", "GENERATED_VALUE = 7\n")
	writeFixture(t, root, "_templates/generated.template.star", "def value():\n    return GENERATED_VALUE\n")
	writeFixture(t, root, "examples/sample.star", "def sample():\n    \"\"\"Return a value.\n\n    Returns:\n        int: workflow result.\n    \"\"\"\n    return 5\n\nregister_workflow(sample)\n")
	writeFixture(t, root, "deployments/example/tenants/team/scripts/__tests__/manifest_test.star", `load("maestro_test", "test", "assert")

MANIFEST = "deployments/example/tenants/team/maestro.yaml"

def test_manifest():
    env = test.environment(manifest=MANIFEST, mock_db=True, template_config={"generated": "GENERATED_VALUE = 8\n"}, scripts={
        "example.star": "def answer():\n    return 43\n",
        "extra.star": "def extra():\n    return 1\n",
    })
    assert.eq(env.call("example.star", "answer").value, 43)
    assert.eq(env.call("extra.star", "extra").value, 1)
    assert.eq(env.call("generated.star", "value").value, 8)
    env.start("plans/nested.star", "nested").wait()
    assert.fails(lambda: test.environment(manifest=MANIFEST, mock_db=True, template_config={"generated": "OTHER = 1\n"}), "template generated has no setting OTHER")
    assert.fails(lambda: test.environment(scripts={"extra.star": "X = 1\n"}, mock_db=True, template_config={"generated": "GENERATED_VALUE = 8\n"}), "template_config needs a manifest")

    # A .star value is a repository file, so a test can load a script no manifest selects.
    sample = test.environment(mock_db=True, scripts={"sample.star": "examples/sample.star"})
    sample.start("sample.star", "sample").wait()
    assert.fails(lambda: test.environment(mock_db=True, scripts={"x.star": "examples/missing.star"}), "no such file")
`)
	cases, err := Discover(root, []string{"deployments/example/tenants/team/scripts/__tests__"}, "", time.Minute)
	if err != nil || len(cases) != 1 {
		t.Fatalf("discover excluded tests: %v, %v", cases, err)
	}
	err = Execute(t.Context(), cases[0], sharedExecution(t, root))
	if err != nil {
		t.Fatal(err)
	}
}

func TestEnvironmentCallsAndRuns(t *testing.T) {
	root := t.TempDir()
	writeFixture(t, root, "calls_test.star", `load("maestro_test", "test", "assert")

SCRIPT = """
def lower(text):
    '''Lower-case a word.

    Args:
        text: string, word to lower-case.
    '''
    json.encode(text)
    return stringutils.to_lower(text)

def parent():
    '''Title-case a word in a child workflow.'''
    stringutils.to_lower("Parent")
    if childworkflow.run_workflow("calls.star", "child", {"text": "child"}).get().status != "passed":
        fail("child failed")

def child(text):
    '''Title-case a word.

    Args:
        text: string, word to title-case.
    '''
    stringutils.to_title(text)

def broken():
    '''Fail on purpose.'''
    fail("broken on purpose")

def nightly():
    '''Run on a schedule.'''
    stringutils.to_lower("Nightly")

register_workflow(parent)
register_workflow(child)
register_workflow(broken)
def weekly(tags, retries = 0):
    '''Run on a schedule with arguments.

    Args:
        tags: list[string], tags to add.
    Kwargs:
        retries: int, attempts allowed.
    '''
    pass

temporal.schedule("nightly", register_workflow(nightly), ["0 8 * * *"])
temporal.schedule("weekly", register_workflow(weekly), ["0 8 * * MON", "0 9 * * FRI"], args = {"tags": ["a"], "retries": 2}, skip_indexing = True)
"""

BAD_SCHEDULE = """
def nightly():
    '''Run on a schedule.'''
    pass

temporal.schedule("bad", register_workflow(nightly), ["bad_cron_spec"])
"""

def test_calls():
    env = test.environment(mock_db=True, scripts={"calls.star": SCRIPT})
    call = env.call("calls.star", "lower", args={"text": "Direct"})
    assert.eq(call.value, "direct")
    call.replay()
    assert.eq(env.calls("json.encode"), [])

    run = env.start("calls.star", "parent")
    assert.eq(run.wait(), None)
    assert.eq(env.workflow(run.workflow_id).run_id, run.run_id)
    assert.fails(env.start("calls.star", "broken").wait, "broken on purpose")
    assert.fails(lambda: env.start("calls.star", "missing"), "status")

    assert.eq([(s.id, s.script, s.workflow, s.cron, s.args, s.skip_indexing) for s in env.schedules()], [
        ("schedule_calls-nightly", "calls.star", "nightly", ["0 8 * * *"], {}, False),
        ("schedule_calls-weekly", "calls.star", "weekly", ["0 8 * * MON", "0 9 * * FRI"], {"tags": ["a"], "retries": 2}, True),
    ])
    scheduled = env.trigger_schedule("schedule_calls-nightly")
    scheduled.wait()
    bad = test.environment(mock_db=True, scripts={"bad.star": BAD_SCHEDULE})
    assert.fails(lambda: bad.trigger_schedule("schedule_bad-bad"), "sync schedules")
    assert.fails(bad.schedules, "sync schedules")

    lowered = env.calls("stringutils.to_lower")
    assert.eq([c.args for c in lowered], [["Direct"], ["Parent"], ["Nightly"]])
    assert.eq([c.workflow_id for c in lowered], [call.workflow_id, run.workflow_id, scheduled.workflow_id])
    titled = env.calls("stringutils.to_title")
    assert.eq(len(titled), 1)
    assert.eq(titled[0].args, ["child"])
    assert.ne(titled[0].workflow_id, run.workflow_id)
    assert.eq([c.name for c in env.calls() if c.name.startswith("stringutils.")], ["stringutils.to_lower", "stringutils.to_lower", "stringutils.to_title", "stringutils.to_lower"])
    assert.true(lowered[0].time <= lowered[2].time)
`)
	err := Execute(t.Context(), Case{File: "calls_test.star", Name: "test_calls", Timeout: 2 * time.Minute}, sharedExecution(t, root))
	if err != nil {
		t.Fatal(err)
	}
}

func TestEnvironmentFailureHandlerErrors(t *testing.T) {
	root := t.TempDir()
	writeFixture(t, root, "handler_test.star", `load("maestro_test", "test", "assert")

SCRIPT = """
def handle_kwargs(node, dry_run = False, error = None, errors = None):
    '''Record the failure, declared under Kwargs.

    Args:
        node: string, node to name.
    Kwargs:
        dry_run: bool, unused.
        error: string, the most recent error.
        errors: list[string], every error.
    '''
    stringutils.to_lower("%s %s %d" % (node, error, len(errors)))

def handle_args(node, error, errors):
    '''Record the failure, declared under Args.

    Args:
        node: string, node to name.
        error: string, the most recent error.
        errors: list[string], every error.
    '''
    stringutils.to_lower("%s %s %d" % (node, error, len(errors)))

def failing_kwargs(node):
    '''Fail into a handler that declares error under Kwargs.

    Args:
        node: string, node to name.
    '''
    fail("failing " + node)

def failing_args(node):
    '''Fail into a handler that declares error under Args.

    Args:
        node: string, node to name.
    '''
    fail("failing " + node)

register_workflow(failing_kwargs, on_failure = handle_kwargs)
register_workflow(failing_args, on_failure = handle_args)
"""

def test_handler():
    env = test.environment(mock_db=True, scripts={"handler.star": SCRIPT})
    env.start("handler.star", "failing_kwargs", args={"node": "n1"}).wait()
    env.start("handler.star", "failing_args", args={"node": "n2"}).wait()
    recorded = [c.args[0] for c in env.calls("stringutils.to_lower")]
    assert.eq(len(recorded), 2)
    for node, text in zip(["n1", "n2"], recorded):
        assert.true(text.startswith(node + " ") and "failing " + node in text and text.endswith(" 1"), text)
`)
	err := Execute(t.Context(), Case{File: "handler_test.star", Name: "test_handler", Timeout: 2 * time.Minute}, sharedExecution(t, root))
	if err != nil {
		t.Fatal(err)
	}
}

func TestEnvironmentShortRetries(t *testing.T) {
	root := t.TempDir()
	writeFixture(t, root, "retries_test.star", `load("maestro_test", "test", "assert")

SCRIPT = """
def get(url, initial_interval, backoff_coefficient = 0.0, maximum_attempts = 0):
    '''Send a GET request with a retry policy.

    Args:
        url: string, URL to get.
        initial_interval: string, delay before the first retry.
    Kwargs:
        backoff_coefficient: float, multiplier applied to each retry delay.
        maximum_attempts: int, attempts allowed, 0 for no limit.
    '''
    policy = http.retry_policy(
        initial_interval = time.parse_duration(initial_interval),
        backoff_coefficient = backoff_coefficient,
        maximum_attempts = maximum_attempts,
    )
    return http.get(url, retry = policy).status_code
"""

def test_retries():
    # A body shorter than its Content-Length fails every read.
    api = test.http_fake({"GET /short": [{"body": "x", "headers": {"Content-Length": "2"}}]})
    # Each request may take 2h, and its attempts 2h2m together.
    env = test.environment(mock_db=True, scripts={"get.star": SCRIPT}, config="[modules.http]\ntimeout = \"2h\"\n")

    # An hour between attempts takes milliseconds.
    assert.fails(lambda: env.call("get.star", "get", args={"url": api.url + "/short", "initial_interval": "1h", "backoff_coefficient": 1.0, "maximum_attempts": 2}), "unexpected EOF")
    assert.eq(len(api.requests("GET /short")), 2)

    # Without a limit, attempts stop where production's would: 2h2m fits 3.
    assert.fails(lambda: env.call("get.star", "get", args={"url": api.url + "/short", "initial_interval": "1h", "backoff_coefficient": 1.0}), "unexpected EOF")
    assert.eq(len(api.requests("GET /short")), 5)

    # Go-backed struct arguments print their fields.
    retry = env.calls("http.get")[0].kwargs["retry"]
    assert.eq(retry.maximum_attempts, 2)
    assert.true(str(retry).startswith("http.RetryPolicy("), str(retry))
    assert.true("maximum_attempts = 2" in str(retry), str(retry))
`)
	err := Execute(t.Context(), Case{File: "retries_test.star", Name: "test_retries", Timeout: 2 * time.Minute}, sharedExecution(t, root))
	if err != nil {
		t.Fatal(err)
	}
}

func TestEnvironmentArguments(t *testing.T) {
	root := t.TempDir()
	writeFixture(t, root, "tenant.star", `def first():
    return 1

def second():
    return first() + 1

fail("registrations must not run")
`)
	writeFixture(t, root, "arguments_test.star", `load("maestro_test", "test", "assert")

USES = 'def run():\n    return 10\n'

def test_arguments():
    # None leaves an argument unset; each config merges over the ones before.
    env = test.environment(mock_db=True, mcs=None, scripts={"uses.star": USES}, config=["[modules.http]\ntimeout = \"bad\"\n", "[modules.http]\ntimeout = \"10s\"\n"])
    assert.fails(lambda: test.environment(mock_db=True, scripts={"uses.star": USES}, config=["[modules.http]\n", "[modules.http]\ntimeout = \"bad\"\n"]), "invalid timeout")
    assert.fails(lambda: test.environment(mock_db=True, scripts={"uses.star": USES}, config=[1]), "config list items must be strings")
    assert.eq(env.call("uses.star", "run").value, 10)

    # Selected functions run without the rest of their file.
    picked = test.environment(mock_db=True, scripts={"picked.star": test.functions("tenant.star", ["first", "second"])})
    assert.eq(picked.call("picked.star", "second").value, 2)
    assert.fails(lambda: test.functions("tenant.star", ["missing"]), "tenant.star has no top-level function missing")

    # Test files get the core modules scripts get.
    assert.eq(json.decode(json.encode(struct(a = [1]))), {"a": [1]})
    assert.eq(math.floor(1.5), 1)
`)
	err := Execute(t.Context(), Case{File: "arguments_test.star", Name: "test_arguments", Timeout: 2 * time.Minute}, sharedExecution(t, root))
	if err != nil {
		t.Fatal(err)
	}
}

func TestEnvironmentGRPCFakes(t *testing.T) {
	root := t.TempDir()
	writeFixture(t, root, "grpc_fakes_test.star", `load("maestro_test", "test", "assert")

USES = 'def run():\n    return 10\n'

def test_grpc_fakes():
    fake = test.grpc_fake({}, tls=True)
    env = test.environment(mock_db=True, grpc_fakes={"probe": fake}, scripts={"uses.star": USES})
    assert.eq(env.call("uses.star", "run").value, 10)

    assert.fails(lambda: test.environment(mock_db=True, grpc_fakes={"missing": fake}, scripts={"uses.star": USES}), 'cannot point module "missing" at a fake')
    assert.fails(lambda: test.environment(mock_db=True, grpc_fakes={"probe": fake.address}, scripts={"uses.star": USES}), "grpc_fakes values must come from test.grpc_fake")
    assert.fails(lambda: test.environment(mock_db=True, grpc_fakes={"probe": test.grpc_fake({})}, scripts={"uses.star": USES}), 'the fake for module "probe" needs tls=True')
`)
	var addresses []string
	var clientTLS []*tls.Config
	fakes := GRPCFakes{"probe": func(address string, tlsConfig *tls.Config) []moduleloader.ModuleLoadOption {
		addresses = append(addresses, address)
		clientTLS = append(clientTLS, tlsConfig)
		return nil
	}}
	opts := sharedExecution(t, root)
	opts.GRPCFakes = fakes
	err := Execute(t.Context(), Case{File: "grpc_fakes_test.star", Name: "test_grpc_fakes", Timeout: 2 * time.Minute}, opts)
	if err != nil {
		t.Fatal(err)
	}
	if len(addresses) != 1 || !strings.HasPrefix(addresses[0], "127.0.0.1:") {
		t.Fatalf("probe got addresses %q, want one loopback address", addresses)
	}
	if clientTLS[0].RootCAs == nil || len(clientTLS[0].Certificates) != 1 || clientTLS[0].ServerName != "localhost" {
		t.Fatalf("probe got client TLS %+v, want the fake's CA, client certificate and server name", clientTLS[0])
	}
}

func TestEnvironmentFailureBacktrace(t *testing.T) {
	root := t.TempDir()
	writeFixture(t, root, "backtrace_test.star", `load("maestro_test", "test", "assert")

SCRIPT = """
def inner():
    fail("broken on purpose")

def outer():
    '''Fail in a nested call.'''
    inner()

def other():
    '''Fail with the same message elsewhere.'''
    fail("broken on purpose")

register_workflow(outer)
"""

def test_backtrace():
    env = test.environment(mock_db=True, scripts={"broken.star": SCRIPT})
    assert.fails(lambda: env.call("broken.star", "outer"), "broken.star:.*: in inner")
    assert.fails(env.start("broken.star", "outer").wait, "broken.star:.*: in inner")

def test_later_failure():
    env = test.environment(mock_db=True, scripts={"broken.star": SCRIPT})
    assert.fails(lambda: env.call("broken.star", "outer"), "broken.star:.*: in inner")
    env.call("broken.star", "other")
`)
	err := Execute(t.Context(), Case{File: "backtrace_test.star", Name: "test_backtrace", Timeout: 2 * time.Minute}, sharedExecution(t, root))
	if err != nil {
		t.Fatal(err)
	}

	// A later failure with the same message shows only its own backtrace.
	err = Execute(t.Context(), Case{File: "backtrace_test.star", Name: "test_later_failure", Timeout: 2 * time.Minute}, sharedExecution(t, root))
	if err == nil || !strings.Contains(err.Error(), "in other") || strings.Contains(err.Error(), "in inner") {
		t.Fatalf("later failure = %v, want only the backtrace through other", err)
	}
}

func TestEnvironmentActivityHook(t *testing.T) {
	root := t.TempDir()
	writeFixture(t, root, "hook_test.star", `load("maestro_test", "test", "assert")

SCRIPT = """
def get(url):
    '''Send a GET request.

    Args:
        url: string, URL to get.
    '''
    return http.get(url).status_code
"""

def setup():
    api = test.http_fake({"GET /items": [{}]})
    env = test.environment(mock_db=True, scripts={"get.star": SCRIPT}, config="[modules.http]\n")
    return api, env

def test_hook():
    api, env = setup()
    seen = []

    def flaky(call):
        seen.append([call.activity, call.attempt, call.args[0]["url"]])
        if call.attempt == 1:
            return "injected failure"
        return None

    env.on_activity("http/get", flaky)
    assert.eq(env.call("get.star", "get", args={"url": api.url + "/items"}).value, 200)
    assert.eq(seen, [["http/get", 1, api.url + "/items"], ["http/get", 2, api.url + "/items"]])
    assert.eq(len(api.requests("GET /items")), 1)

    env.on_activity("http/get", lambda call: "service down")
    assert.fails(lambda: env.call("get.star", "get", args={"url": api.url + "/items"}), "service down")
    assert.eq(len(api.requests("GET /items")), 1)
    assert.fails(lambda: env.on_activity("get", flaky), "must be")

    # retry=False fails the activity with the callback's message, without retrying.
    attempts = []
    env.on_activity("http/get", lambda call: attempts.append(call.attempt) or "connection refused", retry = False)
    assert.fails(lambda: env.call("get.star", "get", args={"url": api.url + "/items"}), "connection refused")
    assert.eq(attempts, [1])

def test_raise():
    api, env = setup()
    env.on_activity("http/get", lambda call: fail("callback broke"))
    assert.fails(lambda: env.call("get.star", "get", args={"url": api.url + "/items"}), "callback broke")
`)
	err := Execute(t.Context(), Case{File: "hook_test.star", Name: "test_hook", Timeout: 2 * time.Minute}, sharedExecution(t, root))
	if err != nil {
		t.Fatal(err)
	}
	// A callback error fails the test even when the test catches the call's error.
	err = Execute(t.Context(), Case{File: "hook_test.star", Name: "test_raise", Timeout: 2 * time.Minute}, sharedExecution(t, root))
	if err == nil || !strings.Contains(err.Error(), "env.on_activity http/get") || !strings.Contains(err.Error(), "callback broke") {
		t.Fatalf("got %v, want the callback's error", err)
	}
}

func TestEnvironmentSkipSleep(t *testing.T) {
	root := t.TempDir()
	writeFixture(t, root, "sleep_test.star", `load("maestro_test", "test", "assert")

SCRIPT = """
def nap():
    '''Sleep for an hour and a half in three parts.'''
    start = time.now()
    for _ in range(3):
        sleep("30m")
    return int((time.now() - start).seconds)
"""

def test_sleep():
    env = test.environment(mock_db=True, scripts={"nap.star": SCRIPT}, skip_sleep=True)
    result = env.call("nap.star", "nap")
    assert.eq(result.value, 5400)
    result.replay()
    sleeps = env.calls("sleep")
    assert.eq([c.args for c in sleeps], [["30m0s"]] * 3)
    assert.eq(int((sleeps[2].time - sleeps[0].time).seconds), 3600)
`)
	err := Execute(t.Context(), Case{File: "sleep_test.star", Name: "test_sleep", Timeout: 2 * time.Minute}, sharedExecution(t, root))
	if err != nil {
		t.Fatal(err)
	}
}
