// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scripttest

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/mcs"
	"github.com/dsx-ai-factory/remediation-orchestrator/mcs/simcore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlarkstruct"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/syntax"
)

func newRenderHarness(t *testing.T, cluster *mcs.ClusterState) *mcsCluster {
	t.Helper()
	execution := &execution{Execution: Execution{Log: io.Discard}, ctx: t.Context(), turn: make(chan struct{}, 1)}
	execution.turn <- struct{}{}
	return &mcsCluster{
		cluster: cluster, handler: simcore.NewClusterCommandHandler(cluster), test: execution,
		commands: map[string]map[string]*commandResponses{}, renderers: map[string]map[string]*commandRenderer{},
	}
}

func renderCallStruct(t *testing.T, args starlark.Tuple) *starlarkstruct.Struct {
	t.Helper()
	if args.Len() != 1 {
		t.Fatalf("renderer arguments = %v, want one call", args)
	}
	call, ok := args.Index(0).(*starlarkstruct.Struct)
	if !ok {
		t.Fatalf("renderer call type = %s, want struct", args.Index(0).Type())
	}
	return call
}

func renderCallAttr(t *testing.T, value starlark.Value, names ...string) starlark.Value {
	t.Helper()
	for _, name := range names {
		var err error
		value, err = value.(*starlarkstruct.Struct).Attr(name)
		if err != nil {
			t.Fatal(err)
		}
	}
	return value
}

func renderTestResponse(t *testing.T, fields starlark.StringDict) *starlark.Dict {
	t.Helper()
	response := starlark.NewDict(len(fields))
	for key, value := range fields {
		if err := response.SetKey(starlark.String(key), value); err != nil {
			t.Fatal(err)
		}
	}
	return response
}

func TestExecuteMCSEnvironment(t *testing.T) {
	assets, err := dbtest.PostgresConfig(false)
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	writeFixture(t, root, "tests/cluster.toml", `[[node]]
id = "node1"
serial = "S1"
[[node]]
id = "node2"
partitions = ["gpu", "batch"]
scontrol_state = ["IDLE", "DRAIN"]
reason = "seeded"
[[node]]
id = "node3"
[[node]]
id = "node4"
serial = "S4"
tags = ["group-a"]
[[reservation]]
name = "maint"
nodes = ["node3"]
`)
	writeFixture(t, root, "tests/mcs_test.star", `load("maestro_test", "test", "assert")

NODES = """
def read(node_id):
    '''Read a node's Slurm state.

    Args:
        node_id: string, node to read.
    '''
    node = slurm.get_node_by_key(node_id, wait_for_sync=False)
    return {"state": node.scontrol_state, "reason": node.reason}

def read_synced(node_id):
    '''Read a node's Slurm state after a Slurm sync.

    Args:
        node_id: string, node to read.

    Returns:
        string: synchronized node state.
    '''
    return slurm.get_node_by_key(node_id, wait_for_sync=True).scontrol_state

register_workflow(read_synced)

def drain(node_id, reason):
    '''Drain a node.

    Args:
        node_id: string, node to drain.
        reason: string, drain reason.
    '''
    slurm.drain_node(node_id, reason)

def run(cmd, node_id="", hostname=""):
    '''Run a command on a node.

    Args:
        cmd: string, command to run.
    Kwargs:
        node_id: string, node to target.
        hostname: string, hostname to target.
    '''
    result = command.execute(node_id, cmd, hostname=hostname)
    return {"stdout": result.stdout, "exit_code": result.exit_code}

def reserve(node_id, reservation):
    '''Add a node to a reservation.

    Args:
        node_id: string, node to add.
        reservation: string, reservation to add it to.
    '''
    slurm.add_node_to_reservation(node_id, reservation)

def drain_unsynced(node_id):
    '''Drain a node without waiting for a Slurm sync.

    Args:
        node_id: string, node to drain.
    '''
    slurm.bulk_drain([node_id], "unsynced", wait_for_sync=False)

def stale(node_id):
    '''Read whether a node's Slurm row is stale.

    Args:
        node_id: string, node to read.
    '''
    return slurm.get_node_by_key(node_id, wait_for_sync=False).stale

def registry_tags(node_id):
    '''Read a node's registry tags.

    Args:
        node_id: string, datacenter node ID to read.
    '''
    return noderegistry.get_node(node_id).tags

def secret_env(host):
    '''Run a script whose environment names a tenant secret.

    Args:
        host: string, host to run on.
    '''
    return ssh.bash(host, "true", env={"TOKEN": "{secret:TOKEN}"}).exit_code
"""

GPU_FAULT = """
id = "gpu-fault"
initial_state = "triage"

[node_state]
slurm_state = "drained"
drain_reason = "xid 149"

[[node_state.fault]]
id = "gpu.xid_149"

[[action]]
name = "gpu reset"
kind = "repair.gpu_reset"
from = ["triage"]
to = "recovered"
commands_any = ["nvidia-smi -r"]
require_faults = ["gpu.xid_149"]

[action.on_success]
clear_faults = ["gpu.xid_149"]
drain_reason = "gpu reset"
"""

SCENARIO = """
id = "injected"
initial_state = "triage"

[node_state]
slurm_state = "drained"
drain_reason = "injected"

[commands]
"inline-check" = "sample"

[[sample]]
command = "inline-check"
path = "scenarios/probe.json"
"""

DYNAMIC_SCENARIO = """
id = "dynamic"
initial_state = "triage"
total_checks = 9

[node_state]
failing_checks = ["check.clear", "check.keep"]

[commands]
"dynamic-check" = "silent_success"

[[node_state.fault]]
id = "fault.clear"

[[node_state.fault]]
id = "fault.keep"
kind = "service"
component = "example"

[node_state.fault.metadata]
severity = "high"

[[node_state.failed_detail]]
name = "check.clear"
error = "cleared"

[[node_state.failed_detail]]
name = "check.keep"
errors = ["first", "second"]
action = "repair"

[[action]]
name = "dynamic repair"
kind = "observation.command"
from = ["triage"]
to = "recovered"
commands_any = ["dynamic-check"]

[action.on_success]
clear_faults = ["fault.clear"]
clear_checks = ["check.clear"]
record_attempt = "dynamic_repair"
"""

# A tenant config sets keys the harness overrides and SSH settings it replaces.
TENANT_CONFIG = """
[modules.ssh]
user = "maestro"
known_hosts_file = "/nonexistent/known_hosts"

[modules.command]
default_timeout = "1m"

[modules.slurm]
sync_interval = "5m"
"""

def test_mcs():
    cluster = test.mcs(cluster="cluster.toml")
    env = test.environment(scripts={"nodes.star": NODES}, mcs=cluster, config=[TENANT_CONFIG, "[modules.noderegistry]\n"])
    assert.eq(env.call("nodes.star", "read", args={"node_id": "node2"}).value, {"state": ["IDLE", "DRAIN"], "reason": "seeded"})
    assert.eq([env.call("nodes.star", "registry_tags", args={"node_id": n}).value for n in ["S4", "S1"]], [["group-a"], []])

    env.call("nodes.star", "drain", args={"node_id": "node1", "reason": "gpu fault"})
    node = cluster.node("S1")
    assert.eq([node.id, node.state, node.reason, node.partitions], ["node1", ["IDLE", "DRAIN"], "gpu fault", ["batch"]])

    cluster.scontrol("update nodename=node1 state=RESUME")
    assert.eq(env.call("nodes.star", "read", args={"node_id": "node1"}).value["state"], ["IDLE"])
    assert.fails(lambda: cluster.scontrol("update nodename=S1 state=DRAIN"), "Invalid node name specified")
    assert.eq(cluster.node("node2").partitions, ["batch", "gpu"])

    cluster.inject("node1", SCENARIO)
    assert.eq(env.call("nodes.star", "read", args={"node_id": "node1"}).value, {"state": ["IDLE", "DRAIN"], "reason": "injected"})
    assert.eq(env.call("nodes.star", "run", args={"node_id": "S1", "cmd": "inline-check"}).value["stdout"], "sampled\n")
    cluster.on_render("node1", "inline-check", lambda call: {"stdout": "rendered sample\n"})
    assert.eq(env.call("nodes.star", "run", args={"node_id": "S1", "cmd": "inline-check"}).value["stdout"], "rendered sample\n")

    cluster.on_command("S1", "gpu-probe", [{"disconnect": True}, {"stdout": "probe failed\n", "exit_code": 3}])
    assert.eq(env.call("nodes.star", "run", args={"node_id": "S1", "cmd": "gpu-probe --all"}).value, {"stdout": "probe failed\n", "exit_code": 3})
    assert.eq(env.call("nodes.star", "run", args={"hostname": "node1", "cmd": "gpu-probe"}).value["exit_code"], 3)
    cluster.on_command("S1", "unreachable", [{"disconnect": True}])
    assert.fails(lambda: env.call("nodes.star", "run", args={"node_id": "S1", "cmd": "unreachable"}), "failed to launch command idempotently")
    assert.eq(env.call("nodes.star", "run", args={"node_id": "node2", "cmd": "hostname"}).value, {"stdout": "node2\n", "exit_code": 0})
    cluster.on_command("node2", "tie-", [{"stdout": "tie\n"}])
    cluster.on_command("node2", "prob", [{"stdout": "prob\n"}])
    assert.eq(env.call("nodes.star", "run", args={"node_id": "node2", "cmd": "tie-probe"}).value["stdout"], "prob\n")

    cluster.inject("node4", DYNAMIC_SCENARIO)
    calls = []
    bucket = test.s3()
    def dynamic_response(call):
        bucket.put("render/%d.txt" % call.sequence, call.node.state)
        calls.append({
            "target": call.target,
            "command": call.command,
            "sequence": call.sequence,
            "mode": call.mode,
            "action": [call.action.matched, call.action.succeeded, call.action.name, call.action.from_state, call.action.to_state],
            "node_id": call.node.id,
            "serial": call.node.serial,
            "scenario": [call.node.scenario.id, call.node.scenario.total_checks],
            "state": call.node.state,
            "faults": [[fault.id, fault.kind, fault.component, fault.metadata] for fault in call.node.faults],
            "checks": call.node.failing_checks,
            "details": call.node.failed_details,
            "attempts": call.node.attempts,
        })
        if call.sequence == 1:
            return {"stdout": "rendered after repair\n"}
        return None

    # The longer dynamic route wins over the static route. Its first callback
    # sees the state transition, and None on the second call keeps MCS output.
    cluster.on_command("node4", "dynamic", [{"stdout": "short route\n"}])
    cluster.on_render("node4", "dynamic-check", dynamic_response)
    assert.eq(env.call("nodes.star", "run", args={"node_id": "S4", "cmd": "dynamic-check"}).value, {"stdout": "rendered after repair\n", "exit_code": 0})
    assert.eq(env.call("nodes.star", "run", args={"node_id": "S4", "cmd": "dynamic-check"}).value, {"stdout": "", "exit_code": 0})
    assert.eq([call["sequence"] for call in calls], [1, 2])
    assert.eq(calls[0]["target"], "S4")
    assert.eq(calls[0]["command"], "dynamic-check")
    assert.eq(calls[0]["mode"], "silent_success")
    assert.eq(calls[0]["action"], [True, True, "dynamic repair", "triage", "recovered"])
    assert.eq(calls[0]["node_id"], "node4")
    assert.eq(calls[0]["serial"], "S4")
    assert.eq(calls[0]["scenario"], ["dynamic", 9])
    assert.eq(calls[0]["state"], "recovered")
    assert.eq(calls[0]["faults"], [["fault.keep", "service", "example", {"severity": "high"}]])
    assert.eq(calls[0]["checks"], ["check.keep"])
    assert.eq(calls[0]["details"]["check.keep"].errors, ["first", "second"])
    assert.eq(calls[0]["details"]["check.keep"].action, "repair")
    assert.eq(calls[0]["attempts"], {"dynamic_repair": 1})
    assert.eq(bucket.objects(), {"render/1.txt": "recovered", "render/2.txt": "recovered"})

    def scoped_response(call):
        assert.eq(call.node.id, "node4")
        assert.eq(call.nodes.keys(), ["node2"])
        return {"stdout": "scoped response\n"}
    cluster.on_render("node4", "scope-probe", scoped_response, nodes=["node2"])
    assert.eq(env.call("nodes.star", "run", args={"node_id": "S4", "cmd": "scope-probe"}).value, {"stdout": "scoped response\n", "exit_code": 0})

    # A renderer must not wait for a workflow that may need its own route.
    completed = env.start("nodes.star", "read_synced", args={"node_id": "node1"})
    completed.wait()
    def guarded_response(call):
        assert.fails(lambda: env.call("nodes.star", "run", args={"node_id": "S4", "cmd": "guarded"}), "env.call is not supported inside mcs.on_render")
        assert.fails(lambda: completed.wait(), "workflow_run.wait is not supported inside mcs.on_render")
        assert.fails(lambda: env.start("nodes.star", "read_synced", args={"node_id": "node1"}), "env.start is not supported inside mcs.on_render")
        assert.fails(lambda: env.schedules(), "not supported inside mcs.on_render")
        assert.fails(lambda: env.close(), "env.close is not supported inside mcs.on_render")
        assert.fails(lambda: cluster.scontrol("update nodename=node2 state=DOWN"), "mcs.scontrol is not supported inside mcs.on_render")
        assert.fails(lambda: cluster.command("node2", "hostname"), "mcs.command is not supported inside mcs.on_render")
        assert.fails(lambda: cluster.inject("node2", GPU_FAULT), "mcs.inject is not supported inside mcs.on_render")
        bucket.put("render/guarded.txt", "published")
        return {"stdout": "guarded response\n"}
    cluster.on_render("node4", "guarded", guarded_response)
    before_guard = cluster.node("node2").state
    assert.eq(env.call("nodes.star", "run", args={"node_id": "S4", "cmd": "guarded"}).value["stdout"], "guarded response\n")
    assert.eq(cluster.node("node2").state, before_guard)
    assert.eq(bucket.objects()["render/guarded.txt"], "published")

    # A dict is a complete response, including an empty dict. None alone falls
    # through to the default renderer.
    cluster.on_render("node4", "hostname", lambda call: {})
    assert.eq(env.call("nodes.star", "run", args={"node_id": "S4", "cmd": "hostname"}).value, {"stdout": "", "exit_code": 0})
    cluster.on_render("node4", "hostname", lambda call: None)
    assert.eq(env.call("nodes.star", "run", args={"node_id": "S4", "cmd": "hostname"}).value, {"stdout": "node4\n", "exit_code": 0})
    cluster.on_render("node4", "static-tie", lambda call: {"stdout": "rendered tie\n"})
    cluster.on_command("node4", "static-tie", [{"stdout": "static tie\n"}])
    assert.eq(env.call("nodes.star", "run", args={"node_id": "S4", "cmd": "static-tie"}).value["stdout"], "static tie\n")
    assert.fails(lambda: cluster.on_render("node4", "", dynamic_response), "non-empty substring")

    cluster.on_command("mcs-scontrol", "update state=DRAIN", [{"stderr": "slurm_update error: Invalid node name specified", "exit_code": 1}])
    assert.fails(lambda: env.call("nodes.star", "drain", args={"node_id": "node2", "reason": "again"}), "Invalid node name specified")
    cluster.inject("node2", "scenarios/sampled.toml")
    assert.eq(env.call("nodes.star", "run", args={"node_id": "node2", "cmd": "sample-check"}).value["stdout"], "sampled\n")

    assert.eq(test.mcs(cluster='[[node]]\nid = "n"\n[[fault]]\nnode = "n"\nscenario = "scenarios/drained"\n').node("n").state, ["IDLE", "DRAIN"])
    injected = test.mcs(cluster='[[node]]\nid = "n"\n')
    injected.inject("n", "scenarios/drained")
    assert.eq([injected.node("n").state, injected.node("n").reason], [["IDLE", "DRAIN"], "from a scenario directory"])
    assert.fails(lambda: test.mcs(cluster='[[node]]\nid = "n"\n[[fault]]\nnode = "n"\n'), 'fault scenario is required for node "n"')
    assert.fails(lambda: test.mcs(cluster='[[node]]\nid = "n"\n[[fault]]\nnode = "n"\nscenario = "outside.toml"\n'), "path escapes repository")
    assert.fails(lambda: test.mcs(cluster='[[node]]\nid = "n"\n[[fault]]\nnode = "n"\nscenario = "scenarios/linked"\n'), "path escapes repository")
    assert.fails(lambda: cluster.inject("node1", "scenarios/linked"), "path escapes repository")
    assert.fails(lambda: cluster.inject("node1", 'id = "escape"\ninitial_state = "triage"\n[[sample]]\ncommand = "x"\npath = "outside.toml"\n'), "path escapes repository")
    assert.fails(lambda: cluster.node("missing"), 'MCS node "missing" not found')
    assert.fails(lambda: cluster.on_command("node1", "x", [{"exit": 1}]), "mcs.on_command: unknown response field")
    assert.fails(lambda: test.environment(scripts={"nodes.star": NODES}, mcs=cluster), "already serves")
    assert.fails(lambda: test.environment(scripts={"nodes.star": NODES}, mcs=test.mcs(cluster="cluster.toml"), mock_db=True), "remove mock_db")

    cluster.inject("node3", GPU_FAULT)
    assert.eq(cluster.node("node3").reason, "xid 149")
    cluster.on_render("node3", "nvidia-smi -r", lambda call: {"exit_code": 19})
    assert.eq(cluster.command("node3", "nvidia-smi -r").exit_code, 0)
    assert.eq(cluster.node("node3").reason, "gpu reset")

    cluster.queued_job_pressure(True)
    cluster.scontrol("update nodename=node1 state=RESUME")
    assert.fails(lambda: env.call("nodes.star", "reserve", args={"node_id": "node1", "reservation": "maint"}), "Requested nodes are busy")

    assert.eq(env.call("nodes.star", "stale", args={"node_id": "node2"}).value, False)

    def mark_stale(call):
        env.sql.execute("update slurm_nodes set stale = true where node_id = 'node2'")

    env.on_activity("slurm/get_node_by_key", mark_stale)
    assert.eq(env.call("nodes.star", "stale", args={"node_id": "node2"}).value, True)

    commands = []
    env.on_activity("ssh/bash", lambda call: commands.append(call.attempt))
    cluster.scontrol("update nodename=node1 state=RESUME")
    assert.true(len(commands) > 0)

    # The tenant config's [secrets] table reaches activities, as in production.
    assert.fails(lambda: env.call("nodes.star", "secret_env", args={"host": "node1"}), "secret TOKEN not found")
    secret_env = test.environment(scripts={"nodes.star": NODES}, mcs=test.mcs(cluster="cluster.toml"), config=[TENANT_CONFIG, '[secrets]\nTOKEN = "fake"\n'])
    assert.eq(secret_env.call("nodes.star", "secret_env", args={"host": "node1"}).value, 0)

    # A long sync interval keeps a change made without waiting stale until a sync.
    held_cluster = test.mcs(cluster="cluster.toml", sync_interval="1h")
    held = test.environment(scripts={"nodes.star": NODES}, mcs=held_cluster, config=TENANT_CONFIG)
    held.call("nodes.star", "drain_unsynced", args={"node_id": "node2"})
    assert.eq(held.call("nodes.star", "stale", args={"node_id": "node2"}).value, True)

    # A sync a script started holds at a callback once it has written, until the
    # test thread waits. A sync the test starts then queues behind it.
    last_update = "select max(updated_at)::text as at from slurm_nodes"
    before = held.sql.query(last_update)
    held.on_activity("slurm/record_seen_nodes_from_sync", lambda call: None)
    held.start("nodes.star", "read_synced", args={"node_id": "node1"})
    for _ in range(100000):
        if held.sql.query(last_update) != before:
            break
    assert.true(held.sql.query(last_update) != before, "the script's sync never wrote")
    held_cluster.scontrol("update nodename=node1 state=DRAIN reason=held")
    assert.eq(held.call("nodes.star", "read", args={"node_id": "node1"}).value, {"state": ["IDLE", "DRAIN"], "reason": "held"})
    assert.fails(lambda: test.mcs(cluster="cluster.toml", sync_interval="soon"), "sync_interval")

def test_mcs_handler_error():
    cluster = test.mcs(cluster="cluster.toml")
    def broken_handler(call):
        fail("handler boom")
    cluster.on_render("node4", "broken", broken_handler)
    cluster.on_render("node4", "disconnect", lambda call: {"disconnect": True})
    env = test.environment(scripts={"nodes.star": NODES}, mcs=cluster, config=TENANT_CONFIG)
    assert.eq(env.call("nodes.star", "run", args={"node_id": "S4", "cmd": "broken"}).value["exit_code"], 1)
    assert.eq(env.call("nodes.star", "run", args={"node_id": "S4", "cmd": "disconnect"}).value["exit_code"], 1)

def test_mcs_handler_assertion():
    cluster = test.mcs(cluster="cluster.toml")
    def assertion_handler(call):
        assert.true(False, "renderer assertion recorded")
        return {"stdout": "response after assertion\n"}
    cluster.on_render("node4", "assertion", assertion_handler)
    env = test.environment(scripts={"nodes.star": NODES}, mcs=cluster, config=TENANT_CONFIG)
    assert.eq(env.call("nodes.star", "run", args={"node_id": "S4", "cmd": "assertion"}).value, {"stdout": "response after assertion\n", "exit_code": 0})
`)
	writeFixture(t, root, "tests/scenarios/sampled.toml", `id = "sampled"
initial_state = "triage"

[commands]
"sample-check" = "sample"

[[sample]]
command = "sample-check"
path = "probe.json"
`)
	writeFixture(t, root, "tests/scenarios/drained/config.toml", `id = "drained"
initial_state = "triage"

[node_state]
slurm_state = "drained"
drain_reason = "from a scenario directory"
`)
	writeFixture(t, root, "tests/scenarios/probe.json", `{"stdout": "sampled\n"}`)
	outside := t.TempDir()
	writeFixture(t, outside, "scenario.toml", "id = \"outside\"\ninitial_state = \"triage\"\n")
	if err = os.Symlink(filepath.Join(outside, "scenario.toml"), filepath.Join(root, "tests/outside.toml")); err != nil {
		t.Fatal(err)
	}
	if err = os.Mkdir(filepath.Join(root, "tests/scenarios/linked"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err = os.Symlink(filepath.Join(outside, "scenario.toml"), filepath.Join(root, "tests/scenarios/linked/config.toml")); err != nil {
		t.Fatal(err)
	}
	// The environment logs from many goroutines; a file takes concurrent writes.
	logPath := filepath.Join(t.TempDir(), "log")
	logFile, err := os.Create(logPath)
	if err != nil {
		t.Fatal(err)
	}
	defer logFile.Close()
	opts := sharedExecution(t, root)
	opts.PostgreSQLBinaries = assets.BinariesPath
	opts.PostgreSQLTemplates = t.TempDir()
	opts.Log = logFile
	err = Execute(t.Context(), Case{File: "tests/mcs_test.star", Name: "test_mcs", Timeout: 2 * time.Minute}, opts)
	if err != nil {
		log, _ := os.ReadFile(logPath)
		t.Fatalf("%v\n%s", err, log)
	}
	err = Execute(t.Context(), Case{File: "tests/mcs_test.star", Name: "test_mcs_handler_error", Timeout: 2 * time.Minute}, opts)
	if err == nil || !strings.Contains(err.Error(), "handler boom") || !strings.Contains(err.Error(), "mcs.on_render handler: unknown response field") || !strings.Contains(err.Error(), "disconnect") {
		t.Fatalf("handler error = %v, want callback and disconnect errors", err)
	}
	err = Execute(t.Context(), Case{File: "tests/mcs_test.star", Name: "test_mcs_handler_assertion", Timeout: time.Minute}, opts)
	if err == nil || !strings.Contains(err.Error(), "renderer assertion recorded") {
		t.Fatalf("handler assertion = %v, want a failed test after a successful command", err)
	}
}

func TestCommandResponseParsing(t *testing.T) {
	for _, tc := range []struct {
		value      string
		want       simcore.CommandResult
		renderErr  bool
		commandErr bool
		declined   bool
	}{
		{value: `{}`},
		{value: `{"stdout": "output", "stderr": "diagnostic", "exit_code": 3}`, want: simcore.CommandResult{Stdout: "output", Stderr: "diagnostic", ExitCode: 3}},
		{value: `{"stdout": "output", "disconnect": True}`, want: simcore.CommandResult{Stdout: "output", Disconnect: true}, renderErr: true},
		{value: `{"disconnect": False}`, renderErr: true},
		{value: `{"disconnect": 1}`, renderErr: true, commandErr: true},
		{value: `{"stdout": 1}`, renderErr: true, commandErr: true},
		{value: `{"stderr": False}`, renderErr: true, commandErr: true},
		{value: `{"exit_code": "1"}`, renderErr: true, commandErr: true},
		{value: `{"exit_code": 1 << 40}`, renderErr: true, commandErr: true},
		{value: `{"unexpected": "value"}`, renderErr: true, commandErr: true},
		{value: `{1: "value"}`, renderErr: true, commandErr: true},
		{value: `[]`, renderErr: true, commandErr: true},
		{value: `None`, commandErr: true, declined: true},
	} {
		t.Run(tc.value, func(t *testing.T) {
			value, err := starlark.EvalOptions(fileOptions, &starlark.Thread{Name: t.Name()}, "response.star", tc.value, nil)
			if err != nil {
				t.Fatal(err)
			}
			value.Freeze()
			before := value.String()
			result, err := commandResult(value)
			if (err != nil) != tc.commandErr || err == nil && result != tc.want {
				t.Errorf("commandResult = %+v, error = %v; want %+v, error = %t", result, err, tc.want, tc.commandErr)
			}
			if err != nil && strings.Contains(err.Error(), "mcs.on_") {
				t.Errorf("parser error includes a caller-specific prefix: %v", err)
			}
			harness := newRenderHarness(t, mcs.NewClusterState("node-1"))
			renderer := &commandRenderer{handler: starlark.NewBuiltin("response", func(_ *starlark.Thread, _ *starlark.Builtin, _ starlark.Tuple, _ []starlark.Tuple) (starlark.Value, error) {
				return value, nil
			})}
			response, handled, err := harness.callCommandRenderer(renderer, 1, "node-1", mcs.RenderContext{Node: mcs.NodeState{ID: "node-1"}})
			want := mcs.CommandResponse{Stdout: tc.want.Stdout, Stderr: tc.want.Stderr, ExitCode: tc.want.ExitCode}
			if (err != nil) != tc.renderErr || handled != (!tc.renderErr && !tc.declined) || err == nil && response != want {
				t.Errorf("render response = %+v, handled = %t, error = %v; want %+v, error = %t", response, handled, err, want, tc.renderErr)
			}
			if err != nil && (strings.Count(err.Error(), "mcs.on_render") != 1 || strings.Contains(err.Error(), "return value:")) {
				t.Errorf("renderer error has redundant context: %v", err)
			}
			if tc.value == `[]` && (err == nil || !strings.Contains(err.Error(), "dict or None")) {
				t.Errorf("invalid callback result error = %v, want both supported return types", err)
			}
			if value.String() != before {
				t.Errorf("response dictionary changed: %s -> %s", before, value)
			}
		})
	}
}

// Done is evaluated when the successor reaches its predecessor wait. Without
// that wait it is first evaluated after the successor has already changed state,
// which makes the ordering assertions fail independently of scheduling.
type renderWaitContext struct {
	context.Context
	observed chan struct{}
	once     sync.Once
}

func (c *renderWaitContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.observed) })
	return c.Context.Done()
}

func TestRenderRoutePreservesSelectionOrderAcrossConcurrentCommands(t *testing.T) {
	cluster := mcs.NewClusterState("node-1")
	scenario, err := mcs.ParseScenarioConfig([]byte(`
id = "ordered-render"
initial_state = "initial"

[commands]
"advance" = "silent_success"

[[action]]
name = "first"
kind = "observation.command"
from = ["initial"]
to = "one"
commands_any = ["adv"]

[[action]]
name = "second"
kind = "observation.command"
from = ["one"]
to = "two"
commands_any = ["adv"]
`))
	if err != nil {
		t.Fatalf("ParseScenarioConfig failed: %v", err)
	}
	if err := cluster.InjectScenario("node-1", scenario); err != nil {
		t.Fatalf("InjectScenario failed: %v", err)
	}

	type renderCall struct {
		sequence int
		action   string
		state    string
	}
	calls := make(chan renderCall, 2)
	handler := starlark.NewBuiltin("ordered_render", func(_ *starlark.Thread, _ *starlark.Builtin, args starlark.Tuple, _ []starlark.Tuple) (starlark.Value, error) {
		call := renderCallStruct(t, args)
		sequence, err := starlark.AsInt32(renderCallAttr(t, call, "sequence"))
		if err != nil {
			return nil, err
		}
		action, _ := starlark.AsString(renderCallAttr(t, call, "action", "name"))
		state, _ := starlark.AsString(renderCallAttr(t, call, "node", "state"))
		calls <- renderCall{sequence: sequence, action: action, state: state}
		return starlark.NewDict(0), nil
	})
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	waitContext := &renderWaitContext{Context: ctx, observed: make(chan struct{})}
	harness := newRenderHarness(t, cluster)
	harness.test.ctx = waitContext
	if _, err := harness.onRender(nil, nil, starlark.Tuple{starlark.String("node-1"), starlark.String("adv"), handler}, nil); err != nil {
		t.Fatal(err)
	}
	decline := starlark.NewBuiltin("decline", func(_ *starlark.Thread, _ *starlark.Builtin, _ starlark.Tuple, _ []starlark.Tuple) (starlark.Value, error) {
		return starlark.None, nil
	})
	if _, err := harness.onRender(nil, nil, starlark.Tuple{starlark.String("node-1"), starlark.String("advance"), decline}, nil); err != nil {
		t.Fatal(err)
	}

	_, first, ok := harness.commandRoute("node-1", "advance")
	if !ok || first == nil {
		t.Fatal("first render route was not selected")
	}
	_, second, ok := harness.commandRoute("node-1", "adv")
	if !ok || second == nil {
		t.Fatal("second render route was not selected")
	}
	secondDone := make(chan *simcore.CommandResult, 1)
	go func() {
		secondDone <- harness.handleRenderCommand("node-1", "adv", second)
	}()
	select {
	case <-waitContext.observed:
	case <-ctx.Done():
		t.Fatal("successor never reached its predecessor wait")
	}
	firstResult := harness.handleRenderCommand("node-1", "advance", first)
	secondResult := <-secondDone
	if firstResult.ExitCode != 0 || secondResult.ExitCode != 0 {
		t.Fatalf("command results = %#v, %#v; want success", firstResult, secondResult)
	}

	firstCall := <-calls
	secondCall := <-calls
	if firstCall != (renderCall{sequence: 1, action: "first", state: "one"}) {
		t.Fatalf("first callback = %#v, want sequence 1 after first action", firstCall)
	}
	if secondCall != (renderCall{sequence: 2, action: "second", state: "two"}) {
		t.Fatalf("second callback = %#v, want sequence 2 after second action", secondCall)
	}
}

func TestCommandRendererKeepsClusterSnapshotIsolated(t *testing.T) {
	cluster := mcs.NewClusterState("node-2", "node-1", "node-0")
	scenario, err := mcs.ParseScenarioConfig([]byte(`
id = "snapshot"
initial_state = "triage"
total_checks = 7

[node_state]
failing_checks = ["check.keep"]

[[node_state.fault]]
id = "service.failed"
kind = "service"
component = "example"

[node_state.fault.metadata]
severity = "high"

[[node_state.failed_detail]]
name = "check.keep"
errors = ["first", "second"]
action = "repair"

[[action]]
name = "repair"
kind = "observation.command"
from = ["triage"]
to = "recovered"
commands_any = ["repair-probe"]
clear_all_faults = true
clear_all_checks = true
`))
	if err != nil {
		t.Fatal(err)
	}
	peerScenario := *scenario
	peerScenario.ID, peerScenario.TotalChecks = "peer-snapshot", 20
	for id, nodeScenario := range map[string]*mcs.Scenario{"node-1": scenario, "node-2": &peerScenario} {
		if injectErr := cluster.InjectScenario(id, nodeScenario); injectErr != nil {
			t.Fatal(injectErr)
		}
	}
	if serialErr := cluster.SetNodeSerial("node-2", "serial-2"); serialErr != nil {
		t.Fatal(serialErr)
	}

	var snapshot mcs.RenderContext
	_, err = cluster.ResolveEventWithRenderer(mcs.ClassifySSHCommand("node-1", "repair-probe"), func(ctx mcs.RenderContext) (mcs.CommandResponse, bool, error) {
		snapshot = ctx
		return mcs.CommandResponse{}, true, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	// The callback must observe its command's snapshot even after another node
	// recovers and the cluster gains a node before the callback runs.
	if _, resolveErr := cluster.ResolveCommand("node-2", "repair-probe"); resolveErr != nil {
		t.Fatal(resolveErr)
	}
	cluster.AddNode("node-3")
	globals, err := starlark.ExecFileOptions(&syntax.FileOptions{}, &starlark.Thread{Name: t.Name()}, "snapshot.star", `
def render(call):
    if call.nodes.keys() != ["node-0", "node-1", "node-2"]:
        fail("unexpected snapshot nodes", call.nodes.keys())
    healthy = call.nodes["node-0"]
    if [healthy.scenario.id, healthy.scenario.total_checks] != ["", 0]:
        fail("node without a scenario acquired scenario metadata")
    if call.nodes["node-1"] != call.node:
        fail("command node differs from cluster snapshot")
    if [call.node.state, call.node.faults, call.node.failing_checks] != ["recovered", [], []]:
        fail("command node does not include repair effects")
    if [call.node.scenario.id, call.node.scenario.total_checks] != ["snapshot", 7]:
        fail("command node lost scenario details")
    node = call.nodes["node-2"]
    if [node.id, node.serial, node.state] != ["node-2", "serial-2", "triage"]:
        fail("target state changed after the command snapshot")
    if [node.scenario.id, node.scenario.total_checks] != ["peer-snapshot", 20]:
        fail("target scenario metadata differs from its own configuration")
    if [[fault.id, fault.kind, fault.component, fault.metadata] for fault in node.faults] != [["service.failed", "service", "example", {"severity": "high"}]]:
        fail("target fault metadata changed")
    if node.failing_checks != ["check.keep"]:
        fail("target checks changed")
    if [node.failed_details["check.keep"].errors, node.failed_details["check.keep"].action] != [["first", "second"], "repair"]:
        fail("target failure details changed")
    node.faults[0].metadata["severity"] = "changed"
    node.failing_checks.append("callback-only")
    node.failed_details["check.keep"].errors.append("callback-only")
    call.nodes.pop("node-1")
    return {}
`, nil)
	if err != nil {
		t.Fatal(err)
	}
	harness := newRenderHarness(t, cluster)
	renderer := &commandRenderer{handler: globals["render"].(starlark.Callable)}
	// Re-rendering the same captured context also proves that mutable callback
	// values cannot change either the captured Go state or subsequent calls.
	for sequence := 1; sequence <= 2; sequence++ {
		_, handled, renderErr := harness.callCommandRenderer(renderer, sequence, "node-1", snapshot)
		if renderErr != nil || !handled {
			t.Fatalf("callback %d: handled %t, error %v", sequence, handled, renderErr)
		}
	}
	if scenario.NodeState.Faults[0].Metadata["severity"] != "high" || len(scenario.NodeState.FailedDetail[0].Errors) != 2 {
		t.Fatal("callback mutated injected scenario data")
	}
	if node, _ := cluster.GetNode("node-2"); node.State != "recovered" || len(node.Faults) != 0 || len(node.FailingChecks) != 0 {
		t.Fatalf("callback mutated live node state: %#v", node)
	}
}

func TestRenderRouteCancellationUnblocksSuccessors(t *testing.T) {
	for _, blocked := range []int{0, 1, -1} {
		t.Run(starlark.MakeInt(blocked).String(), func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			harness := &mcsCluster{test: &execution{ctx: ctx}}
			invocation := &commandRenderInvocation{done: make(chan struct{})}
			for i := range 2 {
				predecessor := make(chan struct{})
				if i != blocked {
					close(predecessor)
				}
				invocation.routes = append(invocation.routes, commandRenderRoute{after: predecessor})
			}
			// Even ready queues must not allow an already canceled command to
			// apply effects. A nil handler makes accidental execution fail here.
			if blocked == -1 {
				cancel()
			}
			result := make(chan *simcore.CommandResult, 1)
			started := make(chan struct{})
			go func() {
				close(started)
				result <- harness.handleRenderCommand("node-1", "probe", invocation)
			}()
			<-started
			cancel()
			if got := <-result; got.ExitCode != 1 || !strings.Contains(got.Stderr, context.Canceled.Error()) {
				t.Fatalf("canceled render result = %#v, want canceled failure", got)
			}
			select {
			case <-invocation.done:
			default:
				t.Fatal("canceled render did not release its successors")
			}
		})
	}
}
