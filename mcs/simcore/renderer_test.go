// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package simcore_test

import (
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/mcs"
	mcsrender "github.com/dsx-ai-factory/remediation-orchestrator/mcs/render"
	"github.com/dsx-ai-factory/remediation-orchestrator/mcs/simcore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/shellquote"
)

const rendererPingGate = "timeout 180 sudo $(which scontrol) ping >/dev/null || { echo 'controller unavailable'; exit 99; }\n"

func rendererMoveGroup(node, destination string) string {
	return fmt.Sprintf("(\n"+
		"  scontrol update state='DRAIN' nodename='%s' reason='moving' || { echo 'drain failed'; exit 1; }\n"+
		"  scontrol update reservation='source' nodes-='%s' || { echo 'remove failed'; exit 2; }\n"+
		"  scontrol update reservation='%s' nodes+='%s' || { echo 'add failed'; exit 3; }\n"+
		"  scontrol update state='RESUME' nodename='%s' || { echo 'resume failed'; exit 4; }\n"+
		")\necho \"group %s exit=$?\"\n", node, node, destination, node, node, node)
}

func rendererScriptCluster(t *testing.T) (*mcs.ClusterState, *simcore.ClusterCommandHandler) {
	t.Helper()
	cluster := mcs.NewClusterState()
	cluster.SetClockForTest(func() time.Time { return time.Unix(1_700_000_000, 0) })
	mcsrender.RegisterDefaults(cluster)
	if err := cluster.CloneSlurmState(
		[]mcs.NodeState{{ID: "node-01"}, {ID: "node-02"}, {ID: "keeper"}},
		[]mcs.Reservation{
			{Name: "source", Nodes: map[string]bool{"node-01": true, "node-02": true, "keeper": true}},
			{Name: "destination", Nodes: map[string]bool{"keeper": true}},
		},
	); err != nil {
		t.Fatal(err)
	}
	return cluster, simcore.NewClusterCommandHandler(cluster)
}

func sortedRendererNodes(cluster *mcs.ClusterState) []mcs.NodeState {
	nodes := cluster.ListNodes()
	slices.SortFunc(nodes, func(a, b mcs.NodeState) int { return strings.Compare(a.ID, b.ID) })
	return nodes
}

func TestGroupedRendererFallbackMatchesDefault(t *testing.T) {
	success := rendererMoveGroup("node-01", "destination") + rendererMoveGroup("node-02", "destination")
	failedAdd := rendererMoveGroup("node-01", "missing") + rendererMoveGroup("node-02", "destination")
	cleanup := strings.Replace(failedAdd, "echo 'add failed'; exit 3;", "scontrol update reservation=source nodes+=node-01; echo 'cleanup applied'; exit 3;", 1)
	for _, tc := range []struct {
		name             string
		script           string
		controllersDown  bool
		stdout           string
		exitCode         int
		renderCalls      int
		nodeReservations [2][]string
	}{
		{
			name: "ping gate and two successful groups", script: success,
			stdout: "group node-01 exit=0\ngroup node-02 exit=0\n", renderCalls: 9,
			nodeReservations: [2][]string{{"destination"}, {"destination"}},
		},
		{
			name: "failed group leaves next group runnable", script: failedAdd,
			stdout: "add failed\ngroup node-01 exit=3\ngroup node-02 exit=0\n", renderCalls: 7,
			nodeReservations: [2][]string{nil, {"destination"}},
		},
		{
			name: "failure cleanup executes before group exit", script: cleanup,
			stdout: "cleanup applied\ngroup node-01 exit=3\ngroup node-02 exit=0\n", renderCalls: 8,
			nodeReservations: [2][]string{{"source"}, {"destination"}},
		},
		{
			name: "failed ping gate prevents both groups", script: success, controllersDown: true,
			stdout: "controller unavailable\n", exitCode: 99, renderCalls: 1,
			nodeReservations: [2][]string{{"source"}, {"source"}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cluster, handler := rendererScriptCluster(t)
			baseline, original := rendererScriptCluster(t)
			cluster.SetControllersDown(tc.controllersDown)
			baseline.SetControllersDown(tc.controllersDown)
			script := rendererPingGate + tc.script
			var commands []string
			renderer := func(ctx mcs.RenderContext) (mcs.CommandResponse, bool, error) {
				commands = append(commands, ctx.Event.Command)
				if strings.Contains(ctx.Event.Command, "\n") || strings.Contains(ctx.Event.Command, "||") {
					t.Errorf("renderer saw an unparsed script: %q", ctx.Event.Command)
				}
				return mcs.CommandResponse{}, false, nil
			}
			got := handler.HandleCommandWithRendererSelector(simcore.ControlNode, script, func(string) (mcs.RendererFunc, []string) {
				return renderer, nil
			})
			want := original.HandleCommand(simcore.ControlNode, script)
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("fallback result = %+v, default result = %+v", got, want)
			}
			if got.Stdout != tc.stdout || got.ExitCode != tc.exitCode {
				t.Fatalf("result = %+v, want stdout %q and exit %d", got, tc.stdout, tc.exitCode)
			}
			if len(commands) != tc.renderCalls {
				t.Errorf("rendered %d primitives, want %d: %v", len(commands), tc.renderCalls, commands)
			}
			if !reflect.DeepEqual(sortedRendererNodes(cluster), sortedRendererNodes(baseline)) {
				t.Errorf("fallback and default paths produced different node states")
			}
			for _, name := range []string{"source", "destination"} {
				actual, _ := cluster.GetReservation(name)
				expected, _ := baseline.GetReservation(name)
				if !reflect.DeepEqual(actual, expected) {
					t.Errorf("reservation %s: fallback = %+v, default = %+v", name, actual, expected)
				}
			}
			for i, name := range []string{"node-01", "node-02"} {
				node, _ := cluster.GetNode(name)
				if actual := mcsrender.SlurmReservations(node); len(actual) != len(tc.nodeReservations[i]) || (len(actual) != 0 && !reflect.DeepEqual(actual, tc.nodeReservations[i])) {
					t.Errorf("%s reservations = %v, want %v", name, actual, tc.nodeReservations[i])
				}
			}
		})
	}
}

func TestGroupedRendererUnsupportedScriptFailsBeforeExecution(t *testing.T) {
	for _, tail := range []string{
		"scontrol show node | grep node-01\n)\n",
		"hostname && hostname\n)\n",
		"hostname\n",
		")\necho \"$HOME\"\n",
	} {
		t.Run(tail, func(t *testing.T) {
			cluster, handler := rendererScriptCluster(t)
			before := sortedRendererNodes(cluster)
			calls := 0
			renderer := func(mcs.RenderContext) (mcs.CommandResponse, bool, error) {
				calls++
				return mcs.CommandResponse{Stdout: "must not run\n"}, true, nil
			}
			result := handler.HandleCommandWithRendererSelector(simcore.ControlNode,
				"(\nscontrol update state=DRAIN nodename=node-01 reason=unexpected\n"+tail,
				func(string) (mcs.RendererFunc, []string) {
					return renderer, nil
				})
			if result.ExitCode != 2 || !strings.Contains(result.Stderr, "unsupported script") {
				t.Errorf("result = %+v, want unsupported-script failure", result)
			}
			if calls != 0 || !reflect.DeepEqual(before, sortedRendererNodes(cluster)) {
				t.Error("unsupported script invoked its renderer or changed state")
			}
		})
	}
}

func TestGroupedRendererUsesPrimitiveResultsForControlFlow(t *testing.T) {
	cluster, handler := rendererScriptCluster(t)
	var commands, selectedCommands []string
	renderer := func(ctx mcs.RenderContext) (mcs.CommandResponse, bool, error) {
		commands = append(commands, ctx.Event.Command)
		if nodes := ctx.Nodes(); len(nodes) != 1 || nodes[0].ID != "node-02" {
			t.Errorf("primitive %q received snapshot %+v, want forwarded node-02 selection", ctx.Event.Command, nodes)
		}
		if ctx.Event.Command != "probe" {
			return mcs.CommandResponse{}, false, nil
		}
		node, _ := cluster.GetNode("node-01")
		if node.DrainReason != "custom" {
			t.Errorf("probe ran before the preceding update: %+v", node)
		}
		return mcs.CommandResponse{Stdout: "custom output\n", Stderr: "custom error\n", ExitCode: 1}, true, nil
	}
	result := handler.HandleCommandWithRendererSelector(simcore.ControlNode,
		rendererPingGate+"(\nscontrol update state=DRAIN nodename=node-01 reason=custom\n"+
			"probe || { echo 'probe failed'; exit 7; }\n"+
			"scontrol update state=RESUME nodename=node-01\n)\necho \"group exit=$?\"\n",
		func(command string) (mcs.RendererFunc, []string) {
			selectedCommands = append(selectedCommands, command)
			return renderer, []string{"node-02"}
		})
	if result.Stdout != "custom output\nprobe failed\ngroup exit=7\n" || result.Stderr != "custom error\n" || result.ExitCode != 0 {
		t.Fatalf("result = %+v", result)
	}
	if len(commands) != 3 {
		t.Errorf("rendered commands = %v, want ping, drain, probe only", commands)
	}
	if !reflect.DeepEqual(selectedCommands, commands) {
		t.Errorf("selected commands = %v, want only executed primitives %v", selectedCommands, commands)
	}
	node, _ := cluster.GetNode("node-01")
	if !node.SlurmFlags[mcs.SlurmFlagDrain] {
		t.Error("resume ran after the group exited")
	}
}

func TestPrimitiveRendererOverridesDefault(t *testing.T) {
	_, handler := rendererScriptCluster(t)
	want := &simcore.CommandResult{Stdout: "custom output\n", Stderr: "custom error\n", ExitCode: 4}
	renderer := func(ctx mcs.RenderContext) (mcs.CommandResponse, bool, error) {
		if ctx.Event.Command != "hostname" || ctx.Node.ID != "node-01" || ctx.Event.Control {
			t.Errorf("unexpected primitive render context: %+v", ctx)
		}
		return mcs.CommandResponse{Stdout: want.Stdout, Stderr: want.Stderr, ExitCode: want.ExitCode}, true, nil
	}
	result := handler.HandleCommandWithRendererSelector("node-01", "hostname", func(string) (mcs.RendererFunc, []string) {
		return renderer, nil
	})
	if !reflect.DeepEqual(result, want) {
		t.Errorf("result = %+v, want %+v", result, want)
	}
}

func TestGroupedRendererFallbackKeepsCanonicalGoContext(t *testing.T) {
	cluster, handler := rendererScriptCluster(t)
	const original = "scontrol update state='DRAIN' nodename='node-01' reason='moving'"
	const canonical = "scontrol update state=DRAIN nodename=node-01 reason=moving"
	selectorCalls, callbackCalls, defaultCalls := 0, 0, 0
	cluster.RegisterRenderer(mcs.ActionSlurmDrain, func(ctx mcs.RenderContext) (mcs.CommandResponse, bool, error) {
		defaultCalls++
		if ctx.Event.Command != canonical {
			t.Errorf("default renderer command = %q, want canonical %q", ctx.Event.Command, canonical)
		}
		if len(ctx.Nodes()) != 3 {
			t.Error("custom snapshot scope restricted the default renderer's nodes")
		}
		return mcs.CommandResponse{Stdout: "canonical response\n"}, true, nil
	})
	result := handler.HandleCommandWithRendererSelector("node-01", "(\n"+original+"\n)\n", func(command string) (mcs.RendererFunc, []string) {
		selectorCalls++
		if command != original {
			t.Errorf("selector command = %q, want original spelling %q", command, original)
		}
		node, _ := cluster.GetNode("node-01")
		if node.SlurmFlags[mcs.SlurmFlagDrain] {
			t.Error("selector ran after the command's effects")
		}
		return func(ctx mcs.RenderContext) (mcs.CommandResponse, bool, error) {
			callbackCalls++
			if ctx.Event.Command != original || ctx.Event.Kind != mcs.ActionSlurmDrain {
				t.Errorf("callback command/kind = %q/%q, want original spelling and canonical classification", ctx.Event.Command, ctx.Event.Kind)
			}
			if len(ctx.Nodes()) != 0 || !ctx.Node.SlurmFlags[mcs.SlurmFlagDrain] {
				t.Errorf("callback did not receive the requested post-action snapshot: %+v", ctx)
			}
			return mcs.CommandResponse{}, false, nil
		}, []string{}
	})
	if result.Stdout != "canonical response\n" || result.ExitCode != 0 || selectorCalls != 1 || callbackCalls != 1 || defaultCalls != 1 {
		t.Fatalf("result = %+v, selector calls = %d, callback calls = %d, default calls = %d", result, selectorCalls, callbackCalls, defaultCalls)
	}
	node, _ := cluster.GetNode("node-01")
	if !node.SlurmFlags[mcs.SlurmFlagDrain] || node.DrainReason != "moving" {
		t.Errorf("canonical state update did not execute: %+v", node)
	}
}

func TestRendererSelectorScopesPerPrimitive(t *testing.T) {
	_, handler := rendererScriptCluster(t)
	commands := []string{"hostname", "scontrol show nodes", "sinfo"}
	scopes := map[string][]string{
		"hostname":            {},
		"scontrol show nodes": {"node-02"},
		"sinfo":               nil,
	}
	wantNodes := map[string][]string{
		"hostname":            {},
		"scontrol show nodes": {"node-02"},
		"sinfo":               {"keeper", "node-01", "node-02"},
	}
	var selected, rendered []string
	result := handler.HandleCommandWithRendererSelector("node-01", "(\n"+strings.Join(commands, "\n")+"\n)\n", func(command string) (mcs.RendererFunc, []string) {
		selected = append(selected, command)
		scope, ok := scopes[command]
		if !ok {
			t.Fatalf("selected unexpected command %q", command)
		}
		return func(ctx mcs.RenderContext) (mcs.CommandResponse, bool, error) {
			rendered = append(rendered, ctx.Event.Command)
			var ids []string
			for _, node := range ctx.Nodes() {
				ids = append(ids, node.ID)
			}
			slices.Sort(ids)
			if !slices.Equal(ids, wantNodes[command]) || ctx.Node.ID != "node-01" {
				t.Errorf("%q snapshot nodes = %v, command node = %q; want nodes %v and node-01", command, ids, ctx.Node.ID, wantNodes[command])
			}
			return mcs.CommandResponse{Stdout: command + "\n"}, true, nil
		}, scope
	})
	if result.ExitCode != 0 || result.Stdout != strings.Join(commands, "\n")+"\n" {
		t.Fatalf("result = %+v", result)
	}
	if !slices.Equal(selected, commands) || !slices.Equal(rendered, commands) {
		t.Errorf("selected = %v, rendered = %v, want %v", selected, rendered, commands)
	}
}

func TestRendererSelectorRejectsUnknownScopeBeforeEffects(t *testing.T) {
	for _, grouped := range []bool{false, true} {
		t.Run(fmt.Sprintf("grouped=%v", grouped), func(t *testing.T) {
			cluster, handler := rendererScriptCluster(t)
			before := sortedRendererNodes(cluster)
			command := "scontrol update state=DRAIN nodename=node-01 reason=scoped"
			if grouped {
				command = "(\n" + command + "\n)\n"
			}
			selected, rendered := 0, 0
			result := handler.HandleCommandWithRendererSelector("node-01", command, func(string) (mcs.RendererFunc, []string) {
				selected++
				return func(mcs.RenderContext) (mcs.CommandResponse, bool, error) {
					rendered++
					return mcs.CommandResponse{}, true, nil
				}, []string{"missing"}
			})
			if result.ExitCode != 1 || !strings.Contains(result.Stderr, `snapshot node "missing" not found`) {
				t.Errorf("result = %+v, want invalid-snapshot failure", result)
			}
			if selected != 1 || rendered != 0 || !reflect.DeepEqual(before, sortedRendererNodes(cluster)) {
				t.Errorf("invalid scope changed state or rendered: selected = %d, rendered = %d", selected, rendered)
			}
		})
	}
}

func TestRendererSelectorWithoutRendererUsesDefault(t *testing.T) {
	for _, grouped := range []bool{false, true} {
		t.Run(fmt.Sprintf("grouped=%v", grouped), func(t *testing.T) {
			_, handler := rendererScriptCluster(t)
			command := "hostname"
			if grouped {
				command = "(\nhostname\n)\n"
			}
			calls := 0
			result := handler.HandleCommandWithRendererSelector("node-01", command, func(string) (mcs.RendererFunc, []string) {
				calls++
				// No renderer means no snapshot, so irrelevant node IDs are ignored.
				return nil, []string{"missing"}
			})
			if result.ExitCode != 0 || result.Stdout != "node-01\n" || calls != 1 {
				t.Errorf("result = %+v, selector calls = %d", result, calls)
			}
			if want := handler.HandleCommand("node-01", command); !reflect.DeepEqual(result, want) {
				t.Errorf("selector result = %+v, default result = %+v", result, want)
			}
		})
	}
}

func TestRendererFallbackExecutesActionOnce(t *testing.T) {
	for _, grouped := range []bool{false, true} {
		t.Run(fmt.Sprintf("grouped=%v", grouped), func(t *testing.T) {
			cluster := mcs.NewClusterState("node-01")
			mcsrender.RegisterDefaults(cluster)
			if err := cluster.InjectScenario("node-01", &mcs.Scenario{
				ID: "count-actions", InitialState: "before",
				Actions: []mcs.Action{
					{Name: "first", Kind: mcs.ActionObservation, From: []mcs.StateID{"before"}, To: "once", RecordAttempt: "probe"},
					{Name: "second", Kind: mcs.ActionObservation, From: []mcs.StateID{"once"}, To: "twice", RecordAttempt: "probe"},
				},
			}); err != nil {
				t.Fatal(err)
			}
			command := "hostname"
			if grouped {
				command = "(\nhostname\n)\n"
			}
			calls := 0
			renderer := func(ctx mcs.RenderContext) (mcs.CommandResponse, bool, error) {
				calls++
				if ctx.Event.Command != "hostname" || ctx.Node.State != "once" || ctx.Action.To != "once" {
					t.Errorf("callback did not see the primitive's post-action state: %+v", ctx)
				}
				return mcs.CommandResponse{}, false, nil
			}
			result := simcore.NewClusterCommandHandler(cluster).HandleCommandWithRendererSelector("node-01", command,
				func(string) (mcs.RendererFunc, []string) {
					return renderer, nil
				})
			if result.ExitCode != 0 || result.Stdout != "node-01\n" || calls != 1 {
				t.Fatalf("result = %+v, calls = %d", result, calls)
			}
			node, _ := cluster.GetNode("node-01")
			if node.State != "once" || node.Attempts["probe"] != 1 {
				t.Errorf("action executed more than once: state=%s, attempts=%v", node.State, node.Attempts)
			}
		})
	}
}

// The successful probe uses only its command node. The skipped report route
// needs the whole cluster; including that scope wastes copying on every probe.
// Both paths use Go callbacks so the comparison excludes Starlark conversion.
func BenchmarkRendererSelectorMixedScript(b *testing.B) {
	const script = "(\nprobe || { cluster-report; exit 1; }\n)\n"
	for _, nodeCount := range []int{10, 1000} {
		b.Run(fmt.Sprintf("nodes=%d", nodeCount), func(b *testing.B) {
			ids := make([]string, nodeCount)
			for i := range ids {
				ids[i] = fmt.Sprintf("node-%04d", i)
			}
			for _, perPrimitive := range []bool{false, true} {
				name := "whole_script_union"
				if perPrimitive {
					name = "per_primitive"
				}
				b.Run(name, func(b *testing.B) {
					handler := simcore.NewClusterCommandHandler(mcs.NewClusterState(ids...))
					renderer := func(ctx mcs.RenderContext) (mcs.CommandResponse, bool, error) {
						return mcs.CommandResponse{Stdout: ctx.Node.ID}, true, nil
					}
					selector := func(command string) (mcs.RendererFunc, []string) {
						if perPrimitive && command == "probe" {
							return renderer, []string{}
						}
						return renderer, nil
					}
					b.ReportAllocs()
					b.ResetTimer()
					for range b.N {
						result := handler.HandleCommandWithRendererSelector(ids[0], script, selector)
						if result.ExitCode != 0 || result.Stdout != ids[0] {
							b.Fatalf("result = %+v, want the successful probe only", result)
						}
					}
				})
			}
		})
	}
}

// argsGroupScript is a two-group script sent the way RunScontrolUpdates sends one:
// a run body whose values arrive as args, shifted off after each group
const argsGroupScript = "run() {\n(\n" +
	"  scontrol update state=\"${1}\" nodename=\"${2}\" reason=\"${3}\" || { echo \"${4}\"; exit 1; }\n" +
	")\necho \"group ${2} exit=$?\"\nshift 4\n(\n" +
	"  scontrol update state=\"${1}\" nodename=\"${2}\" reason=\"${3}\" || { echo \"${4}\"; exit 1; }\n" +
	")\necho \"group ${2} exit=$?\"\nshift 4\n\n}; run"

func TestGroupScriptPutsArgsIntoWordsAsValues(t *testing.T) {
	cluster, handler := rendererScriptCluster(t)
	// each value would end the run body, a quote, a word or a line if it were
	// read as shell
	first := "moving \"now\" $(id) `id`\n}; run 'x'"
	second := "a\nshift 9\n)"
	result := handler.HandleCommand(simcore.ControlNode, shellquote.Join(argsGroupScript, []string{
		"DRAIN", "node-01", first, "drain failed",
		"DRAIN", "node-02", second, "drain failed",
	}))
	if result.ExitCode != 0 || result.Stdout != "group node-01 exit=0\ngroup node-02 exit=0\n" {
		t.Fatalf("result = %+v", result)
	}
	for id, want := range map[string]string{"node-01": first, "node-02": second} {
		node, _ := cluster.GetNode(id)
		if !node.SlurmFlags[mcs.SlurmFlagDrain] || node.DrainReason != want {
			t.Errorf("%s drain = %v reason = %q, want drained with %q", id, node.SlurmFlags[mcs.SlurmFlagDrain], node.DrainReason, want)
		}
	}
}

func TestGroupScriptEchoesAnArgAsIs(t *testing.T) {
	_, handler := rendererScriptCluster(t)
	failure := "it said \"$? `x`\"\nthen stopped"
	result := handler.HandleCommandWithRendererSelector(simcore.ControlNode, shellquote.Join(argsGroupScript, []string{
		"DRAIN", "node-01", "r", failure,
		"DRAIN", "node-02", "r", "unused",
	}), func(command string) (mcs.RendererFunc, []string) {
		return func(ctx mcs.RenderContext) (mcs.CommandResponse, bool, error) {
			return mcs.CommandResponse{ExitCode: 5}, true, nil
		}, nil
	})
	if want := failure + "\ngroup node-01 exit=1\nunused\ngroup node-02 exit=1\n"; result.ExitCode != 0 || result.Stdout != want {
		t.Fatalf("result = %+v, want stdout %q", result, want)
	}
}

func TestGroupScriptShiftPastTheArgsFailsClosed(t *testing.T) {
	_, handler := rendererScriptCluster(t)
	for _, shift := range []string{"shift 5", "shift 99999999999999999999"} {
		script := "run() {\n(\n  scontrol update state=\"${1}\" nodename=\"${2}\"\n)\n" + shift + "\n}; run"
		result := handler.HandleCommand(simcore.ControlNode, shellquote.Join(script, []string{"DRAIN", "node-01"}))
		if result.ExitCode != 2 || !strings.Contains(result.Stderr, "mcs: unsupported script") {
			t.Errorf("%s: result = %+v, want unsupported script", shift, result)
		}
	}
}

func TestSetLineArgsReachTheScript(t *testing.T) {
	cluster, handler := rendererScriptCluster(t)
	reason := "x\"\n$(id)"
	script := "(\n  scontrol update state=\"$1\" nodename=\"$2\" reason=\"$3\"\n)\necho \"group $2 exit=$?\"\n"
	result := handler.HandleCommand(simcore.ControlNode, shellquote.Join("set --", []string{"DRAIN", "node-01", reason})+"\n"+script)
	if result.ExitCode != 0 || result.Stdout != "group node-01 exit=0\n" {
		t.Fatalf("result = %+v", result)
	}
	if node, _ := cluster.GetNode("node-01"); node.DrainReason != reason {
		t.Errorf("reason = %q, want %q", node.DrainReason, reason)
	}
}

func TestRunCallRoutesAndCallbacksSeeTheTextAsSent(t *testing.T) {
	cluster, handler := rendererScriptCluster(t)
	sent := shellquote.Join(`run() { scontrol update state="$1" nodename="$2" reason="$3"; }; run`, []string{"DRAIN", "node-01", "a b"})
	const canonical = `scontrol update state=DRAIN nodename=node-01 reason="a b"`
	defaultCommands := []string{}
	cluster.RegisterRenderer(mcs.ActionSlurmDrain, func(ctx mcs.RenderContext) (mcs.CommandResponse, bool, error) {
		defaultCommands = append(defaultCommands, ctx.Event.Command)
		return mcs.CommandResponse{}, false, nil
	})
	var selected, called []string
	result := handler.HandleCommandWithRendererSelector("node-01", sent, func(command string) (mcs.RendererFunc, []string) {
		selected = append(selected, command)
		return func(ctx mcs.RenderContext) (mcs.CommandResponse, bool, error) {
			called = append(called, ctx.Event.Command)
			return mcs.CommandResponse{}, false, nil
		}, nil
	})
	if result.ExitCode != 0 {
		t.Fatalf("result = %+v", result)
	}
	if !slices.Equal(selected, []string{sent}) || !slices.Equal(called, []string{sent}) {
		t.Errorf("selector saw %q, callback saw %q, want the text as sent %q", selected, called, sent)
	}
	if !slices.Equal(defaultCommands, []string{canonical}) {
		t.Errorf("default renderer saw %q, want %q", defaultCommands, canonical)
	}
	if node, _ := cluster.GetNode("node-01"); node.DrainReason != "a b" {
		t.Errorf("reason = %q, want %q", node.DrainReason, "a b")
	}
}
