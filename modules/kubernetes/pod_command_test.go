// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package kubernetes

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/secrets"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
)

func TestExecutorPodKeepsArgumentsLiteral(t *testing.T) {
	args := []string{"two words", "", "single'quote", `double"quote`, "; printf injected", "$(printf injected)", "`printf injected`", "line1\nline2", "*.txt", "$HOME"}
	activities := &Activities{}
	pod, err := activities.createExecutorPod(context.Background(), fake.NewSimpleClientset(), "literal-args", executeOnNodeArgs{
		Namespace: "default", NodeName: "node", Image: "example/image:latest",
		Command: `printf '%s\000'`, Args: args,
	})
	if err != nil {
		t.Fatal(err)
	}
	cmd := pod.Spec.Containers[0].Command
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	output, err := exec.CommandContext(ctx, cmd[0], cmd[1:]...).CombinedOutput()
	if err != nil {
		t.Fatalf("pod command failed: %v: %s", err, output)
	}
	got := strings.Split(strings.TrimSuffix(string(output), "\x00"), "\x00")
	if !reflect.DeepEqual(got, args) {
		t.Fatalf("received arguments = %q, want %q", got, args)
	}
}

func TestPodShellCommandPreservesPrograms(t *testing.T) {
	cmd := podShellCommand("printf input | tr a-z A-Z", nil)
	output, err := exec.Command(cmd[0], cmd[1:]...).CombinedOutput()
	if err != nil || string(output) != "INPUT" {
		t.Fatalf("pipeline result = %q, error = %v", output, err)
	}
}

func TestExecInPodKeepsArgumentsLiteral(t *testing.T) {
	// Room for any follow-up kill exec; a full channel would block the handler and deadlock
	// the activity.
	requests := make(chan []string, 4)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/namespaces/default/pods/example/exec" {
			t.Errorf("unexpected request: %s", r.URL.Path)
		}
		requests <- r.URL.Query()["command"]
		http.Error(w, "test stops before SPDY upgrade", http.StatusBadRequest)
	}))
	t.Cleanup(server.Close)
	kubeConfig := fmt.Sprintf(`apiVersion: v1
kind: Config
clusters:
- name: test
  cluster:
    server: %s
contexts:
- name: test
  context:
    cluster: test
    user: test
users:
- name: test
  user: {}
`, server.URL)
	configPath := filepath.Join(t.TempDir(), "config")
	if err := os.WriteFile(configPath, []byte(kubeConfig), 0o600); err != nil {
		t.Fatal(err)
	}
	activities := NewActivities(configPath)
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestActivityEnvironment()
	env.RegisterActivity(activities.execInPod)
	args := []string{"", "two words", "single'quote", "; printf injected", "$(printf injected)", "`printf injected`", "line1\nline2"}
	_, err := env.ExecuteActivity(activities.execInPod, execInPodArgs{
		ClusterName: "test", Namespace: "default", PodName: "example",
		Command: `printf '%s\000'`, Args: args,
	})
	if err == nil {
		t.Fatal("expected the test server to reject the SPDY upgrade")
	}
	select {
	case cmd := <-requests:
		// Arguments travel on stdin, so the exec argv is only the tagged wrapper. The
		// literal-arguments proof runs the same wrapper and script shape locally.
		if len(cmd) != 3 || cmd[0] != "/bin/sh" || cmd[1] != "-c" ||
			!strings.Contains(cmd[2], execTagEnvName+"='nro-exec-") {
			t.Fatalf("exec command = %q, want the tagged killable wrapper", cmd)
		}
	default:
		t.Fatal("exec activity never reached the API server")
	}
	wrapper := killablePodWrapper("nro-exec-testtag")
	run := exec.Command(wrapper[0], wrapper[1:]...)
	run.Stdin = strings.NewReader(killablePodStdin(podShellCommand(`printf '%s\000'`, args), nil))
	output, runErr := run.CombinedOutput()
	if runErr != nil {
		t.Fatalf("exec command failed: %v: %s", runErr, output)
	}
	got := strings.Split(strings.TrimSuffix(string(output), "\x00"), "\x00")
	if !reflect.DeepEqual(got, args) {
		t.Fatalf("received arguments = %q, want %q", got, args)
	}
}

func TestPodEnvScriptKeepsValuesLiteral(t *testing.T) {
	env := map[string]string{
		"B_TWO":     "two words",
		"A_QUOTE":   `single'quote "double" $(printf injected)`,
		"C_NEWLINE": "line1\nline2",
	}
	cmd := podShellCommand(`printf '%s\000' "$A_QUOTE" "$B_TWO" "$C_NEWLINE"`, nil)
	run := exec.Command("/bin/sh", "-s")
	run.Stdin = strings.NewReader(podEnvScript(cmd, env))
	output, err := run.CombinedOutput()
	if err != nil {
		t.Fatalf("env script failed: %v: %s", err, output)
	}
	got := strings.Split(strings.TrimSuffix(string(output), "\x00"), "\x00")
	want := []string{env["A_QUOTE"], env["B_TWO"], env["C_NEWLINE"]}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("received values = %q, want %q", got, want)
	}
}

// Secrets only resolve inside an activity that a workflow authorized. The fake server rejects the
// connection upgrade, so tests can read the exec request without a real pod.
func runExecInPod(t *testing.T, secretValues map[string]string, args execInPodArgs) ([]string, error) {
	t.Helper()
	requests := make(chan string, 4)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests <- r.URL.String()
		http.Error(w, "test stops before SPDY upgrade", http.StatusBadRequest)
	}))
	t.Cleanup(server.Close)
	activities := NewActivities(writeTestKubeconfig(t, server.URL))
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.SetContextPropagators([]workflow.ContextPropagator{secrets.NewManager(secretValues, slogt.New(t)).NewContextPropagator()})
	env.RegisterActivity(activities.execInPod)
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		ctx = secrets.Provide(ctx, secrets.NamesFromEnvironment(args.Env))
		ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
			StartToCloseTimeout: time.Minute,
			RetryPolicy:         &temporal.RetryPolicy{MaximumAttempts: 1},
		})
		return workflow.ExecuteActivity(ctx, activities.execInPod, args).Get(ctx, nil)
	})
	err := env.GetWorkflowError()
	close(requests)
	var urls []string
	for url := range requests {
		urls = append(urls, url)
	}
	return urls, err
}

func TestExecInPodKeepsSecretsOutOfTheRequest(t *testing.T) {
	urls, err := runExecInPod(t, map[string]string{"TOKEN": "s3cret-value"}, execInPodArgs{
		ClusterName: "test", Namespace: "default", PodName: "example",
		Command: "true",
		Env:     map[string]string{"TOKEN": "{secret:TOKEN}"},
		Timeout: 5 * time.Minute,
	})
	if err == nil {
		t.Fatal("expected the test server to reject the SPDY upgrade")
	}
	execRequests := 0
	for _, url := range urls {
		if strings.Contains(url, "s3cret-value") || strings.Contains(url, "TOKEN") {
			t.Fatalf("request URL carries env data: %s", url)
		}
		// The follow-up kill exec shares the path but takes no stdin; only the command
		// exec must carry the killable wrapper on stdin.
		if strings.Contains(url, "/exec") && strings.Contains(url, "stdin=true") {
			execRequests++
			if !strings.Contains(url, "command=-c") {
				t.Fatalf("exec URL = %s, want the killable wrapper", url)
			}
		}
	}
	if execRequests == 0 {
		t.Fatal("exec activity never sent an exec request")
	}
}

func TestExecInPodTargetsTheRequestedContainer(t *testing.T) {
	for _, tt := range []struct{ container, want string }{
		{"", "container=executor"},
		{"veracity", "container=veracity"},
	} {
		urls, err := runExecInPod(t, nil, execInPodArgs{
			ClusterName: "test", Namespace: "default", PodName: "example",
			Command: "true", Container: tt.container,
			Timeout: 5 * time.Minute,
		})
		if err == nil {
			t.Fatal("expected the test server to reject the SPDY upgrade")
		}
		found := false
		for _, url := range urls {
			if strings.Contains(url, "/exec") && strings.Contains(url, tt.want) {
				found = true
			}
		}
		if !found {
			t.Fatalf("no exec request carried %q in %q", tt.want, urls)
		}
	}
}

func TestExecInPodRefusesBadEnvBeforeAnyExec(t *testing.T) {
	tests := []struct {
		name string
		env  map[string]string
		want string
	}{
		{"missing secret", map[string]string{"TOKEN": "{secret:MISSING}"}, "secret not authorized or loaded"},
		{"option like name", map[string]string{"-S": "x"}, "invalid environment variable name"},
		{"name with equals", map[string]string{"A=B": "x"}, "invalid environment variable name"},
		{"reserved tag name", map[string]string{execTagEnvName: "x"}, "reserved for the exec transport"},
		{"reserved pid name", map[string]string{execPidEnvName: "x"}, "reserved for the exec transport"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			urls, err := runExecInPod(t, map[string]string{"OTHER": "value"}, execInPodArgs{
				ClusterName: "test", Namespace: "default", PodName: "example",
				Command: "true",
				Env:     tt.env,
				Timeout: 5 * time.Minute,
			})
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("error = %v, want %q", err, tt.want)
			}
			if len(urls) > 0 {
				t.Fatal("a command with bad env reached the API server")
			}
		})
	}
}

func writeTestKubeconfig(t *testing.T, server string) string {
	t.Helper()
	kubeConfig := fmt.Sprintf(`apiVersion: v1
kind: Config
clusters:
- name: test
  cluster:
    server: %s
contexts:
- name: test
  context:
    cluster: test
    user: test
users:
- name: test
  user: {}
`, server)
	configPath := filepath.Join(t.TempDir(), "config")
	if err := os.WriteFile(configPath, []byte(kubeConfig), 0o600); err != nil {
		t.Fatal(err)
	}
	return configPath
}

func TestModuleTenantPodHandleResolvesTheCluster(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		clusters    []string
		wantCluster string
		wantError   string
	}{
		{"resolves the tenant's one cluster", []string{"alpha"}, "alpha", ""},
		{"refuses a two-cluster tenant", []string{"alpha", "beta"}, "", "exactly one kubernetes cluster; got 2"},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			suite := &testsuite.WorkflowTestSuite{}
			env := suite.NewTestWorkflowEnvironment()
			mod := &Module{config: &ModuleConfig{ClusterNames: tt.clusters}}

			type workflowResult struct {
				Cluster string
				Error   string
			}
			wf := func(ctx workflow.Context) (*workflowResult, error) {
				handle, err := mod.TenantPodHandle(ctx, "veracity", "veracity-home-0")
				if err != nil {
					return &workflowResult{Error: err.Error()}, nil
				}
				return &workflowResult{Cluster: handle.Cluster}, nil
			}
			env.RegisterWorkflow(wf)
			env.ExecuteWorkflow(wf)
			if !env.IsWorkflowCompleted() {
				t.Fatal("workflow did not complete")
			}
			var got workflowResult
			if err := env.GetWorkflowResult(&got); err != nil {
				t.Fatalf("GetWorkflowResult() error = %v", err)
			}
			if tt.wantError != "" {
				if !strings.Contains(got.Error, tt.wantError) {
					t.Fatalf("TenantPodHandle() error = %q, want containing %q", got.Error, tt.wantError)
				}
				return
			}
			if got.Error != "" {
				t.Fatalf("TenantPodHandle() error = %q", got.Error)
			}
			if got.Cluster != tt.wantCluster {
				t.Fatalf("TenantPodHandle() cluster = %q, want %q", got.Cluster, tt.wantCluster)
			}
		})
	}
}

// requireLinux skips the behavioral kill tests elsewhere: the kill path reads /proc, which
// only Linux has, and pods are always Linux.
func requireLinux(t *testing.T) {
	t.Helper()
	if runtime.GOOS != "linux" {
		t.Skip("the kill path reads /proc, which only Linux has")
	}
}

// testTag makes a per-process tag so concurrent test runs on one host never kill each
// other's victims, and the kill script never matches an unrelated host process.
func testTag(t *testing.T, name string) string {
	t.Helper()
	return fmt.Sprintf("nro-exec-%s-%d", name, os.Getpid())
}

// tagMatches reports the pids whose exec-time environment or command line carries the tag,
// the same evidence the kill script scans. A reaped or zombie process drops out on its own,
// because both files read empty.
func tagMatches(t *testing.T, tag string) []int {
	t.Helper()
	entries, err := os.ReadDir("/proc")
	if err != nil {
		t.Fatal(err)
	}
	var pids []int
	for _, entry := range entries {
		pid, err := strconv.Atoi(entry.Name())
		if err != nil || pid == os.Getpid() {
			continue
		}
		for _, name := range []string{"environ", "cmdline"} {
			data, readErr := os.ReadFile(filepath.Join("/proc", entry.Name(), name))
			if readErr == nil && bytes.Contains(data, []byte(tag)) {
				pids = append(pids, pid)
				break
			}
		}
	}
	return pids
}

// startTagged launches script through the tagged wrapper in its own process group and waits
// until the tag is visible in /proc, which is how a real exec looks to a later kill.
func startTagged(t *testing.T, tag, script string) (*exec.Cmd, chan error) {
	t.Helper()
	wrapper := killablePodWrapper(tag)
	victim := exec.Command(wrapper[0], wrapper[1:]...)
	victim.Stdin = strings.NewReader(killablePodStdin(podShellCommand(script, nil), nil))
	victim.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := victim.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		for _, pid := range tagMatches(t, tag) {
			_ = syscall.Kill(-pid, syscall.SIGKILL)
			_ = syscall.Kill(pid, syscall.SIGKILL)
		}
		_ = syscall.Kill(-victim.Process.Pid, syscall.SIGKILL)
	})
	done := make(chan error, 1)
	go func() { done <- victim.Wait() }()
	deadline := time.Now().Add(5 * time.Second)
	for len(tagMatches(t, tag)) == 0 {
		if time.Now().After(deadline) {
			t.Fatal("the tag never appeared in /proc")
		}
		time.Sleep(10 * time.Millisecond)
	}
	return victim, done
}

func runKill(t *testing.T, tags []string, keepDescendantsAlive bool, graceSeconds int) {
	t.Helper()
	kill := killPodCommand(tags, keepDescendantsAlive, graceSeconds)
	if output, err := exec.Command(kill[0], kill[1:]...).CombinedOutput(); err != nil {
		t.Fatalf("kill command failed: %v: %s", err, output)
	}
}

// waitTagGone polls until no live process carries the tag.
func waitTagGone(t *testing.T, tag string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for len(tagMatches(t, tag)) > 0 {
		if time.Now().After(deadline) {
			t.Fatalf("processes still carry %s: %v", tag, tagMatches(t, tag))
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestExecAttemptTagIsPerAttempt(t *testing.T) {
	first := activity.Info{ActivityID: "7", Attempt: 1}
	first.WorkflowExecution.RunID = "run-a"
	again := first
	retry := first
	retry.Attempt = 2
	if execAttemptTag(first) != execAttemptTag(again) {
		t.Fatal("the tag is not deterministic")
	}
	if execAttemptTag(first) == execAttemptTag(retry) {
		t.Fatal("two attempts share one tag")
	}
	if !strings.HasPrefix(execAttemptTag(first), "nro-exec-") {
		t.Fatalf("tag = %q, want the nro-exec prefix", execAttemptTag(first))
	}
	if strings.Contains(execAttemptTag(first), "run-a") {
		t.Fatal("the raw run id leaked into the tag")
	}
}

func TestKillablePodWrapperExportsTheTagAndTheFrozenPid(t *testing.T) {
	tag := "nro-exec-wrapped"
	wrapper := killablePodWrapper(tag)
	cmd := exec.Command(wrapper[0], wrapper[1:]...)
	// The command exits 9 unless the stored pid equals its own pid, which proves the
	// export happens in the shell that exec turns into the command, not in a relative.
	cmd.Stdin = strings.NewReader(killablePodStdin(
		podShellCommand(fmt.Sprintf(`[ "$%s" = "$$" ] || exit 9; printf '%%s %%s' "$%s" "$MARKER"`,
			execPidEnvName, execTagEnvName), nil),
		map[string]string{"MARKER": "yes"}))
	output, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("wrapper failed: %v: %s", err, output)
	}
	if got, want := string(output), tag+" yes"; got != want {
		t.Fatalf("command saw %q, want %q", got, want)
	}
	if !strings.Contains(wrapper[2], tag) {
		t.Fatal("the wrapper's own command line does not carry the tag")
	}
}

func TestKillPodCommandArgvShape(t *testing.T) {
	got := killPodCommand([]string{"nro-exec-a", "nro-exec-b"}, false, 10)
	want := []string{"/bin/sh", "-c", killTaggedProcessesScript, "sh", "false", "10", execPidEnvName, "nro-exec-a", "nro-exec-b"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("kill argv = %q, want %q", got, want)
	}
	spare := killPodCommand([]string{"nro-exec-a"}, true, 5)
	if spare[4] != "true" || spare[5] != "5" {
		t.Fatalf("kill argv flags = %q, want keep=true grace=5", spare[3:6])
	}
	for _, need := range []string{
		execKillerMarker, `command -v "$tool"`, `add_target "-$group_id"`, `if matched "$group_id"; then`,
		`"$pid_env_name=$pid"`, "grep -q -x -F",
	} {
		if !strings.Contains(killTaggedProcessesScript, need) {
			t.Fatalf("kill script misses %q", need)
		}
	}
	// A dead leader proves nothing about its group's members, so it must never widen the
	// kill to the group.
	if strings.Contains(killTaggedProcessesScript, `gone "$group_id"`) {
		t.Fatal("the group kill fires on a dead, unproven leader")
	}
	// The keep branch must never trust group leadership or parentage: a detached run leads
	// its own group and reparents to pid 1, exactly like the command (!581 review).
	if strings.Contains(killTaggedProcessesScript, `"$stat_group_id" = "$pid"`) {
		t.Fatal("the keep branch still guesses the command by group leadership")
	}
}

func TestKillPodCommandKillsTheTaggedProcess(t *testing.T) {
	requireLinux(t)
	tag := testTag(t, "killme")
	_, done := startTagged(t, tag, "sleep 30")
	runKill(t, []string{tag}, false, 10)
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("the command exited cleanly; the kill never landed")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the command survived the kill")
	}
	waitTagGone(t, tag)
}

func TestKillPodCommandGroupScopeAndDescendants(t *testing.T) {
	requireLinux(t)
	for _, tt := range []struct {
		name          string
		keep          bool
		wantChildDead bool
	}{
		{"the default kill takes the child", false, true},
		{"keep_descendants_alive spares the child", true, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			tag := testTag(t, "scope-"+map[bool]string{true: "keep", false: "group"}[tt.keep])
			_, done := startTagged(t, tag, "sleep 30 & wait")
			runKill(t, []string{tag}, tt.keep, 10)
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Fatal("the command survived the kill")
			}
			if tt.wantChildDead {
				waitTagGone(t, tag)
				return
			}
			if len(tagMatches(t, tag)) == 0 {
				t.Fatal("the spared child is gone")
			}
		})
	}
}

func TestKillPodCommandKillsChildrenOfADeadLeader(t *testing.T) {
	requireLinux(t)
	tag := testTag(t, "orphan")
	_, done := startTagged(t, tag, "sleep 30 & exit 0")
	// The command exits at once, so only the orphaned child holds the tag and its group's
	// leader is already gone.
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the leader never exited")
	}
	if len(tagMatches(t, tag)) == 0 {
		t.Fatal("the orphaned child is not visible")
	}
	runKill(t, []string{tag}, false, 10)
	waitTagGone(t, tag)
}

func TestKillPodCommandSparesABystanderOfADeadLeader(t *testing.T) {
	requireLinux(t)
	tag := testTag(t, "bystander")
	// An untagged bystander shares a group whose leader exits. A dead leader proves nothing
	// about the group, so the kill must take the tagged pid alone. The tag is assembled from
	// halves so only the tagged child carries it.
	// The pid is written to a file, not stdout: busybox ash keeps a background job's copy of the
	// stdout pipe open, which would make reading stdout wait out the sleep.
	pidFile := filepath.Join(t.TempDir(), "bystander.pid")
	parent := exec.Command("/bin/sh", "-c",
		fmt.Sprintf(`sleep 30 & echo $! > %s; T=%s; T="${T}%s"; %s="$T" /bin/sh -c 'exec sleep 30' & exit 0`,
			pidFile, tag[:8], tag[8:], execTagEnvName))
	parent.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := parent.Run(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = syscall.Kill(-parent.Process.Pid, syscall.SIGKILL) })
	out, err := os.ReadFile(pidFile)
	if err != nil {
		t.Fatal(err)
	}
	bystander, err := strconv.Atoi(strings.TrimSpace(string(out)))
	if err != nil {
		t.Fatalf("no bystander pid: %q", out)
	}
	deadline := time.Now().Add(5 * time.Second)
	for len(tagMatches(t, tag)) == 0 {
		if time.Now().After(deadline) {
			t.Fatal("the tagged child never appeared")
		}
		time.Sleep(10 * time.Millisecond)
	}
	runKill(t, []string{tag}, false, 10)
	waitTagGone(t, tag)
	if err := syscall.Kill(bystander, 0); err != nil {
		t.Fatalf("the untagged bystander is gone: %v", err)
	}
}

func TestKillPodCommandEscalatesToSigkill(t *testing.T) {
	requireLinux(t)
	tag := testTag(t, "stubborn")
	_, done := startTagged(t, tag, `trap '' TERM; sleep 30`)
	// A one second grace keeps the escalation observable without a production-length wait.
	runKill(t, []string{tag}, false, 1)
	select {
	case <-done:
	case <-time.After(15 * time.Second):
		t.Fatal("the TERM-trapping command survived the escalation")
	}
	waitTagGone(t, tag)
}

func TestKillPodCommandSparesALiveForeignGroup(t *testing.T) {
	requireLinux(t)
	tag := testTag(t, "foreign")
	// The tagged command sits inside a group led by an untagged, live parent, which is how a
	// no-setsid image looks: the kill must take the tagged pid alone, never the group.
	// The parent assembles the tag from halves so neither its command line nor its own
	// environment matches: only the child is tagged, as with a real untagged ancestor.
	parent := exec.Command("/bin/sh", "-c",
		fmt.Sprintf(`T=%s; T="${T}%s"; %s="$T" /bin/sh -c 'exec sleep 30' & while :; do sleep 30; done`,
			tag[:8], tag[8:], execTagEnvName))
	parent.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := parent.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = syscall.Kill(-parent.Process.Pid, syscall.SIGKILL) })
	done := make(chan error, 1)
	go func() { done <- parent.Wait() }()
	deadline := time.Now().Add(5 * time.Second)
	for len(tagMatches(t, tag)) == 0 {
		if time.Now().After(deadline) {
			t.Fatal("the tagged child never appeared")
		}
		time.Sleep(10 * time.Millisecond)
	}
	runKill(t, []string{tag}, false, 10)
	waitTagGone(t, tag)
	select {
	case <-done:
		t.Fatal("the kill took the untagged group leader with it")
	default:
	}
	if err := syscall.Kill(parent.Process.Pid, 0); err != nil {
		t.Fatalf("the untagged group leader is gone: %v", err)
	}
}

func TestKillPriorAttemptsSweepsEveryEarlierTag(t *testing.T) {
	commands := make(chan []string, 4)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if cmd := r.URL.Query()["command"]; len(cmd) > 0 {
			commands <- cmd
		}
		http.Error(w, "test stops before SPDY upgrade", http.StatusBadRequest)
	}))
	t.Cleanup(server.Close)
	activities := NewActivities(writeTestKubeconfig(t, server.URL))
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestActivityEnvironment()
	var expected []string
	sweep := func(ctx context.Context) error {
		restCfg, err := activities.restConfigForContext("test")
		if err != nil {
			return err
		}
		clientset, err := kubernetes.NewForConfig(restCfg)
		if err != nil {
			return err
		}
		info := activity.GetInfo(ctx)
		info.Attempt = 3
		for attempt := int32(1); attempt < info.Attempt; attempt++ {
			prior := info
			prior.Attempt = attempt
			expected = append(expected, execAttemptTag(prior))
		}
		activities.killPriorAttempts(ctx, restCfg, clientset, execInPodArgs{
			ClusterName: "test", Namespace: "default", PodName: "example", Container: "executor",
		}, info)
		return nil
	}
	env.RegisterActivity(sweep)
	if _, err := env.ExecuteActivity(sweep); err != nil {
		t.Fatal(err)
	}
	close(commands)
	var scripts []string
	for cmd := range commands {
		scripts = append(scripts, strings.Join(cmd, " "))
	}
	if len(scripts) != 1 {
		t.Fatalf("sweep sent %d kill execs, want every earlier attempt in one: %q", len(scripts), scripts)
	}
	if len(expected) != 2 {
		t.Fatalf("expected two prior tags, got %q", expected)
	}
	for _, tag := range expected {
		if !strings.Contains(scripts[0], tag) {
			t.Fatalf("the sweep does not name %s:\n%s", tag, scripts[0])
		}
	}
}

func TestKillPriorAttemptsBoundsTheSweep(t *testing.T) {
	commands := make(chan []string, 4)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if cmd := r.URL.Query()["command"]; len(cmd) > 0 {
			commands <- cmd
		}
		http.Error(w, "test stops before SPDY upgrade", http.StatusBadRequest)
	}))
	t.Cleanup(server.Close)
	activities := NewActivities(writeTestKubeconfig(t, server.URL))
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestActivityEnvironment()
	var newest, oldest string
	sweep := func(ctx context.Context) error {
		restCfg, err := activities.restConfigForContext("test")
		if err != nil {
			return err
		}
		clientset, err := kubernetes.NewForConfig(restCfg)
		if err != nil {
			return err
		}
		info := activity.GetInfo(ctx)
		info.Attempt = maxSweptPriorAttempts + 10
		prior := info
		prior.Attempt = info.Attempt - 1
		newest = execAttemptTag(prior)
		prior.Attempt = 1
		oldest = execAttemptTag(prior)
		activities.killPriorAttempts(ctx, restCfg, clientset, execInPodArgs{
			ClusterName: "test", Namespace: "default", PodName: "example", Container: "executor",
			KeepDescendantsAlive: true,
		}, info)
		return nil
	}
	env.RegisterActivity(sweep)
	if _, err := env.ExecuteActivity(sweep); err != nil {
		t.Fatal(err)
	}
	close(commands)
	var argvs [][]string
	for cmd := range commands {
		argvs = append(argvs, cmd)
	}
	if len(argvs) != 1 {
		t.Fatalf("sweep sent %d kill execs, want one", len(argvs))
	}
	if argvs[0][4] != "true" {
		t.Fatalf("kill argv keep flag = %q, want the args' keep_descendants_alive", argvs[0][4])
	}
	// argv = sh, -c, script, sh, keep, grace, pid env name, then the tags
	if got, want := len(argvs[0])-7, maxSweptPriorAttempts; got != want {
		t.Fatalf("sweep carries %d tags, want the %d most recent", got, want)
	}
	joined := strings.Join(argvs[0], " ")
	if !strings.Contains(joined, newest) {
		t.Fatal("the sweep dropped the newest prior attempt")
	}
	if strings.Contains(joined, oldest) {
		t.Fatal("the sweep still carries the oldest attempt past the bound")
	}
}

func TestExecFailureBeforeUpgradeSendsNoKill(t *testing.T) {
	commands := make(chan []string, 4)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if cmd := r.URL.Query()["command"]; len(cmd) > 0 {
			commands <- cmd
		}
		http.Error(w, "test stops before SPDY upgrade", http.StatusBadRequest)
	}))
	t.Cleanup(server.Close)
	activities := NewActivities(writeTestKubeconfig(t, server.URL))
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestActivityEnvironment()
	env.RegisterActivity(activities.execInPod)
	_, err := env.ExecuteActivity(activities.execInPod, execInPodArgs{
		ClusterName: "test", Namespace: "default", PodName: "example", Command: "true",
	})
	if err == nil {
		t.Fatal("expected the upgrade refusal to fail the exec")
	}
	close(commands)
	var argvs [][]string
	for cmd := range commands {
		argvs = append(argvs, cmd)
	}
	// No command ran, so no kill exec may follow the refused one.
	if len(argvs) != 1 {
		t.Fatalf("exec sent %d command requests, want only the refused exec: %q", len(argvs), argvs)
	}
}

func TestExpiredUserDeadline(t *testing.T) {
	past := time.Now().Add(-time.Second)
	future := time.Now().Add(time.Hour)
	expired, cancel := context.WithDeadline(context.Background(), past)
	defer cancel()
	for _, tt := range []struct {
		name     string
		ctx      context.Context
		err      error
		deadline time.Time
		want     bool
	}{
		{"no user timeout set", expired, context.DeadlineExceeded, time.Time{}, false},
		{"deadline still ahead", context.Background(), context.DeadlineExceeded, future, false},
		{"expired with a deadline error", context.Background(), fmt.Errorf("wrap: %w", context.DeadlineExceeded), past, true},
		{"expired and the context says deadline", expired, fmt.Errorf("i/o timeout"), past, true},
		{"expired but neither signal fired", context.Background(), fmt.Errorf("i/o timeout"), past, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got := expiredUserDeadline(tt.ctx, tt.err, tt.deadline); got != tt.want {
				t.Fatalf("expiredUserDeadline = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestExecInPodTimeoutSkipsTheKillWhenNothingStarted(t *testing.T) {
	commands := make(chan []string, 4)
	var execs atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// The TTL-validation GET also lands here; only exec requests carry a command.
		if cmd := r.URL.Query()["command"]; len(cmd) > 0 {
			commands <- cmd
			if execs.Add(1) == 1 {
				// Hold the first exec past the client's 500ms user timeout. The SPDY
				// round trip ignores context cancellation, so the server must respond on
				// its own; waiting on r.Context() would deadlock the test.
				select {
				case <-r.Context().Done():
				case <-time.After(2 * time.Second):
				}
			}
		}
		http.Error(w, "test stops before SPDY upgrade", http.StatusBadRequest)
	}))
	t.Cleanup(server.Close)

	activities := NewActivities(writeTestKubeconfig(t, server.URL))
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestActivityEnvironment()
	env.RegisterActivity(activities.execInPod)
	_, err := env.ExecuteActivity(activities.execInPod, execInPodArgs{
		ClusterName: "test", Namespace: "default", PodName: "example",
		Command: "sleep 600", Timeout: 500 * time.Millisecond,
	})
	if err == nil || !strings.Contains(err.Error(), "user timeout expired") {
		t.Fatalf("error = %v, want the user timeout", err)
	}

	var first []string
	select {
	case first = <-commands:
	default:
		t.Fatal("the exec never reached the API server")
	}
	if len(first) != 3 || !strings.Contains(first[2], execTagEnvName+"='nro-exec-") {
		t.Fatalf("exec command = %q, want the tagged wrapper", first)
	}
	// The stream never upgraded, so no command ran and the timeout sends no kill exec.
	select {
	case kill := <-commands:
		t.Fatalf("the timeout sent a kill for a command that never started: %q", kill)
	default:
	}
}

func TestCappedBufferStopsAtTheCapAndFlagsTheCut(t *testing.T) {
	var small cappedBuffer
	if _, err := small.Write([]byte("small")); err != nil {
		t.Fatal(err)
	}
	if small.buf.String() != "small" || small.truncated {
		t.Fatalf("small write = %q, truncated = %v", small.buf.String(), small.truncated)
	}

	var big cappedBuffer
	for written := 0; written <= defaultMaxLogBytes; written += 64 * 1024 {
		if _, err := big.Write(bytes.Repeat([]byte("x"), 64*1024)); err != nil {
			t.Fatal(err)
		}
	}
	if big.buf.Len() != defaultMaxLogBytes || !big.truncated {
		t.Fatalf("capped length = %d, truncated = %v", big.buf.Len(), big.truncated)
	}
}

// TestKillPodCommandKeepSparesADetachedRun is the !581 review case: the command detaches a
// run into its own session, so the run is a tagged group leader, exactly what the old
// group-leader guess killed.
func TestKillPodCommandKeepSparesADetachedRun(t *testing.T) {
	requireLinux(t)
	if _, err := exec.LookPath("setsid"); err != nil {
		t.Skip("the detach scenario needs setsid")
	}
	t.Run("while the command still runs", func(t *testing.T) {
		tag := testTag(t, "detach-live")
		_, done := startTagged(t, tag, "setsid sleep 30 & wait")
		runKill(t, []string{tag}, true, 10)
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("the command survived the keep kill")
		}
		if len(tagMatches(t, tag)) == 0 {
			t.Fatal("the detached run is gone; keep_descendants_alive killed it")
		}
		// The default kill must take the detached run: it is a tagged group leader.
		runKill(t, []string{tag}, false, 10)
		waitTagGone(t, tag)
	})
	t.Run("after the command returned", func(t *testing.T) {
		tag := testTag(t, "detach-done")
		_, done := startTagged(t, tag, "setsid sleep 30 & exit 0")
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("the command never returned")
		}
		runKill(t, []string{tag}, true, 10)
		if len(tagMatches(t, tag)) == 0 {
			t.Fatal("the detached run is gone; keep_descendants_alive killed it")
		}
		runKill(t, []string{tag}, false, 10)
		waitTagGone(t, tag)
	})
}

// TestKillPodCommandKeepMatchesTheWholePid pins the exact-line pid comparison: a stored pid
// that merely starts with the process's own pid digits must never count as the command.
func TestKillPodCommandKeepMatchesTheWholePid(t *testing.T) {
	requireLinux(t)
	tag := testTag(t, "pid-prefix")
	// The victim stores its own pid with a trailing digit, so a substring comparison would
	// call it the command and kill it, while the exact match must spare it.
	victim := exec.Command("/bin/sh", "-c",
		fmt.Sprintf(`export %s=%s; export %s="$$9"; exec sleep 30`, execTagEnvName, tag, execPidEnvName))
	victim.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := victim.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = syscall.Kill(-victim.Process.Pid, syscall.SIGKILL) })
	done := make(chan error, 1)
	go func() { done <- victim.Wait() }()
	deadline := time.Now().Add(5 * time.Second)
	for len(tagMatches(t, tag)) == 0 {
		if time.Now().After(deadline) {
			t.Fatal("the victim never appeared")
		}
		time.Sleep(10 * time.Millisecond)
	}
	runKill(t, []string{tag}, true, 10)
	select {
	case <-done:
		t.Fatal("a pid-prefix match was killed as the command")
	default:
	}
}

// TestExecInPodBindingPropagatesTheKillOptions drives the real Starlark builtin and proves
// the two kill options survive the trip: keep_descendants_alive lands in the activity args,
// and maximum_attempts caps Temporal's retries for the call.
func TestExecInPodBindingPropagatesTheKillOptions(t *testing.T) {
	t.Parallel()

	var captured execInPodArgs
	attempts := 0
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.RegisterActivityWithOptions(
		func(_ context.Context, args execInPodArgs) (*execInPodResult, error) {
			captured = args
			attempts++
			return nil, errors.New("transient")
		},
		activity.RegisterOptions{Name: ModuleName + "/exec_in_pod"},
	)
	module := &Module{
		config: &ModuleConfig{ClusterNames: []string{"cluster-a"}},
		execInPodFn: temporalutil.NewExecuteActivityFunc[execInPodArgs, execInPodResult](
			ModuleName, "exec_in_pod", nil, temporalutil.DefaultFastTimeout,
		),
	}
	session := nodeMutationScript(t, module, `
    handle = kubernetes.tenant_pod_handle("veracity", "veracity-home-0")
    kubernetes.exec_in_pod(handle, "true", maximum_attempts = 1, keep_descendants_alive = True)
`)
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		return executeNodeMutationScript(ctx, session)
	})
	if err := env.GetWorkflowError(); err == nil {
		t.Fatal("workflow error = nil, want the activity's error after one attempt")
	}
	if attempts != 1 {
		t.Fatalf("activity attempts = %d, want maximum_attempts = 1 to cap retries", attempts)
	}
	if !captured.KeepDescendantsAlive {
		t.Fatal("keep_descendants_alive = True never reached the activity args")
	}
	if captured.PodName != "veracity-home-0" || captured.ClusterName != "cluster-a" {
		t.Fatalf("activity args target = %#v", captured)
	}
}
