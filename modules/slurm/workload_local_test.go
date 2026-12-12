// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package slurm

import (
	"bytes"
	"context"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func localResult(t *testing.T, output string) *LocalWorkload {
	t.Helper()
	return inspectLocal(t.Context(), workloadTarget, func(_ context.Context, cmd string, read func(io.Reader) error) error {
		if strings.Contains(cmd, "systemctl") {
			return read(strings.NewReader(activeStepUnit))
		}
		return read(strings.NewReader(output))
	})
}

func TestInspectNodeWorkloadExternOnly(t *testing.T) {
	for _, label := range []string{"extern", "extern+2"} {
		s := idleScheduler()
		local := localResult(t, "v2\n41 "+label+" 1\n41 batch 0\ndone\n")
		got := summarizeWorkload(s.inspect(t, "CLEAR", true), local)
		if got.Status != "UNKNOWN" || got.Local.Reason != "extern_only" || got.Local.Empty ||
			len(local.Steps) != 2 || local.Steps[0].JobID != 41 || local.Steps[0].Step != label || !local.Steps[0].Populated {
			t.Fatalf("extern observation = %+v", got.Local)
		}
		s.jobs = slurmList("jobs", jobRow(41, "RUNNING"))
		got = summarizeWorkload(s.inspect(t, "BUSY", false), local)
		if got.Status != "BUSY" || got.Local.Reason != "extern_only" || got.Scheduler.Jobs[0].JobID != 41 {
			t.Fatalf("lost separate scheduler observation: %+v", got)
		}
	}
}

// Exercise the remote script with a synthetic cgroup tree and systemd unit.
type cgroupFixture struct {
	root, hostname, magic, unit, extra string
}

const (
	stepScope        = "system.slice/slurmstepd.scope"
	activeStepUnit   = "Slice=system.slice\nControlGroup=/" + stepScope + "\nActiveState=active\n"
	emptyScopeOutput = "v2\ndone\n"
)

func newCgroupFixture(t *testing.T) *cgroupFixture {
	t.Helper()
	// A space and an apostrophe catch paths spliced into either shell command.
	root := filepath.Join(t.TempDir(), "node's cgroups")
	f := &cgroupFixture{root: root, hostname: workloadTarget, magic: "63677270", unit: activeStepUnit}
	f.write(t, stepScope+"/system/cgroup.events", "populated 1\n")
	f.write(t, stepScope+"/cgroup.events", "populated 1\n")
	return f
}

func (f *cgroupFixture) write(t *testing.T, path, contents string) {
	t.Helper()
	path = filepath.Join(f.root, path)
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(contents), 0o600); err != nil {
		t.Fatal(err)
	}
}

func (f *cgroupFixture) scan(t *testing.T) *LocalWorkload {
	t.Helper()
	calls := 0
	result := inspectLocal(t.Context(), workloadTarget, func(ctx context.Context, command string, read func(io.Reader) error) error {
		calls++
		if ctx != t.Context() {
			t.Fatal("local command changed the probe context")
		}
		if strings.Contains(command, "sudo") || !strings.Contains(command, "/sys/fs/cgroup") {
			t.Fatalf("unexpected probe: %s", command)
		}
		const shell = `
hostname() { echo "$FAKE_HOST"; }
stat() { echo "$FAKE_MAGIC"; }
systemctl() {
    printf x >>systemctl.calls
    [[ "$*" == "--no-pager show slurmstepd.scope -p ActiveState -p Slice -p ControlGroup" ]] || return 1
    printf '%s' "$FAKE_UNIT"
    return "${FAKE_UNIT_STATUS:-0}"
}
export -f hostname stat systemctl
`
		cmd := exec.CommandContext(ctx, "/bin/bash", "-c", shell+f.extra+strings.ReplaceAll(command, "/sys/fs/cgroup", "."))
		cmd.Dir = f.root
		cmd.Env = append(os.Environ(), "FAKE_HOST="+f.hostname, "FAKE_MAGIC="+f.magic, "FAKE_UNIT="+f.unit)
		out, err := cmd.Output()
		if parseErr := read(bytes.NewReader(out)); parseErr != nil {
			return parseErr
		}
		return err
	})
	want := 1
	if result.Empty {
		want++
	}
	if calls != want {
		t.Fatalf("local probe ran %d commands, want %d", calls, want)
	}
	return result
}

func (f *cgroupFixture) inspect(t *testing.T, want string) *LocalWorkload {
	t.Helper()
	result := f.scan(t)
	got := summarizeWorkload(idleScheduler().inspect(t, "CLEAR", true), result)
	if got.Status != want || got.Local.Status != want || (want == "UNKNOWN" && (got.Local.Reason == "" || got.Local.Empty)) {
		t.Fatalf("status = %s, local = %+v, want %s", got.Status, got.Local, want)
	}
	return result
}

func TestInspectNodeWorkloadLocalLayout(t *testing.T) {
	f := newCgroupFixture(t)
	const events = stepScope + "/job_17/step_4+2/user/cgroup.events"
	f.write(t, events, "populated 0\nfrozen 0\n")
	f.inspect(t, "CLEAR")
	for _, bad := range []string{"", "frozen 1\n", "populated 0\npopulated 1\n", "populated 2\n", "populated 0 extra\n"} {
		f.write(t, events, bad)
		f.inspect(t, "UNKNOWN")
	}
	f.write(t, events, "populated 1\nfrozen 0\n")
	got := f.inspect(t, "BUSY")
	if len(got.Steps) != 1 || got.Steps[0].Step != "4+2" || got.Steps[0].JobID != 17 || !got.Steps[0].Populated {
		t.Fatalf("lost populated step: %+v", got)
	}
	f.write(t, stepScope+"/job_18/step_0/user/cgroup.events", "")
	f.inspect(t, "BUSY")
	f.hostname = "node010"
	if got := f.inspect(t, "UNKNOWN"); len(got.Steps) != 0 {
		t.Fatalf("accepted data from wrong host: %+v", got)
	}
	f.hostname, f.magic = workloadTarget, "27e0eb"
	unsupported := f.inspect(t, "UNKNOWN")
	s := idleScheduler()
	s.jobs = slurmList("jobs", jobRow(17, "RUNNING"))
	if summarizeWorkload(s.inspect(t, "BUSY", false), unsupported).Status != "BUSY" {
		t.Fatal("unsupported layout erased scheduler evidence")
	}
	f.magic, f.extra = "63677270", "find() { return 1; }; export -f find\n"
	f.inspect(t, "UNKNOWN")
	for _, data := range []string{"", "v2\n", "v2\n17 0 0\n", "v2\nbad\ndone\n", "v2\n17 2 0\ndone\ntrailing\n"} {
		if result := localResult(t, data); result.Empty || result.Status != "UNKNOWN" {
			t.Fatalf("incomplete local read %q: %+v", data, result)
		}
	}
}

func TestInspectNodeWorkloadTracking(t *testing.T) {
	for _, backend := range []string{"autodetect", "cgroup/v2"} {
		s := idleScheduler()
		s.config = strings.Replace(standardConfig, "autodetect", backend, 1)
		got := summarizeWorkload(s.inspect(t, "CLEAR", true), localResult(t, emptyScopeOutput))
		if got.Status != "CLEAR" || !got.Local.Empty {
			t.Fatalf("tracking %q: %+v", backend, got.Local)
		}
	}
	for _, change := range [][2]string{
		{"proctrack/cgroup", "proctrack/linuxproc\nTaskPlugin = none\nJobAcctGatherType = none"},
		{"proctrack/cgroup", "proctrack/pgid"},
		{"proctrack/cgroup", "unknown"},
		{"autodetect", "cgroup/v1"},
		{"autodetect", "disabled"},
		{"autodetect", "unknown"},
		{"CgroupPlugin", "NoPlugin"},
		{"ProctrackType", "NoTracker"},
		{"autodetect", "autodetect\nCgroupPlugin = autodetect"},
		{"proctrack/cgroup", "proctrack/cgroup\nProctrackType = proctrack/cgroup"},
		{"autodetect", "autodetect garbage"},
	} {
		s := idleScheduler()
		s.config = strings.Replace(standardConfig, change[0], change[1], 1)
		scheduler := s.inspect(t, "CLEAR", true)
		got := summarizeWorkload(scheduler, localResult(t, emptyScopeOutput))
		if got.Status != "UNKNOWN" || !got.Local.Empty || got.Local.Status != "UNKNOWN" || got.Local.Reason != "tracking_unverified" {
			t.Fatalf("tracking %v: %+v", change, got.Local)
		}
		if summarizeWorkload(scheduler, localResult(t, "v2\n1 interactive 1\ndone\n")).Status != "BUSY" ||
			summarizeWorkload(scheduler, localResult(t, "v2\n1 extern 1\ndone\n")).Local.Reason != "extern_only" {
			t.Fatalf("tracking %v erased observed population", change)
		}
	}
}

func TestInspectNodeWorkloadStandardScope(t *testing.T) {
	f := newCgroupFixture(t)
	f.inspect(t, "CLEAR")
	f.write(t, stepScope+"/job_17/step_batch/slurm/cgroup.events", "populated 1\n")
	f.inspect(t, "UNKNOWN")
	f.write(t, stepScope+"/job_17/step_batch/user/cgroup.events", "populated 0\n")
	empty := f.inspect(t, "CLEAR")
	for _, change := range [][2]string{
		{"system.slice", "(null)"},
		{"system.slice", "custom.slice"},
		{"/sys/fs/cgroup", "/custom"},
		{"CgroupSlice", "AbsentSlice"},
		{"CgroupMountpoint", "AbsentRoot"},
		{"system.slice", "system.slice\nCgroupSlice = system.slice"},
		{"/sys/fs/cgroup", "/sys/fs/cgroup\nCgroupMountpoint = /sys/fs/cgroup"},
	} {
		s := idleScheduler()
		s.config = strings.Replace(standardConfig, change[0], change[1], 1)
		got := summarizeWorkload(s.inspect(t, "CLEAR", true), empty)
		if got.Status != "UNKNOWN" || got.Local.Reason == "" || !got.Local.Empty {
			t.Fatalf("accepted unverified scope %v: %+v", change, got.Local)
		}
	}
	f.write(t, "system.slice/node01_slurmstepd.scope/job_12/step_0/user/cgroup.events", "populated 1\n")
	f.inspect(t, "UNKNOWN")
	if err := os.Rename(filepath.Join(f.root, stepScope), filepath.Join(f.root, "old")); err != nil {
		t.Fatal(err)
	}
	f.inspect(t, "UNKNOWN")
	if err := os.Rename(filepath.Join(f.root, "system.slice/node01_slurmstepd.scope"), filepath.Join(f.root, "prefixed")); err != nil {
		t.Fatal(err)
	}
	f.inspect(t, "UNKNOWN")
	for _, partial := range []string{
		"job_1/cgroup.events", "job_1/step_0/cgroup.events", "job_1/step_batch/user/cgroup.procs",
		"job_1/step_TDB/user/cgroup.events", "job_x/step_0/user/cgroup.events", "unexpected/cgroup.events",
	} {
		tree := newCgroupFixture(t)
		tree.write(t, stepScope+"/"+partial, "populated 0\n")
		tree.inspect(t, "UNKNOWN")
	}
}

func TestInspectNodeWorkloadDaemonDirectory(t *testing.T) {
	t.Run("manual startup", func(t *testing.T) {
		f := newCgroupFixture(t)
		f.write(t, stepScope+"/slurmd/cgroup.events", "populated 1\n")
		if got := f.inspect(t, "CLEAR"); !got.Empty || len(got.Steps) != 0 {
			t.Fatalf("daemon counted as a job: %+v", got)
		}
		f.unit = ""
		got := summarizeWorkload(idleScheduler().inspect(t, "CLEAR", true), f.scan(t))
		if got.Status != "UNKNOWN" || !got.Local.Empty || got.Local.Reason != "scope_unverified" {
			t.Fatalf("daemon without an active unit: %+v", got.Local)
		}
		f.write(t, stepScope+"/job_17/step_batch/user/cgroup.events", "populated 1\n")
		if busy := f.inspect(t, "BUSY"); len(busy.Steps) != 1 || busy.Steps[0].JobID != 17 {
			t.Fatalf("lost the job beside the daemon: %+v", busy)
		}
	})
	t.Run("similar name", func(t *testing.T) {
		f := newCgroupFixture(t)
		f.write(t, stepScope+"/slurmd.old/cgroup.events", "populated 1\n")
		f.inspect(t, "UNKNOWN")
	})
	for _, name := range []string{"system", "slurmd"} {
		t.Run(name+" symlink", func(t *testing.T) {
			f := newCgroupFixture(t)
			target := filepath.Join(f.root, "helper")
			if err := os.Rename(filepath.Join(f.root, stepScope, "system"), target); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(target, filepath.Join(f.root, stepScope, name)); err != nil {
				t.Fatal(err)
			}
			f.inspect(t, "UNKNOWN")
		})
	}
}

func TestInspectNodeWorkloadScopeListingFailure(t *testing.T) {
	f := newCgroupFixture(t)
	// Let the slice lookup succeed. A failed scope listing can look empty.
	f.extra = `find() {
    if [[ $1 == */slurmstepd.scope ]]; then return 1; fi
    command find "$@"
}
export -f find
`
	if got := f.inspect(t, "UNKNOWN"); got.Reason != "incomplete_scan" || len(got.Steps) != 0 {
		t.Fatalf("failed scope listing: %+v", got)
	}
}

func TestInspectNodeWorkloadJobListingFailure(t *testing.T) {
	f := newCgroupFixture(t)
	// Force the failed listing first, independent of filesystem order.
	f.extra = `find() {
    case "$1" in
        */slurmstepd.scope) printf '%s\0' "$1/job_17" "$1/job_18" ;;
        */job_17) command find "$@"; return 1 ;;
        *) command find "$@" ;;
    esac
}
export -f find
`
	// Slurm removed job_17 after the scope listing.
	const events = stepScope + "/job_18/step_0/user/cgroup.events"
	f.write(t, events, "populated 0\n")
	if got := f.inspect(t, "UNKNOWN"); got.Reason != "incomplete_scan" || len(got.Steps) != 1 || got.Steps[0].JobID != 18 {
		t.Errorf("lost the readable step after a removed job: %+v", got)
	}
	f.write(t, events, "populated 1\n")
	if got := f.inspect(t, "BUSY"); got.Reason != "populated_step" || len(got.Steps) != 1 || got.Steps[0].JobID != 18 || !got.Steps[0].Populated {
		t.Errorf("missed live work after a removed job: %+v", got)
	}

	// A failed listing can emit a valid step before returning an error.
	f.write(t, events, "populated 0\n")
	f.write(t, stepScope+"/job_17/step_batch/user/cgroup.events", "populated 0\n")
	if got := f.inspect(t, "UNKNOWN"); got.Reason != "incomplete_scan" || len(got.Steps) != 2 {
		t.Errorf("partial job listing: %+v", got)
	}
}

func TestInspectNodeWorkloadSystemdTiming(t *testing.T) {
	for _, tc := range []struct {
		step, events, status string
		calls                int
	}{
		{"batch", "populated 1\n", "BUSY", 0},
		{"extern", "populated 1\n", "UNKNOWN", 0},
		{"0", "frozen 0\n", "UNKNOWN", 0},
		{"TDB", "populated 0\n", "UNKNOWN", 0},
		{"interactive", "populated 0\n", "CLEAR", 1},
	} {
		t.Run(tc.step, func(t *testing.T) {
			f := newCgroupFixture(t)
			f.write(t, stepScope+"/job_17/step_"+tc.step+"/user/cgroup.events", tc.events)
			f.write(t, "systemctl.calls", "")
			f.inspect(t, tc.status)
			calls, err := os.ReadFile(filepath.Join(f.root, "systemctl.calls"))
			if err != nil {
				t.Fatal(err)
			}
			if len(calls) != tc.calls {
				t.Errorf("systemctl ran %d times, want %d", len(calls), tc.calls)
			}
		})
	}
}

func TestInspectNodeWorkloadSystemdScope(t *testing.T) {
	s := idleScheduler()
	s.nodes = slurmList("nodes", nodeWithStates("IDLE", "RESERVED", "DRAIN"))
	explicit := s.inspect(t, "CLEAR", true)
	s.config = strings.Replace(standardConfig, "system.slice", "(null)\nIgnoreSystemd = no\nIgnoreSystemdOnFailure = no", 1)
	implicit := s.inspect(t, "CLEAR", true)
	f := newCgroupFixture(t)
	empty := f.inspect(t, "CLEAR")

	// Both observations must survive serialization through their separate activities.
	inspection := newInspection(t)
	inspection.scheduler, inspection.local = implicit, empty
	if got := inspection.run(t); got.Status != "CLEAR" || got.Local.Status != "CLEAR" || !got.Local.Empty || got.Local.Reason != "" {
		t.Fatalf("active default scope: %s, local = %+v", got.Status, got.Local)
	}

	checkUnverified := func(t *testing.T, controller *SchedulerWorkload, scan *LocalWorkload) {
		t.Helper()
		got := summarizeWorkload(controller, scan)
		if got.Scheduler.Status != "CLEAR" || got.Status != "UNKNOWN" || got.Local.Status != "UNKNOWN" || !got.Local.Empty || got.Local.Reason != "scope_unverified" {
			t.Errorf("unverified scope: %s, scheduler = %+v, local = %+v", got.Status, got.Scheduler, got.Local)
		}
	}
	t.Run("active scope elsewhere", func(t *testing.T) {
		tree := newCgroupFixture(t)
		tree.unit = strings.ReplaceAll(activeStepUnit, "system.slice", "other.slice")
		tree.write(t, "other.slice/slurmstepd.scope/job_17/step_0/user/cgroup.events", "populated 1\n")
		scan := tree.scan(t)
		checkUnverified(t, explicit, scan)
		checkUnverified(t, implicit, scan)
	})
	for _, tc := range []struct{ name, unit, extra string }{
		{"missing", "", ""},
		{"failed", activeStepUnit, "export FAKE_UNIT_STATUS=1\n"},
		{"inactive", strings.Replace(activeStepUnit, "=active", "=inactive", 1), ""},
		{"wrong slice", strings.Replace(activeStepUnit, "Slice=system", "Slice=other", 1), ""},
		{"wrong path", strings.Replace(activeStepUnit, "/slurmstepd.scope", "/node01_slurmstepd.scope", 1), ""},
		{"partial", strings.TrimSuffix(activeStepUnit, "ActiveState=active\n"), ""},
		{"duplicate", activeStepUnit + "ActiveState=active\n", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tree := newCgroupFixture(t)
			tree.unit, tree.extra = tc.unit, tc.extra
			scan := tree.scan(t)
			checkUnverified(t, explicit, scan)
			checkUnverified(t, implicit, scan)
		})
	}
	for _, key := range []string{"IgnoreSystemd", "IgnoreSystemdOnFailure"} {
		manual := idleScheduler()
		manual.config = strings.Replace(s.config, key+" = no", key+" = yes", 1)
		checkUnverified(t, manual.inspect(t, "CLEAR", true), empty)
	}

	// Slurm can reuse an existing path even when the standard unit is active.
	f.write(t, "(null)/slurmstepd.scope/cgroup.events", "populated 1\n")
	conflict := f.scan(t)
	checkUnverified(t, explicit, conflict)
	checkUnverified(t, implicit, conflict)
	f.write(t, stepScope+"/job_17/step_0/user/cgroup.events", "populated 1\n")
	if got := summarizeWorkload(implicit, f.inspect(t, "BUSY")); got.Status != "BUSY" || got.Local.Reason != "populated_step" {
		t.Fatalf("lost populated step: %+v", got.Local)
	}
}
