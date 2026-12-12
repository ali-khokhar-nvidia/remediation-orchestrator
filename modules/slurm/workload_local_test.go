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
	return inspectLocal(t.Context(), workloadTarget, func(_ context.Context, _ string, read func(io.Reader) error) error {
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
	stepScope      = "system.slice/slurmstepd.scope"
	activeStepUnit = "Slice=system.slice\nControlGroup=/" + stepScope + "\nActiveState=active\n"
)

func newCgroupFixture(t *testing.T) *cgroupFixture {
	t.Helper()
	f := &cgroupFixture{root: t.TempDir(), hostname: workloadTarget, magic: "63677270"}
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

func (f *cgroupFixture) inspect(t *testing.T, want string) *LocalWorkload {
	t.Helper()
	calls := 0
	result := inspectLocal(t.Context(), workloadTarget, func(ctx context.Context, command string, read func(io.Reader) error) error {
		calls++
		if strings.Contains(command, "sudo") || !strings.Contains(command, "/sys/fs/cgroup") {
			t.Fatalf("unexpected probe: %s", command)
		}
		const shell = `
hostname() { echo "$FAKE_HOST"; }
stat() { echo "$FAKE_MAGIC"; }
systemctl() {
    [[ "$*" == "--no-pager show slurmstepd.scope -p ActiveState -p Slice -p ControlGroup" ]] || return 1
    printf '%s' "$FAKE_UNIT"
    return "${FAKE_UNIT_STATUS:-0}"
}
export -f hostname stat systemctl
`
		cmd := exec.CommandContext(ctx, "/bin/bash", "-c", shell+f.extra+strings.ReplaceAll(command, "/sys/fs/cgroup", f.root))
		cmd.Env = append(os.Environ(), "FAKE_HOST="+f.hostname, "FAKE_MAGIC="+f.magic, "FAKE_UNIT="+f.unit)
		out, err := cmd.Output()
		if parseErr := read(bytes.NewReader(out)); parseErr != nil {
			return parseErr
		}
		return err
	})
	got := summarizeWorkload(idleScheduler().inspect(t, "CLEAR", true), result)
	if calls != 1 || got.Status != want || got.Local.Status != want || (want == "UNKNOWN" && (got.Local.Reason == "" || got.Local.Empty)) {
		t.Fatalf("calls = %d, local = %+v, want %s", calls, got.Local, want)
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
		got := summarizeWorkload(s.inspect(t, "CLEAR", true), localResult(t, "v2\ndone\n"))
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
		got := summarizeWorkload(scheduler, localResult(t, "v2\ndone\n"))
		if got.Status != "UNKNOWN" || !got.Local.Empty || got.Local.Status != "UNKNOWN" || got.Local.Reason == "" {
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
	f.unit = activeStepUnit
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
	// Model a directory removed between enumeration and opening the file.
	f = newCgroupFixture(t)
	f.extra = `find() {
    command find "$@" || return 1
    if [[ $1 == */slurmstepd.scope ]]; then printf '%s\0' "$1/job_77"; fi
}
export -f find
`
	f.inspect(t, "UNKNOWN")
}

func TestInspectNodeWorkloadSystemdScope(t *testing.T) {
	s := idleScheduler()
	s.nodes = slurmList("nodes", nodeWithStates("IDLE", "RESERVED", "DRAIN"))
	s.config = strings.Replace(standardConfig, "system.slice", "(null)\nIgnoreSystemd = no\nIgnoreSystemdOnFailure = no", 1)
	scheduler := s.inspect(t, "CLEAR", true)
	f := newCgroupFixture(t)
	f.unit = activeStepUnit
	empty := f.inspect(t, "CLEAR")

	// Both observations must survive serialization through their separate activities.
	inspection := newInspection(t)
	inspection.scheduler, inspection.local = scheduler, empty
	if got := inspection.run(t); got.Status != "CLEAR" || got.Local.Status != "CLEAR" || !got.Local.Empty || got.Local.Reason != "" {
		t.Fatalf("active default scope: %s, local = %+v", got.Status, got.Local)
	}

	checkUnverified := func(t *testing.T, controller *SchedulerWorkload, scan *LocalWorkload) {
		t.Helper()
		got := summarizeWorkload(controller, scan)
		if got.Status != "UNKNOWN" || got.Local.Status != "UNKNOWN" || !got.Local.Empty || got.Local.Reason != "scope_unverified" {
			t.Fatalf("unverified default scope: %s, local = %+v", got.Status, got.Local)
		}
	}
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
			// An explicit system.slice still works without systemd evidence.
			checkUnverified(t, scheduler, tree.inspect(t, "CLEAR"))
		})
	}
	for _, key := range []string{"IgnoreSystemd", "IgnoreSystemdOnFailure"} {
		manual := idleScheduler()
		manual.config = strings.Replace(s.config, key+" = no", key+" = yes", 1)
		checkUnverified(t, manual.inspect(t, "CLEAR", true), empty)
	}

	// Slurm can reuse an existing path even when the standard unit is active.
	f.write(t, "(null)/slurmstepd.scope/cgroup.events", "populated 1\n")
	checkUnverified(t, scheduler, f.inspect(t, "CLEAR"))
	f.write(t, stepScope+"/job_17/step_0/user/cgroup.events", "populated 1\n")
	if got := summarizeWorkload(scheduler, f.inspect(t, "BUSY")); got.Status != "BUSY" || got.Local.Reason != "populated_step" {
		t.Fatalf("lost populated step: %+v", got.Local)
	}
}
