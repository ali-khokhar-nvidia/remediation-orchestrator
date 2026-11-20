// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package sshsim

import (
	"reflect"
	"regexp"
	"testing"
)

func newCallbackTrackingSimulator(t *testing.T) (*SSHSimulator, *bool) {
	t.Helper()

	sim, err := NewSSHSimulator(false)
	if err != nil {
		t.Fatal(err)
	}
	callbackCalled := false
	if err := sim.RegisterExecution(nil, func(_ string, _ map[string]string, _ int) (int, string, string, bool) {
		callbackCalled = true
		return 0, "", "", false
	}); err != nil {
		t.Fatal(err)
	}
	return sim, &callbackCalled
}

func assertPhaseOneRejectsWithoutState(t *testing.T, sim *SSHSimulator, callbackCalled *bool, phaseOne, sensitivePattern string) {
	t.Helper()

	stdout, stderr, exitCode := sim.handleSSHManagementScript(t, phaseOne)
	if exitCode != 1 {
		t.Errorf("phase one exit code = %d, want 1", exitCode)
	}
	if stdout != "" {
		t.Errorf("phase one stdout = %q, want empty", stdout)
	}
	if stderr != "failed to parse command environment" {
		t.Errorf("phase one stderr = %q, want neutral parse error", stderr)
	}
	if *callbackCalled {
		t.Error("callback ran for rejected command environment")
	}
	if len(sim.lastExecutedCommand) != 0 || len(sim.lastExecutedEnvironment) != 0 {
		t.Error("rejected command environment stored execution state")
	}
	if regexp.MustCompile(sensitivePattern).MatchString(stderr) {
		t.Error("parse error included environment data")
	}
}

func TestSSHManagementScriptPassesEncodedEnvironmentToCallbacks(t *testing.T) {
	t.Parallel()

	sim, err := NewSSHSimulator(false)
	if err != nil {
		t.Fatal(err)
	}

	const wantCommand = "set -- caller-owned upload files"
	wantEnvironment := map[string]string{
		"ALPHA": "/tmp/logs with spaces",
		"BETA":  "line one\nINLINED_COMMAND_BODY\nline three\n",
		"ZED":   "quotes '$\" and $(nope)",
	}
	var environments []map[string]string
	err = sim.RegisterExecution(regexp.MustCompile(`^set -- caller-owned upload files$`), func(statement string, environment map[string]string, _ int) (int, string, string, bool) {
		if statement != wantCommand {
			t.Errorf("callback statement = %q, want %q", statement, wantCommand)
		}
		environments = append(environments, environment)
		return 0, "done", "", false
	})
	if err != nil {
		t.Fatal(err)
	}

	phaseOne := `
# If the cmd.pid file doesn't exist, then the command hasn't been launched yet.
mkdir -p "workflow/activity"
cat <<'INLINED_COMMAND_BODY'
set --

if ! _maestro_environment_decoded="$(printf '%s' 'L3RtcC9sb2dzIHdpdGggc3BhY2Vz' | base64 -d && printf x)"; then
	unset _maestro_environment_decoded
	set --
	printf '%s\n' 'failed to decode command environment' >&2
	exit 1
fi
set -- "$@" "${_maestro_environment_decoded%x}"

if ! _maestro_environment_decoded="$(printf '%s' 'bGluZSBvbmUKSU5MSU5FRF9DT01NQU5EX0JPRFkKbGluZSB0aHJlZQo=' | base64 -d && printf x)"; then
	unset _maestro_environment_decoded
	set --
	printf '%s\n' 'failed to decode command environment' >&2
	exit 1
fi
set -- "$@" "${_maestro_environment_decoded%x}"

if ! _maestro_environment_decoded="$(printf '%s' 'cXVvdGVzICckIiBhbmQgJChub3BlKQ==' | base64 -d && printf x)"; then
	unset _maestro_environment_decoded
	set --
	printf '%s\n' 'failed to decode command environment' >&2
	exit 1
fi
set -- "$@" "${_maestro_environment_decoded%x}"

unset _maestro_environment_decoded
# Export only after every decode succeeds so caller-controlled variables cannot
# change decoder lookup or process behavior.

export -- "ALPHA=${1}"

export -- "BETA=${2}"

export -- "ZED=${3}"

set --
set -- caller-owned
upload files
INLINED_COMMAND_BODY
`
	if _, _, exitCode := sim.handleSSHManagementScript(t, phaseOne); exitCode != 0 {
		t.Fatalf("phase one exit code = %d, want 0", exitCode)
	}

	phaseTwo := `
# Print the stdout and stderr.
cat "workflow/activity/cmd.out"
`
	if stdout, _, exitCode := sim.handleSSHManagementScript(t, phaseTwo); exitCode != 0 {
		t.Fatalf("phase two exit code = %d, want 0", exitCode)
	} else if stdout != "done" {
		t.Errorf("phase two stdout = %q, want done", stdout)
	}

	if len(environments) != 2 {
		t.Fatalf("callback count = %d, want 2", len(environments))
	}
	for _, environment := range environments {
		if !reflect.DeepEqual(environment, wantEnvironment) {
			t.Error("callback environment did not preserve the encoded values")
		}
	}
}

func TestSSHManagementScriptRejectsMalformedEncodedEnvironmentAtomically(t *testing.T) {
	t.Parallel()

	sim, callbackCalled := newCallbackTrackingSimulator(t)

	phaseOne := `
# If the cmd.pid file doesn't exist, then the command hasn't been launched yet.
mkdir -p "workflow/activity"
cat <<'INLINED_COMMAND_BODY'
set --

if ! _maestro_environment_decoded="$(printf '%s' 'c2Vuc2l0aXZlLXZhbHVl' | base64 -d && printf x)"; then
	unset _maestro_environment_decoded
	set --
	printf '%s\n' 'failed to decode command environment' >&2
	exit 1
fi
set -- "$@" "${_maestro_environment_decoded%x}"

unset _maestro_environment_decoded
# Export only after every decode succeeds so caller-controlled variables cannot
# change decoder lookup or process behavior.

export -- "ALPHA=${2}"

set --
upload files
INLINED_COMMAND_BODY
`
	assertPhaseOneRejectsWithoutState(t, sim, callbackCalled, phaseOne, `sensitive-value|c2Vuc2l0aXZlLXZhbHVl`)
}

func TestSSHManagementScriptRejectsMalformedFirstEncodedDecoderAtomically(t *testing.T) {
	t.Parallel()

	sim, callbackCalled := newCallbackTrackingSimulator(t)

	phaseOne := `
# If the cmd.pid file doesn't exist, then the command hasn't been launched yet.
mkdir -p "workflow/activity"
cat <<'INLINED_COMMAND_BODY'
set --

if _maestro_environment_decoded="$(printf '%s' 'c2Vuc2l0aXZlLXZhbHVl' | base64 -d && printf x)"; then
	exit 1
fi
upload files
INLINED_COMMAND_BODY
`
	assertPhaseOneRejectsWithoutState(t, sim, callbackCalled, phaseOne, `sensitive-value|c2Vuc2l0aXZlLXZhbHVl`)
}

func TestSSHManagementScriptRejectsDecodedNULAtomically(t *testing.T) {
	t.Parallel()

	sim, callbackCalled := newCallbackTrackingSimulator(t)

	phaseOne := `
# If the cmd.pid file doesn't exist, then the command hasn't been launched yet.
mkdir -p "workflow/activity"
cat <<'INLINED_COMMAND_BODY'
set --

if ! _maestro_environment_decoded="$(printf '%s' 'QQBC' | base64 -d && printf x)"; then
	unset _maestro_environment_decoded
	set --
	printf '%s\n' 'failed to decode command environment' >&2
	exit 1
fi
set -- "$@" "${_maestro_environment_decoded%x}"

unset _maestro_environment_decoded
# Export only after every decode succeeds so caller-controlled variables cannot
# change decoder lookup or process behavior.

export -- "ALPHA=${1}"

set --
upload files
INLINED_COMMAND_BODY
`
	assertPhaseOneRejectsWithoutState(t, sim, callbackCalled, phaseOne, `QQBC`)
}

func TestSSHManagementScriptPreservesHeredocOpenerTextInUserCommand(t *testing.T) {
	t.Parallel()

	sim, err := NewSSHSimulator(false)
	if err != nil {
		t.Fatal(err)
	}

	const wantCommand = `echo before printf '%s' "<<'INLINED_COMMAND_BODY'" echo after`
	callbackCount := 0
	err = sim.RegisterExecution(regexp.MustCompile(`^`+regexp.QuoteMeta(wantCommand)+`$`), func(statement string, environment map[string]string, _ int) (int, string, string, bool) {
		callbackCount++
		if statement != wantCommand {
			t.Errorf("callback statement = %q, want %q", statement, wantCommand)
		}
		if len(environment) != 0 {
			t.Error("callback environment is not empty")
		}
		return 0, "done", "", false
	})
	if err != nil {
		t.Fatal(err)
	}

	phaseOne := `
# If the cmd.pid file doesn't exist, then the command hasn't been launched yet.
mkdir -p "workflow/activity"
cat <<'INLINED_COMMAND_BODY'
set --

unset _maestro_environment_decoded
# Export only after every decode succeeds so caller-controlled variables cannot
# change decoder lookup or process behavior.

set --
echo before
printf '%s' "<<'INLINED_COMMAND_BODY'"
echo after
INLINED_COMMAND_BODY
`
	if stdout, _, exitCode := sim.handleSSHManagementScript(t, phaseOne); exitCode != 0 {
		t.Fatalf("phase one exit code = %d, want 0", exitCode)
	} else if stdout != "0" {
		t.Errorf("phase one stdout = %q, want callback exit code", stdout)
	}

	phaseTwo := `
# Print the stdout and stderr.
cat "workflow/activity/cmd.out"
`
	if stdout, _, exitCode := sim.handleSSHManagementScript(t, phaseTwo); exitCode != 0 {
		t.Fatalf("phase two exit code = %d, want 0", exitCode)
	} else if stdout != "done" {
		t.Errorf("phase two stdout = %q, want done", stdout)
	}
	if callbackCount != 2 {
		t.Errorf("callback count = %d, want 2", callbackCount)
	}
}

func TestSSHManagementScriptPassesLegacyEnvironmentToCallbacks(t *testing.T) {
	t.Parallel()

	sim, err := NewSSHSimulator(false)
	if err != nil {
		t.Fatal(err)
	}

	var environments []map[string]string
	err = sim.RegisterExecution(regexp.MustCompile("upload files"), func(_ string, environment map[string]string, _ int) (int, string, string, bool) {
		environments = append(environments, environment)
		return 0, "", "", false
	})
	if err != nil {
		t.Fatal(err)
	}

	phaseOne := `
# If the cmd.pid file doesn't exist, then the command hasn't been launched yet.
mkdir -p "workflow/activity"
cat <<'INLINED_COMMAND_BODY'
export MAESTRO_UPLOAD_DIRECTORY="/tmp/logs with spaces"
export MAESTRO_UPLOAD_PREFIX="logs/run/test"
upload files
INLINED_COMMAND_BODY
`
	if _, _, exitCode := sim.handleSSHManagementScript(t, phaseOne); exitCode != 0 {
		t.Fatalf("phase one exit code = %d, want 0", exitCode)
	}

	phaseTwo := `
# Print the stdout and stderr.
cat "workflow/activity/cmd.out"
`
	if _, _, exitCode := sim.handleSSHManagementScript(t, phaseTwo); exitCode != 0 {
		t.Fatalf("phase two exit code = %d, want 0", exitCode)
	}

	if len(environments) != 2 {
		t.Fatalf("callback count = %d, want 2", len(environments))
	}
	for _, environment := range environments {
		if environment["MAESTRO_UPLOAD_DIRECTORY"] != "/tmp/logs with spaces" {
			t.Errorf("upload directory = %q", environment["MAESTRO_UPLOAD_DIRECTORY"])
		}
		if environment["MAESTRO_UPLOAD_PREFIX"] != "logs/run/test" {
			t.Errorf("upload prefix = %q", environment["MAESTRO_UPLOAD_PREFIX"])
		}
	}
}
