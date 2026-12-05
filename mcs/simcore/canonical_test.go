// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package simcore

import "testing"

func TestCanonicalCommand(t *testing.T) {
	for _, tt := range []struct {
		name, command, want string
	}{
		{
			name:    "simple command",
			command: `sudo $(which scontrol) 'update' 'nodename=n1' 'reason=x y'`,
			want:    `sudo $(which scontrol) update nodename=n1 reason="x y"`,
		},
		{
			name:    "run call with a trailing arg list",
			command: `run() { sudo ipmitool -H "$1" -U "$2" -P $REDFISH_PASSWORD -L OPERATOR "${@:3}"; }; run 'bmc-1' 'admin' 'chassis' 'power' 'status'`,
			want:    `sudo ipmitool -H bmc-1 -U admin -P $REDFISH_PASSWORD -L OPERATOR chassis power status`,
		},
		{
			name:    "single quotes keep their dollars",
			command: `run() { sudo ipmitool -L OPERATOR user list 1 | awk '{print $1 " " $2}' | grep "$1" | awk '{print $1}'; }; run 'admin'`,
			want:    `sudo ipmitool -L OPERATOR user list 1 | awk '{print $1 " " $2}' | grep admin | awk '{print $1}'`,
		},
		{
			name:    "bare refs inside a double-quoted string",
			command: `run() { echo "Maestro $1 \| $2" |systemd-cat --priority=info; }; run 'a b' 'c'`,
			want:    `echo "Maestro a b \| c" |systemd-cat --priority=info`,
		},
		{
			name: "group script with shift",
			command: "run() {\n(\n  timeout 180 sudo $(which scontrol) update state=\"${1}\" nodename=\"${2}\" || { echo \"${3}\"; exit 1; }\n)\necho \"group ${4} exit=$?\"\nshift 4\n" +
				"(\n  timeout 180 sudo $(which scontrol) update state=\"${1}\" nodename=\"${2}\" || { echo \"${3}\"; exit 1; }\n)\necho \"group ${4} exit=$?\"\nshift 4\n\n}; run " +
				"'DRAIN' 'n[1-2]' 'drain failed' 'n[1-2]' 'RESUME' 'n3' 'x' 'n3'",
			want: "(\n  timeout 180 sudo $(which scontrol) update state=DRAIN nodename=n[1-2] || { echo 'drain failed'; exit 1; }\n)\necho \"group n[1-2] exit=$?\"\n" +
				"(\n  timeout 180 sudo $(which scontrol) update state=RESUME nodename=n3 || { echo 'x'; exit 1; }\n)\necho \"group n3 exit=$?\"",
		},
		{
			name:    "a ref past the args stays as sent",
			command: `run() { grep "$2"; }; run 'a'`,
			want:    `run() { grep "$2"; }; run 'a'`,
		},
		{
			name:    "plain command",
			command: "hostname",
			want:    "hostname",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got := CanonicalCommand(tt.command); got != tt.want {
				t.Errorf("CanonicalCommand() =\n%s\nwant\n%s", got, tt.want)
			}
		})
	}
}
