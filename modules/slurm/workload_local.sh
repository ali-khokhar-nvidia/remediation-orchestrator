#!/usr/bin/env bash
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

set -euo pipefail
export LC_ALL=C

# Do not attribute even a positive observation to the wrong host or scope.
host=$(hostname)
if [[ "$host" != "$1" ]]; then
	echo hostname_mismatch
	exit 1
fi
root=/sys/fs/cgroup
magic=$(stat -f -c %t "$root")
if [[ "$magic" != 63677270 ]]; then
	echo unsupported_cgroup
	exit 1
fi
slice=$root/system.slice
scope=$slice/slurmstepd.scope
matches=$(find "$slice" -mindepth 1 -maxdepth 1 -name '*slurmstepd.scope' -print)
if [[ "$matches" != "$scope" || ! -d "$scope" || -L "$scope" ]]; then
	echo scope_unverified
	exit 1
fi

# An unreadable directory and an empty directory can produce the same
# shell glob. Propagate find failures through pipefail instead.
directories() {
	find "$1" -mindepth 1 -maxdepth 1 \( -type d -o -type l \) -print0
}

echo v2
directories "$scope" | while IFS= read -r -d '' job; do
	# Slurm can keep a helper alive in system even between jobs.
	if [[ "$job" == "$scope/system" ]]; then
		continue
	fi
	if [[ -L "$job" || ! ${job##*/} =~ ^job_[0-9]+$ ]]; then
		echo incomplete
		continue
	fi
	directories "$job" | {
		seen=false
		while IFS= read -r -d '' step; do
			seen=true
			events=$step/user/cgroup.events
			if [[ -L "$step" || ! ${step##*/} =~ ^step_[a-zA-Z0-9+]+$ || -L "$step/user" || ! -f "$events" || -L "$events" ]]; then
				echo incomplete
				continue
			fi
			# The step manager lives in a sibling subtree. Only user
			# population includes the task descendants we are inspecting.
			if populated=$(awk '
                $1 == "populated" {
                    if (NF != 2 || $2 !~ /^[01]$/) bad = 1
                    value = $2
                    seen++
                }
                END { if (bad || seen != 1) exit 1; print value }
            ' "$events"); then
				printf '%s %s %s\n' "${job##*/job_}" "${step##*/step_}" "$populated"
			else
				echo incomplete
			fi
		done
		# A job directory without steps may be mid-creation or teardown.
		if [[ "$seen" == false ]]; then
			echo incomplete
		fi
	}
done

# Slurm can reuse a literal "(null)" hierarchy even if an old systemd unit
# is still active. Only a controller reporting "(null)" needs this extra proof.
if [[ ! -e "$root/(null)" && ! -L "$root/(null)" ]] &&
	systemctl --no-pager show slurmstepd.scope -p ActiveState -p Slice -p ControlGroup 2>/dev/null | awk '
        $0 == "ActiveState=active" { active = 1 }
        $0 == "Slice=system.slice" { slice = 1 }
        $0 == "ControlGroup=/system.slice/slurmstepd.scope" { scope = 1 }
        END { exit !(NR == 3 && active && slice && scope) }
    '; then
	echo 'done systemd'
else
	echo done
fi
