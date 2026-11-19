# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""
Breakfix script for MCS (Remediation Orchestrator Cluster Simulator) local testing.

Mirrors production breakfix flow using only APIs proven to work locally:
ssh, slurm, history, command.
"""

def breakfix(node, dry_run):
    """Entrypoint for breakfix on a drained node.

    Args:
        node: slurm.Node, the target node
        dry_run: bool, whether to run in dry-run mode
    """
    hostname = node.node_id
    print("breakfix: starting for node %s (reason: %s)" % (hostname, node.reason))

    # Cache cluster_id once per workflow invocation. The cluster_id sunset rule
    # (.cursor/rules/maestro-cluster-id-sunset.mdc) discourages threading it as
    # an argument, but several legacy module functions still require it. Caching
    # at function entry minimizes the surface for the eventual sunset sweep.
    cid = slurm.get_cluster_id()

    history.record_v2(cid, hostname, history.ENTERED_BREAKFIX, tags = {
        "reason": node.reason,
    })

    if dry_run:
        print("breakfix: dry-run mode, skipping actual triage")
        return

    triage(node)

def triage(node):
    hostname = node.node_id
    cid = slurm.get_cluster_id()
    print("breakfix: triage phase for %s" % hostname)

    serial = command.execute(hostname, "sudo dmidecode -s system-serial-number")
    print("breakfix: serial number = %s" % serial.stdout.strip())

    scontrol_result = command.execute(hostname, "sudo scontrol show node %s --json" % hostname)
    print("breakfix: scontrol exit_code=%d" % scontrol_result.exit_code)

    # Step 1: GPU reset
    history.record_v2(cid, hostname, history.REPAIR, tags = {
        "status": "START",
        "reason": "GPU reset",
    })
    gpu_count = command.execute(hostname, "nvidia-smi -L 2>/dev/null | wc -l")
    print("breakfix: gpu count = %s" % gpu_count.stdout.strip())
    reset_result = command.execute(hostname, "nvidia-smi -r")
    if reset_result.exit_code == 0:
        history.record_v2(cid, hostname, history.REPAIR, tags = {
            "status": "COMPLETE",
            "reason": "GPU reset",
        })
    else:
        history.record_v2(cid, hostname, history.REPAIR, tags = {
            "status": "FAIL",
            "reason": "GPU reset",
        })

    # Step 2: First validation (after gpu_reset)
    hc_result = run_healthcheck_with_history(hostname)
    if hc_result:
        print("breakfix: node %s passed healthcheck after gpu_reset, returning to production" % hostname)
        exit_breakfix(node)
        return

    # Step 3: Power reset (simulated — no BCM locally)
    history.record_v2(cid, hostname, history.REPAIR, tags = {
        "status": "START",
        "reason": "Power reset",
    })
    history.record_v2(cid, hostname, history.REPAIR, tags = {
        "status": "COMPLETE",
        "reason": "Power reset",
    })

    # Step 4: Second validation (after power_reset)
    hc_result = run_healthcheck_with_history(hostname)
    if hc_result:
        print("breakfix: node %s passed healthcheck after power_reset, returning to production" % hostname)
        exit_breakfix(node)
        return

    # All repair attempts failed — escalate
    print("breakfix: ALL REPAIRS FAILED for %s — assigning to engineer" % hostname)
    history.record_v2(cid, hostname, history.ASSIGNED_TO_ENGINEER, tags = {
        "reason": "FAILED health_check: all repair attempts exhausted",
        "ticket": "n/a",
        "status": "OPEN",
        "resolved": "false",
    })

    # Keep the workflow alive to prevent re-triggering.
    # In production, send_to_engineer → wait_for_laz_ticket blocks here
    # until an engineer closes the JIRA ticket. Locally we simulate this
    # with a long sleep so the Temporal workflow ID dedup prevents a new run.
    print("breakfix: workflow will stay alive (simulating wait_for_laz_ticket)")
    sleep("8760h")

def exit_breakfix(node):
    """Record EXITED_BREAKFIX and resume the node."""
    hostname = node.node_id

    # history.record_v2 still requires a cluster_id argument; see the sunset
    # rule for context (.cursor/rules/maestro-cluster-id-sunset.mdc).
    cid = slurm.get_cluster_id()

    history.record_v2(cid, hostname, history.EXITED_BREAKFIX, tags = {
        "reason": "Healthcheck passed after repair",
    })
    slurm.set_slurm_state(hostname, "RESUME")

def run_healthcheck_with_history(hostname):
    """Run healthcheck, record VALIDATION events, return True if passed."""
    cid = slurm.get_cluster_id()

    history.record_v2(cid, hostname, history.VALIDATION, tags = {
        "status": "START",
    })

    hc = command.execute(hostname, "sudo /cm/shared/healthcheck/healthcheck.py -v --no-slurm")
    print("breakfix: healthcheck exit_code=%d" % hc.exit_code)

    passed = False
    detail = ""

    if hc.exit_code != 0:
        detail = "healthcheck command failed (exit_code=%d)" % hc.exit_code
    else:
        stdout = hc.stdout.strip()
        if not stdout:
            detail = "healthcheck returned empty output"
        elif '"fail_count": 0' in stdout or '"fail_count":0' in stdout:
            passed = True
        elif "All checks passed" in stdout:
            passed = True
        elif "checks failed" in stdout:
            # fail_count is non-zero (the explicit pass checks above didn't match)
            summary_start = stdout.find('"summary"')
            if summary_start >= 0:
                detail = stdout[summary_start:summary_start + 200]
            else:
                detail = "checks failed found in output"
        else:
            detail = "healthcheck result unclear, treating as FAILED"

    if passed:
        history.record_v2(cid, hostname, history.VALIDATION, tags = {
            "status": "PASS",
        })
        print("breakfix: healthcheck PASSED for %s" % hostname)
    else:
        history.record_v2(cid, hostname, history.VALIDATION, tags = {
            "status": "FAIL",
            "reason": detail,
        })
        print("breakfix: healthcheck FAILED for %s: %s" % (hostname, detail))

    return passed

def breakfix_workflow_id(node, dry_run):
    """Generate workflow ID for breakfix.

    Args:
        node: slurm.Node, the target node
        dry_run: bool, whether to run in dry-run mode
    """
    return "breakfix-%s" % node.node_id

breakfix_wf = register_workflow(
    breakfix,
    workflow_id = breakfix_workflow_id,
)
# slurm.on_drain_node("breakfix", breakfix_wf, "5m", dry_run = False)
