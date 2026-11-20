# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

# Synthetic contract for simulator tests only. Site lifecycle/probe names and
# firmware baselines must be approved separately before any live execution.
SITE = "11111111-1111-4111-8111-111111111111"
ACTION = "__ACTION__"

def remediate(machine_id, host_machine_id, machine_incident_key):
    """Exercise the DPU action/recovery contract.

    Args:
        machine_id: string, nested DPU identity
        host_machine_id: string, outer host identity
        machine_incident_key: string, stable failure incident identity

    Returns:
        dict: workflow result.
    """
    return run_remediation(machine_id, host_machine_id, machine_incident_key, ACTION)

def competing_restart(machine_id, host_machine_id, machine_incident_key):
    """Exercise the DPU action/recovery contract.

    Args:
        machine_id: string, nested DPU identity
        host_machine_id: string, outer host identity
        machine_incident_key: string, stable failure incident identity

    Returns:
        dict: workflow result.
    """
    return run_remediation(machine_id, host_machine_id, machine_incident_key, "restart")

def run_remediation(machine_id, host_machine_id, machine_incident_key, action):
    current = nico.get_dpu_machine("test-hall", machine_id, SITE).dpu
    if current.state != "Failed":
        return {"outcome": "suppressed", "reason": "failure already cleared"}
    nico.validate_dpu_target("test-hall", host_machine_id, machine_id, site_id = SITE)
    claim.up_to(
        1,
        pool = "nico-host/" + host_machine_id,
        retain_on_failure = True,
        identity = "test-hall/" + SITE,
        incident_key = machine_incident_key,
        max_attempts = 2,
        attempt_window = "1h",
        cooldown = "10m",
    )
    receipt = None
    versions = {}
    if action == "restart":
        nico.dpu_power("test-hall", host_machine_id, machine_id, site_id = SITE)
    else:
        receipt = nico.dpu_reprovision_set(
            "test-hall",
            host_machine_id,
            machine_id,
            site_id = SITE,
            incident_key = machine_incident_key,
        )
        versions = {"nic": "test-version"}
    policy = nico.dpu_recovery_policy(
        "simulator-contract",
        ["Ready"],
        ["Ready"],
        "test-health",
        ["network-ready"],
        # Real RPCs and workflow scheduling need headroom on shared CI runners.
        "20s",
        "1s",
        "2s",
        "3s",
        dpu_down_states = ["Down"],
        terminal_states = ["Failed"],
        max_read_failures = 2,
    )
    recovery = nico.wait_for_dpu_recovery(
        "test-hall",
        SITE,
        host_machine_id,
        [machine_id],
        machine_incident_key,
        action,
        policy,
        expected_versions = versions,
        firmware_request = receipt,
    )
    if not recovery.recovered:
        fail(recovery.reason + ": " + recovery.details)
    claim.complete_dpu_recovery(recovery)
    return {
        "outcome": "recovered",
        "action": action,
        "host": host_machine_id,
        "dpu": machine_id,
        "incident": machine_incident_key,
    }

register_workflow(competing_restart)
wf = register_workflow(remediate)
mqtt.on_machine_state("dpu_contract", wf)
