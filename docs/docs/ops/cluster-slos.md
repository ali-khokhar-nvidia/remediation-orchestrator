---
sidebar_position: 2
description: SLOs for cluster health, owned by the operator team running the cluster
---

# Cluster Health SLOs

These signals cover the health of the clusters Remediation Orchestrator manages. They are the responsibility of the operator team, not the Remediation Orchestrator engineering team. Remediation Orchestrator surfaces the data; the operator owns the response.

## Node Availability

Remediation Orchestrator assigns every node a determination and subdetermination, derived from history module records and Slurm state. The history module records node lifecycle events (`ASSIGNED_TO_AUTOMATION`, `ASSIGNED_TO_OPERATOR`, `ASSIGNED_TO_ENGINEER`, `ASSIGNED_TO_PROVIDER`) which the insights module uses to compute the `maestro_determination_hosts` gauge, the primary signal for node availability.

| Determination | Meaning |
|--------------|---------|
| `HEALTHY` | Node is available (`UTILIZED` or `UNUTILIZED`) |
| `BROKEN` | Node is in a breakfix workflow (`AUTOMATION`, `OPERATOR`, `ENGINEER`, `PROVIDER`, `UNASSIGNED`, `QUARANTINE`) |
| `UNATTENDED` | Node is not under Remediation Orchestrator management (`OOS`, `DEV`, `MAINTENANCE`, `EXCLUDED`, etc.) |

## Operator Ticket Volume

Nodes stuck with a provider (`ASSIGNED_TO_PROVIDER`) are tracked by Remediation Orchestrator's overdue provider logic. The operator dashboard surfaces the overdue list sorted worst-offender-first.

## Breakfix Outcomes and MTTR

Remediation Orchestrator tracks per-cycle effectiveness in `BreakFixEffectiveness`. A cycle is `Success = true` when the node was returned to production with no human involvement at any stage.

| Metric | Description |
|--------|-------------|
| `maestro_breakfix_automation_duration_seconds` | Duration of fully-automated cycles |
| `maestro_breakfix_operator_duration_seconds` | Time spent with operator per cycle |
| `maestro_breakfix_engineer_duration_seconds` | Time spent with engineer per cycle |
| `maestro_breakfix_provider_duration_seconds` | Time spent with provider per cycle |
| `maestro_breakfix_drain_to_triage_duration_seconds` | Latency from node drain to entering breakfix |
| `maestro_breakfix_validation_status_count` | Validation pass and fail counts |

## Recidivism

Nodes that repeatedly fail within a time window are flagged by the recidivism module.

| Metric | Description |
|--------|-------------|
| `maestro_recidivous_host_detected_total` | Counter of recidivous host detections, tagged by `cluster_id` and `triage_class` |
| `maestro_recidivious_host_failures` | Gauge of repeat failure count per host |

Alert on a rising recidivism count often indicates hardware that needs replacement rather than remediation.

## Escalation

For platform-level signals (database, Temporal, API), see [Remediation Orchestrator Platform SLOs](./platform-slos.md).
