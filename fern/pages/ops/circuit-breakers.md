---
description: Limit new workflow starts when a workflow is running too often.
title: Circuit Breakers
---

A circuit breaker is a safety limit for an individual workflow. It stops new runs from starting after the workflow reaches a configured number of starts within a time interval. Use it to contain repeated or unexpectedly frequent workflow activity while you investigate.

Circuit breakers apply to new starts only. They do not cancel runs that are already in progress, and they do not evaluate whether previous runs succeeded or failed.

## Before you begin

You need permission to administer workflows. Configure and manage circuit breakers from **Automation** > **Workflow Management**.

The Workflow Management table shows each workflow's **Breaker Threshold** and **Breaker Status**:

| Status | Meaning |
| --- | --- |
| — | No circuit breaker is configured for the workflow. |
| Closed | A circuit breaker is configured and new workflow starts are allowed. |
| Tripped | The configured limit was reached; new workflow starts are blocked. |

To find workflows without a circuit breaker, select **No Breaker** in the **Breaker Status** filter.

## Configure a circuit breaker

1. In **Workflow Management**, find the workflow to protect.
2. In the **Circuit Breaker** actions, select **Add Circuit Breaker**.
3. Enter a positive **Threshold** and an **Interval**, such as `5` starts in `1h`.
4. Optionally select **Auto-reset after interval**.
5. Enter a reason for the change and select **Add**.

For example, a threshold of 5 and an interval of 1 hour permits five starts. The next start during that interval trips the breaker and is blocked, along with later start attempts until the breaker is reset.

Choose a threshold that accounts for expected operational activity, including manually started and automatically triggered runs. The breaker does not look at success or failure, so a healthy workflow can still trip it if it is started too often.

## Respond to a tripped breaker

When a breaker is tripped, first investigate why the workflow started so frequently. Confirm that it is safe to resume before allowing more runs.

If **Auto-reset after interval** is disabled:

1. In **Workflow Management**, find the tripped workflow.
2. Select **Reset breaker**.
3. Confirm the reset.

The reset allows new workflow starts again. It does not cancel any current runs.

If auto-reset is enabled, the breaker resets when a new start is attempted after the configured interval has elapsed. It is not a background timer that resets at an exact time. You can also reset a tripped breaker manually after the underlying issue is addressed.

## Change or remove a breaker

Use **Edit breaker** to adjust the threshold, interval, or auto-reset setting. Use **Remove breaker** when the workflow no longer needs this safeguard. Both actions require a reason so the change is recorded for operational review.

## Circuit breaker or disable workflow?

| Action | Use it when | Effect on active runs |
| --- | --- | --- |
| Circuit breaker | You want to limit unusually frequent new starts for one workflow. | Active runs continue. |
| Disable workflow | You need to stop all new starts until an operator enables the workflow again. | Active runs continue. |

Disabling a workflow does not remove its circuit-breaker configuration. If an active run is harmful or unsafe, cancel it separately according to your operating procedure.
