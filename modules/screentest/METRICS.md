# Screen Test Metrics Grafana Queries

> Verify metric names, labels, and exporter conventions in your own Prometheus data source before installing these queries.

This document provides PromQL queries for visualizing screen test duration metrics in Grafana.
These metrics are exported by the Remediation Orchestrator `screentest` module via OpenTelemetry and scraped by Prometheus.

## Metric Overview

### Phase Duration Metric
- **Name**: `maestro_screen_test_phase_duration_seconds`
- **Type**: Histogram
- **Description**: Duration of individual screen test phases, excluding shared-store result publication after the phase completes
- **Labels**:
  - `phase_name`: User-defined phase name. **Example values**: `"SNST"` (Single Node), `"MNST"` (Multi Node), `"MRST"` (Multi Rack), `"WLST"` (Workload), `"Collection"`, `"Housekeeping"`, `"Single Group"`
  - `script_name`: The Starlark script name (e.g., `"screen_test.star"`)
  - `entrypoint_name`: The workflow entrypoint function name (e.g., `"screen_test_single_node"`, `"screen_test_multi_node"`, `"multi_rack_screen_test"`, `"workload_screen_test"`)
  - `datacenter_name`: The name of the datacenter where the test ran (e.g., `"example-dc-a"`, `"example-dc-b"`)
  - `status`: The status of the phase (`completed`, `failed`)
- **Histogram Buckets**: 60s, 300s (5m), 600s (10m), 1800s (30m), 3600s (1h), 7200s (2h), 14400s (4h), 28800s (8h), 43200s (12h), 86400s (24h)

### Total Duration Metric
- **Name**: `maestro_screen_test_total_duration_seconds`
- **Type**: Histogram
- **Description**: Total duration of entire screen test workflows, including shared-store result publication
- **Labels**:
  - `script_name`: The Starlark script name
  - `entrypoint_name`: The workflow entrypoint function name
  - `datacenter_name`: The name of the datacenter where the test ran
  - `status`: The status of the workflow (`completed`, `failed`, `cancelled`)
- **Histogram Buckets**: 300s (5m), 600s (10m), 1800s (30m), 3600s (1h), 7200s (2h), 14400s (4h), 28800s (8h), 43200s (12h), 86400s (24h), 172800s (48h)

### Orchestration Count Metric
- **Name**: `maestro_screen_test_orchestration_count`
- **Type**: Counter (Int64)
- **Description**: Total number of screen test orchestration runs
- **Labels**:
  - `script_name`: The Starlark script name (e.g., `"screen_test.star"`)
  - `entrypoint_name`: The workflow entrypoint function name
  - `datacenter_name`: The name of the datacenter
  - `status`: The status of the orchestration (`completed`, `failed`, `cancelled`)

### Node Locks Cleaned Metric
- **Name**: `maestro_screen_test_node_locks_cleaned_count`
- **Type**: Counter (Int64)
- **Description**: Number of inactive node locks cleaned up during pre-run conflict checks
- **Labels**:
  - `datacenter_name`: The name of the datacenter

### Store Operation Duration Metric
- **Name**: `maestro_screentest_store_duration_seconds`
- **Type**: Histogram
- **Description**: Duration of screentest result store operations (parse and persist)
- **Labels**:
  - `operation`: The store operation name (e.g., `"store_result"`)
  - `status`: The outcome of the operation (`success`, `error`)
  - `datacenter_name`: The name of the datacenter
- **Histogram Buckets**: 10ms, 100ms, 1s, 10s

### Store Operations Total Metric
- **Name**: `maestro_screentest_store_operations_total`
- **Type**: Counter (Int64)
- **Description**: Total number of screentest store operations
- **Labels**:
  - `operation`: The store operation name (e.g., `"store_result"`)
  - `status`: The outcome or stage (`total`, `error`)
  - `datacenter_name`: The name of the datacenter

### Sniff Freshness Metric
- **Name**: `maestro_sniff_freshness_nodes`
- **Type**: Gauge (Int64)
- **Description**: Eligible nodes per sniff test, split by freshness bucket. The five buckets partition the dispatcher's candidate set, so each test's buckets sum to the number of nodes eligible for it that cycle.
- **Labels**:
  - `test`: the sniff variant name (e.g. `sniff_hpl`, `sniff_nccl`)
  - `bucket`: one of `queued`, `fresh_pass`, `fresh_fail`, `due`, `overdue`
  - `datacenter_name`: the datacenter where the dispatcher runs
- **Written by**: the deployment-provided freshness dispatcher, once per 15-minute tick

Bucket meanings:

| bucket | meaning |
|---|---|
| `queued` | a run is in flight for this node and test |
| `fresh_pass` | passed within the test's `min_run_lookback` |
| `fresh_fail` | the test ran and the node failed, within `min_run_lookback` |
| `due` | last result is older than `min_run_lookback` but newer than `high_prio_lookback` |
| `overdue` | past `high_prio_lookback`, or no result on record at all |

Every bucket answers the same question -- what do we know about this node -- so
the five partition the eligible set. An attempt that produced no verdict (a
submit failure, a bad job state, a cancellation, a node drained out from under a
pending job) does not appear here at all. It leaves the node's coverage state
where the last real verdict left it, so the pair reads `due` or `overdue` exactly
as it would have without the attempt. The rate of such attempts is
`maestro_sniff_aborted_attempts_total` below.

There was a sixth bucket, `fresh_infra_error`, until it was retired.
`fresh_infra_error` answered "why do we know nothing", a different question
from the one the other five answer, and carrying it inside a coverage
partition put every failed attempt into the backlog sum while the
dispatcher's own due predicate could disagree about whether to launch the
pair. The dispatcher still writes it as an explicit `0` each tick for now:
the exporter re-emits the last value for an attribute set until the worker
restarts, and the eligible-nodes query sums every bucket without filtering,
so a bucket that merely stopped being written would keep inflating that
total. The zero is dropped once every dispatcher worker has restarted past
the release that retired it.

#### Narrowing to one worker's snapshot

Every query below has to defend against the same trap. The dispatcher is a
Temporal scheduled workflow dispatched to *some* worker in a pool, and the
Prometheus exporter path uses cumulative LastValue aggregation, which never
clears its value map: a worker that has ever recorded a series keeps
re-exporting its last value on every scrape until the pod restarts. Over time
every replica holds a frozen snapshot of whichever tick it last ran.

A bare `sum by (bucket) (...)` aggregates away the per-pod scrape labels, so
with N replicas the bars total roughly N x candidates, mostly from stale
snapshots — and the number still looks plausible. Each query therefore first
narrows to the single freshest pod using the companion timestamp series. This
is the pattern documented in
`remediation-orchestrator/sdk/telemetry/timestampedgauge.go`:

```
<gauge>
  and on (k8s_pod_name, datacenter_name, tenant)
  topk by (datacenter_name, tenant) (1, <gauge>_last_updated_timestamp)
```

`k8s_pod_name` rides on the OpenTelemetry resource rather than on the gauge:
`buildResourceAttributes` in `remediation-orchestrator/sdk/telemetry/telemetry.go` sets
`k8s.pod.name` from `HOSTNAME`, and the collector's k8sattributes processor
matches on it. The metrics module adds only `datacenter_name` and `tenant` to
gauge attributes. If your pipeline labels pod identity differently, substitute
that label on both sides of the `on (...)`.

`NewTimestampedIntGauge` names the companion `<gauge>_last_updated_timestamp`
and declares unit `s`. Exporters may append `_seconds` when translating units.
Remediation Orchestrator supports both an in-process Prometheus reader and an OTLP exporter;
the final name and resource labels depend on the collection pipeline. Run the
bare and suffixed names in Grafana Explore and use the populated series in both
the joins and the freshness alert. An absent right-hand series makes `and`
drop every matching gauge series.

`tenant` is carried through the join and the grouping, and every query below
selects on it, because `datacenter_name` does not identify a tenant. From
`metrics.go`:

> `datacenter_name` carries the tenant's configured datacenter, which is not
> the tenant's identity and is not unique across tenants, so `tenant` is
> emitted alongside it rather than replacing it.

Two tenants may share a datacenter name. Grouping on `datacenter_name` alone
can select one pod and then combine both tenants' gauge values on that pod.
Keep `tenant` in every selector, join, and grouping shown below. `$tenant` is
a required dashboard variable alongside `$datacenter`.

#### Stacked bar, one bar per test

Each bar totals the eligible node count for that test.

```promql
sum by (bucket) (
  maestro_sniff_freshness_nodes{datacenter_name="$datacenter", tenant="$tenant", test="$test"}
    and on (k8s_pod_name, datacenter_name, tenant)
    topk by (datacenter_name, tenant) (
      1,
      maestro_sniff_freshness_nodes_last_updated_timestamp{datacenter_name="$datacenter", tenant="$tenant"}
    )
)
```

#### Nodes without a fresh pass, per test

The coverage-and-health view: every node we cannot currently vouch for. It
includes `fresh_fail`, so a node that fails every run — which cycles
`fresh_fail` -> `due` -> `fresh_fail` — stays visible here on every tick.

```promql
sum by (test) (
  maestro_sniff_freshness_nodes{datacenter_name="$datacenter", tenant="$tenant", bucket!="fresh_pass"}
    and on (k8s_pod_name, datacenter_name, tenant)
    topk by (datacenter_name, tenant) (
      1,
      maestro_sniff_freshness_nodes_last_updated_timestamp{datacenter_name="$datacenter", tenant="$tenant"}
    )
)
```

#### Nodes the dispatcher wants to run, per test

The queue-pressure view: exactly the dispatcher's due set, `due + overdue`. It
excludes `queued` (already in flight) and both fresh verdicts. Use this to read backlog; use the query above to read
coverage. They answer different questions and will legitimately disagree.

```promql
sum by (test) (
  maestro_sniff_freshness_nodes{datacenter_name="$datacenter", tenant="$tenant", bucket=~"due|overdue"}
    and on (k8s_pod_name, datacenter_name, tenant)
    topk by (datacenter_name, tenant) (
      1,
      maestro_sniff_freshness_nodes_last_updated_timestamp{datacenter_name="$datacenter", tenant="$tenant"}
    )
)
```

#### Attempts that produced no verdict

```
maestro_sniff_aborted_attempts_total{test, reason}
```

A counter, incremented by the validator when an attempt ends without a verdict.
`reason` carries the validator's own `failed_test` category: `ineligible` when the
node left the eligible set while its job was pending, and `config`,
`sbatch_submit` or `sacct_state` for the rest. `xid79` is deliberately absent --
it is node-attributable and records a real `FAILED` verdict.

This is not a census and must not be read as one. The counter cannot fire when the
validator itself dies, so an operator cancellation or a phase-level orchestration
error increments nothing. It answers which failure modes the validators are
hitting; the backlog above answers how much coverage is being lost. The two do not
reconcile, and are not meant to.

```promql
sum by (test, reason) (
  increase(
    maestro_sniff_aborted_attempts_total{datacenter_name="$datacenter", tenant="$tenant"}[$__rate_interval]
  )
)
```

#### Coverage snapshot writes that failed

```
maestro_sniff_coverage_write_failures_total{test}
```

A counter, incremented by the dispatcher when a tick's call to
`record_sniff_coverage` or `record_sniff_tick_summary` returns an error. `test`
is the sniff variant whose rows were being written, or `tick` for the summary
event. The write is observability for the node-level coverage view, so a failure
is logged and counted and the tick carries on launching; this counter is the only
signal that the snapshot behind that view has stopped moving. Alert on any
increase over an hour.

```promql
sum by (test) (
  increase(
    maestro_sniff_coverage_write_failures_total{datacenter_name="$datacenter", tenant="$tenant"}[$__rate_interval]
  )
)
```

**No freshest-pod narrowing for either counter.** The gauge queries above wrap themselves in
`and on (k8s_pod_name, datacenter_name, tenant) topk(...)` because the exporter
retains and re-emits its LastValue per pod. A counter is the opposite case:
`increase()` handles resets per series and the values want summing across pods, so
the narrowing would silently drop most of the increments.

#### Required companion alert

`set_int_gauge` also emits
`maestro_sniff_freshness_nodes_last_updated_timestamp`.

The exporter retains and re-emits the last recorded value indefinitely, so a
dispatcher that has stopped ticking leaves the last good numbers frozen on the
panel and the fleet looks healthy while nothing is being tested. No expression
over `maestro_sniff_freshness_nodes` alone can detect that.

The comparison must be made against the newest timestamp across pods. Evaluated
per series it would fire continuously: once every replica has run a tick, all
but the most recent hold a stale timestamp forever, and a permanently firing
alert gets muted — which is the same as not having one.

```promql
time() - max by (datacenter_name, tenant) (
  maestro_sniff_freshness_nodes_last_updated_timestamp
) > 1800
```

Grouped by tenant as well, so one tenant's live dispatcher cannot mask
another's that has stopped.

Provision this companion alert in your monitoring system and verify that it
fires when the newest snapshot becomes stale. Treat it as a dashboard
prerequisite: without it, retained gauge values can hide a stopped dispatcher.
Configure separate missing-series detection if the timestamp itself disappears.

---

## Establishing Timing Baselines

Measure completed and failed runs separately in your deployment. Timeouts can
make failed runs much longer than successful runs. Hardware, network topology,
and test parameters affect duration, so calibrate dashboard thresholds against
your own observations. The example thresholds below are operator choices,
not guarantees about test duration.

---

## Common Grafana Queries

> **Important**: Use `rate()` function with appropriate time windows to calculate average durations over time. The division must occur **outside** the `sum()` aggregations to properly combine metrics from multiple Remediation Orchestrator instances.

### Understanding Aggregation and Weighted Averages

**When aggregating across datacenters** (e.g., removing `by (datacenter_name)`), the queries calculate a **weighted average by test volume**, NOT a simple arithmetic mean of per-datacenter averages.

**Example:**
- If example-dc-a runs 100 tests averaging 5 hours
- And example-dc-b runs 5 tests averaging 30 minutes
- The overall average will be ~4.9 hours (heavily weighted toward example-dc-a)

This is the **correct behavior** - it represents the real-world experience weighted by actual usage. If one datacenter handles 80% of tests, it should dominate the overall average.

**To verify test distribution**, use:
```promql
sum by (datacenter_name) (
  increase(maestro_screen_test_total_duration_seconds_count{status="completed"}[6h])
)
```

**Grafana Dashboard Recommendations:**
- **Stat panels** (single value): Aggregate across all datacenters OR show per-datacenter values side-by-side
- **Time series panels**: Use `by (datacenter_name)` to compare trends across datacenters
- **Tooltip/Description**: Clearly label whether values are "weighted by test volume" or "per-datacenter"

### Mean Time for Single Node Screen Test (MTSNST)

**Average Duration (Completed Tests Only) - Recommended:**
```promql
sum by (datacenter_name) (
  rate(maestro_screen_test_phase_duration_seconds_sum{
    phase_name="SNST",
    status="completed"
  }[6h])
)
/
sum by (datacenter_name) (
  rate(maestro_screen_test_phase_duration_seconds_count{
    phase_name="SNST",
    status="completed"
  }[6h])
)
```

**Average Duration (Including Failed Tests):**
```promql
sum by (datacenter_name, status) (
  rate(maestro_screen_test_phase_duration_seconds_sum{
    phase_name="SNST"
  }[6h])
)
/
sum by (datacenter_name, status) (
  rate(maestro_screen_test_phase_duration_seconds_count{
    phase_name="SNST"
  }[6h])
)
```

**Average Duration (By Datacenter):**
```promql
sum by (datacenter_name) (
  rate(maestro_screen_test_phase_duration_seconds_sum{
    phase_name="SNST",
    status="completed"
  }[6h])
)
/
sum by (datacenter_name) (
  rate(maestro_screen_test_phase_duration_seconds_count{
    phase_name="SNST",
    status="completed"
  }[6h])
)
```

**P90 Duration:**
```promql
histogram_quantile(0.90,
  sum by (le, datacenter_name) (
    rate(maestro_screen_test_phase_duration_seconds_bucket{
      phase_name="SNST",
      status="completed"
    }[6h])
  )
)
```

**P95 Duration:**
```promql
histogram_quantile(0.95,
  sum by (le, datacenter_name) (
    rate(maestro_screen_test_phase_duration_seconds_bucket{
      phase_name="SNST",
      status="completed"
    }[6h])
  )
)
```

**P100 Duration (Worst Case):**
```promql
histogram_quantile(1,
  sum by (le, datacenter_name) (
    rate(maestro_screen_test_phase_duration_seconds_bucket{
      phase_name="SNST",
      status="completed"
    }[6h])
  )
)
```

**Count of Tests Executed:**
```promql
sum by (datacenter_name, status) (
  increase(maestro_screen_test_phase_duration_seconds_count{
    phase_name="SNST"
  }[24h])
)
```

---

### Mean Time for Multi Node Screen Test (MTMNST)

**Average Duration (Completed Tests Only):**
```promql
sum by (datacenter_name) (
  rate(maestro_screen_test_phase_duration_seconds_sum{
    phase_name="MNST",
    status="completed"
  }[6h])
)
/
sum by (datacenter_name) (
  rate(maestro_screen_test_phase_duration_seconds_count{
    phase_name="MNST",
    status="completed"
  }[6h])
)
```

**Average Duration (By Datacenter):**
```promql
sum by (datacenter_name) (
  rate(maestro_screen_test_phase_duration_seconds_sum{
    phase_name="MNST",
    status="completed"
  }[6h])
)
/
sum by (datacenter_name) (
  rate(maestro_screen_test_phase_duration_seconds_count{
    phase_name="MNST",
    status="completed"
  }[6h])
)
```

**P90 Duration:**
```promql
histogram_quantile(0.90,
  sum by (le, datacenter_name) (
    rate(maestro_screen_test_phase_duration_seconds_bucket{
      phase_name="MNST",
      status="completed"
    }[6h])
  )
)
```

**P100 Duration (Worst Case):**
```promql
histogram_quantile(1,
  sum by (le, datacenter_name) (
    rate(maestro_screen_test_phase_duration_seconds_bucket{
      phase_name="MNST",
      status="completed"
    }[6h])
  )
)
```

---

### Other Phase Types

Production environments may have additional phase types. Query all available phase names:

**List All Phase Names:**
```promql
count by (phase_name) (maestro_screen_test_phase_duration_seconds_count)
```

**Common phase names observed in production:**
- `"SNST"` - Single Node Screen Test
- `"MNST"` - Multi Node Screen Test  
- `"Collection"` - Log/artifact collection phase
- `"Housekeeping"` - Cleanup phase
- `"Single Group"` - Single group validation

**Generic Query for Any Phase:**
```promql
sum by (datacenter_name) (
  rate(maestro_screen_test_phase_duration_seconds_sum{
    phase_name="<PHASE_NAME>",
    status="completed"
  }[6h])
)
/
sum by (datacenter_name) (
  rate(maestro_screen_test_phase_duration_seconds_count{
    phase_name="<PHASE_NAME>",
    status="completed"
  }[6h])
)
```

---

### Mean Time for Multi Rack Screen Test (MTMRST)

**Average Duration (By Datacenter):**
```promql
sum by (datacenter_name) (
  rate(maestro_screen_test_phase_duration_seconds_sum{
    phase_name="MRST",
    status="completed"
  }[6h])
)
/
sum by (datacenter_name) (
  rate(maestro_screen_test_phase_duration_seconds_count{
    phase_name="MRST",
    status="completed"
  }[6h])
)
```

**P90 Duration:**
```promql
histogram_quantile(0.90,
  sum by (le, datacenter_name) (
    rate(maestro_screen_test_phase_duration_seconds_bucket{
      phase_name="MRST",
      status="completed"
    }[6h])
  )
)
```

**P100 Duration (Worst Case):**
```promql
histogram_quantile(1,
  sum by (le, datacenter_name) (
    rate(maestro_screen_test_phase_duration_seconds_bucket{
      phase_name="MRST",
      status="completed"
    }[6h])
  )
)
```

---

### Mean Time for Workload Screen Test (MTWLST)

**Average Duration (By Datacenter):**
```promql
sum by (datacenter_name) (
  rate(maestro_screen_test_phase_duration_seconds_sum{
    phase_name="WLST",
    status="completed"
  }[6h])
)
/
sum by (datacenter_name) (
  rate(maestro_screen_test_phase_duration_seconds_count{
    phase_name="WLST",
    status="completed"
  }[6h])
)
```

**P90 Duration:**
```promql
histogram_quantile(0.90,
  sum by (le, datacenter_name) (
    rate(maestro_screen_test_phase_duration_seconds_bucket{
      phase_name="WLST",
      status="completed"
    }[6h])
  )
)
```

**P100 Duration (Worst Case):**
```promql
histogram_quantile(1,
  sum by (le, datacenter_name) (
    rate(maestro_screen_test_phase_duration_seconds_bucket{
      phase_name="WLST",
      status="completed"
    }[6h])
  )
)
```

---

### Total Screen Test Duration (All Phases Combined)

**Average Duration (By Datacenter):**
```promql
sum by (datacenter_name) (
  rate(maestro_screen_test_total_duration_seconds_sum{
    status="completed"
  }[6h])
)
/
sum by (datacenter_name) (
  rate(maestro_screen_test_total_duration_seconds_count{
    status="completed"
  }[6h])
)
```

**Average Duration (By Datacenter):**
```promql
sum by (datacenter_name) (
  rate(maestro_screen_test_total_duration_seconds_sum{
    status="completed"
  }[6h])
)
/
sum by (datacenter_name) (
  rate(maestro_screen_test_total_duration_seconds_count{
    status="completed"
  }[6h])
)
```

**P90 Duration:**
```promql
histogram_quantile(0.90,
  sum by (le, datacenter_name) (
    rate(maestro_screen_test_total_duration_seconds_bucket{
      status="completed"
    }[6h])
  )
)
```

**P100 Duration (Worst Case):**
```promql
histogram_quantile(1,
  sum by (le, datacenter_name) (
    rate(maestro_screen_test_total_duration_seconds_bucket{
      status="completed"
    }[6h])
  )
)
```

---

### Orchestration Count

**Total Orchestrations (By Status and Datacenter):**
```promql
sum by (datacenter_name, status) (
  increase(maestro_screen_test_orchestration_count[24h])
)
```

**Total Orchestrations (By Script and Entrypoint):**
```promql
sum by (script_name, entrypoint_name, status) (
  increase(maestro_screen_test_orchestration_count[24h])
)
```

---

### Node Locks Cleaned

**Total Node Locks Cleaned (By Datacenter):**
```promql
sum by (datacenter_name) (
  increase(maestro_screen_test_node_locks_cleaned_count[24h])
)
```

**Node Locks Cleaned Rate:**
```promql
sum by (datacenter_name) (
  rate(maestro_screen_test_node_locks_cleaned_count[6h])
)
```

---

### Store Operation Duration

**Average Store Operation Duration (By Operation and Status):**
```promql
sum by (operation, status, datacenter_name) (
  rate(maestro_screentest_store_duration_seconds_sum[6h])
)
/
sum by (operation, status, datacenter_name) (
  rate(maestro_screentest_store_duration_seconds_count[6h])
)
```

**P90 Store Operation Duration:**
```promql
histogram_quantile(0.90,
  sum by (le, operation, datacenter_name) (
    rate(maestro_screentest_store_duration_seconds_bucket{status="success"}[6h])
  )
)
```

### Store Operations Total

**Store Operation Count (By Status):**
```promql
sum by (operation, status, datacenter_name) (
  increase(maestro_screentest_store_operations_total[24h])
)
```

**Store Error Rate:**
```promql
sum by (datacenter_name) (
  rate(maestro_screentest_store_operations_total{status="error"}[6h])
)
/
sum by (datacenter_name) (
  rate(maestro_screentest_store_operations_total{status="total"}[6h])
)
* 100
```

---

## Filtering by Script or Entrypoint

### Filter by Specific Script
```promql
sum by (datacenter_name) (
  rate(maestro_screen_test_phase_duration_seconds_sum{
    script_name="screen_test.star",
    phase_name="SNST",
    status="completed"
  }[6h])
)
/
sum by (datacenter_name) (
  rate(maestro_screen_test_phase_duration_seconds_count{
    script_name="screen_test.star",
    phase_name="SNST",
    status="completed"
  }[6h])
)
```

### Filter by Specific Entrypoint
```promql
sum by (datacenter_name) (
  rate(maestro_screen_test_phase_duration_seconds_sum{
    entrypoint_name="screen_test_single_node",
    status="completed"
  }[6h])
)
/
sum by (datacenter_name) (
  rate(maestro_screen_test_phase_duration_seconds_count{
    entrypoint_name="screen_test_single_node",
    status="completed"
  }[6h])
)
```

---

## Success Rate Queries

### Phase Success Rate (By Phase Type)
```promql
sum by (phase_name) (
  rate(maestro_screen_test_phase_duration_seconds_count{
    status="completed"
  }[24h])
)
/
sum by (phase_name) (
  rate(maestro_screen_test_phase_duration_seconds_count[24h])
)
* 100
```

### Phase Success Rate (By Datacenter)
```promql
sum by (datacenter_name, phase_name) (
  rate(maestro_screen_test_phase_duration_seconds_count{
    status="completed"
  }[24h])
)
/
sum by (datacenter_name, phase_name) (
  rate(maestro_screen_test_phase_duration_seconds_count[24h])
)
* 100
```

### Overall Workflow Success Rate
```promql
sum(
  rate(maestro_screen_test_total_duration_seconds_count{
    status="completed"
  }[24h])
)
/
sum(
  rate(maestro_screen_test_total_duration_seconds_count[24h])
)
* 100
```

---

## Dashboard Panel Examples

### Time Series Panel: Phase Duration Over Time
- **Visualization**: Time series
- **Query**: 
  ```promql
  sum by (phase_name, datacenter_name) (
    rate(maestro_screen_test_phase_duration_seconds_sum{
      status="completed"
    }[6h])
  )
  /
  sum by (phase_name, datacenter_name) (
    rate(maestro_screen_test_phase_duration_seconds_count{
      status="completed"
    }[6h])
  )
  ```
- **Legend**: `{{phase_name}} - {{datacenter_name}}`
- **Unit**: Seconds (s)
- **Axes**: Left Y-axis = Duration (seconds)

### Stat Panel: Current Average SNST Duration
- **Visualization**: Stat
- **Query**: 
  ```promql
  sum(
    rate(maestro_screen_test_phase_duration_seconds_sum{
      phase_name="SNST",
      status="completed"
    }[1h])
  )
  /
  sum(
    rate(maestro_screen_test_phase_duration_seconds_count{
      phase_name="SNST",
      status="completed"
    }[1h])
  )
  ```
- **Unit**: Seconds (s) or Duration (hh:mm:ss)
- **Thresholds**: Green < 7200 (2h), Yellow 7200-10800 (2-3h), Red > 10800 (3h)

### Stat Panel: Tests Executed (Last 24h)
- **Visualization**: Stat
- **Query**:
  ```promql
  sum(
    increase(maestro_screen_test_phase_duration_seconds_count{
      phase_name="SNST"
    }[24h])
  )
  ```
- **Unit**: None (count)
- **Description**: Total number of SNST tests run in the last 24 hours

### Heatmap Panel: Duration Distribution
- **Visualization**: Heatmap
- **Query**: 
  ```promql
  sum by (le) (
    rate(maestro_screen_test_phase_duration_seconds_bucket{
      phase_name="SNST",
      status="completed"
    }[6h])
  )
  ```
- **Format**: Heatmap
- **Description**: Shows distribution of test durations across histogram buckets

---

## Troubleshooting

### Query Returns "NaN"
**Cause**: No data in the specified time window (e.g., `[1h]` but no tests ran in the last hour).

**Solutions**:
- Increase time window: `[1h]` → `[6h]` → `[24h]`
- Verify tests are actually running: `count(maestro_screen_test_phase_duration_seconds_count{phase_name="SNST"})`
- Check if Prometheus is scraping Remediation Orchestrator: Look for recent timestamps on raw metrics

### Query Returns Very High Values (15+ hours)
**Cause**: You may be querying failed tests, which often timeout after extended periods.

**Solution**: Filter to completed tests only:
```promql
status="completed"
```

### No Data for Specific Datacenter
**Cause**: 
- No tests ran in that datacenter during the time window
- The Remediation Orchestrator instance may be down
- Prometheus may not be scraping that instance

**Solution**:
- Check Remediation Orchestrator health in that datacenter
- Verify Prometheus targets are up
- Verify that the selected Prometheus-compatible data source includes the intended datacenters

<a id="metrics-disappeared-after-maestro-restart"></a>

### Metrics Disappeared After Remediation Orchestrator Restart
**Cause**: OpenTelemetry metrics are cumulative counters that reset to 0 on restart. Historical data is safe in Prometheus, but `rate()` needs at least 2 data points.

**Solution**: Wait 30-60 seconds after restart for Prometheus to scrape new data points. Use longer time windows (`[6h]` or `[2d]`) to avoid gaps.

### Aggregated Value Too Close to Single Datacenter
**Observation**: When removing `by (datacenter_name)` to aggregate across all datacenters, the result is almost identical to one datacenter (e.g., example-dc-a).

**Cause**: This is **expected behavior**. The query calculates a **weighted average by test volume**. If one datacenter runs 80-90% of all tests, it will dominate the aggregate.

**To verify test distribution**, run:
```promql
sum by (datacenter_name) (
  increase(maestro_screen_test_total_duration_seconds_count{status="completed"}[6h])
)
```

**Solution**: This is correct! If you want an unweighted average (simple mean of datacenter averages), you would need a recording rule or post-processing. For most use cases, the weighted average is more meaningful.

---

## Best Practices

### Time Windows
- **Real-time dashboards**: Use `[1h]` or `[6h]` for recent averages
- **Daily/weekly reports**: Use `[24h]` for stable averages
- **Alerting**: Use `[15m]` or `[30m]` for fast detection of issues
- **Low-frequency tests**: Use longer windows (`[24h]`) to avoid NaN values

### Aggregation Strategy
- **Multi-instance deployments**: Always use `sum() / sum()` pattern (NOT `avg(rate() / rate())`)
- **Identity scope**: The built-in duration metrics do not emit `cluster_id` or `tenant`. Datacenter grouping alone is not tenant isolation; use separate data sources or verified collector-provided tenant labels when datacenter names overlap
- **Per-datacenter comparison**: Include `datacenter_name` in `by` clause

### Filtering Best Practices
- Always filter by `status="completed"` for SLO metrics (exclude failed/timeout tests)
- Use separate panels for failed tests to track failure modes
- Filter by `script_name` or `entrypoint_name` to isolate specific test types

---

## Production Deployment Notes

### Prometheus Scrape Configuration
Remediation Orchestrator exposes metrics at the `/metrics` endpoint (default port 9090). Prometheus scrapes this endpoint every 15-30 seconds.

**Scrape config example**:
```yaml
scrape_configs:
  - job_name: 'maestro'
    scrape_interval: 15s
    static_configs:
      - targets: ['maestro.example.com:9090']
        labels:
          datacenter: 'example-dc-a'
```

### Multi-Datacenter Setup

Configure your monitoring backend to collect metrics from every intended
Remediation Orchestrator deployment. Use consistent datacenter labels and verify data-source
coverage before comparing or aggregating sites. Keep tenant identity separate
from datacenter identity where a metric carries a tenant label.

### Data Retention
- **Prometheus**: Typically 15-30 days
- **Long-term storage**: Consider exporting to Thanos, Cortex, or Mimir for extended retention

---

## Implementation Architecture

### Go Orchestrator Emission

`orchestrator_workflow_v3.go` records phase durations through
`ScreenTestMetrics.recordPhaseDuration` and total duration through
`recordTotalDuration`, both defined in `screentest_metrics.go`. These helpers
record `phase_name` (for phases), `script_name`, `entrypoint_name`,
`datacenter_name`, and `status`; they do not add a cluster or tenant label.
The metrics bundle uses the tenant's configured datacenter, which need not be
unique across tenants. Select a data source or collector-provided identity
label that provides the isolation your dashboard requires.

The orchestrator normalizes phase names using
`normalizeScreenTestPhaseName` in `screentest_orchestrator.go`:

| `phase_type` | Recorded `phase_name` |
| --- | --- |
| `individual` | `SNST` |
| `slurm_topology` | `MNST` |
| `single`, `fpt_random`, `regex` | The configured phase name |

The recording helper preserves the phase name it receives. Normalization
happens at the caller, so check the workflow path before assuming a custom
phase appears under `SNST` or `MNST`.

### Workflow-Defined Emission

Deployment-owned Starlark workflows can also record histograms
through the `metrics` module. Keep bucket boundaries consistent with the Go
instruments and choose stable phase names and script/entrypoint labels. For
example, a workflow may map a multi-rack test to `MRST` or a workload test to
`WLST`. Inspect your workflow's emission path to avoid counting the same phase
twice when it also runs through the Go orchestrator.

```python
metrics.record_histogram(
    "maestro_screen_test_phase_duration_seconds",
    float(validation_duration),
    attrs = {
        "phase_name": "MRST",
        "script_name": "screen_test.star",
        "entrypoint_name": "multi_rack_screen_test",
        "status": "completed" if validation_success else "failed",
    },
    boundaries = [60.0, 300.0, 600.0, 1800.0, 3600.0, 7200.0, 14400.0, 28800.0, 43200.0, 86400.0],
)
```

### Legacy Duration Gauge

Some workflow scripts retain `maestro_screentest_duration_seconds`, emitted
with `metrics.set_int_gauge`.
Its availability depends on those scripts; the current Go orchestrator does
not emit it. Keep it for dashboards that still depend on it, and use the
histograms above for duration distributions and quantiles.

---

## Dashboard Setup

### Screen Test Performance Metrics Dashboard

A unified dashboard with dropdown filters that lets users explore screen test performance across deployments and test types from a single view.

**Dropdown filters**:
- **Test type**: SNST, MNST, MRST, WLST (or All)
- **Datacenter**: Your configured datacenter values (for example, `example-dc-a` and `example-dc-b`)
- **Window Period**: Configurable rolling window (e.g., 30d)

**Per-datacenter panels** (each selected datacenter shows 3 panels):
- **Average Duration**: Stat panel showing mean duration of completed tests
- **Duration Trend**: Time series showing how duration changes over time
- **P100 Duration**: Stat panel showing worst-case (maximum) duration — useful for identifying outlier runs

### SLO Dashboards

Create an SLO dashboard for each scope you monitor. The following example
uses a 12-hour duration threshold; adapt the target to your service contract.

#### SLI Definition

The SLI (Service Level Indicator) computes the sum of P100 (worst-case) durations across all screen test phases (SNST, MNST, Single Group, MRST, WLST) using a 24-hour rolling window:
- **Good (SLI = 1)**: Sum of P100 durations < 12 hours (43,200 seconds)
- **Breach (SLI = 0)**: Sum of P100 durations >= 12 hours
- **No data (SLI = 1)**: When no tests ran in the window, the SLI defaults to good — we should not be alerted when no tests executed

#### SLO Target

- **Target**: 95% over a 30-day window
- **Error budget**: ~1.5 days of allowed breaches per 30-day period

#### Dashboard Panels

Each SLO dashboard shows:
- **SLI**: Time series of the SLI value (1 = good, 0 = breach) over the window
- **30d SLI**: Stat panel showing the SLI percentage over the last 30 days
- **Error Budget Trend**: Time series of remaining error budget percentage
- **30d Remaining Error Budget**: Stat panel showing current remaining budget
- **Error Budget Burn Rate**: Time series of how fast the error budget is being consumed
- **Current Burn Rate**: Stat panel for the current burn rate value
- **Critical/Warning alert status**: Visual indicators for alert states

#### Example SLI Query (Synthetic Datacenter)

```promql
(
  (
    (
      sum(
        histogram_quantile(1,
          sum by (le, phase_name) (
            rate(maestro_screen_test_phase_duration_seconds_bucket{
              datacenter_name=~"example-dc-a",
              phase_name=~"SNST|MNST|Single Group|MRST|WLST",
              status="completed"
            }[1d])
          )
        )
      ) < +Inf
    ) < bool 43200
  ) or vector(1)
)
```

This query:
1. Computes P100 (`histogram_quantile(1, ...)`) per phase over a 1-day window
2. Sums across all phase types to get total worst-case duration
3. Filters out `+Inf` results (incomplete histogram data)
4. Returns 1 (good) if the sum is under 43,200 seconds (12 hours), 0 (breach) otherwise
5. Falls back to `vector(1)` when no data exists (no-data-is-good policy)

### Node-Level Metrics for SNST
**TODO**: Add `node_name` label to phase duration metrics for Single Node Screen Tests (SNST).
- Rationale: SNST is 1:1 with a single node, enabling per-node analysis
- Use case: "How long does node-01 typically take? Are specific nodes consistently slow?"
- Implementation considerations:
  - Only emit `node_name` for SNST phases (to control cardinality)
  - Extract node identifier from orchestrator context
  - Validate cardinality impact in production (could be 1000s of nodes)
  - Consider using high-cardinality labels only in exemplars
- This label is not currently emitted; adding it requires a separate implementation and cardinality review

---

## Notes

- **Phase Names**: Production uses abbreviated format (`"SNST"`, `"MNST"`, `"MRST"`, `"WLST"`) not full names. Query `count by (phase_name) (maestro_screen_test_phase_duration_seconds_count)` to see all available phase names in your environment.
- **Custom Phases**: Phase names are captured as-is from Starlark scripts. Different datacenters may use different naming conventions.
- **Rate Intervals**: 
  - Use fixed intervals like `[6h]` or `[24h]` for consistent results
  - Alternatively use `$__rate_interval` in Grafana for automatic interval calculation
  - Longer intervals provide more stable averages but less sensitivity to recent changes
- **Aggregation**: The division operator `/` must be **outside** the `sum()` functions to properly aggregate across multiple Remediation Orchestrator instances
- **Status Filtering**: Always consider filtering by `status="completed"` for SLO metrics, and create separate panels for `status="failed"` analysis
- **Datacenter Comparison**: Use `by (datacenter_name)` to compare performance across your deployments
- **Validation**: Check queries against your deployed metric labels and exporter naming before using them for alerts.
