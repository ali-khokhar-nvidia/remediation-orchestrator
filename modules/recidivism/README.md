# Recidivism Module

The Recidivism module detects the nodes that repeatedly enter breakfix.

## Features

- Starlark function `recidivism.is_recidivist()` returns if the node is a recidivist
- Module function `GetRecidivists()` returns all recidivists in the cluster with the given configuration

## Configuration
```toml
[modules.recidivism]
# Time window for recidivism detection. Default 48h.
time_window = "72h"

# Number of failures a node entered Breakfix in the time window to be checked for recidivism. Default 3.
repeat_failures = 3

# Optional settings

# Stable ID field in the history event tags to use to identify the hardware.
# A hardware may change its serial number under the hood, while we are still assigning the same hostname to it. Use this field to select a different field to identify the hardware.
# In OCI, stable_id_field="serail". Default value is empty, which will use the hostname as stable_id.
stable_id_field = ""

# Number of failures per node per triage class. If a node meets this threshold for the same class failure, it will be checked for recidivism. 
same_class_failure_threshold = 2

# List of classes that are excluded from recidivism.
excluded_classes = ["user_application", "gpu_temp_history"]
```

Examples:

1. A node will be flagged as a recidivist if it enters Breakfix three times within a 72-hour period.
```
[modules.recidivism]
time_window = "72h"
repeat_failures = 3
```

2. A node will be flagged as a recidivist if it enters Breakfix for a second time due to the same failure within a 48-hour period.
```
[modules.recidivism]
time_window = "48h"
repeat_failures = 3
same_class_failure_threshold = 2
excluded_classes = ["user_application", "gpu_temp_history"]
```

## Starlark Integration
```python

recidivist_status = recidivism.is_recidivist("gpu-h100-001")

# Resolve the stable ID from Node Registry or history.
recidivist_status = recidivism.is_recidivist("gpu-h100-001", stable_id_field="serial")

# Use a stable ID supplied by the caller.
recidivist_status = recidivism.is_recidivist(
    "gpu-h100-001",
    stable_id_field="gpuset_id_hash",
    stable_id="f29bd32e",
)

recidivist_status = recidivism.is_recidivist(
    "gpu-h100-001"
    cluster_id="192.0.2.10",
    triage_class="gpu",
)
```

## Metrics
`maestro_recidivous_host_detected_total` counter increments when a node is detected as a recidivist by `recidivism.is_recidivist`.

`maestro_recidivious_host_failures` is reported by `insights` module by calling `GetRecidivists` in a schedule workflow.
