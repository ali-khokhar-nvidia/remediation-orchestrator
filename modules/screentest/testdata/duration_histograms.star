# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

# Duration buckets are an instrumentation contract, not benchmark baselines.
def record_durations(phase_seconds, total_seconds):
    metrics.record_histogram(
        "maestro_screen_test_phase_duration_seconds",
        phase_seconds,
        boundaries = [60.0, 300.0, 600.0, 1800.0, 3600.0, 7200.0, 14400.0, 28800.0, 43200.0, 86400.0],
    )
    metrics.record_histogram(
        "maestro_screen_test_total_duration_seconds",
        total_seconds,
        boundaries = [300.0, 600.0, 1800.0, 3600.0, 7200.0, 14400.0, 28800.0, 43200.0, 86400.0, 172800.0],
    )
