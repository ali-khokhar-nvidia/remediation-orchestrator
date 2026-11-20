// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Types the report's modules share. Response types list only the fields the
// page reads. The browser tests against the real server catch drift.

export type ReportBootstrap = { workflow_id: string; run_id: string }

export type V2Group = { hostnames: string[] }

export type V2Source = {
    schema_version: string
    overall_passed: boolean
    // Stored effective counts, subtests included as the writer counts them.
    total_tests: number
    passed_tests: number
    // Null when the source's node group is unknown, so its hosts are missing.
    group_key: string | null
    // Only the count is read here.
    flagged_results: unknown[]
}

export type V2Overview = {
    workflow_id: string
    run_id: string
    status: string
    started_at: string | null
    warnings: string[]
    phases: { groups: V2Group[] }[]
    sources: V2Source[]
    // Only the count is read here.
    artifacts: unknown[]
}
