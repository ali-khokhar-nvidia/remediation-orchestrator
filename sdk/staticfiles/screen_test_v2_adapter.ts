// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

import type { V2Group, V2Overview } from './screen_test_v2_types'

export type StoredVerdict = {
    status: 'danger' | 'unknown'
    text: string
}

export type StoredHeaderFacts = {
    passed: number
    total: number
    sourceCount: number
    // Null when no group recorded a hostname, so the page never claims 0.
    nodeCount: number | null
    // True when some group or source recorded no membership, or a phase of a
    // finished execution recorded no groups, so nodeCount is a floor.
    partialNodes: boolean
    schemas: string[]
    verdict: StoredVerdict
}

function participants(groups: V2Group[]): {
    hosts: string[]
    partial: boolean
} {
    return {
        hosts: [
            ...new Set(
                groups.flatMap((group) => {
                    return group.hostnames
                })
            ),
        ],
        partial: groups.some((group) => {
            return !group.hostnames.length
        }),
    }
}

export function storedHeaderFacts(overview: V2Overview): StoredHeaderFacts {
    let passed = 0
    let total = 0
    let attention = false
    for (const source of overview.sources) {
        passed += source.passed_tests
        total += source.total_tests
        attention ||=
            !source.overall_passed || source.flagged_results.length > 0
    }
    const members = participants(
        overview.phases.flatMap((phase) => {
            return phase.groups
        })
    )
    const schemas = new Set(
        overview.sources.map((source) => {
            return source.schema_version
        })
    )
    const pending = ['NOT_STARTED', 'RUNNING'].includes(overview.status)
    return {
        passed,
        total,
        sourceCount: overview.sources.length,
        nodeCount: members.hosts.length || null,
        partialNodes:
            members.partial ||
            overview.sources.some((source) => {
                return source.group_key === null
            }) ||
            (!pending &&
                overview.phases.some((phase) => {
                    return phase.groups.length === 0
                })),
        schemas: [...schemas].sort(),
        verdict: storedVerdict(overview.sources.length, attention),
    }
}

// Stored statuses can show a failure but never prove that every result passed,
// so without stored attention the verdict stays unknown.
function storedVerdict(sourceCount: number, attention: boolean): StoredVerdict {
    if (sourceCount === 0)
        return { status: 'unknown', text: 'NO RESULTS RECORDED' }
    if (attention) return { status: 'danger', text: 'NEEDS ATTENTION (STORED)' }
    return { status: 'unknown', text: 'RESULTS NOT LOADED' }
}
