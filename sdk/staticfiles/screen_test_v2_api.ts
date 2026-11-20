// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

import type { ReportBootstrap, V2Overview } from './screen_test_v2_types'

// window.maestro.fetch carries the tenant header that a raw fetch drops. A
// failed read throws the server's plain-text message.
async function readReportJSON<T>(
    path: string,
    signal: AbortSignal
): Promise<T> {
    const response = await window.maestro.fetch(path, { signal })
    if (response.ok) {
        const body: T = await response.json()
        return body
    }
    const plainText =
        response.headers.get('Content-Type')?.startsWith('text/plain') ?? false
    const message = plainText ? (await response.text()).trim() : ''
    throw new Error(message || `Report request failed (${response.status}).`)
}

export function readOverview(
    boot: ReportBootstrap,
    signal: AbortSignal
): Promise<V2Overview> {
    return readReportJSON(
        `/api/v1/screen-test/runs/${encodeURIComponent(boot.workflow_id)}/report-overview?run_id=${encodeURIComponent(boot.run_id)}`,
        signal
    )
}
