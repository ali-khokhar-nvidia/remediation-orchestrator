/**
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: Apache-2.0
 */

import type { CSSProperties, ReactNode } from 'react'

/** A labeled group of StarlarkParam rows, such as Parameters or Returns. */
export type StarlarkParamsProps = {
    label: string
    children?: ReactNode
}

const groupStyle: CSSProperties = {
    display: 'flex',
    flexWrap: 'wrap',
    gap: '0.5rem 0.75rem',
}

const labelStyle: CSSProperties = {
    flex: '0 0 6.5rem',
    fontSize: '0.78rem',
    fontWeight: 700,
    letterSpacing: '0.04em',
    textTransform: 'uppercase',
    opacity: 0.7,
}

const bodyStyle: CSSProperties = {
    flex: '1 1 18rem',
    minWidth: 0,
    display: 'flex',
    flexDirection: 'column',
    gap: '0.4rem',
}

export function StarlarkParams({ label, children }: StarlarkParamsProps) {
    return (
        <div style={groupStyle}>
            <div style={labelStyle}>{label}</div>
            <div style={bodyStyle}>{children}</div>
        </div>
    )
}
