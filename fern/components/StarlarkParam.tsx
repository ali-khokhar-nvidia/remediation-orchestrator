/**
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: Apache-2.0
 */

import type { CSSProperties, ReactNode } from 'react'

/** One parameter or return value: its name, type badge and description. */
export type StarlarkParamProps = {
    name: string
    type?: string
    optional?: boolean
    children?: ReactNode
}

const rowStyle: CSSProperties = {
    display: 'flex',
    flexWrap: 'wrap',
    alignItems: 'baseline',
    gap: '0.25rem 0.6rem',
    fontSize: '0.86rem',
    lineHeight: 1.45,
}

const nameStyle: CSSProperties = {
    display: 'flex',
    flexWrap: 'wrap',
    alignItems: 'center',
    gap: '0.35rem',
    minWidth: '6rem',
}

const codeStyle: CSSProperties = {
    background: 'transparent',
    border: 'none',
    padding: 0,
    whiteSpace: 'normal',
    wordBreak: 'break-word',
}

const badgeStyle: CSSProperties = {
    padding: '0.03rem 0.32rem',
    borderRadius: '4px',
    background: 'rgba(128, 128, 128, 0.15)',
    fontFamily: 'ui-monospace, SFMono-Regular, Menlo, monospace',
    fontSize: '0.78rem',
    lineHeight: 1.4,
    overflowWrap: 'anywhere',
}

const optionalStyle: CSSProperties = {
    ...badgeStyle,
    fontFamily: 'inherit',
    fontSize: '0.68rem',
}

const textStyle: CSSProperties = { flex: '1 1 14rem', minWidth: 0 }

export function StarlarkParam({
    name,
    type,
    optional,
    children,
}: StarlarkParamProps) {
    return (
        <div style={rowStyle}>
            <span style={nameStyle}>
                <code style={codeStyle}>
                    {name}
                    {optional ? '?' : ''}
                </code>
                {optional ? <span style={optionalStyle}>optional</span> : null}
            </span>
            {type ? <span style={badgeStyle}>{type}</span> : null}
            <span style={textStyle}>{children}</span>
        </div>
    )
}
