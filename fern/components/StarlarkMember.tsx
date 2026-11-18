/**
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: Apache-2.0
 */

import type { CSSProperties, ReactNode } from 'react'

/**
 * One member of the generated Starlark reference: a signature line with a copy
 * button and an optional type badge, then the description and any
 * StarlarkParams groups as children.
 *
 * Styles are inline so the component does not depend on a site stylesheet; the
 * translucent grays read on both light and dark themes. The reference generator
 * writes these tags. Do not import React here; Fern's build uses the automatic
 * JSX runtime.
 */
export type StarlarkMemberProps = {
    signature: string
    type?: string
    children?: ReactNode
}

const memberStyle: CSSProperties = {
    display: 'flex',
    flexDirection: 'column',
    gap: '0.7rem',
    padding: '0.25rem 0 1.1rem',
    borderTop: '1px solid rgba(128, 128, 128, 0.25)',
}

const signatureStyle: CSSProperties = {
    display: 'flex',
    flexWrap: 'wrap',
    gap: '0.5rem',
    alignItems: 'center',
    fontWeight: 700,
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
    fontWeight: 500,
    lineHeight: 1.4,
    overflowWrap: 'anywhere',
}

const copyStyle: CSSProperties = {
    flex: '0 0 auto',
    padding: '0.05rem 0.45rem',
    border: '1px solid rgba(128, 128, 128, 0.35)',
    borderRadius: '4px',
    background: 'transparent',
    color: 'inherit',
    fontSize: '0.7rem',
    cursor: 'pointer',
}

const descriptionStyle: CSSProperties = {
    fontSize: '0.95rem',
    lineHeight: 1.55,
}

export function StarlarkMember({
    signature,
    type,
    children,
}: StarlarkMemberProps) {
    return (
        <div className="starlark-member" style={memberStyle}>
            <div className="starlark-signature" style={signatureStyle}>
                <code style={codeStyle}>{signature}</code>
                {type ? <span style={badgeStyle}>{type}</span> : null}
                <button
                    type="button"
                    style={copyStyle}
                    title={`Copy ${signature}`}
                    aria-label={`Copy ${signature}`}
                    onClick={function copySignature() {
                        return navigator.clipboard.writeText(signature)
                    }}
                >
                    Copy
                </button>
            </div>
            <div style={descriptionStyle}>{children}</div>
        </div>
    )
}
