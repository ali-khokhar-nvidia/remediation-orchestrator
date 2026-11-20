// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

/**
 * Merges repo-local custom element tags (defined under ui/webcomponents/)
 * into React's JSX.IntrinsicElements.
 *
 * Vendor (NVE) custom elements are declared in nve-jsx-intrinsics.d.ts; this file
 * covers elements authored in-repo. TypeScript declaration-merges both.
 */
import type { DetailedHTMLProps, HTMLAttributes } from 'react'

export type TimeRangeChangeDetail = {
    type: 'quick' | 'custom'
    value: string | null
    from: string
    to: string
}

type TimeRangePickerAttributes = DetailedHTMLProps<
    HTMLAttributes<HTMLElement> & {
        'quick-filters'?: string
        value?: string
        from?: string
        to?: string
        onchange?: (event: CustomEvent<TimeRangeChangeDetail>) => void
    },
    HTMLElement
>

type TemporalStatusTagAttributes = DetailedHTMLProps<
    HTMLAttributes<HTMLElement> & { status?: string },
    HTMLElement
>

type TimeRendererAttributes = DetailedHTMLProps<
    HTMLAttributes<HTMLElement> & { timestamp?: string },
    HTMLElement
>

declare module 'react' {
    namespace JSX {
        interface IntrinsicElements {
            'time-range-picker': TimeRangePickerAttributes
            'maestro-temporal-status-tag': TemporalStatusTagAttributes
            'time-renderer': TimeRendererAttributes
        }
    }
}

export {}
