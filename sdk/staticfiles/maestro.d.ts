// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

import type { DisplayModal } from '../../ui/webcomponents/modal_types'

/**
 * Ambient type for window.maestro, assigned at runtime by
 * maestro_global (ui/webcomponents/maestro_global.ts).
 *
 * Only the subset used by staticfiles scripts is declared here.
 * The canonical definition lives in maestro_global.ts.
 */
declare global {
    interface Window {
        /**
         * User capabilities resolved server-side from the session's RBAC role.
         * Keyed by scope string (e.g. "script:admin"). Set once on full page load.
         */
        maestroCaps: Record<string, boolean>
        maestro: {
            displayNotification: (options: {
                title: string
                description?: string
                link?: { text: string; href: string }
                type?: 'success' | 'warning' | 'error' | 'info'
            }) => void
            displayError: (options: { title: string; error?: Error }) => void
            displayModal: DisplayModal
            copyToClipboard: (
                text: string,
                options: {
                    tooltipTrigger: HTMLElement
                }
            ) => Promise<boolean>
            pluralize: (str: string, count: number) => string
            useSharedTooltip: (options: { id: string; style?: string }) => void
            useSharedDropdown: (options: { id: string }) => void
            refreshSharedTooltips: () => void
            refreshSharedDropdowns: () => void
            fetch: typeof fetch
            navigate: (url: string) => string
            escapeHtml: (value: string) => string
            platform: {
                isMac: boolean
                isWindows: boolean
                isLinux: boolean
            }
        }
    }
}
