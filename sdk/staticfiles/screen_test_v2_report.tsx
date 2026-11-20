// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

import { StrictMode, useEffect, useState } from 'react'
import type { ReactNode } from 'react'
import { createPortal } from 'react-dom'
import { createRoot } from 'react-dom/client'
import { useAbortableFetch } from './components/useAbortableFetch'
import { announceContentLoaded } from './fragment_target_page'
import { storedHeaderFacts } from './screen_test_v2_adapter'
import type { StoredHeaderFacts, StoredVerdict } from './screen_test_v2_adapter'
import { readOverview } from './screen_test_v2_api'
import type { ReportBootstrap, V2Overview } from './screen_test_v2_types'

const SECTIONS = [
    { id: 'results', title: 'Results' },
    { id: 'artifacts', title: 'Artifacts' },
    { id: 'configuration', title: 'Workflow configuration' },
]

function requireElement(id: string): HTMLElement {
    const element = document.getElementById(id)
    if (!element) throw new Error(`Report template is missing #${id}.`)
    return element
}

function countLabel(count: number, noun: string): string {
    return `${count} ${window.maestro.pluralize(noun, count)}`
}

function nodesFact(facts: StoredHeaderFacts): { value: string; note?: string } {
    if (facts.nodeCount === null) return { value: 'Not recorded' }
    const label = countLabel(facts.nodeCount, 'unique node')
    if (facts.partialNodes)
        return {
            value: `At least ${label}`,
            note: 'Some membership was not recorded',
        }
    return { value: label, note: 'Recorded group membership' }
}

function SummaryFact({
    testId,
    label,
    value,
    note,
}: {
    testId: string
    label: string
    value: ReactNode
    note?: string
}) {
    return (
        <div nve-layout="column gap:xs" data-testid={testId}>
            <span nve-text="body sm medium muted">{label}</span>
            <strong nve-text="heading sm semibold">{value}</strong>
            {note && <span nve-text="body sm muted">{note}</span>}
        </div>
    )
}

function VerdictBadge({ verdict }: { verdict: StoredVerdict }) {
    return createPortal(
        <nve-badge
            data-testid="report-verdict"
            status={verdict.status}
            prominence="emphasis"
        >
            {verdict.text}
        </nve-badge>,
        requireElement('report-title-badges')
    )
}

function CopyLinkButton() {
    function copy(event: MouseEvent): void {
        if (!(event.currentTarget instanceof HTMLElement))
            throw new Error('Copy report link has no button.')
        void window.maestro.copyToClipboard(window.location.href, {
            tooltipTrigger: event.currentTarget,
        })
    }
    return createPortal(
        <nve-button size="sm" container="flat" onClick={copy}>
            Copy report link
        </nve-button>,
        requireElement('report-page-actions')
    )
}

// The tag reads its status once, so a new status remounts it. The tag has no
// NOT_STARTED, and PENDING is its not-yet-started status.
function WorkflowStatusTag({ status }: { status: string }) {
    return (
        <maestro-temporal-status-tag
            key={status}
            status={status === 'NOT_STARTED' ? 'PENDING' : status}
        ></maestro-temporal-status-tag>
    )
}

function StartTime({ startedAt }: { startedAt: string | null }) {
    if (!startedAt) return <>Not recorded</>
    return <time-renderer timestamp={startedAt}></time-renderer>
}

function Warnings({ warnings }: { warnings: string[] }) {
    return (
        <>
            {warnings.map((text, i) => {
                return (
                    <nve-alert
                        key={i}
                        status="warning"
                        data-testid="report-warning"
                    >
                        {text}
                    </nve-alert>
                )
            })}
        </>
    )
}

function ReportHeader({ overview }: { overview: V2Overview }) {
    const facts = storedHeaderFacts(overview)
    const resultsText = facts.sourceCount
        ? `${facts.passed} / ${facts.total} passed`
        : 'No results recorded'
    const nodeFact = nodesFact(facts)
    return (
        <>
            <VerdictBadge verdict={facts.verdict} />
            <CopyLinkButton />
            <nve-card data-testid="report-summary-card">
                <nve-card-content>
                    <div nve-layout="column gap:lg">
                        <span nve-text="code">
                            {overview.workflow_id} · {overview.run_id}
                        </span>
                        <div nve-layout="row gap:xl align:wrap">
                            <SummaryFact
                                testId="report-workflow-status"
                                label="Workflow status"
                                value={
                                    <WorkflowStatusTag
                                        status={overview.status}
                                    />
                                }
                                note="Execution status · separate from report verdict"
                            />
                            <SummaryFact
                                testId="report-summary-results"
                                label="Report summary"
                                value={resultsText}
                                note="Stored effective counts"
                            />
                            <SummaryFact
                                testId="report-summary-phases"
                                label="Phase results"
                                value={countLabel(
                                    overview.phases.length,
                                    'phase'
                                )}
                                note={countLabel(
                                    facts.sourceCount,
                                    'source result'
                                )}
                            />
                            <SummaryFact
                                testId="report-summary-nodes"
                                label="Participating nodes"
                                value={nodeFact.value}
                                note={nodeFact.note}
                            />
                            <SummaryFact
                                testId="report-summary-start"
                                label="Recorded start"
                                value={
                                    <StartTime
                                        startedAt={overview.started_at}
                                    />
                                }
                                note={`Schema ${facts.schemas.join(', ') || 'not recorded'}`}
                            />
                        </div>
                        <Warnings warnings={overview.warnings} />
                    </div>
                </nve-card-content>
            </nve-card>
        </>
    )
}

function ReportSections({ fileCount }: { fileCount: number }) {
    return (
        <>
            <nav
                aria-label="Report sections"
                nve-layout="row gap:sm align:wrap"
            >
                {SECTIONS.map(({ id, title }) => {
                    return (
                        <nve-button key={id} container="inline" size="sm">
                            <a href={`#${id}`}>
                                {title}
                                {id === 'artifacts' && ` ${fileCount}`}
                            </a>
                        </nve-button>
                    )
                })}
            </nav>
            {SECTIONS.map(({ id, title }) => {
                return (
                    <section key={id} id={id} aria-labelledby={`${id}-heading`}>
                        <h2 id={`${id}-heading`} nve-text="heading">
                            {title}
                        </h2>
                    </section>
                )
            })}
        </>
    )
}

type OverviewState =
    | { kind: 'loading' }
    | { kind: 'error'; message: string }
    | { kind: 'data'; overview: V2Overview }

function useOverview(boot: ReportBootstrap): {
    state: OverviewState
    retry: () => void
} {
    const [state, setState] = useState<OverviewState>({ kind: 'loading' })
    const [attempt, setAttempt] = useState(0)
    const { run, abort } = useAbortableFetch()
    useEffect(
        function fetchOverview() {
            run(
                function readExecutionOverview(signal) {
                    return readOverview(boot, signal)
                },
                {
                    onData: function onData(overview) {
                        setState({ kind: 'data', overview })
                    },
                    onError: function onError(message) {
                        setState({ kind: 'error', message })
                    },
                }
            )
            return abort
        },
        [boot, attempt, run, abort]
    )
    function retry(): void {
        setState({ kind: 'loading' })
        setAttempt(function nextAttempt(count) {
            return count + 1
        })
    }
    return { state, retry }
}

// fragment_target scrolls to the URL's section once the page reports that its
// content is in the document.
function useAnnounceWhenLoaded(loaded: boolean): void {
    useEffect(
        function announceLoaded() {
            if (loaded) announceContentLoaded(document.documentElement)
        },
        [loaded]
    )
}

function LoadingNotice() {
    return (
        <p role="status" nve-text="body">
            Loading report…
        </p>
    )
}

function OverviewError({
    message,
    onRetry,
}: {
    message: string
    onRetry: () => void
}) {
    return (
        <nve-alert status="danger" data-testid="report-error">
            Could not load the execution overview. {message}
            <nve-button
                slot="actions"
                size="sm"
                container="flat"
                onClick={onRetry}
            >
                Retry
            </nve-button>
        </nve-alert>
    )
}

function ReportContent({ overview }: { overview: V2Overview }) {
    // Source documents are listed with the run's artifacts.
    const fileCount = overview.sources.length + overview.artifacts.length
    return (
        <div nve-layout="column gap:lg">
            <ReportHeader overview={overview} />
            <ReportSections fileCount={fileCount} />
        </div>
    )
}

function ReportPage({ boot }: { boot: ReportBootstrap }) {
    const { state, retry } = useOverview(boot)
    useAnnounceWhenLoaded(state.kind === 'data')
    if (state.kind === 'loading') return <LoadingNotice />
    if (state.kind === 'error')
        return <OverviewError message={state.message} onRetry={retry} />
    return <ReportContent overview={state.overview} />
}

const bootstrap = requireElement('screen-test-report-bootstrap').textContent
if (!bootstrap) throw new Error('Report bootstrap is empty.')
createRoot(requireElement('screen-test-report-root')).render(
    <StrictMode>
        <ReportPage boot={JSON.parse(bootstrap) as ReportBootstrap} />
    </StrictMode>
)
