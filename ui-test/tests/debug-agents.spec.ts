// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

import {
    test,
    expect,
    takeScreenshot,
    withRole,
    withSiteAdmin,
} from '@/utils/fixtures'
import {
    expectPageHeader,
    expectTable,
    expectTableRow,
    expectRowAction,
    expectValidTimeRenderer,
} from '@/utils/assertions'

const TEST_AGENT_LABEL = 'test-diagnostic-agent'
const TEST_AGENT_ERROR_LABEL = 'test-error-agent'

test('Agent List Page shows both workflows', async ({ page }) => {
    await page.goto('/system/agents')
    await expectPageHeader(page)

    await expectTable(page)

    await test.step('successful workflow row', async () => {
        await expectTableRow(page, { hasText: TEST_AGENT_LABEL })
    })

    await test.step('error workflow row', async () => {
        await expectTableRow(page, { hasText: TEST_AGENT_ERROR_LABEL })
    })

    await test.step('site admin sees the inline Temporal action', async () => {
        await withSiteAdmin(page)
        await page.goto('/system/agents')
        const row = await expectTableRow(page, {
            hasText: TEST_AGENT_LABEL,
            ignoreStep: true,
        })
        await expectRowAction(row, { action: 'Open in Temporal' })
    })

    await test.step('clicking navigates to detail', async () => {
        await page.goto('/system/agents')
        const row = await expectTableRow(page, {
            hasText: TEST_AGENT_LABEL,
            ignoreStep: true,
        })
        await row.getByRole('link').first().click()
        await expect(page).toHaveURL(/\/system\/agents\//)
    })
})

test('Agent Detail Page - successful workflow', async ({ page, testData }) => {
    // Navigate directly to detail page (click navigation tested above)
    await page.goto('/system/agents')
    const row = await expectTableRow(page, {
        hasText: TEST_AGENT_LABEL,
        ignoreStep: true,
    })
    const detailHref = await row.getByRole('link').first().getAttribute('href')
    expect(detailHref).not.toBeNull()
    await page.goto(detailHref!)

    await expect(
        page.getByRole('heading', { name: 'Agent Workflow' })
    ).toBeVisible()

    const sidebar = page.locator('.agent-detail-sidebar')
    const conversationCard = page.locator('.agent-detail-conversation nve-card')

    await test.step('usage matches the workflow query result', async () => {
        const usage = sidebar.getByRole('definition')
        for (const [label, key] of [
            ['Last model', 'AGENT_MODEL'],
            ['Input tokens', 'AGENT_INPUT_TOKENS'],
            ['Output tokens', 'AGENT_OUTPUT_TOKENS'],
        ]) {
            const expected = testData[key]
            if (!expected)
                throw new Error(`Missing workflow result fixture: ${key}`)
            await expect(
                sidebar
                    .getByText(label, { exact: true })
                    .locator('..')
                    .getByRole('definition')
            ).toHaveText(expected)
        }
        await expect(usage).toHaveCount(3)
    })

    await test.step('agent label and status', async () => {
        await expect
            .soft(page.locator('nve-badge', { hasText: TEST_AGENT_LABEL }))
            .toBeVisible()
        await expect
            .soft(page.locator('maestro-temporal-status-tag'))
            .toBeVisible()
    })

    await test.step('workflow completion alert with choice', async () => {
        const alert = page.locator('nve-alert-group[status="success"]')
        await expect.soft(alert).toBeVisible()
        await expect
            .soft(alert.locator('maestro-agent-choice[choice="OK"]'))
            .toBeVisible()
    })

    await test.step('available choices card', async () => {
        const choicesCard = sidebar.locator('nve-card', {
            has: page.getByRole('heading', { name: 'Available Choices' }),
        })
        await expect.soft(choicesCard).toBeVisible()
        await expect
            .soft(choicesCard.locator('maestro-agent-choice[choice="OK"]'))
            .toBeVisible()
        await expect
            .soft(choicesCard.locator('maestro-agent-choice[choice="ERROR"]'))
            .toBeVisible()
        await expect
            .soft(choicesCard.locator('maestro-agent-choice[choice="RETRY"]'))
            .toBeVisible()
    })

    await test.step('available tools card', async () => {
        const toolsCard = sidebar.locator('nve-card', {
            has: page.getByRole('heading', { name: 'Available Tools' }),
        })
        await expect.soft(toolsCard).toBeVisible()
        await expect
            .soft(toolsCard.getByText('check_node_health'))
            .toBeVisible()
        await expect.soft(toolsCard.getByText('restart_service')).toBeVisible()
        await expect.soft(toolsCard.getByText('collect_logs')).toBeVisible()
    })

    await test.step('iteration info and workflow link', async () => {
        await expect.soft(sidebar.getByText('Iteration')).toBeVisible()
        await expect.soft(sidebar.getByText(/\d+ \/ \d+/)).toBeVisible()
        await expect.soft(sidebar.getByRole('link').first()).toBeVisible()
    })

    await test.step('started and last update timestamps are valid', async () => {
        // Find the time-renderer after "Started" label
        const startedLabel = sidebar.getByText('Started', { exact: true })
        const startedTimeRenderer = startedLabel
            .locator('..')
            .locator('time-renderer')
        await expectValidTimeRenderer(startedTimeRenderer, {
            label: 'Started',
            ignoreStep: true,
        })

        // Find the time-renderer after "Last Update" label
        const lastUpdateLabel = sidebar.getByText('Last Update', {
            exact: true,
        })
        const lastUpdateTimeRenderer = lastUpdateLabel
            .locator('..')
            .locator('time-renderer')
        await expectValidTimeRenderer(lastUpdateTimeRenderer, {
            label: 'Last Update',
            ignoreStep: true,
        })
    })

    await test.step('conversation history with system accordion', async () => {
        await expect.soft(conversationCard).toBeVisible()

        const systemAccordion = conversationCard.locator('nve-accordion', {
            has: page.locator('nve-badge', { hasText: 'system' }),
        })
        await expect.soft(systemAccordion).toBeVisible()

        await systemAccordion.locator('nve-accordion-header').click()
        const accordionContent = systemAccordion.locator(
            'nve-accordion-content'
        )
        await expect.soft(accordionContent).toBeVisible()
        await expect
            .soft(accordionContent.getByText('AVAILABLE FINAL CHOICES'))
            .toBeVisible()
    })

    await test.step('chat messages with correct colors', async () => {
        await expect
            .soft(
                conversationCard
                    .locator('nve-chat-message[color="green-grass"]')
                    .first()
            )
            .toBeVisible()
        await expect
            .soft(
                conversationCard
                    .locator('nve-chat-message[color="blue-cobalt"]')
                    .first()
            )
            .toBeVisible()
    })

    await test.step('tool execution results', async () => {
        await expect
            .soft(conversationCard.getByText(/docker/i).first())
            .toBeVisible()
    })
})

test('Agent approval request sends the page tenant header', async ({
    page,
}) => {
    const fixture = await page.request.post(
        '/test/agent-approval/fixture?tenant=default'
    )
    await expect(fixture).toBeOK()
    const testData: Record<string, string> = await fixture.json()
    const workflowID = testData['AGENT_APPROVAL_WORKFLOW_ID']
    const runID = testData['AGENT_APPROVAL_RUN_ID']
    const tenantID = testData['AGENT_APPROVAL_TENANT_ID']
    const callID = testData['AGENT_APPROVAL_CALL_ID']
    const code = testData['AGENT_APPROVAL_CODE']
    if (!workflowID || !runID || !tenantID || !callID || !code) {
        throw new Error('Live Agent approval fixture data is required')
    }

    const detailPath = `/system/agents/${encodeURIComponent(workflowID)}?run_id=${encodeURIComponent(runID)}&tenant=${encodeURIComponent(tenantID)}`
    const approvalPath = `/system/agents/${encodeURIComponent(workflowID)}/approve`
    const approveButton = page.getByText('Approve', { exact: true })
    const executionOutput = page.getByText('APPROVED_ACTION_EXECUTED', {
        exact: false,
    })

    await test.step('viewer can read the pending run without approval controls', async () => {
        await withRole(page, 'viewer')
        await page.goto(detailPath)
        await expect(
            page.getByRole('heading', { name: 'Agent Workflow' })
        ).toBeVisible()
        await expect(approveButton).toHaveCount(0)
        await expect(executionOutput).toHaveCount(0)
    })

    const completedRefresh = page.waitForResponse(
        async function isCompletedDetailRefresh(response) {
            return (
                response.request().method() === 'GET' &&
                new URL(response.url()).pathname ===
                    `/system/agents/${encodeURIComponent(workflowID)}` &&
                (await response.text()).includes('Workflow Completed')
            )
        }
    )

    await test.step('admin approves the displayed live proposal', async () => {
        await withRole(page, 'admin')
        await page.goto(detailPath)
        await expect(approveButton).toBeVisible()
        const proposal = page.locator('#agent-approval-controls')
        await expect(proposal).toHaveAttribute('data-approval-call-id', callID)
        await expect(proposal.getByRole('code')).toHaveText(code)
        await expect(executionOutput).toHaveCount(0)

        const [approvalResponse] = await Promise.all([
            page.waitForResponse(function isApprovalResponse(response) {
                return (
                    response.request().method() === 'POST' &&
                    new URL(response.url()).pathname === approvalPath
                )
            }),
            approveButton.click(),
        ])
        expect(approvalResponse.status()).toBe(200)
        const approvalRequest = approvalResponse.request()
        const form = new URLSearchParams(approvalRequest.postData() ?? '')
        expect.soft(form.get('decision')).toBe('approve')
        expect.soft(form.get('run_id')).toBe(runID)
        expect.soft(form.get('call_id')).toBe(callID)
        expect
            .soft(await approvalRequest.headerValue('X-Tenant-UUID'))
            .toBe(tenantID)
    })

    await test.step('approved code executes and the workflow completes', async () => {
        await completedRefresh
        await expect(executionOutput).toBeVisible()
        await expect(
            page
                .locator('nve-alert-group[status="success"]')
                .filter({ hasText: 'Workflow Completed' })
        ).toBeVisible()
        await expect(approveButton).toHaveCount(0)
    })
})

test('Agent Detail Page - workflow with errors', async ({ page }) => {
    await page.goto('/system/agents')
    const row = await expectTableRow(page, {
        hasText: TEST_AGENT_ERROR_LABEL,
        ignoreStep: true,
    })
    const detailHref = await row.getByRole('link').first().getAttribute('href')
    expect(detailHref).not.toBeNull()
    await page.goto(detailHref!)

    await expect(
        page.getByRole('heading', { name: 'Agent Workflow' })
    ).toBeVisible()

    const sidebar = page.locator('.agent-detail-sidebar')

    await test.step('agent label', async () => {
        await expect
            .soft(
                page.locator('nve-badge', { hasText: TEST_AGENT_ERROR_LABEL })
            )
            .toBeVisible()
    })

    await test.step('error info alert displayed', async () => {
        // There are 2 danger alerts - one for workflow status, one for error info
        const errorInfoAlert = page
            .locator('nve-alert-group[status="danger"]')
            .filter({ hasText: 'Error Info' })
        await expect.soft(errorInfoAlert).toBeVisible()
        await expect
            .soft(errorInfoAlert.getByText('Total Errors:'))
            .toBeVisible()
        await expect.soft(errorInfoAlert.getByText('Last Error:')).toBeVisible()
        await expect.soft(errorInfoAlert.getByText(/TEST_ERROR/i)).toBeVisible()
    })

    await test.step('workflow completed with ERROR choice', async () => {
        // When choice is ERROR, status shows "Workflow Failed" (status="danger")
        const workflowAlert = page
            .locator('nve-alert-group[status="danger"]')
            .filter({ hasText: 'Choice Made:' })
        await expect.soft(workflowAlert).toBeVisible()
        await expect
            .soft(workflowAlert.locator('maestro-agent-choice[choice="ERROR"]'))
            .toBeVisible()
    })

    await test.step('iteration info shows error count', async () => {
        await expect.soft(sidebar.getByText('Iteration')).toBeVisible()
    })

    await test.step('started and last update timestamps are valid', async () => {
        const startedLabel = sidebar.getByText('Started', { exact: true })
        const startedTimeRenderer = startedLabel
            .locator('..')
            .locator('time-renderer')
        await expectValidTimeRenderer(startedTimeRenderer, {
            label: 'Started',
            ignoreStep: true,
        })

        const lastUpdateLabel = sidebar.getByText('Last Update', {
            exact: true,
        })
        const lastUpdateTimeRenderer = lastUpdateLabel
            .locator('..')
            .locator('time-renderer')
        await expectValidTimeRenderer(lastUpdateTimeRenderer, {
            label: 'Last Update',
            ignoreStep: true,
        })
    })
})

test('screenshot test', async ({ page }, testInfo) => {
    await page.goto('/system/agents')
    await expectPageHeader(page)
    await takeScreenshot(page, testInfo)
})

test('screenshot test agent detail', async ({ page }, testInfo) => {
    await page.goto('/system/agents')
    const row = await expectTableRow(page, {
        hasText: TEST_AGENT_LABEL,
        ignoreStep: true,
    })
    await row.getByRole('link').first().click()
    await expectPageHeader(page)
    await expect(page.getByText('Last model', { exact: true })).toBeVisible()
    await takeScreenshot(page, testInfo)
})
