// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

import { test, expect, takeScreenshot } from '@/utils/fixtures'
import { expectPageHeader } from '@/utils/assertions'
import { withExpectedConsoleErrors } from '@/utils/expect-console-errors'
import { runSshDependencyChecks } from '@/utils/onboarding'

test('onboarding page loads without error', async ({ page }) => {
    await page.goto('/onboarding')
    await expectPageHeader(page)

    const main = page.locator('main')
    await expect(
        main.getByRole('heading', { name: 'Tenant Onboarding' })
    ).toBeVisible()
    await expect(
        main.getByRole('heading', { name: 'Tenant Information' })
    ).toBeVisible()
    const tenantIDGroup = main.getByRole('group', { name: 'Tenant ID' })
    await expect
        .soft(tenantIDGroup.getByRole('textbox', { name: 'Tenant ID' }))
        .toHaveAttribute(
            'placeholder',
            'e.g. example-tenant or test-example-tenant'
        )
    await expect
        .soft(
            tenantIDGroup.getByText(
                'Enter the tenant ID assigned to your deployment. For a test tenant, start the tenant ID with test-, for example test-example-tenant.'
            )
        )
        .toBeVisible()
    await expect(page.locator('#step-indicator')).toHaveText('Step 1 of 4')
    await expect(
        main.getByRole('textbox', { name: 'Cluster Name' })
    ).toHaveCount(0)
    const createdBy = main.getByRole('textbox', { name: 'Created By' })
    await expect.soft(createdBy).toHaveAttribute('autocomplete', 'email')
    await expect.soft(createdBy).toBeDisabled()
    const generalStage = main.locator('[data-stage="general"]')
    const selectStage = main.locator('[data-stage="select"]')
    const configureStage = main.locator('[data-stage="configure"]')

    await expect(generalStage).toBeVisible()
    await expect(selectStage).toBeHidden()
    await expect(configureStage).toBeHidden()
})

test('supports known and custom CSP values', async ({ page }) => {
    await page.goto('/onboarding')

    const main = page.locator('main')
    const cspInput = main.getByRole('combobox', {
        name: 'Cloud Service Provider (optional)',
    })
    await expect(cspInput).toHaveAttribute(
        'placeholder',
        'Select or enter a provider'
    )
    await expect(
        main.locator('#field-csp-options option[value="aws"]')
    ).toHaveAttribute('label', 'AWS')

    await cspInput.click()
    const awsSuggestion = main.getByRole('option', { name: 'AWS' })
    await expect(awsSuggestion).toBeVisible()
    await awsSuggestion.click()
    await expect(cspInput).toHaveValue('AWS')

    await cspInput.fill('new-provider')
    await expect(cspInput).toHaveValue('new-provider')
    await expect(
        main.getByText('Select a known provider or enter a custom value.')
    ).toBeVisible()
})

test('walks through the 4-stage onboarding wizard', async ({
    page,
}, testInfo) => {
    await page.goto('/onboarding')

    const main = page.locator('main')
    const generalStage = main.locator('[data-stage="general"]')
    const selectStage = main.locator('[data-stage="select"]')
    const configureStage = main.locator('[data-stage="configure"]')
    const settingsStage = main.locator('[data-stage="settings"]')
    const stageHeading = main.locator('#stage-heading')
    const stepIndicator = page.locator('#step-indicator')
    const btnBack = page.locator('#btn-back')
    const btnNext = page.locator('#btn-next')

    // General Next now creates the configuring tenant immediately, so the
    // tenant ID has to be unique per run or the second attempt collides on
    // the tenants_id_key constraint.
    const tenantID = `walkthrough-${Date.now()}`

    await test.step('fill General fields and continue to module selection', async () => {
        await expect(generalStage).toBeVisible()
        await expect(btnBack).toHaveAttribute('disabled', '')
        await generalStage.locator('#field-id').fill(tenantID)
        await generalStage
            .getByRole('textbox', { name: 'Display Name' })
            .fill('Test Display Name')
        const cspInput = generalStage.getByRole('combobox', {
            name: 'Cloud Service Provider',
        })
        await cspInput.click()
        await generalStage.getByRole('option', { name: 'AWS' }).click()
        await generalStage.locator('#field-cluster-type').selectOption('ssh')
        const createRequest = page.waitForRequest(
            function isTenantCreate(request) {
                return (
                    request.method() === 'POST' &&
                    new URL(request.url()).pathname === '/api/v1/tenant'
                )
            }
        )
        await btnNext.click()
        const createPayload = (await createRequest).postDataJSON() as {
            id: string
            cluster_name: string
            csp: string
            created_by?: string
        }
        expect(createPayload.cluster_name).toBe(createPayload.id)
        expect(createPayload.csp).toBe('aws')
        expect(createPayload.created_by).toBeUndefined()

        await expect(generalStage).toBeHidden()
        await expect(selectStage).toBeVisible()
        await expect(configureStage).toBeHidden()
        await expect(stageHeading).toHaveText('Select Modules')
        await expect(stepIndicator).toHaveText('Step 2 of 4')
        await expect(btnBack).not.toHaveAttribute('disabled', '')
    })

    await test.step('select ssh and continue to module configuration', async () => {
        await expect(selectStage.locator('#module-option-slurm')).toBeAttached()
        await expect(
            selectStage.locator('#module-option-slurm')
        ).not.toBeChecked()

        // ssh auto-locks its declared dependencies (command, noderegistry),
        // so the configure stage surfaces those two steps alongside ssh.
        // Multi-module selection is covered by the slurm-deps test below.
        await selectStage.locator('#module-option-ssh').check()

        await btnNext.click()

        await expect(selectStage).toBeHidden()
        await expect(configureStage).toBeVisible()
        await expect(stageHeading).toHaveText('Configure Modules')
        await expect(stepIndicator).toHaveText('Step 3 of 4')
    })

    await test.step('ssh and its dependency cards are visible in configure stage', async () => {
        await expect(
            configureStage.locator('.onboarding-step[data-step="ssh"]')
        ).toBeVisible()
        // ssh's declared dependencies are auto-locked and shown.
        await expect(
            configureStage.locator('.onboarding-step[data-step="command"]')
        ).toBeVisible()
        await expect(
            configureStage.locator('.onboarding-step[data-step="noderegistry"]')
        ).toBeVisible()
        // Modules unrelated to ssh stay hidden.
        await expect(
            configureStage.locator('.onboarding-step[data-step="kubernetes"]')
        ).toBeHidden()
        await expect(
            configureStage.locator('.onboarding-step[data-step="history"]')
        ).toBeHidden()
        await expect(
            configureStage.locator('.onboarding-step[data-step="featureflags"]')
        ).toBeHidden()
        await expect(
            configureStage.locator(
                '.onboarding-step[data-step="syncnoderegistry"]'
            )
        ).toBeHidden()
        await expect(
            configureStage.locator(
                '.onboarding-step[data-step="scriptnoderegistrypopulator"]'
            )
        ).toBeHidden()
    })

    await test.step('configure modules continues to tenant settings', async () => {
        await expect(page.locator('#btn-next-label')).toHaveText('Next')
    })

    await test.step('fill SSH config and run module checks', async () => {
        const sshStep = configureStage.locator(
            '.onboarding-step[data-step="ssh"]'
        )
        await sshStep.locator('.step-header').click()
        await expect(sshStep.locator('.step-body')).toBeVisible()

        await expect
            .soft(sshStep.getByText('Required', { exact: true }))
            .toHaveCount(2)
        await expect
            .soft(sshStep.getByText('Optional', { exact: true }))
            .toHaveCount(17)

        const groupName = sshStep.getByRole('textbox', {
            name: 'Group Name',
        })
        await expect.soft(groupName).toHaveValue('')
        await expect
            .soft(groupName)
            .toHaveAttribute('placeholder', 'maestro-svc-users')

        await sshStep
            .getByRole('textbox', { name: /^Private Key Path\b/ })
            .scrollIntoViewIfNeeded()
        await takeScreenshot(page, testInfo, 'onboarding-ssh-key-help')
        await sshStep
            .getByRole('textbox', {
                name: /^Execution Management Directory\b/,
            })
            .scrollIntoViewIfNeeded()
        await takeScreenshot(page, testInfo, 'onboarding-ssh-directory-help')
        await sshStep.locator('#ssh-user').fill('svc-maestro')
        await sshStep
            .locator('#ssh-smoke-test-host')
            .fill('login-01.example.com')
        await sshStep.locator('.step-done-btn').click()

        await expect(sshStep.getByText('Checks Passed')).toBeVisible()
        await expect(
            sshStep.getByRole('link', { name: 'Open full run' })
        ).toHaveAttribute(
            'href',
            /^http:\/\/localhost:8080\/namespaces\/default\/workflows\/smoke_\d+_ssh\.connectivity_1\/stub-run-smoke_\d+_ssh\.connectivity_1\/history$/
        )
    })

    await test.step('tenant settings contains access controls and completes onboarding', async () => {
        await runSshDependencyChecks(configureStage)
        await btnNext.click()
        await expect(settingsStage).toBeVisible()
        await expect(stageHeading).toHaveText('Tenant Settings')
        await expect(stepIndicator).toHaveText('Step 4 of 4')
        await expect(settingsStage.locator('#rbac-config-card')).toBeVisible()
        const secretsCard = settingsStage.locator('#secrets-config-card')
        await expect(secretsCard).toBeVisible()
        await secretsCard
            .getByRole('button', { name: 'Edit Secrets configuration' })
            .click()
        await secretsCard.getByText('Add secret mapping').click()
        await secretsCard
            .getByRole('textbox', { name: 'Secret name' })
            .fill('file_secret')
        await secretsCard
            .getByRole('combobox', { name: 'Source type' })
            .selectOption('file')
        await secretsCard
            .getByRole('textbox', { name: 'Source value' })
            .fill('/workspace/secret.txt')
        await expect(page.locator('#btn-next-label')).toHaveText(
            'Complete Onboarding'
        )
        await takeScreenshot(page, testInfo, 'onboarding-secrets')
        await page.setViewportSize({ width: 768, height: 1024 })
        await takeScreenshot(page, testInfo, 'onboarding-secrets-narrow')
        await page.setViewportSize({ width: 1280, height: 720 })
        await btnBack.click()
        await expect(configureStage).toBeVisible()
    })

    await test.step('Back button returns to module selection without clearing state', async () => {
        await btnBack.click()

        await expect(selectStage).toBeVisible()
        await expect(configureStage).toBeHidden()
        await expect(stageHeading).toHaveText('Select Modules')
        await expect(stepIndicator).toHaveText('Step 2 of 4')
        await expect(selectStage.locator('#module-option-ssh')).toBeChecked()
        await expect(
            selectStage.locator('#module-option-history')
        ).not.toBeChecked()
        await page.getByText('Discard Wizard', { exact: true }).click()
        await expect(
            page.getByText('Discard onboarding wizard', { exact: true })
        ).toBeVisible()
        await takeScreenshot(page, testInfo, 'onboarding-discard-dialog')
        await page.getByText('Keep editing', { exact: true }).click()
    })
})

test('skipping module checks allows continuing to tenant settings', async ({
    page,
}) => {
    await page.goto('/onboarding')

    const main = page.locator('main')
    const generalStage = main.locator('[data-stage="general"]')
    const selectStage = main.locator('[data-stage="select"]')
    const configureStage = main.locator('[data-stage="configure"]')
    const settingsStage = main.locator('[data-stage="settings"]')
    const btnNext = page.locator('#btn-next')

    await generalStage.locator('#field-id').fill(`skip-checks-${Date.now()}`)
    await generalStage
        .getByRole('textbox', { name: 'Display Name' })
        .fill('Skip Checks Tenant')
    await generalStage.locator('#field-csp').fill('aws')
    await generalStage.locator('#field-cluster-type').selectOption('ssh')
    const createdBy = generalStage.getByRole('textbox', {
        name: 'Created By',
    })
    await expect(createdBy).toBeDisabled()
    await btnNext.click()

    await selectStage.locator('#module-option-ssh').check()
    await btnNext.click()

    const sshStep = configureStage.locator('.onboarding-step[data-step="ssh"]')
    await sshStep.getByRole('button', { name: 'Edit' }).click()
    await sshStep.locator('#ssh-user').fill('svc-maestro')
    await sshStep.locator('#ssh-smoke-test-host').fill('login-01.example.com')
    await sshStep.getByRole('button', { name: 'Skip Checks' }).click()
    await expect(
        page.getByText(
            'Skipping checks can activate an incorrect configuration in this environment. Continue only when you understand the operational risk.'
        )
    ).toBeVisible()
    await page
        .locator('nve-dialog:popover-open')
        .getByText('Skip Checks', { exact: true })
        .click()
    await expect(
        sshStep.getByText('Checks Skipped', { exact: true })
    ).toBeVisible()
    await expect(
        sshStep
            .locator('.step-smoke-results')
            .getByText('Passed', { exact: true })
    ).toHaveCount(0)

    await sshStep.getByRole('button', { name: 'Edit' }).click()
    await expect(sshStep.locator('.step-body')).toBeHidden()
    await sshStep.getByRole('button', { name: 'Edit' }).click()
    await expect(sshStep.locator('.step-body')).toBeVisible()
    await sshStep.getByRole('button', { name: 'Run Checks' }).click()
    await expect(
        sshStep.getByText('Checks Passed', { exact: true })
    ).toBeVisible()

    await runSshDependencyChecks(configureStage)
    await btnNext.click()
    await expect(settingsStage).toBeVisible()
})

test('surfaces Remediation Orchestrator errors and ignores polls for superseded configs', async ({
    page,
}, testInfo) => {
    await page.route('**/smoketest/*/poll', async function failPoll(route) {
        await route.fulfill({
            status: 500,
            contentType: 'text/plain',
            body: 'injected Remediation Orchestrator failure',
        })
    })
    await page.goto('/onboarding')

    const main = page.locator('main')
    const generalStage = main.locator('[data-stage="general"]')
    const selectStage = main.locator('[data-stage="select"]')
    const configureStage = main.locator('[data-stage="configure"]')
    const btnNext = page.locator('#btn-next')

    await generalStage
        .locator('#field-id')
        .fill(`onboarding-maestro-error-${Date.now()}`)
    await generalStage
        .getByRole('textbox', { name: 'Display Name' })
        .fill('Remediation Orchestrator Error Display Name')
    await generalStage.locator('#field-csp').fill('aws')
    await generalStage.locator('#field-cluster-type').selectOption('ssh')
    await btnNext.click()

    await selectStage.locator('#module-option-ssh').check()
    await btnNext.click()

    const sshStep = configureStage.locator('.onboarding-step[data-step="ssh"]')
    await sshStep.locator('.step-header').click()
    await sshStep.locator('#ssh-user').fill('svc-maestro')
    await sshStep.locator('#ssh-smoke-test-host').fill('login-01.example.com')
    await withExpectedConsoleErrors(
        page,
        async function verifyMaestroError() {
            await sshStep.locator('.step-done-btn').click()

            const results = sshStep.locator('.step-smoke-results')
            await expect(results).toContainText(
                'Remediation Orchestrator smoke-test poll failed with HTTP 500: injected Remediation Orchestrator failure'
            )
            await expect(results).not.toContainText('Pending')
            await expect(sshStep.getByText('Checks Failed')).toBeVisible()
            const errorPosition = await results
                .getByText(/Remediation Orchestrator smoke-test poll/)
                .evaluate(function positionErrorResult(element) {
                    element.scrollIntoView({
                        block: 'center',
                        behavior: 'instant',
                    })
                    let parent: Element | null = element.parentElement
                    while (parent) {
                        if (
                            parent.scrollHeight > parent.clientHeight &&
                            /auto|scroll/.test(
                                getComputedStyle(parent).overflowY
                            )
                        ) {
                            const before = parent.scrollTop
                            const expectedTop = window.innerHeight - 160
                            parent.scrollTo({
                                top:
                                    parent.scrollTop +
                                    element.getBoundingClientRect().top -
                                    expectedTop,
                                behavior: 'instant',
                            })
                            return {
                                before,
                                after: parent.scrollTop,
                                errorTop: element.getBoundingClientRect().top,
                                expectedTop,
                                devicePixelRatio: window.devicePixelRatio,
                            }
                        }
                        const root = parent.getRootNode()
                        parent =
                            parent.assignedSlot ??
                            parent.parentElement ??
                            (root instanceof ShadowRoot ? root.host : null)
                    }
                    throw new Error(
                        'Expected a scroll container for the onboarding error'
                    )
                })
            expect(
                Math.abs(errorPosition.errorTop - errorPosition.expectedTop)
            ).toBeLessThan(1)
            await testInfo.attach('error-scroll-geometry', {
                body: Buffer.from(JSON.stringify(errorPosition)),
                contentType: 'application/json',
            })
            await takeScreenshot(
                page,
                testInfo,
                'onboarding-request-error',
                true,
                { region: results }
            )

            await page.unroute('**/smoketest/*/poll')
            await page.route('**/smoketest/run', async function failRun(route) {
                await route.fulfill({
                    status: 500,
                    contentType: 'text/plain',
                    body: 'injected request failure',
                })
            })
            await sshStep
                .getByRole('textbox', { name: /^SSH User\b/ })
                .fill('svc-maestro-request-error')
            await sshStep
                .getByRole('button', { name: 'Run Checks', exact: true })
                .click()
            await expect(results).toContainText(
                'Remediation Orchestrator request'
            )
            await results
                .getByText('Remediation Orchestrator request', { exact: true })
                .scrollIntoViewIfNeeded()
            await takeScreenshot(page, testInfo, 'onboarding-request-label')
            await page.unroute('**/smoketest/run')
            let signalPollStarted!: () => void
            let releasePollResponse!: () => void
            let pollCount = 0
            const pollStarted = new Promise<void>(function capturePollStarted(
                resolve
            ) {
                signalPollStarted = resolve
            })
            const pollResponseReleased = new Promise<void>(
                function capturePollRelease(resolve) {
                    releasePollResponse = resolve
                }
            )
            await page.route(
                '**/smoketest/*/poll',
                async function failDelayedPoll(route) {
                    pollCount++
                    if (pollCount > 1) {
                        await route.continue()
                        return
                    }
                    signalPollStarted()
                    await pollResponseReleased
                    await route.fulfill({
                        status: 500,
                        contentType: 'text/plain',
                        body: 'delayed Remediation Orchestrator failure',
                    })
                }
            )

            await sshStep.locator('#ssh-user').fill('svc-maestro-retry')
            const runChecks = sshStep.locator('.step-done-btn')
            await runChecks.click()
            await pollStarted

            const commandStep = configureStage.locator(
                '.onboarding-step[data-step="command"]'
            )
            await commandStep.locator('.step-header').click()
            await commandStep.getByLabel('Default Timeout').fill('30s')
            await commandStep.getByLabel('Execution Method').fill('ssh')
            await commandStep.locator('.step-done-btn').click()
            await expect(commandStep.getByText('Saved')).toBeVisible()
            await expect(sshStep.getByText('Checks Passed')).toBeVisible()

            releasePollResponse()

            await expect(runChecks).not.toHaveAttribute('disabled', '')
            await expect(results).not.toContainText(
                'delayed Remediation Orchestrator failure'
            )
            await expect(sshStep.getByText('Checks Passed')).toBeVisible()
            await expect(
                page.getByText('Smoke tests failed to run')
            ).toHaveCount(0)
        },
        {
            expectedErrors: [
                /Failed to load resource: the server responded with a status of 500/,
            ],
        }
    )
})

test('redirects to the new tenant detail page on successful onboarding', async ({
    page,
}) => {
    await page.goto('/onboarding')

    const main = page.locator('main')
    const generalStage = main.locator('[data-stage="general"]')
    const selectStage = main.locator('[data-stage="select"]')
    const configureStage = main.locator('[data-stage="configure"]')
    const btnNext = page.locator('#btn-next')

    // Use a per-run-unique ID so this test can be re-run within the same backend session.
    const tenantID = `onboarding-redirect-${Date.now()}`

    await test.step('fill General fields', async () => {
        await generalStage.locator('#field-id').fill(tenantID)
        await generalStage
            .getByRole('textbox', { name: 'Display Name' })
            .fill('Onboarding Redirect Display Name')
        await generalStage.locator('#field-csp').fill('aws')
        await generalStage.locator('#field-cluster-type').selectOption('ssh')
        await btnNext.click()
        await expect(selectStage).toBeVisible()
    })

    await test.step('select ssh and continue to configure', async () => {
        // /finalize refuses to flip the tenant out of 'configuring'
        // unless the latest tenant_configs row is validated. That means
        // every onboarding flow needs at least one Run Checks pass on a
        // module, which in turn requires a module to be selected here.
        await selectStage.locator('#module-option-ssh').check()
        await btnNext.click()
        await expect(configureStage).toBeVisible()
        await expect(page.locator('#btn-next-label')).toHaveText('Next')
    })

    await test.step('fill SSH config and run module checks', async () => {
        const sshStep = configureStage.locator(
            '.onboarding-step[data-step="ssh"]'
        )
        await sshStep.locator('.step-header').click()
        await sshStep.locator('#ssh-user').fill('svc-maestro')
        await sshStep
            .locator('#ssh-smoke-test-host')
            .fill('login-01.example.com')
        await sshStep.locator('.step-done-btn').click()
        await expect(sshStep.getByText('Checks Passed')).toBeVisible()
    })

    await test.step('run checks for ssh dependency steps', async () => {
        await runSshDependencyChecks(configureStage)
    })

    await test.step('Complete Onboarding redirects to /tenants/<uuid>', async () => {
        await btnNext.click()
        await btnNext.click()

        await page.waitForURL(/\/tenants\/[0-9a-f-]{36}(?:[?#]|$)/i)
        await expectPageHeader(page)
        await expect(
            page.getByRole('link', { name: 'Tenants', exact: true })
        ).toBeVisible()
        await expect(
            page.getByRole('heading', { name: tenantID })
        ).toBeVisible()
    })
})

test('screenshot test', async ({ page }, testInfo) => {
    await page.goto('/onboarding')
    await expectPageHeader(page)
    await takeScreenshot(page, testInfo)
})

test('multi-module onboarding finalizes without a stale-config 409', async ({
    page,
}, testInfo) => {
    // Regression: when SSH was Run Checks'd first against config A, then
    // K8s was filled and Run Checks'd second (creating config B), SSH's
    // tests stayed on A and B's per-config aggregate refused to validate.
    // Complete Onboarding's client gate happily POSTed /finalize and the
    // server returned 409. With the auto-refresh of prior-passed modules
    // against each new config_id, both modules end up on the latest row
    // and /finalize succeeds.
    await page.goto('/onboarding')

    const main = page.locator('main')
    const generalStage = main.locator('[data-stage="general"]')
    const selectStage = main.locator('[data-stage="select"]')
    const configureStage = main.locator('[data-stage="configure"]')
    const btnNext = page.locator('#btn-next')

    const tenantID = `multi-finalize-${Date.now()}`

    await test.step('General Next + select ssh and kubernetes', async () => {
        await generalStage.locator('#field-id').fill(tenantID)
        await generalStage
            .getByRole('textbox', { name: 'Display Name' })
            .fill('Multi Display Name')
        await generalStage.locator('#field-csp').fill('aws')
        await generalStage.locator('#field-cluster-type').selectOption('ssh')
        await btnNext.click()
        await expect(selectStage).toBeVisible()

        await selectStage.locator('#module-option-ssh').check()
        await selectStage.locator('#module-option-kubernetes').check()
        await btnNext.click()
        await expect(configureStage).toBeVisible()
    })

    const sshStep = configureStage.locator('.onboarding-step[data-step="ssh"]')
    const k8sStep = configureStage.locator(
        '.onboarding-step[data-step="kubernetes"]'
    )

    await test.step('Run Checks SSH first against an SSH-only config', async () => {
        await sshStep.locator('.step-header').click()
        await sshStep.locator('#ssh-user').fill('svc-maestro')
        await sshStep
            .locator('#ssh-smoke-test-host')
            .fill('login-01.example.com')
        await sshStep.locator('.step-done-btn').click()
        await expect(sshStep.getByText('Checks Passed')).toBeVisible()
    })

    await test.step('fill K8s and Run Checks: cumulative TOML now differs', async () => {
        await k8sStep.locator('.step-header').click()
        await k8sStep
            .locator('#k8s-kube-config-path')
            .fill('/etc/maestro/kubeconfig')
        await k8sStep.locator('#k8s-sync-nodes-interval').fill('5m')
        await k8sStep.locator('#k8s-cluster-names').fill('test-context')
        await k8sStep
            .getByRole('checkbox', { name: /^Idle Blocker Enabled\b/ })
            .scrollIntoViewIfNeeded()
        await takeScreenshot(page, testInfo, 'onboarding-kubernetes-help')
        await k8sStep.locator('.step-done-btn').click()
        await expect(k8sStep.getByText('Checks Passed')).toBeVisible()
        await expect(sshStep.getByText('Checks Passed')).toBeVisible()
    })

    await test.step('run checks for ssh dependency steps', async () => {
        await runSshDependencyChecks(configureStage)
    })

    await test.step('Complete Onboarding finalizes without a 409', async () => {
        await btnNext.click()
        await btnNext.click()
        await page.waitForURL(/\/tenants\/[0-9a-f-]{36}(?:[?#]|$)/i)
        await expect(
            page.getByRole('heading', { name: tenantID })
        ).toBeVisible()
    })
})
