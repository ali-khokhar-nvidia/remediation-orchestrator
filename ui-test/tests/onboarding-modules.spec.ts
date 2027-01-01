// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

import { test, expect, takeScreenshot } from '@/utils/fixtures'
import { runSshDependencyChecks } from '@/utils/onboarding'

test('automatically saves selected modules with nothing to configure', async ({
    page,
}) => {
    await page.goto('/onboarding')

    const main = page.locator('main')
    const generalStage = main.locator('[data-stage="general"]')
    const selectStage = main.locator('[data-stage="select"]')
    const configureStage = main.locator('[data-stage="configure"]')
    const btnNext = page.locator('#btn-next')

    await generalStage
        .locator('#field-id')
        .fill(`fieldless-module-${Date.now()}`)
    await generalStage
        .getByRole('textbox', { name: 'Display Name' })
        .fill('Fieldless Module Display Name')
    await generalStage.locator('#field-csp').fill('aws')
    await generalStage.locator('#field-cluster-type').selectOption('ssh')
    await btnNext.click()

    await selectStage.locator('#module-option-metrics').check()
    await btnNext.click()

    const metricsStep = configureStage.locator(
        '.onboarding-step[data-step="metrics"]'
    )
    await expect(configureStage).toBeVisible()
    await expect(metricsStep.locator('[data-json-path]')).toHaveCount(0)
    await expect(metricsStep.getByText('Saved', { exact: true })).toBeVisible()

    await btnNext.click()
    await btnNext.click()
    await page.waitForURL(/\/tenants\/[0-9a-f-]{36}(?:[?#]|$)/i)
})

test('selecting slurm auto-locks its declared dependencies', async ({
    page,
}) => {
    await page.goto('/onboarding')

    const main = page.locator('main')
    const generalStage = main.locator('[data-stage="general"]')
    const selectStage = main.locator('[data-stage="select"]')
    const btnNext = page.locator('#btn-next')

    await test.step('advance to module selection', async () => {
        await generalStage.locator('#field-id').fill(`slurm-deps-${Date.now()}`)
        await generalStage
            .getByRole('textbox', { name: 'Display Name' })
            .fill('Slurm Deps Display Name')
        await generalStage.locator('#field-csp').fill('aws')
        await generalStage.locator('#field-cluster-type').selectOption('slurm')
        await btnNext.click()
        await expect(selectStage).toBeVisible()
    })

    const dependencyNames = [
        'history',
        'command',
        'noderegistry',
        'ssh',
        'metrics',
    ]

    await test.step('check slurm and assert each declared dep is auto-locked', async () => {
        await selectStage.locator('#module-option-slurm').check()
        for (const dep of dependencyNames) {
            const option = selectStage.locator(`#module-option-${dep}`)
            await expect(option).toBeChecked()
            await expect(option).toBeDisabled()
        }
    })

    await test.step('unchecking slurm releases the auto-lock on every dep', async () => {
        await selectStage.locator('#module-option-slurm').uncheck()
        for (const dep of dependencyNames) {
            const option = selectStage.locator(`#module-option-${dep}`)
            await expect(option).not.toBeChecked()
            await expect(option).toBeEnabled()
        }
    })
})

test('only one step body is open at a time within configure stage', async ({
    page,
}) => {
    await page.goto('/onboarding')

    const main = page.locator('main')
    const generalStage = main.locator('[data-stage="general"]')
    const selectStage = main.locator('[data-stage="select"]')
    const configureStage = main.locator('[data-stage="configure"]')
    const btnNext = page.locator('#btn-next')

    // General Next creates a configuring tenant immediately; using a
    // per-run-unique id keeps the tenants_id_key constraint happy across
    // Playwright retries.
    await generalStage.locator('#field-id').fill(`step-bodies-${Date.now()}`)
    await generalStage
        .getByRole('textbox', { name: 'Display Name' })
        .fill('Test Display Name')
    await generalStage.locator('#field-csp').fill('aws')
    await generalStage.locator('#field-cluster-type').selectOption('ssh')
    await btnNext.click()

    // Listed in dependency-respecting order so that explicit user-selection
    // happens before any dep-closure auto-lock fires. ssh declares
    // command/noderegistry; slurm declares history/command/noderegistry/ssh/
    // metrics; syncnoderegistry declares noderegistry. Each dependent appears
    // strictly after every module it requires (otherwise checking the
    // dependent auto-locks + disables its deps before the loop reaches them).
    const moduleNames = [
        'kubernetes',
        'history',
        'noderegistry',
        'featureflags',
        'command',
        'ssh',
        'metrics',
        'scriptnoderegistrypopulator',
        'syncnoderegistry',
        'slurm',
    ] as const
    for (const name of moduleNames) {
        await selectStage.locator(`#module-option-${name}`).check()
    }
    await btnNext.click()

    const steps = Object.fromEntries(
        moduleNames.map(function locateStep(name) {
            return [
                name,
                configureStage.locator(`.onboarding-step[data-step="${name}"]`),
            ]
        })
    )

    for (const openName of moduleNames) {
        await steps[openName].locator('.step-header').click()
        await expect(steps[openName].locator('.step-body')).toBeVisible()
        for (const otherName of moduleNames) {
            if (otherName === openName) continue
            await expect(steps[otherName].locator('.step-body')).toBeHidden()
        }
    }
})

test('editing a module field invalidates its prior Run Checks pass', async ({
    page,
}, testInfo) => {
    await page.goto('/onboarding')

    const main = page.locator('main')
    const generalStage = main.locator('[data-stage="general"]')
    const selectStage = main.locator('[data-stage="select"]')
    const configureStage = main.locator('[data-stage="configure"]')
    const settingsStage = main.locator('[data-stage="settings"]')
    const btnNext = page.locator('#btn-next')

    await test.step('walk to the SSH configure step', async () => {
        await generalStage
            .locator('#field-id')
            .fill(`invalidate-checks-${Date.now()}`)
        await generalStage
            .getByRole('textbox', { name: 'Display Name' })
            .fill('Invalidate Display Name')
        await generalStage.locator('#field-csp').fill('aws')
        await generalStage.locator('#field-cluster-type').selectOption('ssh')
        await btnNext.click()
        await expect(selectStage).toBeVisible()
        await selectStage.locator('#module-option-ssh').check()
        await btnNext.click()
        await expect(configureStage).toBeVisible()
    })

    const sshStep = configureStage.locator('.onboarding-step[data-step="ssh"]')

    await test.step('first Run Checks marks the step Checks Passed', async () => {
        await sshStep.locator('.step-header').click()
        await sshStep.locator('#ssh-user').fill('svc-maestro-original')
        await sshStep
            .locator('#ssh-smoke-test-host')
            .fill('login-01.example.com')
        await sshStep.locator('.step-done-btn').click()
        await expect(sshStep.getByText('Checks Passed')).toBeVisible()
    })

    await test.step('editing Access Controls keeps the module check result', async () => {
        await runSshDependencyChecks(configureStage)
        await btnNext.click()
        await expect(settingsStage).toBeVisible()
        const rbacStep = settingsStage.locator('#rbac-config-card')
        await rbacStep.locator('.step-header').click()

        const defaultRole = rbacStep.getByLabel('Default role')
        await expect(
            defaultRole.getByRole('option', { name: 'No access', exact: true })
        ).toHaveAttribute('value', 'no-access')
        await defaultRole.selectOption('no-access')
        await expect(defaultRole).toHaveValue('no-access')
        await defaultRole.selectOption('operator')

        await rbacStep.getByText('Add client mapping').click()
        await rbacStep
            .getByRole('textbox', { name: 'Client ID' })
            .fill('script-manager-client-id')
        await expect(
            rbacStep
                .locator('#rbac-client-mappings')
                .getByRole('combobox', {
                    name: /^(?:Remediation )?Orchestrator role$/,
                })
                .first()
                .getByRole('option', { name: 'No access', exact: true })
        ).toHaveAttribute('value', 'no-access')
        await rbacStep
            .locator('#rbac-client-mappings')
            .getByRole('combobox', {
                name: /^(?:Remediation )?Orchestrator role$/,
            })
            .first()
            .selectOption('script-uploader')

        await rbacStep.getByText('Add group mapping').click()
        await rbacStep.getByRole('textbox', { name: 'Group' }).fill('operators')
        await rbacStep
            .locator('#rbac-group-mappings')
            .getByRole('combobox', {
                name: /^(?:Remediation )?Orchestrator role$/,
            })
            .first()
            .selectOption('operator')

        await rbacStep.getByText('Add role mapping').click()
        await rbacStep
            .getByRole('textbox', { name: 'Claim role' })
            .fill('workflow-maintainers')
        await rbacStep
            .locator('#rbac-role-mappings')
            .getByRole('combobox', {
                name: /^(?:Remediation )?Orchestrator role$/,
            })
            .first()
            .selectOption('maintainer')
        await takeScreenshot(page, testInfo, 'onboarding-access-controls')
        await page.setViewportSize({ width: 768, height: 1024 })
        await takeScreenshot(
            page,
            testInfo,
            'onboarding-access-controls-narrow'
        )
        await page.setViewportSize({ width: 1280, height: 720 })
        await page.locator('#btn-back').click()
        await expect(configureStage).toBeVisible()
        await expect(sshStep.getByText('Checks Passed')).toBeVisible()
        await sshStep.locator('.step-header').click()
    })

    await test.step('editing the field clears the badge', async () => {
        // The bug this guards against: an edit to a module's config field
        // after Run Checks passed would leave the green badge in place and
        // wizardState.moduleStatus.ssh.passed = true. Complete Onboarding
        // would then activate the pre-edit /config/step row and the
        // edited value would never reach the server.
        await sshStep.locator('#ssh-user').fill('svc-maestro-edited')
        await expect(sshStep.getByText('Checks Passed')).toBeHidden()
    })

    await test.step('re-running checks against the edited config passes again', async () => {
        await sshStep.locator('.step-done-btn').click()
        await expect(sshStep.getByText('Checks Passed')).toBeVisible()
    })
})

test('unselecting a module after Run Checks drops it from the final config', async ({
    page,
}) => {
    // Regression: previously the wizard cached per-module passes that
    // pointed at older tenant_configs rows whose persisted TOML still
    // contained the now-unselected module. Submit's gate trusted those
    // cached passes and /finalize activated the stale row — the final
    // tenant ended up with the unselected module's config. The fix
    // clears moduleStatus when a module leaves the active selection
    // AND fires a fresh /config/step before /finalize so the latest
    // row matches the current visible set.
    await page.goto('/onboarding')

    const main = page.locator('main')
    const generalStage = main.locator('[data-stage="general"]')
    const selectStage = main.locator('[data-stage="select"]')
    const configureStage = main.locator('[data-stage="configure"]')
    const btnBack = page.locator('#btn-back')
    const btnNext = page.locator('#btn-next')

    const tenantID = `unselect-${Date.now()}`

    await test.step('General Next + select ssh and kubernetes', async () => {
        await generalStage.locator('#field-id').fill(tenantID)
        await generalStage
            .getByRole('textbox', { name: 'Display Name' })
            .fill('Unselect Display Name')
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

    await test.step('fill and Run Checks for both modules', async () => {
        await sshStep.locator('.step-header').click()
        await sshStep.locator('#ssh-user').fill('svc-maestro')
        await sshStep
            .locator('#ssh-smoke-test-host')
            .fill('login-01.example.com')
        await sshStep.locator('.step-done-btn').click()
        await expect(sshStep.getByText('Checks Passed')).toBeVisible()

        await k8sStep.locator('.step-header').click()
        await k8sStep
            .locator('#k8s-kube-config-path')
            .fill('/etc/maestro/kubeconfig')
        await k8sStep.locator('#k8s-sync-nodes-interval').fill('5m')
        await k8sStep.locator('#k8s-cluster-names').fill('test-context')
        await k8sStep.locator('.step-done-btn').click()
        await expect(k8sStep.getByText('Checks Passed')).toBeVisible()

        await runSshDependencyChecks(configureStage)
    })

    await test.step('go back and uncheck kubernetes', async () => {
        await btnBack.click()
        await expect(selectStage).toBeVisible()
        // applyModuleSelection should drop moduleStatus.kubernetes the
        // moment the box is unchecked, but the user can't see that
        // directly — the regression is what /finalize ends up doing.
        await selectStage.locator('#module-option-kubernetes').uncheck()
        await btnNext.click()
        await expect(configureStage).toBeVisible()
        await expect(k8sStep).toBeHidden()
        // SSH's pass should have been auto-rerun during the pre-finalize
        // refresh, so its badge should still read Checks Passed (no
        // re-run by the user required).
        await expect(sshStep.getByText('Checks Passed')).toBeVisible()
    })

    await test.step('Complete Onboarding lands on a tenant detail with no kubernetes config', async () => {
        await btnNext.click()
        await btnNext.click()
        await page.waitForURL(/\/tenants\/[0-9a-f-]{36}(?:[?#]|$)/i)
        await expect(
            page.getByRole('heading', { name: tenantID })
        ).toBeVisible()
        // The detail page renders the active config TOML inside an
        // nve-codeblock. A `[modules.kubernetes]` section would mean
        // the wizard let an unselected module's config slip through.
        // Use page-scoped locator because the page layout may stack
        // multiple <main> elements (layout + content).
        await expect(page.locator('body')).not.toContainText(
            '[modules.kubernetes]'
        )
    })
})

test('a selected module with a valid empty config is still persisted', async ({
    page,
}) => {
    // Regression: the membership rule keyed off "has the user set a value",
    // which dropped a selected module whose default config is valid but empty
    // (featureflags' only field is an optional checkbox → {}). Selecting it
    // should still persist [modules.featureflags]; the rule now includes any
    // module whose empty config passes Validate().
    await page.goto('/onboarding')

    const main = page.locator('main')
    const generalStage = main.locator('[data-stage="general"]')
    const selectStage = main.locator('[data-stage="select"]')
    const configureStage = main.locator('[data-stage="configure"]')
    const btnNext = page.locator('#btn-next')

    const tenantID = `valid-empty-${Date.now()}`

    await test.step('General Next + select ssh and featureflags', async () => {
        await generalStage.locator('#field-id').fill(tenantID)
        await generalStage
            .getByRole('textbox', { name: 'Display Name' })
            .fill('Valid Empty Display Name')
        await generalStage.locator('#field-csp').fill('aws')
        await generalStage.locator('#field-cluster-type').selectOption('ssh')
        await btnNext.click()
        await expect(selectStage).toBeVisible()
        await selectStage.locator('#module-option-ssh').check()
        await selectStage.locator('#module-option-featureflags').check()
        await btnNext.click()
        await expect(configureStage).toBeVisible()
    })

    await test.step('configure ssh, save featureflags at its defaults, save deps', async () => {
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

        const ffStep = configureStage.locator(
            '.onboarding-step[data-step="featureflags"]'
        )
        await ffStep.locator('.step-header').click()
        await ffStep.locator('.step-done-btn').click()
        await expect(ffStep.getByText('Saved')).toBeVisible()

        await runSshDependencyChecks(configureStage)
    })

    await test.step('Complete Onboarding persists [modules.featureflags]', async () => {
        await btnNext.click()
        await btnNext.click()
        await page.waitForURL(/\/tenants\/[0-9a-f-]{36}(?:[?#]|$)/i)
        await expect(
            page.getByRole('heading', { name: tenantID })
        ).toBeVisible()
        await expect(page.locator('body')).toContainText(
            '[modules.featureflags]'
        )
    })
})

test('advanced TOML is appended to the finalized tenant config', async ({
    page,
}) => {
    await page.goto('/onboarding')

    const btnNext = page.getByRole('button', {
        name: /^(Next|Complete Onboarding)$/,
    })
    const tenantID = `advanced-toml-${Date.now()}`

    await test.step('create a configuring tenant with feature flags', async () => {
        await page.getByRole('textbox', { name: 'Tenant ID' }).fill(tenantID)
        await page
            .getByRole('textbox', { name: 'Display Name' })
            .fill('Advanced TOML Display Name')
        await page
            .getByRole('combobox', {
                name: 'Cloud Service Provider',
            })
            .fill('aws')
        await page
            .getByRole('combobox', { name: 'Cluster Type (optional)' })
            .selectOption('ssh')
        await btnNext.click()

        await page.getByRole('checkbox', { name: 'Feature Flags' }).check()
        await btnNext.click()
        await expect(
            page.getByRole('heading', { name: 'Configure Modules' })
        ).toBeVisible()
    })

    await test.step('save the wizard module and add advanced TOML', async () => {
        await page
            .locator('.onboarding-step[data-step="featureflags"] .step-header')
            .click()
        await page.getByRole('button', { name: 'Save' }).click()
        await expect(page.getByText('Saved', { exact: true })).toBeVisible()

        const advancedToggle = page.getByRole('button', {
            name: /^(Show|Hide) Advanced Config$/,
        })
        await advancedToggle.click()
        await page
            .getByRole('textbox', { name: 'module_configs (TOML)' })
            .fill(
                '[history]\nprovider_issue_base_url = "https://provider.example.com/issues/"'
            )
        await expect(page.getByText(/Valid TOML/)).toBeVisible()
        await advancedToggle.click()
    })

    await test.step('finalize with the advanced module in the active config', async () => {
        await btnNext.click()
        await btnNext.click()
        await page.waitForURL(/\/tenants\/[0-9a-f-]{36}(?:[?#]|$)/i)
        await expect(
            page.getByRole('heading', { name: tenantID })
        ).toBeVisible()
        const activeConfig = page.getByRole('code')
        await expect.soft(activeConfig).toContainText('[modules.featureflags]')
        await expect.soft(activeConfig).toContainText('[modules.history]')
        await expect
            .soft(activeConfig)
            .toContainText(
                'provider_issue_base_url = "https://provider.example.com/issues/"'
            )
    })
})

test('saving a selected module left blank is refused, not silently dropped', async ({
    page,
}) => {
    // Regression: selecting Kubernetes, leaving it blank, and clicking Save
    // reported "Saved" while its invalid empty config was omitted from the
    // cumulative TOML — letting onboarding finalize without
    // [modules.kubernetes]. Saving a selected module whose default config is
    // invalid must be refused, and the finalize gate must stay closed.
    await page.goto('/onboarding')

    const main = page.locator('main')
    const generalStage = main.locator('[data-stage="general"]')
    const selectStage = main.locator('[data-stage="select"]')
    const configureStage = main.locator('[data-stage="configure"]')
    const btnNext = page.locator('#btn-next')

    const tenantID = `blank-module-${Date.now()}`

    await test.step('General Next + select featureflags and kubernetes', async () => {
        await generalStage.locator('#field-id').fill(tenantID)
        await generalStage
            .getByRole('textbox', { name: 'Display Name' })
            .fill('Blank Module Display Name')
        await generalStage.locator('#field-csp').fill('aws')
        await generalStage
            .locator('#field-cluster-type')
            .selectOption('kubernetes')
        await btnNext.click()
        await expect(selectStage).toBeVisible()
        await selectStage.locator('#module-option-featureflags').check()
        await selectStage.locator('#module-option-kubernetes').check()
        await btnNext.click()
        await expect(configureStage).toBeVisible()
    })

    const ffStep = configureStage.locator(
        '.onboarding-step[data-step="featureflags"]'
    )
    const k8sStep = configureStage.locator(
        '.onboarding-step[data-step="kubernetes"]'
    )

    await test.step('featureflags saves, blank kubernetes is refused', async () => {
        await ffStep.locator('.step-header').click()
        await ffStep.locator('.step-done-btn').click()
        await expect(ffStep.getByText('Saved')).toBeVisible()

        await k8sStep.locator('.step-header').click()
        await k8sStep.locator('.step-done-btn').click()
        // Synchronize on the refusal notification first: it fires
        // synchronously and only when the guard runs, so the test fails on the
        // old behavior instead of racing the async /config/step chain (where
        // "Saved" is transiently absent and the pending-module gate still
        // blocks, letting the later assertions pass without exercising the fix).
        await expect(
            page.getByText('Kubernetes Module needs configuration')
        ).toBeVisible()
        // A blank module whose default config is invalid must NOT report Saved.
        await expect(k8sStep.getByText('Saved')).toHaveCount(0)
    })

    await test.step('Next stays on Configure Modules until kubernetes is configured', async () => {
        await btnNext.click()
        await expect(configureStage).toBeVisible()
        await expect(
            page.getByText('Some module steps are not complete')
        ).toBeVisible()
        await expect(page).not.toHaveURL(/\/tenants\/[0-9a-f-]{36}/i)
    })
})

test('screentest onboarding step shows its config defaults as placeholders', async ({
    page,
}, testInfo) => {
    await page.goto('/onboarding')

    const main = page.locator('main')
    const generalStage = main.locator('[data-stage="general"]')
    const selectStage = main.locator('[data-stage="select"]')
    const configureStage = main.locator('[data-stage="configure"]')
    const btnNext = page.locator('#btn-next')

    await test.step('advance to module selection', async () => {
        await generalStage
            .locator('#field-id')
            .fill(`screentest-defaults-${Date.now()}`)
        await generalStage
            .locator('#field-display-name')
            .fill('Screentest Display Name')
        await generalStage.locator('#field-csp').fill('aws')
        await generalStage.locator('#field-cluster-type').selectOption('slurm')
        await btnNext.click()
        await expect(selectStage).toBeVisible()
    })

    await test.step('checking screentest auto-locks its full dependency closure', async () => {
        await selectStage.locator('#module-option-screentest').check()
        // screentest declares only noderegistry. Its topology requirement
        // (slurm OR nautobot.topology OR topology_provider = per_node) is
        // enforced at load time, so the wizard must not force slurm onto
        // nautobot-only or per-node tenants.
        const closure = ['noderegistry']
        for (const dep of closure) {
            const option = selectStage.locator(`#module-option-${dep}`)
            await expect(option).toBeChecked()
            await expect(option).toBeDisabled()
        }
        const slurmOption = selectStage.locator('#module-option-slurm')
        await expect(slurmOption).not.toBeChecked()
        await expect(slurmOption).toBeEnabled()
        await btnNext.click()
        await expect(configureStage).toBeVisible()
    })

    await test.step('the screentest step shows each config default as a placeholder', async () => {
        const screentestStep = configureStage.locator(
            '.onboarding-step[data-step="screentest"]'
        )
        await expect(screentestStep).toBeVisible()
        await screentestStep.locator('.step-header').click()
        // The value/placeholder assertions below pass even on a collapsed body,
        // so confirm the step actually expanded first.
        await expect(screentestStep.locator('.step-body')).toBeVisible()

        // Placeholders mirror screentest's ConfigDescriptor default hints, which
        // are tied to the runtime consts by TestConfigDescriptor_DefaultsMatchRuntime.
        // The inputs stay empty so an untouched field is omitted on submit and the
        // module supplies the default at load time.
        const defaults = {
            '#screentest-max-parallel-tests': '50',
            '#screentest-max-parallel-tests-cap': '5000',
            '#screentest-retry-attempts': '3',
            '#screentest-node-lock-cleanup-interval': '10m',
            '#screentest-sync-node-health-history-interval': '30m',
            '#screentest-min-samples-for-threshold': '50',
        }
        for (const [selector, placeholder] of Object.entries(defaults)) {
            const input = screentestStep.locator(selector)
            await expect.soft(input).toHaveValue('')
            await expect.soft(input).toHaveAttribute('placeholder', placeholder)
        }

        // Opt-in fields render empty so their features stay off until an operator
        // fills them: the sync toggle defaults unchecked, and the remaining text
        // fields (sync source URL, threshold cron, slack channel) are blank.
        await expect
            .soft(
                screentestStep.locator(
                    '#screentest-sync-node-health-history-enabled'
                )
            )
            .not.toBeChecked()
        for (const selector of [
            '#screentest-sync-node-health-history-base-url',
            '#screentest-threshold-generation-cron',
            '#screentest-notification-slack-channel-v2',
        ]) {
            await expect.soft(screentestStep.locator(selector)).toHaveValue('')
        }
    })

    await test.step('the screentest step saves with every field left at its default', async () => {
        const screentestStep = configureStage.locator(
            '.onboarding-step[data-step="screentest"]'
        )
        await screentestStep
            .getByRole('textbox', { name: /^Source Base URL\b/ })
            .scrollIntoViewIfNeeded()
        await takeScreenshot(page, testInfo, 'onboarding-screentest-help')
        await screentestStep.locator('.step-done-btn').click()
        await expect(screentestStep.getByText('Saved')).toBeVisible()
    })
})

test('ssh teleport tri-state fields persist explicit values and omit unset ones', async ({
    page,
}) => {
    await page.goto('/onboarding')

    const btnNext = page.getByRole('button', {
        name: /^(Next|Complete Onboarding)$/,
    })
    const tenantID = `ssh-tristate-${Date.now()}`

    await test.step('create a tenant and select ssh', async () => {
        await page.getByRole('textbox', { name: 'Tenant ID' }).fill(tenantID)
        await page
            .getByRole('textbox', { name: 'Display Name' })
            .fill('SSH Tri-state Display Name')
        await page
            .getByRole('combobox', { name: 'Cloud Service Provider' })
            .fill('aws')
        await page
            .getByRole('combobox', { name: 'Cluster Type (optional)' })
            .selectOption('ssh')
        await btnNext.click()
        await page.getByRole('checkbox', { name: 'SSH Module' }).check()
        await btnNext.click()
        await expect(
            page.getByRole('heading', { name: 'Configure Modules' })
        ).toBeVisible()
    })

    const useTeleport = page.getByRole('combobox', {
        name: /^Use Teleport Optional$/,
    })
    const skipJumpbox = page.getByRole('combobox', {
        name: /^Skip Teleport Jumpbox/,
    })

    await test.step('set two Teleport fields and leave two unset', async () => {
        await page
            .getByText('SSH Module', { exact: true })
            .filter({ visible: true })
            .click()
        await page
            .getByRole('textbox', { name: 'SSH User' })
            .fill('svc-maestro')
        await page
            .getByRole('textbox', { name: 'Smoke Test Host' })
            .fill('login-01.example.com')
        await expect(useTeleport).toHaveValue('')
        await useTeleport.selectOption('false')
        await skipJumpbox.selectOption('true')

        const configStep = page.waitForRequest(function isConfigStep(request) {
            return request.url().endsWith('/config/step')
        })
        await page.getByRole('button', { name: 'Run Checks' }).click()
        const submitted = (await configStep).postDataJSON() as {
            module_configs_toml: string
        }
        expect
            .soft(submitted.module_configs_toml)
            .toMatch(/^use_teleport = false$/m)
        expect
            .soft(submitted.module_configs_toml)
            .toMatch(/^teleport_skip_jumpbox = true$/m)
        expect
            .soft(submitted.module_configs_toml)
            .not.toContain('use_teleport_direct')
        expect
            .soft(submitted.module_configs_toml)
            .not.toContain('tunnel_use_teleport')
        await expect(page.getByText('Checks Passed')).toBeVisible()
    })

    await test.step('the finalized tenant config keeps only the explicit values', async () => {
        await runSshDependencyChecks(page.getByRole('main'))
        await btnNext.click()
        await btnNext.click()
        await page.waitForURL(/\/tenants\/[0-9a-f-]{36}(?:[?#]|$)/i)
        const activeConfig = page.getByRole('code')
        await expect.soft(activeConfig).toContainText('use_teleport = false')
        await expect
            .soft(activeConfig)
            .toContainText('teleport_skip_jumpbox = true')
        await expect.soft(activeConfig).not.toContainText('use_teleport_direct')
        await expect.soft(activeConfig).not.toContainText('tunnel_use_teleport')
    })
})
