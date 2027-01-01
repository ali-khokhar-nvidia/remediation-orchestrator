// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

import { test, expect, takeScreenshot } from '@/utils/fixtures'
import { runSshDependencyChecks } from '@/utils/onboarding'
import type { Page } from '@playwright/test'

// createResumableTenant creates a configuring tenant through the API with the
// given modules selected, so a test can seed a draft and then resume it.
async function createResumableTenant(
    page: Page,
    tenantID: string,
    selectedModules: string[]
): Promise<string> {
    const createResponse = await page.request.post('/api/v1/tenant', {
        data: {
            id: tenantID,
            display_name: `${tenantID} display name`,
            cluster_name: `${tenantID}-cluster`,
            csp: 'aws',
            cluster_type: 'ssh',
            created_by: 'test@nvidia.com',
        },
    })
    await expect(createResponse).toBeOK()
    const created = (await createResponse.json()) as { uuid: string }
    const selectionResponse = await page.request.patch(
        `/api/v1/tenant/${created.uuid}`,
        { data: { selected_modules: selectedModules } }
    )
    await expect(selectionResponse).toBeOK()
    return created.uuid
}

// loadResumeHTML returns the resume page, which embeds the tenant's newest saved
// draft, so a test can check what a wizard save stored.
async function loadResumeHTML(page: Page, tenantUUID: string): Promise<string> {
    const resumePage = await page.request.get(
        `/onboarding?resume=${tenantUUID}`
    )
    await expect(resumePage).toBeOK()
    return resumePage.text()
}

test('resumes skipped module checks without marking them passed', async ({
    page,
}) => {
    await page.goto('/onboarding')

    const tenantID = `skip-checks-resume-${Date.now()}`
    const generalStage = page.locator('[data-stage="general"]')
    const selectStage = page.locator('[data-stage="select"]')
    const configureStage = page.locator('[data-stage="configure"]')
    const btnNext = page.locator('#btn-next')

    await generalStage.locator('#field-id').fill(tenantID)
    await generalStage
        .getByRole('textbox', { name: 'Display Name' })
        .fill('Skip Checks Resume Tenant')
    await generalStage.locator('#field-csp').fill('aws')
    await generalStage.locator('#field-cluster-type').selectOption('ssh')
    await btnNext.click()

    await selectStage.locator('#module-option-ssh').check()
    await btnNext.click()

    const sshStep = configureStage.locator('.onboarding-step[data-step="ssh"]')
    await sshStep.getByRole('button', { name: 'Edit' }).click()
    await sshStep.locator('#ssh-user').fill('svc-maestro')
    await sshStep.locator('#ssh-smoke-test-host').fill('login-01.example.com')
    await sshStep.getByRole('button', { name: 'Skip Checks' }).click()
    await page
        .locator('nve-dialog:popover-open')
        .getByText('Skip Checks', { exact: true })
        .click()
    await expect(
        sshStep.getByText('Checks Skipped', { exact: true })
    ).toBeVisible()

    await page.getByRole('link', { name: 'View Tenants' }).click()
    await page.getByRole('link', { name: tenantID, exact: true }).click()
    await expect(page).toHaveURL(
        /\/onboarding\?resume=[0-9a-f-]+(?:&tenant=[^&]+)?$/
    )

    const resumedSshStep = configureStage.locator(
        '.onboarding-step[data-step="ssh"]'
    )
    await expect(
        resumedSshStep.getByText('Checks Skipped', { exact: true })
    ).toBeVisible()
    await resumedSshStep.getByRole('button', { name: 'Edit' }).click()
    const smokeResults = resumedSshStep.locator('.step-smoke-results')
    await expect(smokeResults.getByText('Aggregate')).toBeVisible()
    await expect(
        smokeResults.getByText('Skipped', { exact: true }).first()
    ).toBeVisible()
    await expect(smokeResults.getByText('Passed', { exact: true })).toHaveCount(
        0
    )
})

test('resumes a configuring tenant from the tenant list', async ({
    page,
}, testInfo) => {
    await page.goto('/onboarding')

    const tenantID = `onboarding-resume-${Date.now()}`
    const generalStage = page.locator('[data-stage="general"]')
    const selectStage = page.locator('[data-stage="select"]')
    const configureStage = page.locator('[data-stage="configure"]')
    const btnNext = page.locator('#btn-next')

    await test.step('save onboarding progress', async () => {
        await generalStage.locator('#field-id').fill(tenantID)
        await generalStage
            .getByRole('textbox', { name: 'Display Name' })
            .fill('Resumable Tenant')
        await generalStage.locator('#field-csp').fill('custom-provider')
        await generalStage.locator('#field-cluster-type').selectOption('ssh')
        await btnNext.click()

        await selectStage.locator('#module-option-featureflags').check()
        await btnNext.click()

        const featureFlagsStep = configureStage.locator(
            '.onboarding-step[data-step="featureflags"]'
        )
        await featureFlagsStep.locator('.step-header').click()
        await featureFlagsStep
            .getByRole('checkbox', { name: 'Use Ambient Feature Flags' })
            .check()
        await featureFlagsStep.locator('.step-done-btn').click()
        await expect(featureFlagsStep.getByText('Saved')).toBeVisible()
    })

    await test.step('return through the tenant list and restore the draft', async () => {
        await page.getByRole('link', { name: 'View Tenants' }).click()
        await page.getByRole('link', { name: tenantID, exact: true }).click()

        await expect(page).toHaveURL(
            /\/onboarding\?resume=[0-9a-f-]+(?:&tenant=[^&]+)?$/
        )
        await expect(
            page.getByRole('heading', { name: 'Configure Modules' })
        ).toBeVisible()

        const featureFlagsStep = configureStage.locator(
            '.onboarding-step[data-step="featureflags"]'
        )
        await expect(featureFlagsStep).toBeVisible()
        await expect(
            featureFlagsStep.locator('#featureflags-use-ambient-featureflags')
        ).toBeChecked()
        await expect(featureFlagsStep.getByText('Saved')).toBeVisible()
        await takeScreenshot(page, testInfo)
    })

    await test.step('preserve general fields and finish onboarding', async () => {
        await page.locator('#btn-back').click()
        await expect(
            selectStage.locator('#module-option-featureflags')
        ).toBeChecked()
        await page.locator('#btn-back').click()

        await expect(generalStage.locator('#field-id')).toHaveValue(tenantID)
        await expect(generalStage.locator('#field-display-name')).toHaveValue(
            'Resumable Tenant'
        )
        await expect(generalStage.locator('#field-csp')).toHaveValue(
            'custom-provider'
        )

        await btnNext.click()
        await btnNext.click()
        await btnNext.click()
        await btnNext.click()
        await expect(page).toHaveURL(/\/tenants\/[0-9a-f-]+(?:\?.*)?$/)
    })
})

test('saves and resumes every nested Slurm rack naming field', async ({
    page,
}) => {
    await page.goto('/onboarding')

    const tenantID = `slurm-rack-resume-${Date.now()}`
    const generalStage = page.locator('[data-stage="general"]')
    const selectStage = page.locator('[data-stage="select"]')
    const configureStage = page.locator('[data-stage="configure"]')
    const btnNext = page.locator('#btn-next')

    await test.step('save all rack naming fields', async () => {
        await generalStage.locator('#field-id').fill(tenantID)
        await generalStage
            .getByRole('textbox', { name: 'Display Name' })
            .fill('Slurm Rack Resume Tenant')
        await generalStage.locator('#field-csp').fill('aws')
        await generalStage.locator('#field-cluster-type').selectOption('slurm')
        await btnNext.click()

        await selectStage.locator('#module-option-slurm').check()
        await btnNext.click()

        const slurmStep = configureStage.locator(
            '.onboarding-step[data-step="slurm"]'
        )
        await slurmStep.locator('.step-header').click()
        await slurmStep.locator('#slurm-cluster-id').fill('rack-test-cluster')
        await slurmStep.locator('#slurm-scontrol-node-tag').fill('scontrol')
        await slurmStep.locator('#slurm-sync-interval').fill('5m')
        await slurmStep.locator('#slurm-breakfix-batch-size').fill('25')
        await slurmStep
            .locator('#slurm-rack-node-id-pattern')
            .fill('(nvl72\\d+)-T(\\d+)')
        await slurmStep.locator('#slurm-rack-name-match-group').fill('1')
        await slurmStep.locator('#slurm-rack-domain-name-match-group').fill('0')
        await slurmStep.locator('#slurm-rack-node-index-match-group').fill('2')
        await slurmStep.locator('#slurm-rack-nodes-per-rack').fill('18')
        await slurmStep.locator('.step-done-btn').click()
        await expect(slurmStep.getByText('Saved')).toBeVisible()
    })

    await test.step('resume with every rack naming field restored', async () => {
        await page.getByRole('link', { name: 'View Tenants' }).click()
        await page.getByRole('link', { name: tenantID, exact: true }).click()
        await expect(page).toHaveURL(
            /\/onboarding\?resume=[0-9a-f-]+(?:&tenant=[^&]+)?$/
        )

        const slurmStep = configureStage.locator(
            '.onboarding-step[data-step="slurm"]'
        )
        await slurmStep.locator('.step-header').click()
        await expect(slurmStep.locator('.step-body')).toBeVisible()

        const rackFields = {
            '#slurm-rack-node-id-pattern': '(nvl72\\d+)-T(\\d+)',
            '#slurm-rack-name-match-group': '1',
            '#slurm-rack-domain-name-match-group': '0',
            '#slurm-rack-node-index-match-group': '2',
            '#slurm-rack-nodes-per-rack': '18',
        }
        for (const [selector, value] of Object.entries(rackFields)) {
            await expect.soft(slurmStep.locator(selector)).toHaveValue(value)
        }
    })
})

test('resumes explicit module selections before module config is saved', async ({
    page,
}) => {
    await page.goto('/onboarding')

    const tenantID = `onboarding-selection-resume-${Date.now()}`
    const generalStage = page.locator('[data-stage="general"]')
    const selectStage = page.locator('[data-stage="select"]')
    const configureStage = page.locator('[data-stage="configure"]')
    const btnNext = page.locator('#btn-next')

    await test.step('select a dependency explicitly and enter configure', async () => {
        await generalStage.locator('#field-id').fill(tenantID)
        await generalStage
            .getByRole('textbox', { name: 'Display Name' })
            .fill('Selection Resume Tenant')
        await generalStage.locator('#field-csp').fill('aws')
        await generalStage.locator('#field-cluster-type').selectOption('ssh')
        await btnNext.click()

        await selectStage.locator('#module-option-command').check()
        await selectStage.locator('#module-option-ssh').check()
        await btnNext.click()
        await expect(configureStage).toBeVisible()
    })

    await test.step('leave without saving module config and resume from the list', async () => {
        await page.getByRole('link', { name: 'View Tenants' }).click()
        await page.getByRole('link', { name: tenantID, exact: true }).click()

        await expect(page).toHaveURL(
            /\/onboarding\?resume=[0-9a-f-]+(?:&tenant=[^&]+)?$/
        )
        await expect(configureStage).toBeVisible()
        await expect(
            configureStage.locator('.onboarding-step[data-step="command"]')
        ).toBeVisible()
        await expect(
            configureStage.locator('.onboarding-step[data-step="ssh"]')
        ).toBeVisible()
    })

    await test.step('retain explicit dependency intent', async () => {
        await page.locator('#btn-back').click()
        const command = selectStage.locator('#module-option-command')
        await expect(command).toBeChecked()
        await expect(command).toBeEnabled()
        await expect(selectStage.locator('#module-option-ssh')).toBeChecked()
        await expect(
            selectStage.locator('#module-option-noderegistry')
        ).toBeDisabled()
    })
})

test('preserves persisted module fields without form controls on resume', async ({
    page,
}) => {
    const tenantUUID = await createResumableTenant(
        page,
        `onboarding-lossless-resume-${Date.now()}`,
        ['ssh']
    )
    const configResponse = await page.request.post(
        `/api/v1/tenant/${tenantUUID}/config/step`,
        {
            data: {
                module_configs_toml: `[ssh]
user = "svc-maestro"
smoke_test_host = "login-01.example.com"
use_ssh_agent = true

[command]
default_timeout = "30s"
execution_method = "ssh"

[noderegistry]
`,
                secrets: {
                    private_key:
                        '{jsonfile_as_file:/workspace/secrets.json:private_key}',
                },
            },
        }
    )
    await expect(configResponse).toBeOK()

    await page.goto(`/onboarding?resume=${tenantUUID}`)
    const configureStage = page.locator('[data-stage="configure"]')
    await expect(configureStage).toBeVisible()

    const sshStep = configureStage.locator('.onboarding-step[data-step="ssh"]')
    await sshStep.locator('.step-header').click()
    await sshStep.locator('.step-done-btn').click()
    await expect(sshStep.getByText('Checks Passed')).toBeVisible()

    await runSshDependencyChecks(configureStage)
    await page.locator('#btn-next').click()
    const settingsStage = page.locator('[data-stage="settings"]')
    await expect(settingsStage).toBeVisible()
    const secretsCard = settingsStage.locator('#secrets-config-card')
    await secretsCard
        .getByRole('button', { name: 'Edit Secrets configuration' })
        .click()
    await expect(
        secretsCard.getByRole('textbox', { name: 'Secret name' })
    ).toHaveValue('private_key')
    await expect(
        secretsCard.getByRole('combobox', { name: 'Source type' })
    ).toHaveValue('jsonfile_as_file')
    await expect(
        secretsCard.getByRole('textbox', { name: 'Source value' })
    ).toHaveValue('/workspace/secrets.json:private_key')
    await page.locator('#btn-next').click()
    await page.waitForURL(new RegExp(`/tenants/${tenantUUID}(?:[?#]|$)`))
    await expect(page.locator('#config-view nve-codeblock')).toContainText(
        'use_ssh_agent = true'
    )
})

test('keeps a list of tables when a module step is saved', async ({ page }) => {
    // A script populator depends on scriptnoderegistrypopulator, so the tenant
    // selects it and every step carries its table.
    const tenantUUID = await createResumableTenant(
        page,
        `onboarding-table-list-${Date.now()}`,
        ['syncnoderegistry', 'scriptnoderegistrypopulator']
    )
    // hardcoded_nodes has no form control, so every save rebuilds it from the
    // stored table. The "bmc.serial" identifier key only survives if quoted.
    const configResponse = await page.request.post(
        `/api/v1/tenant/${tenantUUID}/config/step`,
        {
            data: {
                module_configs_toml: `[scriptnoderegistrypopulator]

[syncnoderegistry]
sync_interval = "5m"
populator = "script"

[[syncnoderegistry.hardcoded_nodes]]
datacenter_node_id = "node-a"
cluster_id = "table-list-cluster"
hostname = "node-a.example.com"

[syncnoderegistry.hardcoded_nodes.identifiers."bmc.serial"]
system_name = "bmc"
system_node_id = "SN-A"

[[syncnoderegistry.hardcoded_nodes]]
datacenter_node_id = "node-b"
cluster_id = "table-list-cluster"
hostname = "node-b.example.com"

[noderegistry]
`,
            },
        }
    )
    await expect(configResponse).toBeOK()

    await page.goto(`/onboarding?resume=${tenantUUID}`)
    const configureStage = page.locator('[data-stage="configure"]')
    await expect(configureStage).toBeVisible()
    const syncStep = configureStage.locator(
        '.onboarding-step[data-step="syncnoderegistry"]'
    )
    await syncStep.locator('.step-header').click()
    await syncStep.getByRole('button', { name: 'Save', exact: true }).click()
    await expect(syncStep.getByText('Saved', { exact: true })).toBeVisible()

    const savedDraft = await loadResumeHTML(page, tenantUUID)
    expect.soft(savedDraft).toContain('"hostname":"node-a.example.com"')
    expect.soft(savedDraft).toContain('"hostname":"node-b.example.com"')
    expect.soft(savedDraft).toContain('"system_node_id":"SN-A"')
})

test('saves a module with nothing to configure when a tenant resumes', async ({
    page,
}) => {
    const tenantUUID = await createResumableTenant(
        page,
        `onboarding-fieldless-resume-${Date.now()}`,
        ['metrics']
    )

    await page.goto(`/onboarding?resume=${tenantUUID}`)
    const configureStage = page.locator('[data-stage="configure"]')
    await expect(configureStage).toBeVisible()
    const metricsStep = configureStage.locator(
        '.onboarding-step[data-step="metrics"]'
    )
    await expect(metricsStep.locator('[data-json-path]')).toHaveCount(0)
    await expect(metricsStep.getByText('Saved', { exact: true })).toBeVisible()
})

// nexus has a parser and no form, since no form field holds its list of
// services, so it stands in for any module whose table has no form card.
// TODO: switch to another module if nexus gets a form; today no other
// module has a parser and no form.
test('keeps a table without a form when a created tenant resumes', async ({
    page,
}) => {
    const tenantUUID = await createResumableTenant(
        page,
        `onboarding-formless-resume-${Date.now()}`,
        ['signalstore']
    )
    const configResponse = await page.request.post(
        `/api/v1/tenant/${tenantUUID}/config/step`,
        {
            data: {
                module_configs_toml: `[signalstore]

[nexus]
services = [{ endpoint = "formless-endpoint", name = "formless-service" }]
`,
            },
        }
    )
    await expect(configResponse).toBeOK()

    // A resume restores a table only into a form card or the Advanced TOML
    // box, and the next save sends only those.
    await page.goto(`/onboarding?resume=${tenantUUID}`)
    const configureStage = page.locator('[data-stage="configure"]')
    await expect(configureStage).toBeVisible()
    const signalstoreStep = configureStage.locator(
        '.onboarding-step[data-step="signalstore"]'
    )
    await expect(signalstoreStep.locator('[data-json-path]')).toHaveCount(0)
    await expect(
        signalstoreStep.getByText('Saved', { exact: true })
    ).toBeVisible()
    expect(await loadResumeHTML(page, tenantUUID)).toContain('formless-service')
})
