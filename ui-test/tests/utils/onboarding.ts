// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

import { expect } from '@/utils/fixtures'
import type { Locator } from '@playwright/test'

// ssh declares command + noderegistry as dependencies, so selecting ssh
// auto-locks both and surfaces their config steps. Neither registers smoke
// tests, so each shows a Save action that persists config and marks the step
// "Saved" rather than "Checks Passed". The submit gate requires every visible
// step to be done, so onboarding flows that Complete Onboarding must save
// these dep steps too. command has required fields (default_timeout,
// execution_method) with no valid empty default, so it must be filled before
// saving; noderegistry has no required fields and saves blank.
export async function runSshDependencyChecks(
    configureStage: Locator
): Promise<void> {
    const command = configureStage.locator(
        '.onboarding-step[data-step="command"]'
    )
    await command.locator('.step-header').click()
    await command.getByLabel('Default Timeout').fill('30s')
    await command.getByLabel('Execution Method').fill('ssh')
    await command.locator('.step-done-btn').click()
    await expect(command.getByText('Saved')).toBeVisible()

    const noderegistry = configureStage.locator(
        '.onboarding-step[data-step="noderegistry"]'
    )
    await noderegistry.locator('.step-header').click()
    await noderegistry.locator('.step-done-btn').click()
    await expect(noderegistry.getByText('Saved')).toBeVisible()
}
