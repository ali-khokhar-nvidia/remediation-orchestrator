// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package docsync

// restAPIOverviewPage is the generated page that fern/index.template.yml uses as the REST API summary.
const restAPIOverviewPage = "reference/rest-api/overview.mdx"

const restAPIOverview = `---
title: REST API
description: HTTP endpoints exposed by Remediation Orchestrator
---

{/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: Apache-2.0
 */}

The Remediation Orchestrator REST API lets you upload and run scripts, manage workflows, and read operational data such as node history, workflow events, Slurm node state, and screen test results.

Endpoints are grouped by area. Each endpoint page lists its parameters, request body, and responses.

Requests are authenticated, and the scopes a caller holds determine which endpoints it can use. See [Authorization](../../guides/authorization.md) for roles and scopes.
`
