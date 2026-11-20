-- SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
-- SPDX-License-Identifier: Apache-2.0

CREATE TABLE orchestration_runs (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_uuid UUID NOT NULL,
    orchestration_type TEXT NOT NULL CHECK (btrim(orchestration_type) <> ''),
    script_id UUID NOT NULL,
    script_name TEXT NOT NULL CHECK (btrim(script_name) <> ''),
    callback_name TEXT NOT NULL CHECK (btrim(callback_name) <> ''),
    workflow_name TEXT NOT NULL CHECK (btrim(workflow_name) <> ''),
    source TEXT NOT NULL CHECK (btrim(source) <> ''),
    fact TEXT NOT NULL CHECK (btrim(fact) <> ''),
    system_key TEXT NOT NULL CHECK (btrim(system_key) <> ''),
    fact_observed_at TIMESTAMPTZ NOT NULL,
    workflow_id TEXT NOT NULL CHECK (btrim(workflow_id) <> ''),
    temporal_run_id TEXT CHECK (btrim(temporal_run_id) <> ''),
    launch_attempted_at TIMESTAMPTZ,
    ingestion_deadline TIMESTAMPTZ NOT NULL,
    ingestion_state TEXT NOT NULL DEFAULT 'INGESTING' CHECK (
        ingestion_state IN ('INGESTING', 'BLOCKED', 'ACCEPTED', 'SKIPPED', 'INGESTION_FAILED', 'INGESTION_TIMEOUT')
    ),
    ingestion_reason TEXT NOT NULL DEFAULT '',
    ingestion_completed_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (tenant_uuid, orchestration_type, workflow_id),
    CHECK ((ingestion_state IN ('INGESTING', 'BLOCKED')) = (ingestion_completed_at IS NULL)),
    CHECK (ingestion_state <> 'BLOCKED' OR (launch_attempted_at IS NULL AND temporal_run_id IS NULL)),
    CHECK (ingestion_state NOT IN ('SKIPPED', 'BLOCKED') OR btrim(ingestion_reason) <> '')
);

CREATE INDEX idx_orchestration_runs_state
    ON orchestration_runs (tenant_uuid, orchestration_type, ingestion_state, updated_at DESC);

CREATE INDEX idx_orchestration_runs_ingestion_deadline
    ON orchestration_runs (tenant_uuid, orchestration_type, ingestion_deadline)
    WHERE ingestion_state = 'INGESTING';

CREATE INDEX idx_orchestration_runs_unconfirmed_launch
    ON orchestration_runs (tenant_uuid, orchestration_type, created_at)
    WHERE temporal_run_id IS NULL AND ingestion_state = 'INGESTING';

---- create above / drop below ----

DROP TABLE orchestration_runs;
