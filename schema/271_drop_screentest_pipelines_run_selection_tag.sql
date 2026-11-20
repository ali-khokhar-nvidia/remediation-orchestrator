-- SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
-- SPDX-License-Identifier: Apache-2.0

-- A pipeline's name is its run-selection tag: one identity, never reused, so the
-- separate tag column and its unique index restate what uq_screentest_pipelines_name
-- already holds
DROP INDEX IF EXISTS uq_screentest_pipelines_run_selection_tag;

ALTER TABLE screentest_pipelines DROP COLUMN IF EXISTS run_selection_tag;

---- create above / drop below ----

-- Every row registered since the up migration carries its tag as its name
ALTER TABLE screentest_pipelines ADD COLUMN IF NOT EXISTS run_selection_tag TEXT;

UPDATE screentest_pipelines SET run_selection_tag = name WHERE run_selection_tag IS NULL;

ALTER TABLE screentest_pipelines ALTER COLUMN run_selection_tag SET NOT NULL;

CREATE UNIQUE INDEX IF NOT EXISTS uq_screentest_pipelines_run_selection_tag
    ON screentest_pipelines (tenant_uuid, run_selection_tag);
