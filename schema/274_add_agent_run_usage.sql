-- SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
-- SPDX-License-Identifier: Apache-2.0

ALTER TABLE agent_runs
    ADD COLUMN model TEXT,
    ADD COLUMN tokens_input BIGINT,
    ADD COLUMN tokens_output BIGINT;

---- create above / drop below ----

ALTER TABLE agent_runs
    DROP COLUMN tokens_output,
    DROP COLUMN tokens_input,
    DROP COLUMN model;
