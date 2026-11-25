-- SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
-- SPDX-License-Identifier: Apache-2.0

-- The owning phase lets transition reads keep credit for earlier phases.
ALTER TABLE screentest_pipeline_resets ADD COLUMN restart_phase TEXT;

---- create above / drop below ----

ALTER TABLE screentest_pipeline_resets DROP COLUMN restart_phase;
