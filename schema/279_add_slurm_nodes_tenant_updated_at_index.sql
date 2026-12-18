-- SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
-- SPDX-License-Identifier: Apache-2.0

---- tern: disable-tx ----

-- A failed earlier attempt can leave an invalid index under this name.
DROP INDEX CONCURRENTLY IF EXISTS idx_slurm_nodes_tenant_updated_at;

-- WaitForSlurmUpdates polls MAX(updated_at) scoped by tenant_uuid on a fixed
-- interval. Without this index each poll scans all slurm_nodes rows for the
-- tenant instead of seeking the latest entry in the index.
CREATE INDEX CONCURRENTLY idx_slurm_nodes_tenant_updated_at
    ON slurm_nodes (tenant_uuid, updated_at);

---- create above / drop below ----

---- tern: disable-tx ----

DROP INDEX CONCURRENTLY IF EXISTS idx_slurm_nodes_tenant_updated_at;
