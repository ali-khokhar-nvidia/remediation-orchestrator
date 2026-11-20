-- SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
-- SPDX-License-Identifier: Apache-2.0

-- The singleton row serializes catalog changes with dependency admission.
CREATE TABLE nexus_catalogs (
 id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
 created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
 updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
 singleton BOOLEAN NOT NULL UNIQUE DEFAULT TRUE CHECK (singleton),
 revision BIGINT NOT NULL,
 catalog JSONB NOT NULL
);
INSERT INTO nexus_catalogs(singleton,revision,catalog) VALUES (TRUE, 0, '{}');

-- Service generations track deployment availability, never tenant permissions.
-- Retired generations remain as tombstones so re-enabling a service cannot
-- let unfinished retirement terminate its new consumers.
CREATE TABLE nexus_service_generations (
 id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
 created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
 updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
 endpoint TEXT NOT NULL,
 service TEXT NOT NULL,
 introduced_revision BIGINT NOT NULL,
 retired_reason TEXT,
 retired_revision BIGINT
);
CREATE UNIQUE INDEX nexus_service_generations_active ON nexus_service_generations(endpoint,service)
 WHERE retired_reason IS NULL;

CREATE TABLE nexus_dependencies (
 id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
 created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
 updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
 generation_id UUID NOT NULL REFERENCES nexus_service_generations(id),
 tenant_uuid UUID NOT NULL,
 namespace TEXT NOT NULL,
 workflow_id TEXT NOT NULL,
 run_id TEXT NOT NULL,
 settled BOOLEAN NOT NULL DEFAULT FALSE,
 last_checked_at TIMESTAMPTZ NOT NULL DEFAULT '-infinity',
 UNIQUE(generation_id,namespace,workflow_id,run_id)
);
CREATE INDEX nexus_dependencies_unsettled ON nexus_dependencies(generation_id) WHERE NOT settled;
CREATE INDEX nexus_dependencies_check_order ON nexus_dependencies(namespace,tenant_uuid,last_checked_at,generation_id,workflow_id,run_id) WHERE NOT settled;

---- create above / drop below ----
DROP TABLE nexus_dependencies;
DROP TABLE nexus_service_generations;
DROP TABLE nexus_catalogs;
