// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package nexuslifecycle tracks deployment-owned service generations and workflow dependencies.
package nexuslifecycle

import (
	"fmt"
	"os"
	"strings"

	"github.com/BurntSushi/toml"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/nexusdiscovery"
)

// Service identifies a handler independently of its operations.
type Service = nexusdiscovery.Service

// TenantConfig is decoded from the tenant's ordinary [modules.nexus] table.
// An empty list enables no services.
type TenantConfig = nexusdiscovery.Config

// Catalog is one immutable revision of the deployment's available services.
// Revision must increase even on rollback. Tenant authorization belongs solely
// to [modules.nexus] in NRO's tenant TOML and is never copied into this inventory.
type Catalog struct {
	Revision    int64     `toml:"revision" json:"revision"`
	Description string    `toml:"description" json:"description"`
	Services    []Service `toml:"services" json:"services"`
}

// Validate checks revision metadata and deployment service registrations.
func (c Catalog) Validate() error {
	if c.Revision <= 0 || strings.TrimSpace(c.Description) == "" {
		return fmt.Errorf("Nexus catalog requires a positive revision and description")
	}
	return (TenantConfig{Services: c.Services}).Validate()
}

// LoadCatalog reads and validates a deployment inventory. Unknown fields,
// including tenant configuration references, are rejected to preserve the
// boundary between deployment lifecycle and tenant authorization.
func LoadCatalog(path string) (Catalog, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Catalog{}, err
	}
	var c Catalog
	md, err := toml.Decode(string(data), &c)
	if err != nil {
		return Catalog{}, err
	}
	if keys := md.Undecoded(); len(keys) > 0 {
		return Catalog{}, fmt.Errorf("unknown Nexus manifest key %s", keys[0])
	}
	return c, c.Validate()
}
