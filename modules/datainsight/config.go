// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package datainsight

import "fmt"

// ModuleConfig contains configuration for the datainsight module.
//
//moduleforms:title Data Insight
//moduleforms:summary Copies selected PostgreSQL tables to Databricks Delta tables on a schedule
type ModuleConfig struct {
	// Enabled remains for legacy configuration compatibility; snapshot registration
	// depends on the integration settings, so false does not disable snapshots.
	Enabled bool `toml:"enabled" form:"-"`

	// ZerobusEndpoint is the Databricks Zerobus REST endpoint that receives the
	// rows. Snapshots run only when zerobus_endpoint, databricks_http_path and
	// databricks_pat are all set. List the tables to copy in Advanced Config as
	// [[datainsight.snapshot_tables]] entries, since a [datainsight] table there
	// clashes with the one this form writes.
	ZerobusEndpoint string `toml:"zerobus_endpoint"`
	// DatabricksWorkspace is the Databricks workspace URL. Required with
	// zerobus_endpoint.
	DatabricksWorkspace string `toml:"databricks_workspace_url" form:"label=Databricks Workspace URL"`
	// DatabricksWorkspaceID is the numeric workspace ID. Required with
	// zerobus_endpoint.
	DatabricksWorkspaceID string `toml:"databricks_workspace_id"`
	// DatabricksCatalog is the Databricks catalog that holds the Delta
	// tables. Required with zerobus_endpoint.
	DatabricksCatalog string `toml:"databricks_catalog"`
	// DatabricksSchema is the schema in databricks_catalog that holds the
	// Delta tables. Required with zerobus_endpoint.
	DatabricksSchema string `toml:"databricks_schema"`
	// DatabricksClientID is the service principal's OAuth client ID, used to
	// ingest rows and granted access to each table. Required with
	// zerobus_endpoint.
	DatabricksClientID string `toml:"databricks_client_id"`
	// DatabricksClientSecret is the OAuth secret for databricks_client_id.
	// Required with zerobus_endpoint.
	DatabricksClientSecret string `toml:"databricks_client_secret" form:"secret"`
	// DatabricksHTTPPath is the SQL warehouse HTTP path, such as
	// /sql/1.0/warehouses/<id>, used to create the Delta tables. Snapshots
	// need it.
	DatabricksHTTPPath string `toml:"databricks_http_path"`
	// DatabricksPAT is the personal access token for the SQL warehouse.
	// Snapshots need it.
	DatabricksPAT string `toml:"databricks_pat" form:"secret"`

	// SnapshotTargets keeps exports opt-in so enabling the integration
	// does not automatically copy every PostgreSQL table.
	// TODO: let the form edit snapshot_tables once moduleforms supports lists
	// of tables.
	SnapshotTargets []SnapshotTarget `toml:"snapshot_tables" form:"-"`
}

// SnapshotTarget is one row of the [[modules.datainsight.snapshot_tables]]
// array. Only Table is required; zero MaxRows defaults to 10000. Negative
// MaxRows remains unlimited for legacy configurations. OrderBy is optional
// (empty string = no ORDER BY in the snapshot query).
type SnapshotTarget struct {
	Table   string `toml:"table"`
	MaxRows int    `toml:"max_rows"`
	OrderBy string `toml:"order_by"`
}

// InitDefaults initializes default values for the config.
func (mc *ModuleConfig) InitDefaults() {
	if !mc.Enabled {
		mc.Enabled = true
	}
}

// Validate checks snapshot targets and requires Databricks configuration when
// zerobus_endpoint is set.
func (mc ModuleConfig) Validate() error {
	if mc.ZerobusEndpoint != "" {
		if mc.DatabricksWorkspace == "" {
			return fmt.Errorf("databricks_workspace_url is required when zerobus_endpoint is set")
		}
		if mc.DatabricksWorkspaceID == "" {
			return fmt.Errorf("databricks_workspace_id is required when zerobus_endpoint is set")
		}
		if mc.DatabricksCatalog == "" {
			return fmt.Errorf("databricks_catalog is required when zerobus_endpoint is set")
		}
		if mc.DatabricksSchema == "" {
			return fmt.Errorf("databricks_schema is required when zerobus_endpoint is set")
		}
		if mc.DatabricksClientID == "" || mc.DatabricksClientSecret == "" {
			return fmt.Errorf("databricks_client_id and databricks_client_secret are required when zerobus_endpoint is set")
		}
	}
	for i, t := range mc.SnapshotTargets {
		if !validTableName.MatchString(t.Table) {
			return fmt.Errorf("snapshot_tables[%d]: invalid table name %q", i, t.Table)
		}
		if t.OrderBy != "" && !validOrderBy.MatchString(t.OrderBy) {
			return fmt.Errorf("snapshot_tables[%d] (table=%q): invalid order_by %q", i, t.Table, t.OrderBy)
		}
	}
	return nil
}
