// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package jira

import (
	"strconv"
	"strings"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
)

// AssetsWorkspace is a (connection, workspace) scope for Atlassian Assets.
// Pure data at construction; no API call needed to build the handle.
type AssetsWorkspace struct {
	ConnectionName string
	WorkspaceID    string
}

func (ws *AssetsWorkspace) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"workspace_id": scriptrt.MakeStarValue("The Assets workspace id.", ws.WorkspaceID),
		"connection":   connectionFn(ws.ConnectionName),
		"objects": scriptrt.MakeStarFn("Query asset objects using AQL.",
			[]scriptrt.Param{
				{Name: "aql", Doc: "An AQL query string."},
			},
			[]scriptrt.Return{{Name: "assets", Doc: "A list of matching Asset objects."}},
			func(ctx workflow.Context, aql string) ([]*Asset, error) {
				return ws.Objects(ctx, aql)
			}),
		"object": scriptrt.MakeStarFn("Fetch a single asset object by id.",
			[]scriptrt.Param{
				{Name: "id", Doc: "The numeric object id."},
			},
			[]scriptrt.Return{{Name: "asset", Doc: "The Asset object."}},
			func(ctx workflow.Context, id string) (*Asset, error) {
				return ws.Object(ctx, id)
			}),
	}
}

func (ws *AssetsWorkspace) Objects(ctx workflow.Context, aql string) ([]*Asset, error) {
	fn := temporalutil.NewExecuteActivityFunc[assetsFilterArgs, assetsFilterResult](
		ModuleName, ActivityAssetsFilter, nil, temporalutil.DefaultFastTimeout)
	result, err := fn(ctx, assetsFilterArgs{
		ConnectionName: ws.ConnectionName,
		WorkspaceID:    ws.WorkspaceID,
		AQL:            aql,
	}).Get(ctx)
	if err != nil {
		return nil, err
	}
	return result.Assets, nil
}

func (ws *AssetsWorkspace) Object(ctx workflow.Context, id string) (*Asset, error) {
	fn := temporalutil.NewExecuteActivityFunc[assetsGetArgs, assetsGetResult](
		ModuleName, ActivityAssetsGet, nil, temporalutil.DefaultFastTimeout)
	result, err := fn(ctx, assetsGetArgs{
		ConnectionName: ws.ConnectionName,
		WorkspaceID:    ws.WorkspaceID,
		ObjectID:       id,
	}).Get(ctx)
	if err != nil {
		return nil, err
	}
	return result.Asset, nil
}

// Asset is a single Atlassian Assets object.
type Asset struct {
	ConnectionName string `json:"connection_name,omitempty"`
	WorkspaceID    string `json:"workspace_id,omitempty"`
	ID             string `json:"id,omitempty"`
	GlobalID       string `json:"global_id,omitempty"`
}

func (a *Asset) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"id":           scriptrt.MakeStarValue("The numeric object id.", a.ID),
		"global_id":    scriptrt.MakeStarValue("The globally-unique id (workspaceID:objectID).", a.GlobalID),
		"workspace_id": scriptrt.MakeStarValue("The workspace this object belongs to.", a.WorkspaceID),
		"ref": scriptrt.MakeStarFn("Return a reference dict for use in Asset-type Jira fields.",
			nil,
			[]scriptrt.Return{{Name: "ref", Doc: `{"id": globalID, "objectId": id, "workspaceId": wsID}`}},
			func() (map[string]any, error) {
				return map[string]any{
					"id":          a.GlobalID,
					"objectId":    a.ID,
					"workspaceId": a.WorkspaceID,
				}, nil
			}),
		"fields": scriptrt.MakeStarFn("Fetch specific field values for this asset.",
			[]scriptrt.Param{
				{Name: "fields", Doc: "Field names to fetch. Empty list returns all fields.", Default: []string{}},
			},
			[]scriptrt.Return{{Name: "values", Doc: "A dict of field name to value."}},
			func(ctx workflow.Context, fields []string) (map[string]any, error) {
				fn := temporalutil.NewExecuteActivityFunc[assetsFieldsArgs, assetsFieldsResult](
					ModuleName, ActivityAssetsFields, nil, temporalutil.DefaultFastTimeout)
				result, err := fn(ctx, assetsFieldsArgs{
					ConnectionName: a.ConnectionName,
					WorkspaceID:    a.WorkspaceID,
					ObjectID:       a.ID,
					Fields:         fields,
				}).Get(ctx)
				if err != nil {
					return nil, err
				}
				return result.Values, nil
			}),
	}
}

// reduceAssetFieldValues coerces attribute values from the Atlassian objects
// API into Go types. Values arrive as strings; the schema's DefaultType.Name
// drives the conversion.
func reduceAssetFieldValues(typeName string, rawValues []string) any {
	var vals []any
	for _, v := range rawValues {
		if v == "" {
			continue
		}
		switch strings.ToLower(typeName) {
		case "boolean":
			if b, err := strconv.ParseBool(v); err == nil {
				vals = append(vals, b)
			}
		case "integer":
			if n, err := strconv.ParseInt(v, 10, 64); err == nil {
				vals = append(vals, n)
			}
		case "float":
			if f, err := strconv.ParseFloat(v, 64); err == nil {
				vals = append(vals, f)
			}
		default:
			vals = append(vals, v)
		}
	}
	switch len(vals) {
	case 0:
		return nil
	case 1:
		return vals[0]
	default:
		return vals
	}
}
