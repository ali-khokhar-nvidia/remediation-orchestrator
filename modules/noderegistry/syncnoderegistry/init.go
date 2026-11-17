// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package syncnoderegistry

import (
	"encoding/json"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/kubernetes"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/metrics"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/nautobot"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry/scriptnoderegistrypopulator"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

func init() {
	modules.RegisterConstruct("syncnoderegistry", func(cfg *ModuleConfig, l *modules.Loader, _ modules.Infra, w worker.Worker) (scriptrt.Module, error) {
		nrMod, err := modules.LoadDependency[*noderegistry.Module](l, "noderegistry")
		if err != nil {
			return nil, err
		}
		metricsMod, err := modules.LoadDependency[*metrics.Module](l, "metrics")
		if err != nil {
			return nil, err
		}

		var scriptPopMod *scriptnoderegistrypopulator.Module
		if mod, ok, err := modules.LoadOptionalDependency[*scriptnoderegistrypopulator.Module](l, "scriptnoderegistrypopulator"); err != nil {
			return nil, err
		} else if ok {
			scriptPopMod = mod
		}

		var k8sMod *kubernetes.Module
		if mod, ok, err := modules.LoadOptionalDependency[*kubernetes.Module](l, kubernetes.ModuleName); err != nil {
			return nil, err
		} else if ok {
			k8sMod = mod
		}

		var nautobotMod *nautobot.Module
		if mod, ok, err := modules.LoadOptionalDependency[*nautobot.Module](l, "nautobot"); err != nil {
			return nil, err
		} else if ok {
			nautobotMod = mod
		}

		return NewModule(
			cfg,
			w,
			nrMod,
			scriptPopMod,
			k8sMod,
			nautobotMod,
			metricsMod,
		)
	})
	modules.RegisterModuleDescriptor("syncnoderegistry", modules.ModuleRegistration{
		ParseConfig: func(raw json.RawMessage) (modules.ModuleConfig, error) {
			var c ModuleConfig
			if err := json.Unmarshal(raw, &c); err != nil {
				return nil, err
			}
			return &c, nil
		},
		ConfigDescriptor: &modules.ModuleConfigDescriptor{
			DisplayName: "Sync Node Registry Module",
			Description: "Periodically syncs the node registry from a populator (e.g. a Starlark script)",
			FieldGroups: []modules.FormFieldGroup{
				{
					Rows: []modules.FormRow{
						{Fields: []modules.FormField{
							{
								ID:          "syncnoderegistry-sync-interval",
								JSONPath:    "sync_interval",
								Label:       "Sync Interval",
								Type:        "duration",
								Placeholder: "e.g. 300s, 5m, 1h",
								HelpText:    "How often to run the populator and sync the node registry",
								Required:    true,
							},
							{
								ID:          "syncnoderegistry-populator",
								JSONPath:    "populator",
								Label:       "Populator",
								Type:        "text",
								Placeholder: "script",
								HelpText:    "Source used to populate node registry rows; 'script' or 'kubernetes' are supported. Select that module too: script needs Script Node Registry Populator and kubernetes needs Kubernetes Module",
								Required:    true,
							},
						}},
						{Fields: []modules.FormField{
							{
								ID:          "syncnoderegistry-hostname-tag-patterns",
								JSONPath:    "hostname_tag_patterns",
								Label:       "Hostname Tag Patterns",
								Type:        "key_value_map",
								Placeholder: "scontrol-host = .*-login.*",
								HelpText:    "One `tag = hostname_regex` pair per line; nodes whose hostname matches the regex get the tag",
							},
						}},
					},
				},
			},
		},
	})
}
