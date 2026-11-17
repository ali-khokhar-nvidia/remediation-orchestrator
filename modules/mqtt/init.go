// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"go.temporal.io/sdk/client"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	signalstoremod "github.com/dsx-ai-factory/remediation-orchestrator/modules/signalstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

func init() {
	modules.RegisterConstruct(moduleName, func(cfg *ModuleConfig, l *modules.Loader, infra modules.Infra, w worker.Worker) (scriptrt.Module, error) {
		ss, err := modules.LoadDependency[*signalstoremod.Module](l, signalstoremod.ModuleName)
		if err != nil {
			return nil, fmt.Errorf("mqtt module requires the signalstore module: %w", err)
		}
		var opts []Option
		// Starting machine-state workflows requires the store, runtime and tenant
		// workflow executor. Leave the starter disabled when those aren't available.
		if infra.Store != nil && infra.Runtime != nil {
			if infra.TenantWorkflowExecutor == nil {
				return nil, errors.New("mqtt module requires a tenant workflow executor to start machine-state workflows")
			}
			executeWorkflow := func(ctx context.Context, req core.WorkflowExecutionRequest) (client.WorkflowRun, error) {
				return infra.MaestroCtx(ctx, w).ExecuteWorkflow(ctx, req)
			}
			opts = append(opts, WithMachineStateWorkflowStarter(infra.Store, w.TaskQueue(), executeWorkflow))
		}
		return NewModule(cfg, w, ss, infra.Logger, opts...)
	})
	// The form comes from ModuleConfig. MQTT's json tags match its toml keys,
	// so JSON input decodes straight into the config.
	modules.RegisterModuleDescriptor(moduleName, modules.ModuleRegistration{
		ParseConfig: func(raw json.RawMessage) (modules.ModuleConfig, error) {
			var config ModuleConfig
			if err := json.Unmarshal(raw, &config); err != nil {
				return nil, err
			}
			return &config, nil
		},
	})
}
