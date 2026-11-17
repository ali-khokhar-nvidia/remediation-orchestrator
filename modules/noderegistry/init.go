// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package noderegistry

import (
	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/metrics"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/knowledge"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

// processSyncRunBuffers holds atomic-sync batches for every build in the
// process. Activity dispatch rebuilds a tenant's modules when the tenant's
// config version changes, so buffer_nodes and commit_buffered_nodes for one
// sync run can reach different builds and must find the same buffers.
// Entries are keyed by tenant and sync run, so tenants never read each
// other's batches.
var processSyncRunBuffers = NewSyncRunBuffers()

func init() {
	modules.RegisterConstruct("noderegistry", func(cfg *ModuleConfig, l *modules.Loader, infra modules.Infra, w worker.Worker) (scriptrt.Module, error) {
		metricsMod, err := modules.LoadDependency[*metrics.Module](l, "metrics")
		if err != nil {
			return nil, err
		}
		return NewModule(w, infra.Pool, metricsMod, infra.Store, knowledge.New(infra.Pool), cfg, infra.Config.ClusterID, processSyncRunBuffers, infra.TenantWorkflowExecutor)
	})
	// An empty registration offers noderegistry in onboarding. The form comes
	// from ModuleConfig and the parser from the constructor.
	modules.RegisterModuleDescriptor("noderegistry", modules.ModuleRegistration{})
}
