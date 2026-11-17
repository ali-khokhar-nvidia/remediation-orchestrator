// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package metrics

import (
	"go.opentelemetry.io/otel"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

func init() {
	modules.RegisterConstruct("metrics", func(_ *ModuleConfig, _ *modules.Loader, infra modules.Infra, w worker.Worker) (scriptrt.Module, error) {
		return NewModule(w, otel.GetMeterProvider(), infra.Config.Datacenter, infra.Logger), nil
	})
	// An empty registration offers metrics in onboarding. The form comes
	// from ModuleConfig and the parser from the constructor.
	modules.RegisterModuleDescriptor("metrics", modules.ModuleRegistration{})
}
