// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package onboarding

import (
	"encoding/json"
	"log"
	"os"
	"testing"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"

	_ "github.com/dsx-ai-factory/remediation-orchestrator/modules/all"
	_ "github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
	_ "github.com/dsx-ai-factory/remediation-orchestrator/modules/featureflags"
	_ "github.com/dsx-ai-factory/remediation-orchestrator/modules/history"
	_ "github.com/dsx-ai-factory/remediation-orchestrator/modules/kubernetes"
	_ "github.com/dsx-ai-factory/remediation-orchestrator/modules/metrics"
	_ "github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
	_ "github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry/scriptnoderegistrypopulator"
	_ "github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry/syncnoderegistry"
	_ "github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/results"
	_ "github.com/dsx-ai-factory/remediation-orchestrator/modules/signalstore"
	_ "github.com/dsx-ai-factory/remediation-orchestrator/modules/slurm"
	_ "github.com/dsx-ai-factory/remediation-orchestrator/modules/teleport"
)

// parserOnlyTestModule has a parser and no form, so tenants can configure it
// only as raw TOML. Tests use it instead of a real module that may gain a form.
const parserOnlyTestModule = "onboardingparseronly"

type parserOnlyTestConfig struct {
	Endpoint string `toml:"endpoint" json:"endpoint"`
}

func (parserOnlyTestConfig) Validate() error { return nil }

func init() {
	modules.RegisterModuleDescriptor(parserOnlyTestModule, modules.ModuleRegistration{
		ParseConfig: func(raw json.RawMessage) (modules.ModuleConfig, error) {
			var c parserOnlyTestConfig
			if err := json.Unmarshal(raw, &c); err != nil {
				return nil, err
			}
			return &c, nil
		},
	})
}

func TestMain(m *testing.M) {
	code := m.Run()
	if err := dbtest.CleanupTestProcess(); err != nil {
		log.Printf("dbtest cleanup failed: %v", err)
		if code == 0 {
			code = 1
		}
	}
	os.Exit(code)
}
