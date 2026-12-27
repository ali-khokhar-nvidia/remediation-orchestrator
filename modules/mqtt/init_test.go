// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"strings"
	"testing"

	"github.com/neilotoole/slogt"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	signalstoremod "github.com/dsx-ai-factory/remediation-orchestrator/modules/signalstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store/mockstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

// constructRegistered builds mqtt through its registered constructor, with
// signalstore in the loader.
func constructRegistered(t *testing.T, infra modules.Infra, w worker.Worker) (scriptrt.Module, error) {
	t.Helper()
	r, ok := modules.LookupConstruct(moduleName)
	if !ok {
		t.Fatal("mqtt is not registered")
	}
	l := modules.NewLoader(modules.ModuleSpec{Name: signalstoremod.ModuleName, Load: func(*modules.Loader) (modules.ModuleFeatures, error) {
		return modules.ModuleFeatures{Name: signalstoremod.ModuleName, Module: newTestSignalstoreModule(w)}, nil
	}})
	return r.Construct(&ModuleConfig{BrokerURL: "tcp://test:1883"}, l, infra, w)
}

func TestRegisteredConstructorWiresTheMachineStateStarterOnlyWithFullInfra(t *testing.T) {
	t.Parallel()
	fullInfra := func(t *testing.T) modules.Infra {
		infra := modules.Infra{
			Logger:                 slogt.New(t),
			Store:                  mockstore.NewMockStore(mockstore.MockStoreData{}),
			TenantWorkflowExecutor: workflowexec.NewTenantExecutor(workflowexec.ModeSingle),
		}
		infra.SetRuntime(&scriptrt.Runtime{})
		return infra
	}
	tests := []struct {
		name        string
		infra       func(*testing.T) modules.Infra
		wantStarter bool
		wantErr     string
	}{
		{
			name:        "store, runtime and executor present",
			infra:       fullInfra,
			wantStarter: true,
		},
		{
			name: "no store",
			infra: func(t *testing.T) modules.Infra {
				infra := fullInfra(t)
				infra.Store = nil
				return infra
			},
		},
		{
			name: "no runtime",
			infra: func(t *testing.T) modules.Infra {
				infra := fullInfra(t)
				infra.SetRuntime(nil)
				return infra
			},
		},
		{
			name: "store and runtime without a tenant workflow executor",
			infra: func(t *testing.T) modules.Infra {
				infra := fullInfra(t)
				infra.TenantWorkflowExecutor = nil
				return infra
			},
			wantErr: "mqtt module requires a tenant workflow executor",
		},
	}
	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			infra := tc.infra(t)
			w := worker.NewMockWorker()
			built, err := constructRegistered(t, infra, w)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("Construct() error = %v, want it to contain %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("Construct() error = %v", err)
			}
			m, ok := built.(*Module)
			if !ok {
				t.Fatalf("Construct() built %T, want *Module", built)
			}
			if got := m.runtime.executeWorkflow != nil; got != tc.wantStarter {
				t.Fatalf("machine-state starter wired = %t, want %t", got, tc.wantStarter)
			}
			if !tc.wantStarter {
				return
			}
			if m.runtime.machineStateEntrypoints != infra.Store {
				t.Errorf("machine-state entrypoints = %v, want the infra store", m.runtime.machineStateEntrypoints)
			}
			if m.runtime.taskQueue != w.TaskQueue() {
				t.Errorf("task queue = %q, want %q", m.runtime.taskQueue, w.TaskQueue())
			}
		})
	}
}
