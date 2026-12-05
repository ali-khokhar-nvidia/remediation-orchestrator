// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runbooks

import (
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
)

func TestCollectNodeDiagnosticsUsesSharedUploader(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name                string
		uploadErr           error
		missingFiletransfer bool
		wantErr             bool
		wantCleanup         bool
	}{
		{name: "upload succeeds and cleans up", wantCleanup: true},
		{name: "upload failure fails collection without cleanup", uploadErr: errors.New("upload rejected"), wantErr: true},
		{name: "missing filetransfer fails collection without cleanup", missingFiletransfer: true, wantErr: true},
	}

	for _, test := range tests {
		test := test
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			executor := &recordingCommandExecutor{}
			uploader := &recordingFiletransfer{err: test.uploadErr}
			m := &Module{
				command: executor,
				nodeRegistry: &mockRegistry{node: &noderegistry.DatacenterNode{
					DatacenterNodeID: "node-1",
				}},
				createDirectoryImpl: func(_ workflow.Context, _ *Module, _ *CreateDirectoryArgs) (*CreateDirectoryResult, error) {
					return &CreateDirectoryResult{}, nil
				},
			}
			if !test.missingFiletransfer {
				m.filetransfer = uploader
			}

			testSuite := &testsuite.WorkflowTestSuite{}
			env := testSuite.NewTestWorkflowEnvironment()
			env.OnGetVersion(uploadDirectoryChangeID, workflow.Version(1), workflow.Version(1)).Return(workflow.Version(1)).Once()
			defer env.AssertExpectations(t)
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				result, err := collectNodeDiagnostics(ctx, m, &NodeDiagnosticsArgs{
					Config:       &ClusterConfig{},
					NodeHostname: "node.example.test",
				})
				if err == nil && result.StoragePrefix == "" {
					return errors.New("node diagnostics returned an empty storage prefix")
				}
				return err
			})

			err := env.GetWorkflowError()
			if test.wantErr {
				if err == nil || !strings.Contains(err.Error(), "failed to upload node diagnostics") {
					t.Fatalf("collectNodeDiagnostics() error = %v, want upload failure", err)
				}
			} else if err != nil {
				t.Fatalf("collectNodeDiagnostics() error = %v", err)
			}
			wantUploadCalls := 1
			if test.missingFiletransfer {
				wantUploadCalls = 0
			}
			if len(uploader.args) != wantUploadCalls {
				t.Fatalf("filetransfer calls = %d, want %d", len(uploader.args), wantUploadCalls)
			}
			if wantUploadCalls == 1 {
				got := uploader.args[0]
				if got.NodeID != "node-1" || got.Prefix == "" || got.Directory != filepath.Join("/tmp", got.Prefix) || got.ClearAfterSuccess {
					t.Errorf("filetransfer args = %#v, want node diagnostics upload arguments", got)
				}
			}

			cleanupCalled := false
			for _, call := range executor.calls {
				if call.Command == "rm -rf" && len(call.Args) == 1 && strings.HasPrefix(call.Args[0], "/tmp/") {
					cleanupCalled = true
				}
			}
			if cleanupCalled != test.wantCleanup {
				t.Errorf("cleanup called = %t, want %t", cleanupCalled, test.wantCleanup)
			}
		})
	}
}
