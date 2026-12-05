// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runbooks

import (
	"fmt"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
)

type CreateDirectoryArgs struct {
	nodeID  NodeID
	dirPath string
}

type CreateDirectoryResult struct{}

// CreateDirectory creates a directory on a remote node with the specified path
func CreateDirectoryProdRunbook(ctx workflow.Context, m *Module, args *CreateDirectoryArgs) (*CreateDirectoryResult, error) {
	vDirectoryCreationMethod := workflow.GetVersion(ctx, "runbooks-directory-creation-method", workflow.DefaultVersion, 1)
	switch vDirectoryCreationMethod {
	case workflow.DefaultVersion:
		// It uses sudo with mkdir -p to ensure parent directories are created as needed
		_, err := m.command.ExecuteCommand(ctx, command.ExecuteCommandArgs{
			NodeID:  string(args.nodeID),
			Command: "sudo",
			Args:    []string{"mkdir", "-p", args.dirPath + "/"},
		})
		if err != nil {
			return nil, fmt.Errorf("failed to create directory %s: %w", args.dirPath, err)
		}
		// However, even with -m, mkdir -p doesn't set the group ownership and permissions if the folder already exists.
	case 1:
		// Unlike mkdir -p, install -d can set the group ownership and permissions on the target directory.
		result, err := m.command.ExecuteCommand(ctx, command.ExecuteCommandArgs{
			NodeID:  string(args.nodeID),
			Command: "sudo install -d -o $USER",
			Args: []string{
				"-g", m.maestroGroup,
				"-m", "775",
				args.dirPath,
			},
		})
		if err != nil {
			return nil, fmt.Errorf("failed to execute command to create directory %s using install: %w", args.dirPath, err)
		}
		if result.ExitCode != 0 {
			return nil, fmt.Errorf("command to create directory %s failed with exit code %d and stderr: %s", args.dirPath, result.ExitCode, result.Stderr)
		}
	}

	return &CreateDirectoryResult{}, nil
}
