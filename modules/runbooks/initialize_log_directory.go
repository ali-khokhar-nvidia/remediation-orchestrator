// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runbooks

import (
	"fmt"
	"path"
	"time"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
)

type initializeLogDirectoryArgs struct {
	config *ClusterConfig
	nodeID NodeID
}

type initializeLogDirectoryResult struct {
	logOutputPath string
}

func initializeLogDirectoryImpl(ctx workflow.Context, m *Module, args *initializeLogDirectoryArgs) (*initializeLogDirectoryResult, error) {
	runID := workflow.GetInfo(ctx).WorkflowExecution.RunID
	logOutputPath := path.Join(args.config.LogOutputBasePath, runID)

	res, err := m.command.ExecuteCommand(ctx, command.ExecuteCommandArgs{
		NodeID:  string(args.nodeID),
		Command: "sudo install -d -o $USER -m 1770",
		Args:    []string{logOutputPath},
		Timeout: 5 * time.Minute,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to execute command to create the log directory: %w", err)
	}

	if res.ExitCode != 0 {
		return nil, fmt.Errorf("the command failed to create log directory at %s", logOutputPath)
	}

	return &initializeLogDirectoryResult{
		logOutputPath: logOutputPath,
	}, nil
}
