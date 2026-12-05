// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runbooks

import (
	"fmt"
	"log/slog"
	"path/filepath"
	"strings"
	"time"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/filetransfer"
)

type NodeDiagnosticsArgs struct {
	Config       *ClusterConfig
	NodeHostname string
}

type NodeDiagnosticsResult struct {
	StoragePrefix string
}

var nodeDiagnosticCommands = []string{
	"rdma link",
	"mst status -v",
	"nvidia-smi",
	"nvidia-smi -q",
	"nvidia-smi nvlink -s",
	"sudo nvidia-bug-report.sh", // creates a file nvidia-bug-report.log.gz in the CWD
	"sos report --batch",
	"sos report -q --batch",
	"rdma dev",
	"ip a",
	"dmesg -T",
	"mlxlink",
}

var nodeDiagnosticLogs = []string{
	"/var/log/syslog",
	"/var/log/messages",
}

func collectNodeDiagnostics(ctx workflow.Context, m *Module, args *NodeDiagnosticsArgs) (*NodeDiagnosticsResult, error) {
	ctx, testID := withTestID(ctx, "node_diagnostics")
	node, getNodeErr := m.nodeRegistry.GetNodeByHostname(ctx, args.Config.ClusterID, args.NodeHostname)
	if getNodeErr != nil {
		return nil, getNodeErr
	}
	nodeID := NodeID(node.DatacenterNodeID)

	outputPathPrefix := filepath.Join("/tmp", string(testID))

	// create the remote output directory
	m.createDirectoryImpl(ctx, m, &CreateDirectoryArgs{
		nodeID:  nodeID,
		dirPath: outputPathPrefix + "/",
	})

	// perform diagnostic commands
	for _, cmd := range nodeDiagnosticCommands {
		ouputFilename := fmt.Sprintf("%s.log", strings.ReplaceAll(cmd, " ", "_"))
		outputFilePath := filepath.Join(outputPathPrefix, ouputFilename)

		var commandString string
		var commandArgs []string
		if strings.Contains(cmd, "nvidia-bug-report.sh") {
			// nvidia-bug-report.sh writes to a file instead of printing its results to stdout
			commandString = cmd + " --output-file"
			commandArgs = []string{filepath.Join(outputPathPrefix, "nvidia-bug-report.log.gz")}
		} else {
			commandString = cmd + " >"
			commandArgs = []string{outputFilePath}
		}

		result, err := m.command.ExecuteCommand(ctx, command.ExecuteCommandArgs{
			NodeID:  string(nodeID),
			Command: commandString,
			Args:    commandArgs,
			Timeout: 1 * time.Hour,
		})
		if err != nil {
			return nil, err
		}
		if result.ExitCode == 127 {
			// command not found. Skip this and move on.
			slog.Error("command not found on remote node", "command", cmd, "clusterID", args.Config.ClusterID, "hostname", args.NodeHostname)
			m.command.ExecuteCommand(ctx, command.ExecuteCommandArgs{
				NodeID:  string(nodeID),
				Command: fmt.Sprintf(`echo "command not found: %s" >`, cmd),
				Args:    []string{outputFilePath},
			})
			continue
		}
		if result.ExitCode != 0 {
			slog.Error("command failed", "command", cmd, "clusterID", args.Config.ClusterID, "hostname", args.NodeHostname, "exitCode", result.ExitCode)
			// don't fail the workflow if a diagnostic command fails
			continue
		}
	}

	// copy non-command logs to output directory
	for _, logFilePath := range nodeDiagnosticLogs {
		outputFilePath := filepath.Join(outputPathPrefix, strings.ReplaceAll(strings.TrimPrefix(logFilePath, "/"), "/", "_"))
		result, err := m.command.ExecuteCommand(ctx, command.ExecuteCommandArgs{
			NodeID:  string(nodeID),
			Command: `run() { sudo cp "$1" "$2" && sudo chmod 644 "$2"; }; run`,
			Args:    []string{logFilePath, outputFilePath},
			Timeout: 1 * time.Hour,
		})
		if err != nil {
			return nil, err
		}
		if result.ExitCode != 0 {
			return nil, fmt.Errorf("failed to copy file %s to output directory. exit code: %d", logFilePath, result.ExitCode)
		}
	}

	objectStorePrefix := string(testID)

	// upload the results to the object store
	recordUploadDirectoryVersion(ctx)
	if m.filetransfer == nil {
		return nil, fmt.Errorf("failed to upload node diagnostics: filetransfer module is required for directory uploads")
	}
	uploadErr := m.filetransfer.UploadDirectory(ctx, filetransfer.UploadDirectoryArgs{
		NodeID:    string(nodeID),
		Directory: outputPathPrefix,
		Prefix:    objectStorePrefix,
	})
	if uploadErr != nil {
		return nil, fmt.Errorf("failed to upload node diagnostics: %w", uploadErr)
	}

	// clean up the remote output directory
	m.command.ExecuteCommand(ctx, command.ExecuteCommandArgs{
		NodeID:  string(nodeID),
		Command: "rm -rf",
		Args:    []string{outputPathPrefix},
	})

	return &NodeDiagnosticsResult{StoragePrefix: objectStorePrefix}, nil
}
