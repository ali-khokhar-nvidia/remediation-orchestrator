// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runbooks

import (
	"fmt"
	"strings"
	"time"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/filetransfer"
	report "github.com/dsx-ai-factory/remediation-orchestrator/sdk/testreport"
)

const (
	defaultFieldiagPath = "/raid/scratch/FD"
	defaultLogPath      = "/tmp/logs"
)

type fieldDiagsArgs struct {
	config *ClusterConfig
	nodeID NodeID
}

func setupPaths(ctx workflow.Context, m *Module, args *fieldDiagsArgs) (string, string, error) {
	now := workflow.Now(ctx)
	timestamp := fmt.Sprintf("%02d%02d%02d-%02d%02d%02d",
		now.Year()%100, now.Month(), now.Day(),
		now.Hour(), now.Minute(), now.Second())

	logPath := fmt.Sprintf("%s/%s", defaultLogPath, timestamp)
	outputPath := fmt.Sprintf("%s/%s-fieldiag.out", defaultLogPath, timestamp)

	_, err := m.createDirectoryImpl(ctx, m, &CreateDirectoryArgs{
		nodeID:  args.nodeID,
		dirPath: defaultFieldiagPath,
	})
	if err != nil {
		return "", "", fmt.Errorf("failed to create fieldiag directory: %w", err)
	}

	_, err = m.createDirectoryImpl(ctx, m, &CreateDirectoryArgs{
		nodeID:  args.nodeID,
		dirPath: logPath,
	})
	if err != nil {
		return "", "", fmt.Errorf("failed to create log directory: %w", err)
	}

	return logPath, outputPath, nil
}

func setupDiagnosticEnv(ctx workflow.Context, m *Module, args *fieldDiagsArgs) error {
	_, err := m.command.ExecuteCommand(ctx, command.ExecuteCommandArgs{
		NodeID:  string(args.nodeID),
		Command: "sudo",
		Args:    []string{"rsync", "-av", "--delete", "--exclude", "logs", args.config.FieldiagSrc + "/", defaultFieldiagPath + "/"},
		Timeout: 3 * time.Hour,
	})
	if err != nil {
		return fmt.Errorf("failed to rsync diagnostic files: %w", err)
	}

	_, err = m.command.ExecuteCommand(ctx, command.ExecuteCommandArgs{
		NodeID:  string(args.nodeID),
		Command: "echo -e blacklist nvidia\ninstall nvidia /bin/false | sudo tee /etc/modprobe.d/nvidia-disable.conf > /dev/null",
	})
	if err != nil {
		return fmt.Errorf("failed to create nvidia-disable.conf: %w", err)
	}

	_, err = m.command.ExecuteCommand(ctx, command.ExecuteCommandArgs{
		NodeID:  string(args.nodeID),
		Command: "sudo",
		Args:    []string{"chmod", "-R", "755", defaultFieldiagPath + "/unloaddriver.sh"},
	})
	if err != nil {
		return fmt.Errorf("failed to make unloaddriver.sh executable: %w", err)
	}

	result, err := m.command.ExecuteCommand(ctx, command.ExecuteCommandArgs{
		NodeID:  string(args.nodeID),
		Command: "lsmod | grep nvidia",
	})
	if err == nil && result.ExitCode == 1 {
		return nil
	}

	for i := 0; i < 5; i++ {
		_, err := m.command.ExecuteCommand(ctx, command.ExecuteCommandArgs{
			NodeID:  string(args.nodeID),
			Command: "sudo",
			Args:    []string{defaultFieldiagPath + "/unloaddriver.sh"},
		})
		if err == nil {
			break
		}

		if i == 4 {
			return fmt.Errorf("failed to unload driver after 5 attempts")
		}

		workflow.Sleep(ctx, args.config.GetGpuDriverUnloadWait())
	}

	return nil
}

func runFieldDiagnostics(ctx workflow.Context, m *Module, args *fieldDiagsArgs, logPath, outputPath string, flags ...string) error {
	var pipeline string
	var pipelineArgs []string
	if flags[0] == "--ist" {
		pipeline = fmt.Sprintf(
			`sudo bash -c '(cd %s && tar -xzf "$1" && exec %s/fieldiag.sh %s --skip_os_check --fail_on_first_error --log "$2" | tee "$3")' bash`,
			defaultFieldiagPath, defaultFieldiagPath, strings.Join(flags, " "),
		)
		pipelineArgs = []string{args.config.IstTar, logPath, outputPath}
	} else {
		pipeline = fmt.Sprintf(
			`sudo bash -c '(cd %s && exec %s/fieldiag.sh %s --skip_os_check --fail_on_first_error --log "$1" | tee "$2")' bash`,
			defaultFieldiagPath, defaultFieldiagPath, strings.Join(flags, " "),
		)
		pipelineArgs = []string{logPath, outputPath}
	}

	result, err := m.command.ExecuteCommand(ctx, command.ExecuteCommandArgs{
		NodeID:  string(args.nodeID),
		Command: pipeline,
		Args:    pipelineArgs,
		Timeout: 3 * time.Hour,
	})

	if result != nil && result.ExitCode == 124 {
		return fmt.Errorf("field diagnostics timed out")
	}

	if err != nil {
		return fmt.Errorf("field diagnostics failed: %w", err)
	}

	if result.ExitCode != 0 {
		return nil
	}

	return nil
}

func checkResults(ctx workflow.Context, m *Module, args *fieldDiagsArgs, outputPath, pattern string, diagType string) (string, string) {
	result, err := m.command.ExecuteCommand(ctx, command.ExecuteCommandArgs{
		NodeID:  string(args.nodeID),
		Command: "grep",
		Args:    []string{"-i", pattern, outputPath},
	})
	if err != nil {
		return "FAIL", fmt.Sprintf("Failed to read output file: %v", err)
	}

	if result.ExitCode == 0 {
		return "PASS", fmt.Sprintf("%s field diagnostics pass", diagType)
	}
	return "FAIL", fmt.Sprintf("%s field diagnostics fail", diagType)
}

func (m *Module) uploadLogs(ctx workflow.Context, nodeID NodeID, logOutputPath string) error {
	if m.filetransfer == nil {
		return fmt.Errorf("filetransfer module is required for directory uploads")
	}

	// Get test ID from context to include in upload prefix
	testID, err := getTestID(ctx)
	if err != nil {
		return fmt.Errorf("test ID required for upload but not found in context: %w", err)
	}

	err = m.filetransfer.UploadDirectory(ctx, filetransfer.UploadDirectoryArgs{
		NodeID:            string(nodeID),
		Directory:         logOutputPath,
		Prefix:            fmt.Sprintf("artifacts/runs/%s/diags", testID),
		ClearAfterSuccess: true,
	})
	if err != nil {
		return fmt.Errorf("failed to upload logs: %w", err)
	}

	return nil
}

func runCommonFieldDiagnostics(ctx workflow.Context, m *Module, args *fieldDiagsArgs, flags string, diagType string) (*report.Report, error) {
	var err error
	var logPath, outputPath string

	logPath, outputPath, err = setupPaths(ctx, m, args)
	if err != nil {
		return nil, err
	}

	if err = setupDiagnosticEnv(ctx, m, args); err != nil {
		return nil, err
	}

	if err = runFieldDiagnostics(ctx, m, args, logPath, outputPath, flags); err != nil {
		return nil, err
	}

	recordUploadDirectoryVersion(ctx)
	success, message := checkResults(ctx, m, args, outputPath, "Final Result: PASS", diagType)
	_ = m.uploadLogs(ctx, args.nodeID, defaultLogPath)
	return report.NewReport(report.Report{
		Result:    success,
		Category:  fmt.Sprintf("FIELD_DIAGS_%s", diagType),
		Message:   message,
		ExitCode:  0,
		Retryable: false,
	}), nil
}
