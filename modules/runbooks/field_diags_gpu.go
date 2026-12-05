// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runbooks

import (
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
	report "github.com/dsx-ai-factory/remediation-orchestrator/sdk/testreport"
)

type fieldDiagsGpuArgs struct {
	config *ClusterConfig
	nodeID NodeID
}

type fieldDiagsGpuResult struct {
	Results *report.Report
}

func fieldDiagsGpuProdRunbook(ctx workflow.Context, m *Module, args *fieldDiagsGpuArgs) (*fieldDiagsGpuResult, error) {
	diagSrc := m.gpuFieldDiagSource
	if diagSrc == "" {
		return nil, fmt.Errorf("GPU field diagnostic source is not configured")
	}
	const fieldiagPath = "/raid/scratch/FD"
	const logOutputPath = "/tmp/logs"
	const configFile = "/etc/modprobe.d/nvidia-disable.conf"

	// set log paths
	ts := workflow.Now(ctx).Format("060102-150405")
	node, err := m.nodeRegistry.GetNode(ctx, string(args.nodeID))
	if err != nil {
		return nil, fmt.Errorf("failed to get node info: %v", err)
	}
	if err = checkHostname(string(args.nodeID), node.Hostname); err != nil {
		return nil, err
	}
	logPath := filepath.Join(logOutputPath, fmt.Sprintf("%s-%s", node.Hostname, ts))
	outputPath := filepath.Join(logOutputPath, fmt.Sprintf("%s-%s-fieldiag.out", node.Hostname, ts))

	// create directories for logs
	if _, err = m.createDirectoryImpl(ctx, m, &CreateDirectoryArgs{
		nodeID:  args.nodeID,
		dirPath: fieldiagPath,
	}); err != nil {
		return nil, fmt.Errorf("failed to create %q: %v", fieldiagPath, err)
	}
	if _, err = m.createDirectoryImpl(ctx, m, &CreateDirectoryArgs{
		nodeID:  args.nodeID,
		dirPath: logPath,
	}); err != nil {
		return nil, fmt.Errorf("failed to create %q: %v", logPath, err)
	}

	// make fieldiagPath an up-to-date mirror of diagSrc via rsync
	src := diagSrc + string(os.PathSeparator)
	dst := fieldiagPath + string(os.PathSeparator)
	_, err = m.command.ExecuteCommand(ctx, command.ExecuteCommandArgs{
		Command: "sudo rsync -av --delete --exclude 'logs'",
		Args:    []string{src, dst},
		Timeout: 1 * time.Hour,
		NodeID:  string(args.nodeID),
	})
	if err != nil {
		return nil, fmt.Errorf("failed to execute rsync command: %w", err)
	}

	// run fielddiags on the node (along with config and driver unload)
	// 1) ensure /etc/modprobe.d/nvidia-disable.conf is removed on exit
	// Go equivalent of `trap 'rm -f /etc/modprobe.d/nvidia-disable.conf' EXIT`
	defer func() {
		if _, err = m.command.ExecuteCommand(ctx, command.ExecuteCommandArgs{
			Command: fmt.Sprintf("sudo rm -f %s", configFile),
			NodeID:  string(args.nodeID),
		}); err != nil {
			log.Printf("failed to remove %q: %v", configFile, err)
		}
	}()

	// 2) run shell command that echoes our two lines and pipes into tee,
	// dropping tee’s own stdout
	shellCmd := fmt.Sprintf(
		"echo -e %q | tee %s > /dev/null",
		"blacklist nvidia\ninstall nvidia /bin/false\n",
		configFile,
	)
	cmdArgs := command.ExecuteCommandArgs{
		Command: fmt.Sprintf("sudo bash -c %s", shellCmd),
		NodeID:  string(args.nodeID),
	}
	if _, err = m.command.ExecuteCommand(ctx, cmdArgs); err != nil {
		return nil, fmt.Errorf("failed to execute command: %w", err)
	}

	// 3) unload driver (try up to 5 times)
	for i := 0; i < 5; i++ {
		if _, err = m.command.ExecuteCommand(ctx, command.ExecuteCommandArgs{
			Command: fmt.Sprintf("sudo %s/unloaddriver.sh", fieldiagPath),
			NodeID:  string(args.nodeID),
		}); err == nil {
			break
		}
	}

	// 4) run fielddiags
	pipeline := fmt.Sprintf(
		`sudo bash -c '(cd %s && exec %s/fieldiag.sh --gpufielddiag --skip_os_check --fail_on_first_error --log "$1" | tee "$2")' bash`,
		fieldiagPath, fieldiagPath,
	)

	res, err := m.command.ExecuteCommand(ctx, command.ExecuteCommandArgs{
		Command: pipeline,
		Args:    []string{logPath, outputPath},
		NodeID:  string(args.nodeID),
		Timeout: 11 * time.Hour,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to execute fieldiag script: %w", err)
	}
	if res.ExitCode == 124 {
		return nil, fmt.Errorf("fieldiag script timed out: %s", res.Stderr)
	}
	fdGPUResult := &fieldDiagsGpuResult{
		Results: report.NewReport(report.Report{
			Result:    "FAIL",
			Category:  "FIELD_DIAGS_GPU",
			Message:   "GPU Field diagnostics failed",
			ExitCode:  0, // we return exit code 0 unless it's a timeout
			Retryable: false,
		}),
	}

	if _, err = getTestID(ctx); err != nil {
		return nil, fmt.Errorf("test ID required for upload but not found in context: %w", err)
	}

	recordUploadDirectoryVersion(ctx)
	// Check fieldiag output before the upload can clear the log directory.
	res, checkErr := m.command.ExecuteCommand(ctx, command.ExecuteCommandArgs{
		Command: `run() { grep -qi 'Final Result: PASS' "$1" && echo 0 || echo 1; }; run`,
		Args:    []string{outputPath},
		NodeID:  string(args.nodeID),
	})
	code := 1
	var resultErr error
	if checkErr != nil {
		resultErr = fmt.Errorf("failed to execute grep command, defaulting to fieldiag fail: %w", checkErr)
	} else {
		code, err = strconv.Atoi(strings.TrimSpace(res.Stdout))
		if err != nil {
			resultErr = fmt.Errorf("failed to convert code to int, defaulting to fieldiag fail: %w", err)
		}
	}

	if uploadErr := m.uploadLogs(ctx, args.nodeID, logOutputPath); uploadErr != nil {
		workflow.GetLogger(ctx).Warn("Failed to upload logs, but continuing to complete runbook", "error", uploadErr)
	}
	if resultErr != nil {
		return nil, resultErr
	}
	if code != 0 {
		return fdGPUResult, nil
	}

	fdGPUResult.Results.Result = "PASS"
	fdGPUResult.Results.Message = "GPU Field diagnostics passed"
	return fdGPUResult, nil
}
