// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runbooks

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
)

type dcgmResultWriter interface {
	CreateFile(context.Context, string, io.ReadCloser) (*scriptrt.File, error)
}

var dcgmPublicationTimeout = temporalutil.Timeout{
	StartToClose:    30 * time.Second,
	ScheduleToClose: 2 * time.Minute,
}

type dcgmPublicationArgs struct {
	TestID  TestID                `json:"test_id"`
	Result  *DcgmValidationResult `json:"result"`
	Command string                `json:"command"`
	EndedAt time.Time             `json:"ended_at"`
}

type dcgmPublicationResult struct {
	Path string `json:"path"`
}

// dcgmPublicationError distinguishes missing required evidence from a hardware
// verdict. It must escape single-node validation's ordinary fail-fast policy.
type dcgmPublicationError struct {
	cause  error
	result *DcgmValidationResult
}

func (e *dcgmPublicationError) Error() string {
	return fmt.Sprintf("required DCGM result publication failed: %v", e.cause)
}

func (e *dcgmPublicationError) Unwrap() error { return e.cause }

// dcgmResultUnavailableError keeps execution failures distinct from storage
// failures while preventing artifact consumers from aggregating an incomplete run.
type dcgmResultUnavailableError struct {
	cause error
}

func (e *dcgmResultUnavailableError) Error() string {
	return fmt.Sprintf("DCGM diagnostic result unavailable: %v", e.cause)
}

func (e *dcgmResultUnavailableError) Unwrap() error { return e.cause }

// dcgmPublicationRetryPolicy retries only storage, never the diagnostic.
func dcgmPublicationRetryPolicy() *temporal.RetryPolicy {
	return &temporal.RetryPolicy{InitialInterval: 5 * time.Second, BackoffCoefficient: 2, MaximumAttempts: 3}
}

// dcgmValidationWithPublicationImpl publishes one terminal report under the full
// invocation ID. Existing direct histories and non-reporting callers bypass it.
func dcgmValidationWithPublicationImpl(ctx workflow.Context, m *Module, args *DcgmValidationArgs) (*DcgmValidationResult, error) {
	if m.objectstore == nil {
		return nil, &dcgmPublicationError{cause: fmt.Errorf("objectstore module is required for direct EUD result publication")}
	}
	testID, err := getTestID(ctx)
	if err != nil {
		return nil, &dcgmPublicationError{cause: fmt.Errorf("resolve EUD publication test ID: %w", err)}
	}
	result, err := dcgmValidationDirectSSHImpl(ctx, m, args)
	if err != nil {
		return result, &dcgmResultUnavailableError{cause: err}
	}
	// Record the actual diagnostic arguments, without claiming a container or
	// wfrun process executed. The watchdog's shrinking budget is not test identity.
	record := strings.Join(dcgmDiagnosticCommandArgs(args, command.ShellQuote(dcgmDiagnosticParameter(args))), " ")
	_, err = m.publishDCGMResultFn(ctx, dcgmPublicationArgs{
		TestID: testID, Result: result, Command: record, EndedAt: workflow.Now(ctx),
	}).Get(ctx)
	if err != nil {
		return result, &dcgmPublicationError{cause: fmt.Errorf("store terminal EUD result: %w", err), result: result}
	}
	return result, nil
}

// publishDCGMResult overwrites the same terminal key on upload retries. Reports
// from earlier diagnostic attempts remain nested, not independently countable.
func (a *runbookActivities) publishDCGMResult(ctx context.Context, args dcgmPublicationArgs) (*dcgmPublicationResult, error) {
	body, err := marshalDCGMStoredResult(args)
	if err != nil {
		return nil, temporal.NewNonRetryableApplicationError("encode terminal EUD result", "InvalidDCGMResult", err)
	}
	if a.objectstore == nil {
		return nil, temporal.NewNonRetryableApplicationError("objectstore module is required for EUD publication", "MissingObjectstore", nil)
	}
	key := "artifacts/runs/" + string(args.TestID) + "/logs-dcgm/results.json"
	if _, err := a.objectstore.CreateFile(ctx, key, io.NopCloser(bytes.NewReader(body))); err != nil {
		return nil, fmt.Errorf("publish DCGM result at %s: %w", key, err)
	}
	return &dcgmPublicationResult{Path: key}, nil
}

// marshalDCGMStoredResult preserves direct diagnostic fields while supplying
// only the execution fields required by existing schema-1 screen consumers.
func marshalDCGMStoredResult(args dcgmPublicationArgs) ([]byte, error) {
	if args.Result == nil || args.Result.Results == nil || args.Result.StartedAt.IsZero() || args.EndedAt.Before(args.Result.StartedAt) {
		return nil, fmt.Errorf("direct result and valid execution timestamps are required")
	}
	if args.TestID == "" || args.Command == "" {
		return nil, fmt.Errorf("test ID and diagnostic command are required")
	}
	body, err := marshalDCGMTestOutput(args.Result)
	if err != nil {
		return nil, fmt.Errorf("marshal direct EUD result: %w", err)
	}
	var fields map[string]json.RawMessage
	if decodeErr := json.Unmarshal(body, &fields); decodeErr != nil {
		return nil, fmt.Errorf("decode direct EUD result fields: %w", decodeErr)
	}
	// This compatibility envelope describes execution, not its transport.
	execution, err := json.Marshal(struct {
		Command string `json:"command"`
		Start   string `json:"start"`
		End     string `json:"end"`
	}{args.Command, args.Result.StartedAt.UTC().Format(time.RFC3339), args.EndedAt.UTC().Format(time.RFC3339)})
	if err != nil {
		return nil, fmt.Errorf("marshal EUD execution metadata: %w", err)
	}
	fields["wfrun"] = execution
	body, err = json.Marshal(fields)
	if err != nil {
		return nil, fmt.Errorf("marshal stored EUD result: %w", err)
	}
	return body, nil
}
