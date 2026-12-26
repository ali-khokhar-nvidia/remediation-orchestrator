// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package nexusidentity carries the calling tenant to module services over
// Nexus.
//
// A module service scopes its work by the tenant it finds in the Nexus
// headers, so those headers are a trust boundary. Only this package writes
// them, from the workflow's own tenant context. A script builds a call's
// arguments but never its headers, so it cannot claim to be another tenant.
package nexusidentity

import (
	"fmt"
	"slices"
	"time"

	nexusrpc "github.com/nexus-rpc/sdk-go/nexus"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
)

// Header keys carrying caller identity to a module service.
//
// A module service reads these, so renaming one breaks every deployed service.
// Nexus lowercases header keys, so these must already be lowercase to survive
// a round trip.
const (
	KeyTenantID   = "maestro-tenant-id"
	KeyTenantUUID = "maestro-tenant-uuid"
	KeyWorkflowID = "maestro-workflow-id"
	KeyRunID      = "maestro-run-id"
)

// Caller identifies the Remediation Orchestrator workflow that invoked an
// operation.
//
// It travels in Nexus headers rather than in the operation input because a
// script can build the input but cannot write workflow headers.
//
// Never put a secret here: headers are recorded in workflow history.
type Caller struct {
	TenantID   string
	TenantUUID string
	WorkflowID string
	RunID      string
}

// FromWorkflow is the caller a workflow's Nexus operations are made on behalf
// of.
func FromWorkflow(ctx workflow.Context) Caller {
	info := workflow.GetInfo(ctx)
	tenantIdentity := tenantcontext.ExecutionTenantIdentityFromWorkflowContext(ctx)
	return Caller{
		TenantID:   tenantIdentity.TenantID,
		TenantUUID: tenantIdentity.TenantUUID,
		WorkflowID: info.WorkflowExecution.ID,
		RunID:      info.WorkflowExecution.RunID,
	}
}

// Write stamps the caller onto a header map, replacing whatever the keys held
// and omitting empty values, so a reader can tell "absent" from "empty string".
//
// Assignments are spelled out rather than looped because this runs on the
// workflow path, where map iteration order is non-deterministic and Temporal's
// workflowcheck analyzer rejects it.
func Write(h nexusrpc.Header, c Caller) {
	set(h, KeyTenantID, c.TenantID)
	set(h, KeyTenantUUID, c.TenantUUID)
	set(h, KeyWorkflowID, c.WorkflowID)
	set(h, KeyRunID, c.RunID)
}

func set(h nexusrpc.Header, key, value string) {
	delete(h, key)
	if value != "" {
		h[key] = value
	}
}

// Read returns the identity stamped on an operation's header, as a module
// service sees it.
func Read(h nexusrpc.Header) Caller {
	return Caller{
		TenantID:   h.Get(KeyTenantID),
		TenantUUID: h.Get(KeyTenantUUID),
		WorkflowID: h.Get(KeyWorkflowID),
		RunID:      h.Get(KeyRunID),
	}
}

// Interceptor stamps the caller onto every outgoing Nexus operation, refuses an
// operation past the server's limit, and defers cancellation when needed to
// commit its scheduling command first.
//
// This has to be an interceptor because workflow.NexusOperationOptions has no
// header field: the SDK only exposes headers to the interceptor chain. That is
// the property the design relies on, since it also means a script cannot reach
// them.
type Interceptor struct {
	interceptor.WorkerInterceptorBase
}

// NewInterceptor creates the worker interceptor that propagates execution tenant
// identity to Nexus services. Install it in the worker interceptor chain.
func NewInterceptor() *Interceptor {
	return &Interceptor{}
}

// InterceptWorkflow installs caller-header propagation on workflow Nexus commands.
func (i *Interceptor) InterceptWorkflow(
	ctx workflow.Context,
	next interceptor.WorkflowInboundInterceptor,
) interceptor.WorkflowInboundInterceptor {
	inbound := &inboundInterceptor{}
	inbound.Next = next
	return inbound
}

type inboundInterceptor struct {
	interceptor.WorkflowInboundInterceptorBase
	outbound *outboundInterceptor
}

func (i *inboundInterceptor) Init(outbound interceptor.WorkflowOutboundInterceptor) error {
	o := &outboundInterceptor{}
	o.Next = outbound
	i.outbound = o
	return i.Next.Init(o)
}

// ExecuteWorkflow keeps deferred cancellation commands alive when a caller
// returns immediately after canceling a branch, including during cancellation.
func (i *inboundInterceptor) ExecuteWorkflow(ctx workflow.Context, input *interceptor.ExecuteWorkflowInput) (any, error) {
	result, err := i.Next.ExecuteWorkflow(ctx, input)
	if i.outbound.pendingCancellations > 0 {
		cleanup, cancel := workflow.NewDisconnectedContext(ctx)
		defer cancel()
		_ = workflow.Await(cleanup, func() bool { return i.outbound.pendingCancellations == 0 })
	}
	return result, err
}

// maxOpenOperations is the Temporal server's default limit on Nexus operations
// in flight per workflow run (component.nexusoperations.limit.operation.concurrency).
// The server enforces it by rejecting the workflow task rather than the call,
// and the task then retries forever with the script stuck in nexus.call, so a
// call over the limit fails here instead. Running more at once is a script
// that needs to bound its own fan-out, not something to queue behind its back.
const maxOpenOperations = 30

// Temporal makes one outboundInterceptor for each workflow run.
type outboundInterceptor struct {
	interceptor.WorkflowOutboundInterceptorBase
	pendingCancellations int
	open                 []workflow.NexusOperationFuture
}

// refusedOperation is an operation that was never sent.
type refusedOperation struct{ workflow.Future }

func (r refusedOperation) GetNexusOperationExecution() workflow.Future { return r.Future }

type cancellationStateKey struct{}

type cancellationState struct {
	future        workflow.NexusOperationFuture
	cancelRequest *interceptor.RequestCancelNexusOperationInput
}

func (i *outboundInterceptor) ExecuteNexusOperation(
	ctx workflow.Context,
	input interceptor.ExecuteNexusOperationInput,
) workflow.NexusOperationFuture {
	// A canceled operation keeps its slot on the server until it closes. Its
	// future does too, with NexusOperationCancellationTypeWaitCompleted.
	i.open = slices.DeleteFunc(i.open, func(op workflow.NexusOperationFuture) bool { return op.IsReady() })
	if len(i.open) >= maxOpenOperations {
		future, settable := workflow.NewFuture(ctx)
		settable.SetError(fmt.Errorf("this run already has %d Nexus calls in flight, the most Temporal allows; "+
			"bound the fan-out, for example with patterns.pool(..., concurrency = %d)", len(i.open), maxOpenOperations))
		return refusedOperation{future}
	}
	op := i.send(ctx, input)
	i.open = append(i.open, op)
	return op
}

func (i *outboundInterceptor) send(
	ctx workflow.Context,
	input interceptor.ExecuteNexusOperationInput,
) workflow.NexusOperationFuture {
	if input.NexusHeader == nil {
		input.NexusHeader = map[string]string{}
	}
	// Write replaces rather than merges: whatever was already on the header, the
	// workflow context is the only authority on who is calling.
	Write(input.NexusHeader, FromWorkflow(ctx))
	if workflow.GetVersion(ctx, "nexus-defer-cancellation", workflow.DefaultVersion, 1) == workflow.DefaultVersion {
		return i.Next.ExecuteNexusOperation(ctx, input)
	}
	state := &cancellationState{}
	ctx = workflow.WithValue(ctx, cancellationStateKey{}, state)
	state.future = i.Next.ExecuteNexusOperation(ctx, input)
	cleanup, cancel := workflow.NewDisconnectedContext(ctx)
	// Start this helper in workflow code. External cancellation invokes the SDK
	// callback outside a workflow coroutine, where workflow.Go is not permitted.
	workflow.Go(cleanup, func(ctx workflow.Context) {
		defer cancel()
		_ = workflow.Await(ctx, func() bool { return state.cancelRequest != nil || state.future.IsReady() })
		if state.cancelRequest == nil {
			return
		}
		defer func() { i.pendingCancellations-- }()
		// SDK v1.50 omits a Nexus operation canceled before its command is sent,
		// leaving the next activity's predicted history event ID incorrect. Keep
		// the scheduling command until a durable timer has fired, then cancel.
		// This is a task boundary, not a wait for the remote operation to start.
		if workflow.Sleep(ctx, time.Nanosecond) == nil && !state.future.IsReady() {
			i.Next.RequestCancelNexusOperation(ctx, *state.cancelRequest)
		}
	})
	return state.future
}

// RequestCancelNexusOperation intercepts cancellation to prevent workflows from
// getting stuck due to the Temporal Go SDK's Nexus cancellation bug. This
// cancellation interception and all associated deferred-cancellation logic can
// be removed once the SDK bug is fixed; caller identity propagation is separate.
func (i *outboundInterceptor) RequestCancelNexusOperation(ctx workflow.Context, input interceptor.RequestCancelNexusOperationInput) {
	state, _ := ctx.Value(cancellationStateKey{}).(*cancellationState)
	// A started operation has already committed its scheduling command, so it
	// is safe to cancel immediately. Preserve normal cancellation delivery for
	// these operations, including when the calling workflow is closing.
	if state == nil || (state.future != nil && state.future.GetNexusOperationExecution().IsReady()) {
		i.Next.RequestCancelNexusOperation(ctx, input)
		return
	}
	if state.cancelRequest == nil {
		i.pendingCancellations++
		state.cancelRequest = &input
	}
}
