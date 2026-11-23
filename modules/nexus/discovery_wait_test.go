// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nexus

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/nexusdiscovery"

	"go.temporal.io/api/enums/v1"
	"go.temporal.io/api/query/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
)

type discoveryWaitClient struct {
	client.Client
	query func() (*client.QueryWorkflowWithOptionsResponse, error)
}

func (c discoveryWaitClient) QueryWorkflowWithOptions(context.Context, *client.QueryWorkflowWithOptionsRequest) (*client.QueryWorkflowWithOptionsResponse, error) {
	return c.query()
}

type discoveryWaitValue struct {
	reply discoveryReply
	err   error
}

func (v discoveryWaitValue) HasValue() bool { return true }
func (v discoveryWaitValue) Get(out any) error {
	if v.err != nil {
		return v.err
	}
	*out.(*discoveryReply) = v.reply
	return nil
}

func TestWaitForDiscoveryPreservesQueryAndDecodeErrors(t *testing.T) {
	for _, decode := range []bool{false, true} {
		want := errors.New("decode discovery response")
		if !decode {
			want = serviceerror.NewPermissionDenied("discovery query denied", "")
		}
		t.Run(want.Error(), func(t *testing.T) {
			calls := 0
			tc := discoveryWaitClient{query: func() (*client.QueryWorkflowWithOptionsResponse, error) {
				calls++
				if decode {
					return &client.QueryWorkflowWithOptionsResponse{QueryResult: discoveryWaitValue{err: want}}, nil
				}
				return nil, want
			}}
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			_, err := WaitForDiscovery(ctx, tc, nexusdiscovery.LookupRequest{})
			if !errors.Is(err, want) || calls != 1 {
				t.Fatalf("error=%v calls=%d; want original error after one query", err, calls)
			}
		})
	}
}

func TestDiscoveryQueriesPollInitializationUntilReady(t *testing.T) {
	for _, wait := range []bool{false, true} {
		name := "production query"
		if wait {
			name = "test harness wait"
		}
		t.Run(name, func(t *testing.T) {
			calls := 0
			want := nexusdiscovery.Description{ProtocolVersion: nexusdiscovery.ProtocolVersion, Service: "inventory", Methods: []string{"reserve"}}
			tc := discoveryWaitClient{query: func() (*client.QueryWorkflowWithOptionsResponse, error) {
				calls++
				if wait && calls == 1 {
					return nil, serviceerror.NewNotFound("not registered yet")
				}
				if (!wait && calls <= 2) || (wait && calls <= 3) {
					return nil, serviceerror.NewQueryFailed("unknown queryType discovery. KnownQueryTypes=[__stack_trace]")
				}
				return &client.QueryWorkflowWithOptionsResponse{QueryResult: discoveryWaitValue{reply: discoveryReply{Registered: true, Result: nexusdiscovery.LookupResult{Ready: !wait || calls >= 5, Description: want}}}}, nil
			}}
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			var got nexusdiscovery.Description
			var err error
			wantCalls := 3
			if wait {
				wantCalls = 5
				var out nexusdiscovery.ServiceDescription
				out, err = WaitForDiscovery(ctx, tc, nexusdiscovery.LookupRequest{Endpoint: "satellite", Service: "inventory"})
				if err == nil && out.Endpoint != "satellite" {
					t.Fatalf("endpoint=%q", out.Endpoint)
				}
				got = out.Description
			} else {
				var out discoveryReply
				out, err = queryDiscovery(ctx, tc, discoveryQuery{})
				if err == nil && (!out.Registered || !out.Result.Ready) {
					t.Fatalf("initialization returned an unavailable cache: %+v", out)
				}
				got = out.Result.Description
			}
			if err != nil || calls != wantCalls || got.Service != want.Service || got.ProtocolVersion != want.ProtocolVersion || len(got.Methods) != 1 || got.Methods[0] != "reserve" {
				t.Fatalf("description=%+v error=%v calls=%d; want cached description after %d queries", got, err, calls, wantCalls)
			}
		})
	}
}

type closedDiscoveryClient struct {
	client.Client
	t *testing.T
}

func (c closedDiscoveryClient) QueryWorkflowWithOptions(_ context.Context, in *client.QueryWorkflowWithOptionsRequest) (*client.QueryWorkflowWithOptionsResponse, error) {
	if in.WorkflowID != DiscoveryWorkflowID || in.QueryRejectCondition != enums.QUERY_REJECT_CONDITION_NOT_OPEN {
		c.t.Fatal("lookup may serve a stopped coordinator's cache")
	}
	return &client.QueryWorkflowWithOptionsResponse{QueryRejected: &query.QueryRejected{Status: enums.WORKFLOW_EXECUTION_STATUS_TERMINATED}}, nil
}

func TestDiscoveryLookupRejectsStoppedCoordinator(t *testing.T) {
	_, err := queryDiscovery(t.Context(), closedDiscoveryClient{t: t}, discoveryQuery{})
	var missing *serviceerror.NotFound
	if !errors.As(err, &missing) {
		t.Fatalf("closed discovery was not eligible for recreation: %v", err)
	}
}

func TestDiscoveryQueriesStopWhenInitializationFailsOrContextEnds(t *testing.T) {
	for _, outcome := range []string{"handler failure", "workflow failure", "cancellation", "timeout"} {
		t.Run(outcome, func(t *testing.T) {
			timeout := time.Second
			want := error(serviceerror.NewQueryFailed("invalid discovery request"))
			wantCalls := 3
			switch outcome {
			case "workflow failure":
				want = errors.New("Nexus discovery workflow failed")
			case "cancellation":
				want, wantCalls = context.Canceled, 1
			case "timeout":
				want, wantCalls, timeout = context.DeadlineExceeded, 0, 10*time.Millisecond
			}
			ctx, cancel := context.WithTimeout(t.Context(), timeout)
			defer cancel()
			calls := 0
			tc := discoveryWaitClient{query: func() (*client.QueryWorkflowWithOptionsResponse, error) {
				calls++
				if outcome == "cancellation" {
					cancel()
				}
				if calls <= 2 || outcome == "timeout" {
					return nil, serviceerror.NewQueryFailed("unknown queryType discovery. KnownQueryTypes=[__stack_trace]")
				}
				if outcome == "workflow failure" {
					return &client.QueryWorkflowWithOptionsResponse{QueryRejected: &query.QueryRejected{Status: enums.WORKFLOW_EXECUTION_STATUS_FAILED}}, nil
				}
				return nil, want
			}}
			_, err := WaitForDiscovery(ctx, tc, nexusdiscovery.LookupRequest{})
			if err == nil || err.Error() != want.Error() || (wantCalls != 0 && calls != wantCalls) {
				t.Fatalf("error=%v calls=%d; want %v after %d queries", err, calls, want, wantCalls)
			}
		})
	}
}
