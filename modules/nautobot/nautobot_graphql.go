// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nautobot

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/vektah/gqlparser/v2/ast"
	"github.com/vektah/gqlparser/v2/parser"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

// graphqlArgs carries a query and its variables into the GraphQL activity.
type graphqlArgs struct {
	Query     string         `json:"query"`
	Variables map[string]any `json:"variables"`
}

// graphqlResult carries the GraphQL data object back to the workflow.
type graphqlResult struct {
	// Keep JSON intact across Temporal serialization so integers retain precision.
	Data json.RawMessage `json:"data"`
}

// graphQLResponseError retains server-reported GraphQL errors so the activity
// can distinguish them from transport failures.
type graphQLResponseError struct {
	errors []graphQLError
}

// graphQLHTTPError retains an unsuccessful HTTP response so the activity can
// decide whether to retry it.
type graphQLHTTPError struct {
	statusCode int
	body       string
}

// GraphQL runs a Nautobot query as an activity and returns its data as a
// Starlark dictionary.
func (m *Module) GraphQL(ctx workflow.Context, query string, variables map[string]any) (*starlark.Dict, error) {
	result, err := m.graphqlFn(ctx, graphqlArgs{Query: query, Variables: variables}).Get(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to query Nautobot GraphQL: %w", err)
	}

	value, err := scriptrt.DecodeJSON(string(result.Data))
	if err != nil {
		return nil, fmt.Errorf("failed to decode Nautobot GraphQL data: %w", err)
	}
	data, ok := value.(*starlark.Dict)
	if !ok {
		return nil, fmt.Errorf("Nautobot GraphQL data must be an object")
	}
	return data, nil
}

// Error formats all server-reported GraphQL errors with their available context.
func (e *graphQLResponseError) Error() string {
	messages := make([]string, 0, len(e.errors))
	for _, item := range e.errors {
		messages = append(messages, item.String())
	}
	return "GraphQL error: " + strings.Join(messages, "; ")
}

// Error formats the HTTP status and response body for the caller.
func (e *graphQLHTTPError) Error() string {
	return fmt.Sprintf("GraphQL non-OK status %d: %s", e.statusCode, e.body)
}

// graphql validates requests locally to keep this API read-only even if the
// server supports other operation types. Invalid requests, GraphQL errors and
// permanent HTTP failures reach the caller without retries. Transport failures
// and temporary HTTP failures remain retryable.
func (a *nautobotActivities) graphql(ctx context.Context, args graphqlArgs) (*graphqlResult, error) {
	if err := validateGraphQLQuery(args.Query); err != nil {
		return nil, temporal.NewNonRetryableApplicationError(err.Error(), "InvalidArgument", nil)
	}

	var result graphqlResult
	if err := a.callNautobotGraphQLStrict(ctx, args.Query, args.Variables, &result); err != nil {
		var queryError *graphQLResponseError
		if errors.As(err, &queryError) {
			return nil, temporal.NewNonRetryableApplicationError(err.Error(), "NautobotGraphQLError", nil)
		}

		var httpError *graphQLHTTPError
		if errors.As(err, &httpError) && httpError.statusCode >= http.StatusBadRequest && httpError.statusCode < http.StatusInternalServerError {
			switch httpError.statusCode {
			case http.StatusRequestTimeout, http.StatusTooEarly, http.StatusTooManyRequests:
				return nil, err
			default:
				return nil, temporal.NewNonRetryableApplicationError(err.Error(), "NautobotHTTPError", nil)
			}
		}

		return nil, err
	}
	return &result, nil
}

// validateGraphQLQuery permits one read operation and bounds parsing work.
func validateGraphQLQuery(query string) error {
	const maxTokens = 10_000
	document, err := parser.ParseQueryWithTokenLimit(&ast.Source{Input: query}, maxTokens)
	if err != nil {
		return fmt.Errorf("invalid GraphQL query: %w", err)
	}

	if len(document.Operations) != 1 {
		return fmt.Errorf("GraphQL request must contain exactly one query operation")
	}

	if document.Operations[0].Operation != ast.Query {
		return fmt.Errorf("only GraphQL query operations are allowed")
	}

	return nil
}
