// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package http

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	stdhttp "net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/secrets"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/starvalue"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
)

const (
	pollJSONError        = "HTTP JSON poll failed before a terminal response"
	pollJSONRequestError = "HTTP JSON poll request failed"
)

type pollJSONScalarKind string

const (
	pollJSONScalarString  pollJSONScalarKind = "string"
	pollJSONScalarBoolean pollJSONScalarKind = "boolean"
	pollJSONScalarInteger pollJSONScalarKind = "integer"
)

type pollJSONTerminalValue struct {
	Kind         pollJSONScalarKind `json:"kind"`
	StringValue  string             `json:"string_value,omitempty"`
	BooleanValue bool               `json:"boolean_value,omitempty"`
	IntegerValue int64              `json:"integer_value,omitempty"`
}

type pollJSONActivityArgs struct {
	URL                  string                  `json:"url"`
	Headers              map[string]string       `json:"headers"`
	AuthProfile          string                  `json:"auth_profile,omitempty"`
	Path                 []string                `json:"path"`
	TerminalValues       []pollJSONTerminalValue `json:"terminal_values"`
	RetryableStatusCodes []int                   `json:"retryable_status_codes,omitempty"`
	TerminalErrorPath    []string                `json:"terminal_error_path,omitempty"`
	TerminalErrorValues  []pollJSONTerminalValue `json:"terminal_error_values,omitempty"`
}

func (m *Module) pollJSON(
	ctx workflow.Context,
	url string,
	path []string,
	terminalValues starvalue.Value,
	maxDuration time.Duration,
	headers map[string]string,
	auth string,
	retryableStatusCodes starvalue.Value,
	retryPolicy *RetryPolicy,
	terminalErrorPath []string,
	terminalErrorValues starvalue.Value,
) (*Response, string, error) {
	if maxDuration <= 0 {
		return nil, "", invalidPollJSONArgument("max_duration must be positive")
	}

	normalizedValues, err := normalizePollJSONValues(terminalValues, "terminal_values")
	if err != nil {
		return nil, "", invalidPollJSONArgument(err.Error())
	}
	normalizedStatusCodes, err := normalizePollJSONRetryableStatusCodes(retryableStatusCodes)
	if err != nil {
		return nil, "", invalidPollJSONArgument(err.Error())
	}
	normalizedTerminalErrorValues, err := normalizePollJSONOptionalValues(terminalErrorValues, "terminal_error_values")
	if err != nil {
		return nil, "", invalidPollJSONArgument(err.Error())
	}
	args := pollJSONActivityArgs{
		URL:                  url,
		Headers:              headers,
		AuthProfile:          auth,
		Path:                 path,
		TerminalValues:       normalizedValues,
		RetryableStatusCodes: normalizedStatusCodes,
		TerminalErrorPath:    terminalErrorPath,
		TerminalErrorValues:  normalizedTerminalErrorValues,
	}
	if validationErr := validatePollJSONActivityArgs(args); validationErr != nil {
		return nil, "", invalidPollJSONArgument(validationErr.Error())
	}

	names, err := secretNamesFromHeaderValues(headers)
	if err != nil {
		return nil, "", err
	}
	if len(names) > 0 {
		ctx = secrets.Provide(ctx, names)
	}

	response, err := m.pollJSONFn(ctx, args, pollJSONActivityOptions(maxDuration, retryPolicy)).Get(ctx)
	if err == nil {
		return response, "", nil
	}
	if temporal.IsCanceledError(err) {
		return nil, "", err
	}
	var applicationError *temporal.ApplicationError
	if errors.As(err, &applicationError) && applicationError.NonRetryable() && applicationError.Type() == "InvalidArgument" {
		return nil, "", err
	}
	return nil, pollJSONError, nil
}

func normalizePollJSONOptionalValues(value starvalue.Value, name string) ([]pollJSONTerminalValue, error) {
	if value == nil || value == starvalue.None {
		return nil, nil
	}
	return normalizePollJSONValues(value, name)
}

func pollJSONActivityOptions(maxDuration time.Duration, retryPolicy *RetryPolicy) temporalutil.ActivityOption {
	return func(options *workflow.ActivityOptions) {
		options.ScheduleToCloseTimeout = maxDuration
		if options.StartToCloseTimeout > maxDuration {
			options.StartToCloseTimeout = maxDuration
		}
		if retryPolicy != nil {
			options.RetryPolicy = retryPolicy.temporalPolicy()
		}
	}
}

func normalizePollJSONValues(value starvalue.Value, name string) ([]pollJSONTerminalValue, error) {
	values, ok := value.(*starvalue.List)
	if !ok {
		return nil, fmt.Errorf("%s must be a list", name)
	}
	if values.Len() == 0 {
		return nil, fmt.Errorf("%s must not be empty", name)
	}

	normalized := make([]pollJSONTerminalValue, 0, values.Len())
	for i := range values.Len() {
		switch item := values.Index(i).(type) {
		case starvalue.String:
			normalized = append(normalized, pollJSONTerminalValue{
				Kind:        pollJSONScalarString,
				StringValue: string(item),
			})
		case starvalue.Bool:
			normalized = append(normalized, pollJSONTerminalValue{
				Kind:         pollJSONScalarBoolean,
				BooleanValue: bool(item),
			})
		case starvalue.Int:
			integer, ok := item.Int64()
			if !ok {
				return nil, fmt.Errorf("%s integer at index %d is outside the signed 64-bit range", name, i)
			}
			normalized = append(normalized, pollJSONTerminalValue{
				Kind:         pollJSONScalarInteger,
				IntegerValue: integer,
			})
		default:
			return nil, fmt.Errorf("%s item at index %d has unsupported type %s", name, i, item.Type())
		}
	}
	return normalized, nil
}

func normalizePollJSONRetryableStatusCodes(value starvalue.Value) ([]int, error) {
	if value == nil || value == starvalue.None {
		return nil, nil
	}
	values, ok := value.(*starvalue.List)
	if !ok {
		return nil, fmt.Errorf("retryable_status_codes must be a list")
	}

	normalized := make([]int, 0, values.Len())
	for i := range values.Len() {
		item, ok := values.Index(i).(starvalue.Int)
		if !ok {
			return nil, fmt.Errorf("retryable_status_codes item at index %d must be an integer", i)
		}
		statusCode, ok := item.Int64()
		if !ok || statusCode < 100 || statusCode > 599 || (statusCode >= 200 && statusCode < 300) {
			return nil, fmt.Errorf("retryable_status_codes item at index %d must be a non-2xx HTTP status code from 100 through 599", i)
		}
		normalized = append(normalized, int(statusCode))
	}
	return normalized, nil
}

func validatePollJSONActivityArgs(args pollJSONActivityArgs) error {
	parsedURL, err := url.ParseRequestURI(args.URL)
	if err != nil || parsedURL.Host == "" || (!strings.EqualFold(parsedURL.Scheme, "http") && !strings.EqualFold(parsedURL.Scheme, "https")) {
		return fmt.Errorf("url must be an absolute HTTP or HTTPS URL")
	}
	if len(args.Path) == 0 {
		return fmt.Errorf("path must not be empty")
	}
	for _, key := range args.Path {
		if key == "" {
			return fmt.Errorf("path must not contain an empty key")
		}
	}
	if len(args.TerminalValues) == 0 {
		return fmt.Errorf("terminal_values must not be empty")
	}
	for _, value := range args.TerminalValues {
		switch value.Kind {
		case pollJSONScalarString, pollJSONScalarBoolean, pollJSONScalarInteger:
		default:
			return fmt.Errorf("terminal_values contains an invalid scalar kind")
		}
	}
	for i, statusCode := range args.RetryableStatusCodes {
		if statusCode < 100 || statusCode > 599 || (statusCode >= 200 && statusCode < 300) {
			return fmt.Errorf("retryable_status_codes item at index %d must be a non-2xx HTTP status code from 100 through 599", i)
		}
	}
	if (len(args.TerminalErrorPath) == 0) != (len(args.TerminalErrorValues) == 0) {
		return fmt.Errorf("terminal_error_path and terminal_error_values must be provided together")
	}
	for _, key := range args.TerminalErrorPath {
		if key == "" {
			return fmt.Errorf("terminal_error_path must not contain an empty key")
		}
	}
	for _, value := range args.TerminalErrorValues {
		switch value.Kind {
		case pollJSONScalarString, pollJSONScalarBoolean, pollJSONScalarInteger:
		default:
			return fmt.Errorf("terminal_error_values contains an invalid scalar kind")
		}
	}
	return nil
}

func invalidPollJSONArgument(message string) error {
	return temporal.NewNonRetryableApplicationError(message, "InvalidArgument", nil)
}

func (a *activities) PollJSON(ctx context.Context, args pollJSONActivityArgs) (*Response, error) {
	if err := validatePollJSONActivityArgs(args); err != nil {
		return nil, invalidPollJSONArgument(err.Error())
	}

	response, err := a.do(ctx, requestActivityArgs{
		Method:      stdhttp.MethodGet,
		URL:         args.URL,
		Headers:     args.Headers,
		AuthProfile: args.AuthProfile,
	})
	if err != nil {
		return nil, sanitizePollJSONRequestError(err)
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		if slices.Contains(args.RetryableStatusCodes, response.StatusCode) {
			if matchesPollJSONTerminalError(response.Body, args.TerminalErrorPath, args.TerminalErrorValues) {
				return response, nil
			}
			if response.RetryAfter > 0 {
				return nil, temporal.NewApplicationErrorWithOptions(
					fmt.Sprintf("HTTP JSON poll received retryable status %d", response.StatusCode),
					"HTTPPollRetryableStatus",
					temporal.ApplicationErrorOptions{NextRetryDelay: response.RetryAfter},
				)
			}
			return nil, fmt.Errorf("HTTP JSON poll received retryable status %d", response.StatusCode)
		}
		return response, nil
	}

	selected, err := selectPollJSONValue(response.Body, args.Path)
	if err != nil {
		return nil, err
	}
	if !matchesPollJSONTerminalValue(selected, args.TerminalValues) {
		return nil, errors.New("HTTP JSON poll response has not reached a terminal value")
	}
	return response, nil
}

func matchesPollJSONTerminalError(body string, path []string, values []pollJSONTerminalValue) bool {
	if len(path) == 0 {
		return false
	}
	selected, err := selectPollJSONValue(body, path)
	return err == nil && matchesPollJSONTerminalValue(selected, values)
}

func selectPollJSONValue(body string, path []string) (any, error) {
	decoder := json.NewDecoder(bytes.NewBufferString(body))
	decoder.UseNumber()

	var document any
	if err := decoder.Decode(&document); err != nil {
		return nil, errors.New("HTTP JSON poll response is not valid JSON")
	}
	var trailing any
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		return nil, errors.New("HTTP JSON poll response contains more than one JSON value")
	}

	selected := document
	for _, key := range path {
		object, ok := selected.(map[string]any)
		if !ok {
			return nil, errors.New("HTTP JSON poll response path is missing")
		}
		selected, ok = object[key]
		if !ok {
			return nil, errors.New("HTTP JSON poll response path is missing")
		}
	}

	switch selected.(type) {
	case map[string]any, []any:
		return nil, errors.New("HTTP JSON poll response path selected a non-scalar value")
	}
	return selected, nil
}

func matchesPollJSONTerminalValue(selected any, terminalValues []pollJSONTerminalValue) bool {
	for _, terminal := range terminalValues {
		switch value := selected.(type) {
		case string:
			if terminal.Kind == pollJSONScalarString && terminal.StringValue == value {
				return true
			}
		case bool:
			if terminal.Kind == pollJSONScalarBoolean && terminal.BooleanValue == value {
				return true
			}
		case json.Number:
			integer, err := value.Int64()
			if err == nil && terminal.Kind == pollJSONScalarInteger && terminal.IntegerValue == integer {
				return true
			}
		}
	}
	return false
}

func sanitizePollJSONRequestError(err error) error {
	if errors.Is(err, context.Canceled) {
		return context.Canceled
	}

	var requestErr *requestError
	if errors.As(err, &requestErr) && requestErr.permanent {
		return temporal.NewNonRetryableApplicationError(pollJSONRequestError, "HTTPPollRequestError", nil)
	}

	var applicationError *temporal.ApplicationError
	if errors.As(err, &applicationError) && applicationError.NonRetryable() {
		return temporal.NewNonRetryableApplicationError(pollJSONRequestError, applicationError.Type(), nil)
	}

	var dnsError *net.DNSError
	if errors.As(err, &dnsError) && dnsError.IsNotFound {
		return temporal.NewNonRetryableApplicationError(pollJSONRequestError, "HTTPPollRequestError", nil)
	}
	return errors.New(pollJSONRequestError)
}
