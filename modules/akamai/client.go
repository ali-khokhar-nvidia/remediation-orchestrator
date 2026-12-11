// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package akamai

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
)

type request struct {
	Action       string
	InstanceID   int64
	ClusterID    int64
	PoolID       int64
	NodeID       string
	TicketID     int64
	ConfigID     *int64
	Severity     *int64
	Page         int64
	PageSize     int64
	Summary      string
	Description  string
	State        string
	PollInterval time.Duration
	File         *scriptrt.File
}

type result struct {
	Instances *InstancePage      `json:"instances,omitempty"`
	Instance  *Instance          `json:"instance,omitempty"`
	Pool      *LKENodePool       `json:"pool,omitempty"`
	Pools     *LKENodePoolPage   `json:"pools,omitempty"`
	Node      *LKENode           `json:"node,omitempty"`
	Ticket    *Ticket            `json:"ticket,omitempty"`
	Receipt   *SubmissionReceipt `json:"receipt,omitempty"`
}

type requestSpec struct {
	method, path string
	body         any
}

func failure(kind, message string) error {
	return temporal.NewNonRetryableApplicationError(message, kind, nil)
}
func invalid(message string) error { return failure("InvalidArgument", message) }
func contract(reason ...string) error {
	message := "provider response has missing, invalid, or mismatched identity fields"
	if len(reason) > 0 {
		message = strings.Join(reason, ": ")
	}
	return failure("ProviderContractError", message)
}

func validNodeID(s string) bool {
	if s == "" || s == "." || s == ".." || !utf8.ValidString(s) {
		return false
	}
	for _, r := range s {
		if r == '/' || r == '\\' || unicode.IsControl(r) {
			return false
		}
	}
	return true
}

func textLength(s string, min, max int) bool {
	n := utf8.RuneCountInString(s)
	return utf8.ValidString(s) && n >= min && n <= max
}

func (r request) spec() (requestSpec, error) {
	get := func(p string) (requestSpec, error) { return requestSpec{method: http.MethodGet, path: p}, nil }
	post := func(p string, b any) (requestSpec, error) {
		return requestSpec{method: http.MethodPost, path: p, body: b}, nil
	}
	inst := "/linode/instances/" + strconv.FormatInt(r.InstanceID, 10)
	cluster := "/lke/clusters/" + strconv.FormatInt(r.ClusterID, 10)
	ticket := "/support/tickets/" + strconv.FormatInt(r.TicketID, 10)
	paginated := func(p string) (requestSpec, error) {
		if r.Page < 1 || r.PageSize < 25 || r.PageSize > 500 {
			return requestSpec{}, invalid("page must be positive; page_size must be between 25 and 500")
		}
		return get(fmt.Sprintf("%s?page=%d&page_size=%d", p, r.Page, r.PageSize))
	}
	switch r.Action {
	case "list_instances":
		return paginated("/linode/instances")
	case "get_instance", "reboot_instance", "start_instance", "stop_instance":
		if r.InstanceID <= 0 {
			return requestSpec{}, invalid("instance_id must be positive")
		}
		if r.Action == "get_instance" {
			return get(inst)
		}
		action := map[string]string{"reboot_instance": "reboot", "start_instance": "boot", "stop_instance": "shutdown"}[r.Action]
		body := map[string]int64{}
		if r.ConfigID != nil {
			if *r.ConfigID <= 0 || r.Action == "stop_instance" {
				return requestSpec{}, invalid("invalid config_id")
			}
			body["config_id"] = *r.ConfigID
		}
		return post(inst+"/"+action, body)
	case "list_lke_node_pools", "get_lke_node_pool", "get_lke_node", "recycle_lke_node":
		if r.ClusterID <= 0 {
			return requestSpec{}, invalid("cluster_id must be positive")
		}
		switch r.Action {
		case "list_lke_node_pools":
			return paginated(cluster + "/pools")
		case "get_lke_node_pool":
			if r.PoolID <= 0 {
				return requestSpec{}, invalid("pool_id must be positive")
			}
			return get(cluster + "/pools/" + strconv.FormatInt(r.PoolID, 10))
		default:
			if !validNodeID(r.NodeID) {
				return requestSpec{}, invalid("node_id must be an opaque path component without separators or controls")
			}
			path := cluster + "/nodes/" + url.PathEscape(r.NodeID)
			if r.Action == "get_lke_node" {
				return get(path)
			}
			if r.InstanceID <= 0 {
				return requestSpec{}, invalid("expected_instance_id must be positive")
			}
			return post(path+"/recycle", map[string]any{})
		}
	case "create_support_ticket":
		if (r.InstanceID > 0) == (r.ClusterID > 0) || r.InstanceID < 0 || r.ClusterID < 0 {
			return requestSpec{}, invalid("provide exactly one of instance_id and lke_cluster_id")
		}
		if !textLength(r.Summary, 1, 64) || !textLength(r.Description, 1, 65000) {
			return requestSpec{}, invalid("summary must be 1..64 characters and description 1..65000 characters")
		}
		body := map[string]any{
			"summary":      r.Summary,
			"description":  r.Description,
			"request_type": "service_issue",
		}
		if r.InstanceID > 0 {
			body["linode_id"] = r.InstanceID
		} else {
			body["lkecluster_id"] = r.ClusterID
		}
		if r.Severity != nil {
			if *r.Severity < 1 || *r.Severity > 4 {
				return requestSpec{}, invalid("severity must be between 1 and 4")
			}
			body["severity"] = *r.Severity
		}
		return post("/support/tickets", body)
	case "get_support_ticket", "attach_support_ticket_file":
		if r.TicketID <= 0 {
			return requestSpec{}, invalid("ticket_id must be positive")
		}
		if r.Action == "attach_support_ticket_file" {
			if r.File == nil || !validNodeID(r.File.Name) {
				return requestSpec{}, invalid("file must have a valid filename")
			}
			return post(ticket+"/attachments", nil)
		}
		return get(ticket)
	default:
		return requestSpec{}, invalid("unknown Akamai action")
	}
}

func checkResultSize(v *result) error {
	b, e := json.Marshal(v)
	if e != nil {
		return contract()
	}
	if len(b) > maxResultBytes {
		return failure("ResponseTooLarge", "activity result exceeds 1 MiB")
	}
	return nil
}

type apiClient struct {
	config ModuleConfig
	http   *http.Client
}

func newAPIClient(c ModuleConfig) *apiClient {
	t := http.DefaultTransport.(*http.Transport).Clone()
	// A fresh connection prevents net/http from replaying a write on a stale socket.
	t.DisableKeepAlives = true
	t.Protocols = new(http.Protocols)
	t.Protocols.SetHTTP1(true)
	return &apiClient{config: c, http: &http.Client{
		Transport:     otelhttp.NewTransport(t),
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}
}

func retryDelay(header string, now time.Time) time.Duration {
	if n, e := strconv.ParseInt(header, 10, 32); e == nil && n >= 0 {
		return time.Duration(n) * time.Second
	}
	if t, e := http.ParseTime(header); e == nil && t.After(now) {
		return t.Sub(now)
	}
	return 0
}

func retryDelayForAttempt(ctx context.Context, r request, header string) time.Duration {
	delay := retryDelay(header, time.Now())
	if delay <= 0 {
		return 0
	}
	attempt := int32(1)
	if activity.IsActivity(ctx) {
		attempt = activity.GetInfo(ctx).Attempt
	}
	policy := temporalutil.DefaultRetryPolicy
	backoffNanos := float64(policy.InitialInterval) * math.Pow(policy.BackoffCoefficient, float64(max(attempt-1, 0)))
	backoff := policy.MaximumInterval
	if backoffNanos < float64(backoff) {
		backoff = time.Duration(backoffNanos)
	}
	return max(delay, backoff, r.PollInterval)
}

func responseError(status int, mutation bool, delay time.Duration) error {
	switch {
	case status >= 200 && status < 300:
		if mutation {
			return failure("AcceptedUnresolved", "provider returned an unexpected success status; reconcile before retrying")
		}
		return contract()
	case status == http.StatusTooManyRequests:
		message := "provider rate limit exceeded"
		if delay > 0 {
			message = fmt.Sprintf("%s; retry after %s", message, delay)
		}
		return temporal.NewApplicationErrorWithOptions(message, "RateLimited", temporal.ApplicationErrorOptions{Details: []any{delay}, NextRetryDelay: delay})
	case status == http.StatusNotFound:
		return failure("NotFound", "provider resource not found")
	case status == http.StatusUnauthorized || status == http.StatusForbidden:
		return failure("PermissionDenied", "provider denied access")
	case status >= 500:
		if mutation {
			return failure("SubmissionUnknown", "provider failed after submission; reconcile before retrying")
		}
		return temporal.NewApplicationErrorWithOptions("provider temporarily unavailable", "ProviderUnavailable", temporal.ApplicationErrorOptions{Details: []any{delay}, NextRetryDelay: delay})
	default:
		return failure("ProviderRejected", "provider rejected request (HTTP "+strconv.Itoa(status)+")")
	}
}

func (c *apiClient) attempt(ctx context.Context, r request) (*result, error) {
	spec, e := r.spec()
	if e != nil {
		return nil, e
	}
	if r.Action == "attach_support_ticket_file" {
		return c.upload(ctx, r, spec)
	}
	timeout, err := time.ParseDuration(c.config.RequestTimeout)
	if err != nil || timeout <= 0 {
		return nil, failure("NotSubmitted", "invalid request timeout configuration")
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	var body io.Reader
	if spec.body != nil {
		b, err := json.Marshal(spec.body)
		if err != nil {
			return nil, invalid("cannot encode request")
		}
		body = bytes.NewReader(b)
	}
	req, e := http.NewRequestWithContext(ctx, spec.method, c.config.BaseURL+spec.path, body)
	if e != nil {
		return nil, failure("NotSubmitted", "could not construct provider request")
	}
	req.Header.Set("Authorization", "Bearer "+c.config.Token)
	req.Header.Set("Accept", "application/json")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	mutation := spec.method != http.MethodGet
	resp, e := c.http.Do(req)
	if e != nil {
		// Transport errors can contain URLs or credential-adjacent details; never expose them.
		if mutation {
			return nil, failure("SubmissionUnknown", "provider response lost; reconcile before retrying")
		}
		return nil, temporal.NewApplicationError("provider request failed", "ProviderUnavailable")
	}
	defer resp.Body.Close()
	if !successfulResponse(resp.StatusCode, mutation) {
		delay := retryDelay(resp.Header.Get("Retry-After"), time.Now())
		if !mutation {
			delay = retryDelayForAttempt(ctx, r, resp.Header.Get("Retry-After"))
		}
		return nil, responseError(resp.StatusCode, mutation, delay)
	}
	b, e := io.ReadAll(io.LimitReader(resp.Body, maxJSONBytes+1))
	if e != nil {
		if mutation {
			return nil, failure("AcceptedUnresolved", "provider accepted request but response could not be read")
		}
		return nil, temporal.NewApplicationError("provider response interrupted", "ProviderUnavailable")
	}
	if len(b) > maxJSONBytes {
		if mutation {
			return nil, failure("AcceptedUnresolved", "provider accepted request but response exceeds local limit")
		}
		return nil, failure("ResponseTooLarge", "provider JSON response exceeds 8 MiB")
	}
	v, e := decodeResponse(r, b)
	if e != nil && mutation {
		return nil, failure("AcceptedUnresolved", r.Action+": provider accepted request but returned an unusable result: "+e.Error())
	}
	if e != nil {
		return nil, e
	}
	e = checkResultSize(v)
	if e != nil && mutation {
		return nil, failure("AcceptedUnresolved", "provider accepted request but result exceeds local payload limit")
	}
	return v, e
}

func (c *apiClient) waitForState(ctx context.Context, r request) (*result, error) {
	v, err := c.attempt(ctx, r)
	if err != nil {
		return nil, err
	}
	if err := checkWaitState(r, v); err != nil {
		return nil, err
	}
	return v, nil
}

func checkWaitState(r request, v *result) error {
	if v == nil {
		return contract("empty activity result")
	}
	var status string
	switch r.Action {
	case "get_instance":
		if v.Instance == nil {
			return contract("instance is missing")
		}
		status = v.Instance.Status
	case "get_support_ticket":
		if v.Ticket == nil {
			return contract("ticket is missing")
		}
		status = v.Ticket.Status
	default:
		return invalid("unsupported wait operation")
	}
	if status != r.State {
		return temporal.NewApplicationError(fmt.Sprintf("provider state is %q; waiting for %q", status, r.State), "NotReady")
	}
	return nil
}

func successfulResponse(status int, mutation bool) bool {
	// A 2xx mutation establishes acceptance only. Typed results still need
	// their resource IDs; a 202/204 without a ticket ID remains AcceptedUnresolved.
	return status == http.StatusOK || mutation && status >= 200 && status < 300
}

func readObject[T any](b []byte, validate func(*T) error) (*T, error) {
	var v *T
	if err := json.Unmarshal(b, &v); err != nil {
		if errors.Is(err, errInvalidTicketSeverity) {
			return nil, contract("severity is invalid")
		}
		var field *json.UnmarshalTypeError
		if errors.As(err, &field) {
			return nil, contract("invalid field type", field.Field)
		}
		return nil, contract("invalid JSON object")
	}
	if v == nil {
		return nil, contract("expected an object")
	}
	if err := validate(v); err != nil {
		return nil, err
	}
	return v, nil
}

func readPage[T any](r request, b []byte, validate func(*T) error) (*page[T], error) {
	var wire struct {
		Items   []json.RawMessage `json:"data"`
		Page    *int64            `json:"page"`
		Pages   *int64            `json:"pages"`
		Results *int64            `json:"results"`
	}
	if json.Unmarshal(b, &wire) != nil || wire.Items == nil || wire.Page == nil || wire.Pages == nil || wire.Results == nil {
		return nil, contract("data, page, pages and results must be present and non-null")
	}
	p := &page[T]{Items: []T{}, Page: *wire.Page, Pages: *wire.Pages, Results: *wire.Results}
	if p.Page != r.Page || p.Pages < 0 || p.Results < 0 ||
		p.Pages < p.Page && (p.Pages != 0 || p.Results != 0 || p.Page != 1) ||
		int64(len(wire.Items)) > r.PageSize || int64(len(wire.Items)) > p.Results {
		return nil, contract("inconsistent pagination metadata")
	}
	// Preserve good inventory rows and expose failures. Consumers must
	// inspect issues before publishing registry snapshots; repair resolution rejects partial pages.
	for i, raw := range wire.Items {
		v, err := readObject(raw, validate)
		if err != nil {
			p.Issues = append(p.Issues, PageIssue{Index: int64(i), Reason: r.Action + ": " + err.Error()})
			continue
		}
		p.Items = append(p.Items, *v)
	}
	return p, nil
}

func decodeResponse(r request, b []byte) (*result, error) {
	v := &result{}
	var e error
	switch r.Action {
	case "list_instances":
		p, err := readPage(r, b, validateInstance)
		v.Instances, e = (*InstancePage)(p), err
	case "get_instance":
		v.Instance, e = readObject[Instance](b, func(v *Instance) error {
			if err := validateInstance(v); err != nil {
				return err
			}
			if v.ID != r.InstanceID {
				return contract("id does not match requested instance")
			}
			if v.Status == "" {
				return contract("status is missing")
			}
			return nil
		})
	case "get_lke_node_pool":
		v.Pool, e = readObject[LKENodePool](b, func(v *LKENodePool) error {
			if err := validatePool(v); err != nil {
				return err
			}
			if v.ID != r.PoolID {
				return contract("id does not match requested pool")
			}
			return nil
		})
	case "list_lke_node_pools":
		p, err := readPage(r, b, validatePool)
		v.Pools, e = (*LKENodePoolPage)(p), err
	case "get_lke_node":
		v.Node, e = readObject[LKENode](b, func(v *LKENode) error {
			if err := validateNode(v); err != nil {
				return err
			}
			if v.ID != r.NodeID {
				return contract("id does not match requested node")
			}
			return nil
		})
	case "get_support_ticket", "create_support_ticket":
		if r.Action == "get_support_ticket" && r.State != "" {
			// A state wait only needs identity and status; unrelated schema drift must not end it.
			type ticketState struct {
				ID     int64  `json:"id"`
				Status string `json:"status"`
			}
			var state *ticketState
			state, e = readObject[ticketState](b, func(v *ticketState) error {
				if v.ID != r.TicketID {
					return contract("id does not match requested ticket")
				}
				if v.Status == "" {
					return contract("status is missing")
				}
				return nil
			})
			if e == nil {
				v.Ticket = &Ticket{ID: state.ID, Status: state.Status}
			}
			break
		}
		v.Ticket, e = readObject[Ticket](b, func(v *Ticket) error {
			if err := validateTicket(v); err != nil {
				return err
			}
			if r.Action == "get_support_ticket" {
				if v.ID != r.TicketID {
					return contract("id does not match requested ticket")
				}
				if v.Status == "" {
					return contract("status is missing")
				}
				return nil
			}
			if v.Entity == nil {
				return nil
			}
			if r.InstanceID > 0 && v.Entity.ID == r.InstanceID && v.Entity.Type == "linode" ||
				r.ClusterID > 0 && v.Entity.ID == r.ClusterID && v.Entity.Type == "lkecluster" {
				return nil
			}
			return contract("entity does not match requested repair target")
		})
	default:
		// An acknowledgement is not completion. The API supplies no job ID;
		// scripts observe recovery separately rather than attaching an inferred event.
		if len(bytes.TrimSpace(b)) > 0 {
			var obj map[string]json.RawMessage
			if json.Unmarshal(b, &obj) != nil || obj == nil {
				return nil, contract()
			}
		}
		v.Receipt = receipt(r)
	}
	if e != nil {
		return nil, contract(r.Action, e.Error())
	}
	return v, nil
}

func receipt(r request) *SubmissionReceipt {
	v := &SubmissionReceipt{Action: r.Action, ObservedAt: time.Now().UTC().Format(time.RFC3339Nano)}
	if r.InstanceID > 0 {
		v.InstanceID = &r.InstanceID
	}
	if r.ClusterID > 0 {
		v.ClusterID = &r.ClusterID
	}
	if r.NodeID != "" {
		v.NodeID = &r.NodeID
	}
	if r.TicketID > 0 {
		v.TicketID = &r.TicketID
	}
	return v
}
