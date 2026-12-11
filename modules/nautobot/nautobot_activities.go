// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nautobot

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path"
	"strings"
	"time"

	"go.temporal.io/sdk/client"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

const (
	dcimDevicesPath   = "/dcim/devices/"
	nvlinkDomainsPath = "/plugins/nvdatamodels/nvlink-domains/"
	tagsPath          = "/extras/tags/"
	statusesPath      = "/extras/statuses/"
)

const deviceFields = `
	id
	__typename
	name
	role { id name color }
	status { id name color }
	tags { id name color }
	serial
	_custom_field_data
`

const nvlinkDomainFields = `
  id
  __typename
  name
  members {` + deviceFields + `}
  role { id name color }
  status { id name color }
  tags { id name color }
`

const nvlinkDomainsGraphQLQuery = `
query {
  nvlink_domains {
  ` + nvlinkDomainFields + `
  }
}`

// Deliberately not nvlinkDomainFields: a domain holds roughly 73 devices once
// switches, power shelves and DPU child rows are counted, and topology needs
// three fields from each.
const nvlinkDomainsByIdGraphQLQuery = `
query ($ids: [String]) {
  nvlink_domains(id: $ids) {
    id
    name
    members { name serial device_type { model } rack { name } location { name } }
  }
}`

const interfacesByVlanGraphQLQuery = `
query ($vlans: [String]) {
  interfaces(untagged_vlan: $vlans) {
    connected_interface {
      device {
        name
        nvlink_domain { id name }
      }
    }
  }
}`

type nautobotActivities struct {
	url             string
	client          *http.Client
	pollInterval    time.Duration
	store           store.Store
	executeWorkflow func(context.Context, core.WorkflowExecutionRequest) (client.WorkflowRun, error)
	executeFn       func(context.Context, *starlark.Function, map[string]any) (*scriptrt.ExecuteHandle, error)

	addTagFn       temporalutil.ExecuteActivityFunc[tagArgs, tagResult]
	removeTagFn    temporalutil.ExecuteActivityFunc[tagArgs, tagResult]
	updateStatusFn temporalutil.ExecuteActivityFunc[updateStatusArgs, updateStatusResult]
}

// callNautobot is a minimal helper for Nautobot API calls
func (a *nautobotActivities) callNautobot(ctx context.Context, endpointPath, method string, payload map[string]interface{}) ([]byte, error) {
	u, err := url.Parse(a.url + "/api" + "/" + endpointPath)
	if err != nil {
		return nil, fmt.Errorf("invalid endpointPath: %w", err)
	}
	u.Path = path.Clean(u.Path)
	// Ensure u.Path ends with '/'
	if len(u.Path) > 0 && u.Path[len(u.Path)-1] != '/' {
		u.Path += "/"
	}
	var data []byte
	if payload != nil {
		data, err = json.Marshal(payload)
		if err != nil {
			return nil, fmt.Errorf("failed to marshal payload: %w", err)
		}
	}

	req, err := http.NewRequestWithContext(ctx, method, u.String(), bytes.NewBuffer(data))
	if err != nil {
		return nil, fmt.Errorf("failed to create request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	if a.client == nil {
		return nil, fmt.Errorf("client is nil")
	}
	resp, err := a.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("failed to execute request: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("failed to read response body: %w", err)
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("received non-OK status %d: %s", resp.StatusCode, body)
	}

	return body, nil
}

// graphQLErrors reports the response's errors key. A server answers a rejected
// query with HTTP 200 and an errors list, so the status check passes and the
// caller decodes the same zero value it would get from a site that genuinely
// holds no data. The errors key is the only thing separating those two.
// Costs a second pass over the body because result is the caller's own type
// and cannot carry the errors key.
func graphQLErrors(body []byte) error {
	var envelope struct {
		Errors []graphQLError `json:"errors"`
	}
	// A body that is not JSON at all is left to the caller's decode, which
	// reports it with the type it expected.
	if err := json.Unmarshal(body, &envelope); err != nil || len(envelope.Errors) == 0 {
		return nil
	}
	return &graphQLResponseError{errors: envelope.Errors}
}

// graphQLError is one entry of the errors list. Only Message is guaranteed;
// the rest are reported when the server sends them, since each names the
// failure differently and only one of them is populated at a time.
type graphQLError struct {
	Message string `json:"message"`
	// Locations point into the query text we sent. A query the server refuses
	// outright reports these, because it never ran far enough to have a result
	// position. That is the shape of a schema drift, which is the failure this
	// check exists to catch.
	Locations []struct {
		Line   int `json:"line"`
		Column int `json:"column"`
	} `json:"locations"`
	// Path points into the returned data instead, naming the field that failed
	// partway through execution. Elements are field names and list indices.
	Path []any `json:"path"`
	// Extensions is server-defined and the spec puts no shape on it, so it is
	// passed through as received rather than guessed at.
	Extensions json.RawMessage `json:"extensions"`
}

func (e graphQLError) String() string {
	details := make([]string, 0, 3)
	if len(e.Path) > 0 {
		details = append(details, fmt.Sprintf("path %v", e.Path))
	}
	for _, loc := range e.Locations {
		details = append(details, fmt.Sprintf("line %d column %d", loc.Line, loc.Column))
	}
	if len(e.Extensions) > 0 && string(e.Extensions) != "null" {
		details = append(details, "extensions "+string(e.Extensions))
	}
	if len(details) == 0 {
		return e.Message
	}
	return fmt.Sprintf("%s (%s)", e.Message, strings.Join(details, ", "))
}

// callNautobotGraphQL decodes the response and ignores a populated errors key;
// its callers predate the errors check and use whatever partial data came back.
//
// TODO: fold this into callNautobotGraphQLStrict and delete it. It exists only
// to keep the six pre-existing callers on their current behaviour, since making
// them fail on a reported error is a change none of them have been tested
// against. The one that needs thought before switching is the callback poller's
// bulk device query: a field-level error there returns partial data the batch
// still works from, so rejecting the whole response would stop work that
// currently completes. The single-object callers have no such concern.
func (a *nautobotActivities) callNautobotGraphQL(ctx context.Context, query string, variables map[string]interface{}, result interface{}) error {
	body, err := a.postGraphQL(ctx, query, variables)
	if err != nil {
		return err
	}
	if err := json.Unmarshal(body, result); err != nil {
		return fmt.Errorf("failed to unmarshal GraphQL response: %w", err)
	}
	return nil
}

// callNautobotGraphQLStrict additionally fails when the server reported any
// error. Topology needs this because its zero value is a cluster with no
// domains, which is real data at a site with no NVLink hardware. A plugin
// upgrade that renames a field answers 200 with an errors entry; without this
// check that reads as the hardware disappearing.
func (a *nautobotActivities) callNautobotGraphQLStrict(ctx context.Context, query string, variables map[string]interface{}, result interface{}) error {
	body, err := a.postGraphQL(ctx, query, variables)
	if err != nil {
		return err
	}
	if err := graphQLErrors(body); err != nil {
		return err
	}
	if err := json.Unmarshal(body, result); err != nil {
		return fmt.Errorf("failed to unmarshal GraphQL response: %w", err)
	}
	return nil
}

func (a *nautobotActivities) postGraphQL(ctx context.Context, query string, variables map[string]interface{}) ([]byte, error) {
	u := a.url + "/api/graphql/"
	payload := map[string]interface{}{
		"query":     query,
		"variables": variables,
	}
	data, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal GraphQL payload: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u, bytes.NewBuffer(data))
	if err != nil {
		return nil, fmt.Errorf("failed to create GraphQL request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := a.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("failed to execute GraphQL request: %w", err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("failed to read GraphQL response body: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, &graphQLHTTPError{statusCode: resp.StatusCode, body: string(body)}
	}
	return body, nil
}

type (
	dcimGetArgs struct {
		Id string `json:"id"`
	}
	dcimGetResult struct {
		Data struct {
			Device DcimDevice `json:"device"`
		} `json:"data"`
	}
)

func (a *nautobotActivities) dcimGet(ctx context.Context, args dcimGetArgs) (*dcimGetResult, error) {
	const query = `query ($id: ID!) { device(id: $id) { ` + deviceFields + ` } }`
	var result dcimGetResult
	if err := a.callNautobotGraphQL(ctx, query, map[string]any{"id": args.Id}, &result); err != nil {
		return nil, err
	}
	return &result, nil
}

type (
	dcimSearchArgs struct {
		Search string
	}
	dcimSearchResult struct {
		Devices []DcimDevice `json:"results"`
	}
)

func (a *nautobotActivities) dcimSearch(ctx context.Context, args dcimSearchArgs) (*dcimSearchResult, error) {
	body, err := a.callNautobot(ctx, dcimDevicesPath+"?depth=1&q="+args.Search, http.MethodGet, nil)
	if err != nil {
		return nil, err
	}

	var result dcimSearchResult
	if err := json.Unmarshal(body, &result); err != nil {
		return nil, fmt.Errorf("failed to unmarshal search results: %w", err)
	}
	return &result, nil
}

type (
	getStatusesArgs   struct{}
	getStatusesResult struct {
		Data struct {
			Statuses []Status `json:"statuses"`
		} `json:"data"`
	}

	updateStatusArgs struct {
		Endpoint string
		Status   string
	}
	updateStatusResult struct{}
)

func (a *nautobotActivities) getStatuses(ctx context.Context, args getStatusesArgs) (*getStatusesResult, error) {
	const query = `query { statuses { id name color } }`
	var result getStatusesResult
	if err := a.callNautobotGraphQL(ctx, query, nil, &result); err != nil {
		return nil, err
	}
	return &result, nil
}

func (a *nautobotActivities) updateStatus(ctx context.Context, args updateStatusArgs) (*updateStatusResult, error) {
	statuses, err := a.getStatuses(ctx, getStatusesArgs{})
	if err != nil {
		return nil, fmt.Errorf("failed to retrieve valid statuses: %w", err)
	}

	var newStatus *Status
	// Make sure we just send PATCH with the status ID, not the status object
	for _, status := range statuses.Data.Statuses {
		if status.Name == args.Status || status.Id == args.Status {
			newStatus = &Status{Id: status.Id}
			break
		}
	}

	if newStatus == nil {
		return nil, fmt.Errorf("invalid object status: %s", args.Status)
	}
	objectBody, err := a.callNautobot(ctx, args.Endpoint, "GET", nil)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch object: %w", err)
	}
	type hasStatus struct {
		Status Status `json:"status"`
	}

	var status hasStatus
	if err = json.Unmarshal(objectBody, &status); err != nil {
		return nil, fmt.Errorf("failed to unmarshal object: %w", err)
	}
	if status.Status.Id == newStatus.Id {
		return nil, nil
	}
	_, err = a.callNautobot(ctx, args.Endpoint, "PATCH", map[string]interface{}{"status": newStatus})
	if err != nil {
		return nil, fmt.Errorf("failed to patch status: %w", err)
	}
	return &updateStatusResult{}, nil
}

type (
	getTagsArgs   struct{}
	getTagsResult struct {
		Data struct {
			Tags []Tag `json:"tags"`
		} `json:"data"`
	}

	tagArgs struct {
		Endpoint string
		Tag      string
	}
	tagResult struct{}
)

func (a *nautobotActivities) getTags(ctx context.Context, args getTagsArgs) (*getTagsResult, error) {
	const query = `query { tags { id name color } }`
	var result getTagsResult
	if err := a.callNautobotGraphQL(ctx, query, nil, &result); err != nil {
		return nil, err
	}
	return &result, nil
}

// validateTagArgs validates the endpoint and tag arguments for tag operations, verifies the tag exists via the Nautobot API, and retrieves the object tags.
func (a *nautobotActivities) validateTagArgs(ctx context.Context, args tagArgs) (*Tag, []Tag, error) {
	if args.Endpoint == "" {
		return nil, nil, fmt.Errorf("endpoint is required")
	}
	if args.Tag == "" {
		return nil, nil, fmt.Errorf("tag name/ID is required")
	}
	tagsResult, err := a.getTags(ctx, getTagsArgs{})
	if err != nil {
		return nil, nil, fmt.Errorf("failed to get available tags: %w", err)
	}
	var foundTag *Tag
	for _, t := range tagsResult.Data.Tags {
		if t.Name == args.Tag || (t.Id != "" && t.Id == args.Tag) {
			foundTag = &t
			break
		}
	}
	if foundTag == nil {
		return nil, nil, fmt.Errorf("tag %s not found", args.Tag)
	}
	type hasTags struct {
		Tags []Tag `json:"tags"`
	}
	objectBody, err := a.callNautobot(ctx, args.Endpoint, "GET", nil)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to get object: %w", err)
	}
	var object hasTags
	if err := json.Unmarshal(objectBody, &object); err != nil {
		return nil, nil, fmt.Errorf("failed to unmarshal object: %w", err)
	}
	return foundTag, object.Tags, nil
}

// patchTags patches the tags for the given endpoint with the provided tag IDs.
func (a *nautobotActivities) patchTags(ctx context.Context, endpoint string, tags []Tag) error {
	updatedTags := make([]*Tag, 0, len(tags))
	for _, t := range tags {
		updatedTags = append(updatedTags, &Tag{Id: t.Id})
	}
	_, err := a.callNautobot(ctx, endpoint, "PATCH", map[string]interface{}{"tags": updatedTags})
	if err != nil {
		return fmt.Errorf("failed to patch tags: %w", err)
	}
	return nil
}

func (a *nautobotActivities) addTag(ctx context.Context, args tagArgs) (*tagResult, error) {
	tagToAdd, tags, err := a.validateTagArgs(ctx, args)
	if err != nil {
		return nil, err
	}
	for _, t := range tags {
		if t.Id == tagToAdd.Id {
			return nil, nil // Tag already present
		}
	}
	tags = append(tags, *tagToAdd)
	if err := a.patchTags(ctx, args.Endpoint, tags); err != nil {
		return nil, err
	}
	return &tagResult{}, nil
}

func (a *nautobotActivities) removeTag(ctx context.Context, args tagArgs) (*tagResult, error) {
	tagToRemove, tags, err := a.validateTagArgs(ctx, args)
	if err != nil {
		return nil, err
	}
	updatedTags := make([]Tag, 0, len(tags))
	tagFound := false
	for _, tag := range tags {
		if tag.Id == tagToRemove.Id {
			tagFound = true
			continue
		}
		updatedTags = append(updatedTags, tag)
	}
	if !tagFound {
		return &tagResult{}, nil
	}
	if err := a.patchTags(ctx, args.Endpoint, updatedTags); err != nil {
		return nil, err
	}
	return &tagResult{}, nil
}

type (
	GetNvlinkDomainsArgs   struct{}
	GetNvlinkDomainsResult struct {
		Data struct {
			NvlinkDomains []NvlinkDomain `json:"nvlink_domains"`
		} `json:"data"`
	}
)

// getNvlinkDomains returns every domain in the instance, which equals this
// deployment only where the instance serves one environment.
func (a *nautobotActivities) getNvlinkDomains(ctx context.Context, args GetNvlinkDomainsArgs) (*GetNvlinkDomainsResult, error) {
	var result GetNvlinkDomainsResult
	if err := a.callNautobotGraphQL(ctx, nvlinkDomainsGraphQLQuery, nil, &result); err != nil {
		return nil, err
	}
	return &result, nil
}

type (
	GetNvlinkDomainArgs struct {
		Id string `json:"id"`
	}
	GetNvlinkDomainResult struct {
		Data struct {
			NvlinkDomains []NvlinkDomain `json:"nvlink_domains"`
		} `json:"data"`
	}
)

func (a *nautobotActivities) getNvlinkDomain(ctx context.Context, args GetNvlinkDomainArgs) (*GetNvlinkDomainResult, error) {
	const query = `query ($ids: [String]) { nvlink_domains(id: $ids) { ` + nvlinkDomainFields + ` } }`
	var result GetNvlinkDomainResult
	if err := a.callNautobotGraphQL(ctx, query, map[string]any{"ids": []string{args.Id}}, &result); err != nil {
		return nil, err
	}
	return &result, nil
}

type getNvlinkDomainsByIdArgs struct {
	Ids []string `json:"ids"`
}

// getNvlinkDomainsById fetches a named set of domains in one round trip. A
// shared instance serves several environments, so the caller names its own
// domains. Membership comes back whole; it is the denominator for downstream
// completeness checks.
func (a *nautobotActivities) getNvlinkDomainsById(ctx context.Context, args getNvlinkDomainsByIdArgs) (*GetNvlinkDomainsResult, error) {
	var result GetNvlinkDomainsResult
	variables := map[string]interface{}{"ids": args.Ids}
	if err := a.callNautobotGraphQLStrict(ctx, nvlinkDomainsByIdGraphQLQuery, variables, &result); err != nil {
		return nil, err
	}
	return &result, nil
}

type (
	getInterfacesByVlanArgs struct {
		Vlans []string `json:"vlans"`
	}
	getInterfacesByVlanResult struct {
		Data struct {
			Interfaces []TopologyInterface `json:"interfaces"`
		} `json:"data"`
	}
)

// getInterfacesByVlan returns every interface on the given untagged VLANs with
// the device on the far end of the cable. The VLAN set is what tells the
// deployments on a shared instance apart.
func (a *nautobotActivities) getInterfacesByVlan(ctx context.Context, args getInterfacesByVlanArgs) (*getInterfacesByVlanResult, error) {
	var result getInterfacesByVlanResult
	variables := map[string]interface{}{"vlans": args.Vlans}
	if err := a.callNautobotGraphQLStrict(ctx, interfacesByVlanGraphQLQuery, variables, &result); err != nil {
		return nil, err
	}
	return &result, nil
}

type (
	processCallbacksArgs   struct{}
	processCallbacksResult struct {
		NumWorkflowsLaunched int      `json:"num_workflows_launched"`
		WorkflowsLaunched    []string `json:"workflows_launched"`
		Errors               []string `json:"errors"`
	}
)

func (a *nautobotActivities) processCallbacks(ctx context.Context, args processCallbacksArgs) (*processCallbacksResult, error) {
	targetCallbacks, err := a.store.GetLatestEntrypoints(ctx, targetCallbackEntrypointType)
	if err != nil {
		return nil, fmt.Errorf("failed to get target callbacks: %w", err)
	}
	// Nothing can match without a callback, so skip reading Nautobot.
	if len(targetCallbacks) == 0 {
		return &processCallbacksResult{}, nil
	}

	// This returns ALL devices, not just ones associated with an NVLink domains
	const query = `query { devices { ` + deviceFields + ` } }`
	var result struct {
		Data struct {
			Devices []DcimDevice `json:"devices"`
		} `json:"data"`
	}
	if err = a.callNautobotGraphQL(ctx, query, nil, &result); err != nil {
		return nil, fmt.Errorf("failed to get devices: %w", err)
	}
	domainResult, err := a.getNvlinkDomains(ctx, GetNvlinkDomainsArgs{})
	if err != nil {
		return nil, fmt.Errorf("failed to get nvlink domains: %w", err)
	}
	for x, domain := range domainResult.Data.NvlinkDomains {
		actualDomain, err := a.getNvlinkDomain(ctx, GetNvlinkDomainArgs{Id: domain.Id})
		if err != nil {
			continue
		}
		domainResult.Data.NvlinkDomains[x].Members = actualDomain.Data.NvlinkDomains[0].Members
	}

	filterableMap := make(map[string]Filterable)
	a.addDevicesToFilterableMap(filterableMap, result.Data.Devices)
	a.addDomainsToFilterableMap(filterableMap, domainResult.Data.NvlinkDomains)

	filterableCallbacks, errors := a.processCallbacksForFilterables(ctx, filterableMap, targetCallbacks)
	workflowsLaunched, launchErrors := a.launchWorkflows(ctx, filterableCallbacks, filterableMap)
	errors = append(errors, launchErrors...)

	return &processCallbacksResult{
		NumWorkflowsLaunched: len(workflowsLaunched),
		WorkflowsLaunched:    workflowsLaunched,
		Errors:               errors,
	}, nil
}

func (a *nautobotActivities) addDevicesToFilterableMap(m map[string]Filterable, devices []DcimDevice) {
	for _, device := range devices {
		m[device.Id] = Filterable{
			Id:         device.Id,
			Members:    []Filterable{},
			Name:       device.Name,
			ObjectType: device.ObjectType,
			Role:       device.Role,
			Status:     device.Status,
			Tags:       device.Tags,
		}
	}
}

func (a *nautobotActivities) addDomainsToFilterableMap(m map[string]Filterable, domains []NvlinkDomain) {
	for _, domain := range domains {
		var members []Filterable
		for _, member := range domain.Members {
			members = append(members, Filterable{
				Id:         member.Id,
				Members:    []Filterable{},
				Name:       member.Name,
				ObjectType: member.ObjectType,
				Role:       member.Role,
				Status:     member.Status,
				Tags:       member.Tags,
			})
		}
		m[domain.Id] = Filterable{
			Id:         domain.Id,
			Members:    members,
			Name:       domain.Name,
			ObjectType: domain.ObjectType,
			Role:       domain.Role,
			Status:     domain.Status,
			Tags:       domain.Tags,
		}
	}
}

func (a *nautobotActivities) processCallbacksForFilterables(ctx context.Context, filterableMap map[string]Filterable, callbacks []*scriptrt.Entrypoint) (map[string][]*scriptrt.Entrypoint, []string) {
	filterableCallbacks := make(map[string][]*scriptrt.Entrypoint)
	errors := make([]string, 0)

	for _, filterable := range filterableMap {
		for _, callback := range callbacks {
			if err := a.processCallback(ctx, filterable, callback, filterableCallbacks, &errors); err != nil {
				errors = append(errors, err.Error())
			}
		}
	}

	return filterableCallbacks, errors
}

func (a *nautobotActivities) processCallback(ctx context.Context, filterable Filterable, callback *scriptrt.Entrypoint, filterableCallbacks map[string][]*scriptrt.Entrypoint, errors *[]string) error {
	opts, err := scriptrt.GetEntrypointOpt[onTargetOpts](callback, "opts")
	if err != nil {
		return fmt.Errorf("failed to get opts for callback %s: %w", callback.Name(), err)
	}

	if opts.FilterFn == nil {
		return fmt.Errorf("filter function is nil for callback %s", callback.Name())
	}

	handle, err := a.executeFn(ctx, opts.FilterFn, map[string]any{"target": filterable})
	if err != nil {
		return fmt.Errorf("failed to filter target for callback %s: %w", callback.Name(), err)
	}

	if handle.Value() == true {
		filterableCallbacks[filterable.Id] = append(filterableCallbacks[filterable.Id], callback)
	}

	return nil
}

func (a *nautobotActivities) launchWorkflows(ctx context.Context, callbacks map[string][]*scriptrt.Entrypoint, filterableMap map[string]Filterable) ([]string, []string) {
	workflowsLaunched := make([]string, 0)
	errors := make([]string, 0)

	for filterableId, callbacks := range callbacks {
		filterable, ok := filterableMap[filterableId]
		if !ok {
			errors = append(errors, fmt.Sprintf("filterable %s not found in filterable map", filterableId))
			continue
		}

		// Batch size needed? Some limitation?
		for _, callback := range callbacks {
			wfID := a.generateWorkflowID(callback, filterableId)
			if err := a.launchWorkflow(ctx, callback, filterable.Id, wfID); err != nil {
				errors = append(errors, err.Error())
				continue
			}
			workflowsLaunched = append(workflowsLaunched, wfID)
		}
	}

	return workflowsLaunched, errors
}

func (a *nautobotActivities) generateWorkflowID(callback *scriptrt.Entrypoint, filterableID string) string {
	return fmt.Sprintf("%s_%s_%s-%s", targetCallbackEntrypointType, callback.ScriptName(), callback.Name(), filterableID)
}

func (a *nautobotActivities) launchWorkflow(ctx context.Context, callback *scriptrt.Entrypoint, filterableId string, wfID string) error {
	wfArgs := callback.Args()
	wfArgs["target"] = filterableId
	req := core.WorkflowExecutionRequest{
		ScriptName:   callback.ScriptName(),
		WorkflowName: callback.WorkflowName(),
		WorkflowID:   wfID,
		Args:         wfArgs,
	}
	_, err := a.executeWorkflow(ctx, req)
	if err != nil {
		return fmt.Errorf("failed to launch workflow for filterable %s: %w", filterableId, err)
	}
	return nil
}
