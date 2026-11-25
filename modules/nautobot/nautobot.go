// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nautobot

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/workflows"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

const (
	moduleName = "nautobot"

	addTagActivity           = "add_tag"
	dcimGetActivity          = "dcim_get"
	dcimSearchActivity       = "dcim_search"
	getNvlinkDomainsActivity = "get_nvlink_domains"
	getNvlinkDomainActivity  = "get_nvlink_domain"
	graphqlActivity          = "graphql"
	processCallbacksActivity = "process_callbacks"
	removeTagActivity        = "remove_tag"
	syncTopologyActivity     = "sync_topology"
	updateStatusActivity     = "update_status"

	ProcessCallbacksWorkflow = "nautobot/process_callbacks"
	ProcessCallbacksSchedule = "nautobot/process_callbacks_schedule"

	SyncTopologyWorkflow = "nautobot/sync_topology"
	SyncTopologySchedule = "schedule_sync_nautobot_topology"

	addTagStarFn          = "add_tag"
	dcimGetStarFn         = "dcim_get"
	dcimSearchStarFn      = "dcim_search"
	getDeviceScopeStarFn  = "get_device_scope"
	getNvlinkDomainStarFn = "get_nvlink_domain"
	graphqlStarFn         = "graphql"
	onTargetStarFn        = "on_target"
	removeTagStarFn       = "remove_tag"
	updateStatusStarFn    = "update_status"

	targetCallbackEntrypointType = "on_target"

	defaultHTTPTimeout  = 30 * time.Second
	defaultPollInterval = 5 * time.Minute
	minHTTPTimeout      = 5 * time.Second
	minPollInterval     = time.Minute
)

type ModuleConfig struct {
	HTTPTimeout  string `toml:"http_timeout"`
	PollInterval string `toml:"poll_interval"`
	Token        string `toml:"token"`
	URL          string `toml:"url"`
	// Vlans are this deployment's untagged VLANs; the instance is shared
	// site-wide, so they scope which devices belong to this deployment.
	// Required when topology or registry is configured.
	Vlans []string `toml:"vlans"`
	// ComputeModels overrides defaultComputeModels. Strings must match
	// Nautobot's device_type model exactly.
	ComputeModels  []string        `toml:"compute_models"`
	TopologyConfig *TopologyConfig `toml:"topology"`
	RegistryConfig *RegistryConfig `toml:"registry"`
}

// deviceScope resolves the device scope shared by the topology and registry
// providers.
func (mc *ModuleConfig) deviceScope() (vlans []string, computeModels map[string]struct{}, err error) {
	if len(mc.Vlans) == 0 {
		return nil, nil, errors.New("nautobot config must list at least one vlan on [modules.nautobot] when topology or registry is configured (vlans moved up from [modules.nautobot.topology])")
	}
	for _, vlan := range mc.Vlans {
		if strings.TrimSpace(vlan) == "" {
			return nil, nil, errors.New("vlans entries must be non-empty")
		}
	}

	models := mc.ComputeModels
	if len(models) == 0 {
		models = defaultComputeModels
	}
	computeModels = make(map[string]struct{}, len(models))
	for _, model := range models {
		// An empty entry would match every device whose model is unset.
		if strings.TrimSpace(model) == "" {
			return nil, nil, errors.New("compute_models entries must be non-empty")
		}
		computeModels[model] = struct{}{}
	}

	return mc.Vlans, computeModels, nil
}

type Module struct {
	activities   *nautobotActivities
	pollInterval time.Duration
	topology     *topologyProvider
	registry     *registryProvider
	// deviceScope is the resolved [modules.nautobot] vlans and compute
	// models; nil when the config declares no vlans.
	deviceScope *DeviceScope

	dcimGetFn          temporalutil.ExecuteActivityFunc[dcimGetArgs, dcimGetResult]
	dcimSearchFn       temporalutil.ExecuteActivityFunc[dcimSearchArgs, dcimSearchResult]
	getNvlinkDomainFn  temporalutil.ExecuteActivityFunc[GetNvlinkDomainArgs, GetNvlinkDomainResult]
	graphqlFn          temporalutil.ExecuteActivityFunc[graphqlArgs, graphqlResult]
	getRegistryNodesFn temporalutil.ExecuteActivityFunc[getRegistryNodesArgs, getRegistryNodesResult]
	processCallbacksFn temporalutil.ExecuteActivityFunc[processCallbacksArgs, processCallbacksResult]

	syncTopologyFn temporalutil.ExecuteActivityFunc[syncTopologyArgs, struct{}]
}

type authRoundTripper struct {
	rt    http.RoundTripper
	token string
}

type onTargetOpts struct {
	DryRun   bool
	FilterFn *starlark.Function
}

func (mc ModuleConfig) Validate() error {
	if len(mc.Token) != 40 {
		return errors.New("nautobot config must have 40-character token")
	}
	parsedURL, err := url.Parse(mc.URL)
	if err != nil || parsedURL.Scheme == "" || parsedURL.Host == "" {
		return fmt.Errorf("nautobot config must have valid URL: %w", err)
	}
	if mc.HTTPTimeout != "" {
		timeout, err := time.ParseDuration(mc.HTTPTimeout)
		if err != nil {
			return fmt.Errorf("invalid http_timeout format: %w", err)
		}
		if timeout < minHTTPTimeout {
			return fmt.Errorf("http_timeout must be at least %v", minHTTPTimeout)
		}
	}
	if mc.PollInterval != "" {
		interval, err := time.ParseDuration(mc.PollInterval)
		if err != nil {
			return fmt.Errorf("invalid poll_interval format: %w", err)
		}
		if interval < minPollInterval {
			return fmt.Errorf("poll_interval must be at least %v", minPollInterval)
		}
	}
	// len(mc.Vlans) > 0 keeps Validate aligned with NewModule, which resolves
	// the scope for the get_device_scope binding whenever vlans are declared,
	// with or without a topology or registry consumer.
	if mc.TopologyConfig != nil || mc.RegistryConfig != nil || len(mc.Vlans) > 0 {
		if _, _, err := mc.deviceScope(); err != nil {
			return err
		}
	}
	if _, err := mc.TopologyConfig.Validate(); err != nil {
		return err
	}
	return nil
}

func (art authRoundTripper) RoundTrip(r *http.Request) (*http.Response, error) {
	r.Header.Add("Authorization", "Token "+art.token)
	return art.rt.RoundTrip(r)
}

func NewModule(mc *ModuleConfig, w worker.Worker, s store.Store, dbPool *pgxpool.Pool, executeWorkflow func(context.Context, core.WorkflowExecutionRequest) (client.WorkflowRun, error), executeFn func(context.Context, *starlark.Function, map[string]any) (*scriptrt.ExecuteHandle, error)) (*Module, error) {
	if mc == nil {
		return nil, errors.New("nautobot config is required")
	}

	httpTimeout := defaultHTTPTimeout
	if mc.HTTPTimeout != "" {
		var err error
		httpTimeout, err = time.ParseDuration(mc.HTTPTimeout)
		if err != nil {
			return nil, fmt.Errorf("invalid http_timeout format: %w", err)
		}
	}

	parsedURL, err := url.Parse(mc.URL)
	if err != nil {
		return nil, fmt.Errorf("failed to parse nautobot URL: %w", err)
	}

	httpClient := &http.Client{
		Transport: authRoundTripper{
			rt:    otelhttp.NewTransport(nil),
			token: mc.Token,
		},
		Timeout: httpTimeout,
	}

	a := &nautobotActivities{
		client:          httpClient,
		store:           s,
		executeWorkflow: executeWorkflow,
		executeFn:       executeFn,
		url:             parsedURL.Scheme + "://" + parsedURL.Host,
	}

	m := &Module{activities: a}

	// Resolved eagerly so a bad scope fails at load, and so the Starlark
	// binding can exist whenever vlans are declared, whether or not the
	// topology or registry provider consumes them.
	if len(mc.Vlans) > 0 {
		vlans, computeModels, scopeErr := mc.deviceScope()
		if scopeErr != nil {
			return nil, scopeErr
		}
		models := slices.Sorted(maps.Keys(computeModels))
		m.deviceScope = &DeviceScope{Vlans: vlans, ComputeModels: models}
	}

	if mc.TopologyConfig != nil {
		m.topology, err = newTopologyProvider(a, dbPool, mc)
		if err != nil {
			return nil, err
		}
	}

	if mc.RegistryConfig != nil {
		m.registry, err = newRegistryProvider(a, mc)
		if err != nil {
			return nil, err
		}
		m.getRegistryNodesFn = temporalutil.RegisterActivity(w, moduleName, registryNodesActivity, m.registry.getRegistryNodes, temporalutil.DefaultSlowTimeout)
	}

	a.addTagFn = temporalutil.RegisterActivity(w, moduleName, addTagActivity, a.addTag, temporalutil.DefaultFastTimeout)
	a.removeTagFn = temporalutil.RegisterActivity(w, moduleName, removeTagActivity, a.removeTag, temporalutil.DefaultFastTimeout)
	a.updateStatusFn = temporalutil.RegisterActivity(w, moduleName, updateStatusActivity, a.updateStatus, temporalutil.DefaultFastTimeout)

	m.dcimGetFn = temporalutil.RegisterActivity(w, moduleName, dcimGetActivity, a.dcimGet, temporalutil.DefaultFastTimeout)
	m.dcimSearchFn = temporalutil.RegisterActivity(w, moduleName, dcimSearchActivity, a.dcimSearch, temporalutil.DefaultFastTimeout)
	m.processCallbacksFn = temporalutil.RegisterActivity(w, moduleName, processCallbacksActivity, a.processCallbacks, temporalutil.DefaultSlowTimeout)
	m.getNvlinkDomainFn = temporalutil.RegisterActivity(w, moduleName, getNvlinkDomainActivity, a.getNvlinkDomain, temporalutil.DefaultFastTimeout)
	m.graphqlFn = temporalutil.RegisterActivity(w, moduleName, graphqlActivity, a.graphql, temporalutil.DefaultFastTimeout)

	// Schedule created by moduleloader via ScheduleSpecs.
	w.RegisterWorkflow(ProcessCallbacksWorkflow, m.processCallbacksWorkflow)

	if m.topology != nil {
		m.syncTopologyFn = temporalutil.RegisterActivity(w, moduleName, syncTopologyActivity, m.topology.syncTopology, temporalutil.DefaultSlowTimeout)
		w.RegisterWorkflow(SyncTopologyWorkflow, m.syncTopologyWorkflow)
	}

	m.pollInterval = defaultPollInterval
	if mc.PollInterval != "" {
		m.pollInterval, err = time.ParseDuration(mc.PollInterval)
		if err != nil {
			return nil, fmt.Errorf("invalid poll_interval format: %w", err)
		}
	}

	return m, nil
}

func (m *Module) ScheduleSpecs(taskQueue string) []client.ScheduleOptions {
	specs := []client.ScheduleOptions{{
		ID: ProcessCallbacksSchedule,
		Spec: client.ScheduleSpec{
			Intervals: []client.ScheduleIntervalSpec{{Every: m.pollInterval}},
		},
		Action: &client.ScheduleWorkflowAction{
			ID:        ProcessCallbacksSchedule,
			Workflow:  ProcessCallbacksWorkflow,
			TaskQueue: taskQueue,
		},
	}}

	if m.HasTopology() {
		specs = append(specs, client.ScheduleOptions{
			ID: SyncTopologySchedule,
			Spec: client.ScheduleSpec{
				Intervals: []client.ScheduleIntervalSpec{{Every: m.topology.syncInterval}},
			},
			// A fresh deployment must not serve an empty topology for a full
			// interval. Only honored at schedule creation.
			TriggerImmediately: true,
			Action: &client.ScheduleWorkflowAction{
				ID:       SyncTopologySchedule,
				Workflow: SyncTopologyWorkflow,
				RetryPolicy: &temporal.RetryPolicy{
					MaximumAttempts:    3,
					InitialInterval:    5 * time.Second,
					BackoffCoefficient: 2,
				},
				TaskQueue: taskQueue,
			},
		})
	}

	return specs
}

func (m *Module) Doc() string {
	return "This module provides utilities for interacting with Nautobot."
}

func (m *Module) StarTypes() []scriptrt.StarType {
	return []scriptrt.StarType{
		scriptrt.MakeStarType("A DCIM device.", &DcimDevice{}),
		scriptrt.MakeStarType("A NVLink domain.", &NvlinkDomain{}),
		scriptrt.MakeStarType("A Filterable object.", &Filterable{}),
		scriptrt.MakeStarType("The deployment's Nautobot device scope.", &DeviceScope{}),
	}
}

func (m *Module) ToStarDict() scriptrt.StarDict {
	return scriptrt.StarDict{
		graphqlStarFn: scriptrt.MakeStarFn(
			"Query the configured Nautobot GraphQL API with its service-account permissions. Accepts exactly one query operation; mutations and subscriptions are rejected locally. Returns the data dictionary; HTTP and GraphQL errors raise instead of returning partial data. Nautobot enforces field validation and object view permissions.\n\n"+
				"Example:\n\n"+
				"    data = nautobot.graphql(\n"+
				"        \"query($limit: Int!) { devices(limit: $limit) { id name serial } }\",\n"+
				"        variables = {\"limit\": 100},\n"+
				"    )\n"+
				"    devices = data[\"devices\"]",
			[]scriptrt.Param{
				{Name: "query", Doc: "One GraphQL query operation, limited to 10,000 parser tokens. Use variables for dynamic values."},
				{Name: "variables", Doc: "GraphQL variables. Pagination and inventory filters belong in the query.", Optional: true, Default: map[string]any{}},
			},
			[]scriptrt.Return{{Name: "data", Doc: "The GraphQL data object as a dictionary."}},
			m.GraphQL,
		),
		dcimGetStarFn: scriptrt.MakeStarFn(
			"Get a DCIM device by ID.",
			[]scriptrt.Param{
				{Name: "id", Doc: "The ID of the device to get."},
			},
			[]scriptrt.Return{
				{Name: "device", Doc: "The DCIM device."},
			},
			m.DcimGet,
		),
		dcimSearchStarFn: scriptrt.MakeStarFn(
			"Search for devices in DCIM.",
			[]scriptrt.Param{
				{Name: "search", Doc: "Search string to filter devices."},
			},
			[]scriptrt.Return{
				{Name: "devices", Doc: "List of matching devices."},
			},
			m.DcimSearch,
		),
		getNvlinkDomainStarFn: scriptrt.MakeStarFn(
			"Get a NVLink domain by ID.",
			[]scriptrt.Param{
				{Name: "id", Doc: "The ID of the NVLink domain to get."},
			},
			[]scriptrt.Return{
				{Name: "domain", Doc: "The NVLink domain."},
			},
			m.GetNvlinkDomain,
		),
		onTargetStarFn: scriptrt.MakeStarFn("Register a callback for when a nautobot target (object_type is DeviceType or NVLinkDomainType) matches a given filter function",
			[]scriptrt.Param{
				{Name: "callback_name", Doc: "The name of the callback to register."},
				{Name: "workflow", Doc: "The workflow to launch when a nautobot target is matched. This will pass the Id as the 'target' argument."},
				{Name: "filter_fn", Doc: "A function to filter targets for the callback. This will be passed the nautobot.Filterable as the 'target' argument. Make sure to check the target.object_type to determine the type of target. You cannot call activities from this function."},
				{Name: "args", Doc: "The arguments to pass to the workflow.", Optional: true, Default: map[string]any{}},
			},
			[]scriptrt.Return{},
			func(t *starlark.Thread, callbackName string, wf *workflows.Workflow, filterFn *starlark.Function, args map[string]any) error {
				s, err := scriptrt.SessionFromThread(t)
				if err != nil {
					return err
				}
				if _, ok := scriptrt.TemporalWorkflowContextFromThread(t); ok {
					return fmt.Errorf("cannot call %s from a temporal workflow", onTargetStarFn)
				}

				return core.RegisterEntrypoint(s, wf.Spec, callbackName, targetCallbackEntrypointType, args, map[string]any{
					"opts": onTargetOpts{FilterFn: filterFn},
				})
			},
			scriptrt.AllowDuringValidation(),
		),
		getDeviceScopeStarFn: scriptrt.MakeStarFn(
			"This deployment's Nautobot device scope from [modules.nautobot]: the untagged "+
				"VLANs that mark devices as this deployment's, and the device_type models that "+
				"count as compute (compute_models, or the built-in default). Scripts querying "+
				"Nautobot directly (nautobot.graphql) should scope with these instead of "+
				"hard-coding VLANs or models, so their device set cannot drift from the "+
				"topology and registry providers'.\n\n"+
				"Example:\n\n"+
				"    scope = nautobot.get_device_scope()\n"+
				"    data = nautobot.graphql(query, variables = {\"vlans\": scope.vlans})",
			[]scriptrt.Param{},
			[]scriptrt.Return{
				{Name: "scope", Doc: "DeviceScope with .vlans and .compute_models."},
			},
			m.GetDeviceScope,
		),
	}
}

// recordedDeviceScope is the SideEffect payload for GetDeviceScope. Configured
// is recorded alongside the scope because a nil scope would decode into a zero
// DeviceScope and read as a real, empty answer.
type recordedDeviceScope struct {
	Configured bool         `json:"configured"`
	Scope      *DeviceScope `json:"scope,omitempty"`
}

// GetDeviceScope records the configured scope through a SideEffect so a
// replay sees the values the original run used, not the process's current
// config — including whether a scope existed at all, so a config change
// cannot flip a recorded answer into an error (or the reverse) on replay.
// The binding exists on every deployment so one script runs anywhere; a
// deployment without a scope errors here, naming the config to set.
func (m *Module) GetDeviceScope(ctx workflow.Context) (*DeviceScope, error) {
	var recorded recordedDeviceScope
	encoded := workflow.SideEffect(ctx, func(workflow.Context) interface{} {
		return recordedDeviceScope{Configured: m.deviceScope != nil, Scope: m.deviceScope}
	})
	if err := encoded.Get(&recorded); err != nil {
		return nil, fmt.Errorf("failed to get device scope from SideEffect: %w", err)
	}
	if !recorded.Configured {
		return nil, errors.New("no device scope is configured for this deployment; set [modules.nautobot].vlans")
	}
	return recorded.Scope, nil
}

func (m *Module) DcimGet(ctx workflow.Context, id string) (*DcimDevice, error) {
	result, err := m.dcimGetFn(ctx, dcimGetArgs{Id: id}).Get(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to execute dcimGet activity: %w", err)
	}
	device := result.Data.Device
	device.a = m.activities
	return &device, nil
}

func (m *Module) DcimSearch(ctx workflow.Context, search string) ([]DcimDevice, error) {
	result, err := m.dcimSearchFn(ctx, dcimSearchArgs{Search: search}).Get(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to execute dcimSearch activity: %w", err)
	}
	devices := result.Devices
	for i := range devices {
		devices[i].a = m.activities
	}
	return devices, nil
}

func (m *Module) GetNvlinkDomain(ctx workflow.Context, id string) (*NvlinkDomain, error) {
	result, err := m.getNvlinkDomainFn(ctx, GetNvlinkDomainArgs{Id: id}).Get(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to execute getNvlinkDomain activity: %w", err)
	}
	if len(result.Data.NvlinkDomains) == 0 {
		return nil, fmt.Errorf("no NVLink domain found with ID: %s", id)
	}
	result.Data.NvlinkDomains[0].a = m.activities
	for i := range result.Data.NvlinkDomains[0].Members {
		result.Data.NvlinkDomains[0].Members[i].a = m.activities
	}
	return &result.Data.NvlinkDomains[0], nil
}

func (m *Module) syncTopologyWorkflow(ctx workflow.Context) error {
	if _, err := m.syncTopologyFn(ctx, syncTopologyArgs{}).Get(ctx); err != nil {
		return fmt.Errorf("failed to sync nautobot topology: %w", err)
	}
	return nil
}

func (m *Module) processCallbacksWorkflow(ctx workflow.Context) error {
	result, err := m.processCallbacksFn(ctx, processCallbacksArgs{}).Get(ctx)
	if err != nil {
		return fmt.Errorf("failed to process callbacks: %w", err)
	}

	if len(result.Errors) > 0 {
		return temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("%d workflow launch errors: %v", len(result.Errors), strings.Join(result.Errors, "; ")),
			"FailedToLaunchSomeWorkflows",
			nil,
		)
	}

	return nil
}
