// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package slurm

import (
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
)

// Sources of the hostnames that domain and rack membership is resolved from.
const (
	TopologySourceSlurm      = "slurm"
	TopologySourceRackNaming = "rack_naming"
)

type ModuleConfig struct {
	SyncInterval      string   `toml:"sync_interval" json:"sync_interval,omitempty"`
	SyncEnabled       bool     `toml:"sync_enabled" json:"sync_enabled,omitempty"`
	TopologyEnabled   bool     `toml:"topology_enabled" json:"topology_enabled,omitempty"`       // If true, the module will sync the topology of the cluster.
	TopologyName      string   `toml:"topology_name" json:"topology_name,omitempty"`             // A bare `scontrol show topology` prints nothing when the cluster defines several topologies.
	TopologySource    string   `toml:"topology_source" json:"topology_source,omitempty"`         // Where hostnames for domain membership come from; empty means TopologySourceSlurm.
	BreakfixBatchSize int      `toml:"breakfix_batch_size" json:"breakfix_batch_size,omitempty"` // TODO: remove this
	ManagedClusterIDs []string `toml:"managed_cluster_ids" json:"managed_cluster_ids,omitempty"` // deprecated: use cluster_id instead. Only one value is now allowed
	ClusterID         string   `toml:"cluster_id" json:"cluster_id,omitempty"`                   // replaces ManagedClusterIDs

	FilterAvailableNodesByReservation    bool                   `toml:"filter_available_nodes_by_reservation" json:"filter_available_nodes_by_reservation,omitempty"`
	AllowedReservationsForAvailableNodes []string               `toml:"allowed_reservations_for_available_nodes" json:"allowed_reservations_for_available_nodes,omitempty"`
	BreakfixPolicies                     BreakfixPoliciesConfig `toml:"breakfix_policies" json:"breakfix_policies,omitempty"`
	// MultipleReservationMetric configures metric classification. An omitted config emits zero.
	MultipleReservationMetric MultipleReservationMetricConfig `toml:"multiple_reservation_metric" json:"multiple_reservation_metric,omitempty"`
	// ScontrolNodeTag specifies a node tag to filter for nodes that have scontrol available.
	ScontrolNodeTag string `toml:"scontrol_node_tag" json:"scontrol_node_tag,omitempty"`

	// UseSudo runs scontrol through sudo when set.
	// Optional; defaults to true when omitted.
	UseSudo *bool `toml:"use_sudo" json:"use_sudo,omitempty"`

	// ExcludeFromSyncNodeIDRegex specifies a regex to filter for nodes that should be excluded when populating the slurm table.
	ExcludeFromSyncNodeIDRegex string `toml:"exclude_from_sync_node_id_regex" json:"exclude_from_sync_node_id_regex,omitempty"`

	// RackNamingPattern defines how to parse rack information from node IDs for the racks UI
	RackNamingPattern RackNamingConfig `toml:"rack_naming_pattern" json:"rack_naming_pattern,omitempty"`

	// SlurmUpdatesPerSecond defines how many starlark functions that write to Slurm can be
	// performed per second. If set to 0, no rate limiting is done. The default is 0.
	SlurmUpdatesPerSecond float64 `toml:"slurm_updates_per_second" json:"slurm_updates_per_second,omitempty"`

	// DisableRateLimiter, if true, totally disables the rate limiter, including the creation
	// of the rate limiter workflow on startup, and the signal exchange during slurm calls.
	// This is in contrast to setting SlurmUpdatesPerSecond to 0, since that still exercises
	// the rate limiter logic, it is just configured to always allow rate limit requests.
	//
	// This should generally not be enabled, and is only to simplify initial multi-tenancy work.
	DisableRateLimiter bool `toml:"disable_rate_limiter" json:"disable_rate_limiter,omitempty"`

	// SkipRealSync skips real SSH sync and operates purely off DB state.
	// For use in legacy integration tests only.
	SkipRealSync bool `toml:"skip_real_sync" json:"skip_real_sync,omitempty"`

	// PollingIntervalOverride sets a fixed retry interval for the activities
	// that poll until a node reaches a state, a node's reservations end, or
	// the Slurm DB syncs. This is typically used with integration testing.
	// Not in the onboarding form because only test configs set it.
	PollingIntervalOverride string `toml:"polling_interval_override" json:"polling_interval_override,omitempty"`
}

// BreakfixPoliciesConfig controls node eligibility and handling for breakfix workflows.
type BreakfixPoliciesConfig struct {
	// This is the reservation that is used to tag the nodes that are undergoing breakfix remediation.
	BreakfixReservation string `toml:"breakfix_reservation" json:"breakfix_reservation,omitempty"`
	// Unreserved nodes remain eligible for breakfix workflows.
	AllowedIngestReservations []string `toml:"allowed_ingest_reservations" json:"allowed_ingest_reservations,omitempty"`
}

func (c *BreakfixPoliciesConfig) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"breakfix_reservation": scriptrt.MakeStarValue(
			"Reservation assigned to nodes during breakfix remediation.",
			c.BreakfixReservation,
		),
		"allowed_ingest_reservations": scriptrt.MakeStarValue(
			"Reservations from which nodes may enter breakfix remediation.",
			c.AllowedIngestReservations,
		),
	}
}

func breakfixPoliciesConfigFromParsedConfig(parsedConfig *tenant.ParsedConfig) (BreakfixPoliciesConfig, error) {
	if parsedConfig == nil {
		return BreakfixPoliciesConfig{}, nil
	}
	slurmConfigValue, ok := parsedConfig.Modules["slurm"]
	if !ok {
		return BreakfixPoliciesConfig{}, nil
	}
	slurmConfigJSON, err := json.Marshal(slurmConfigValue)
	if err != nil {
		return BreakfixPoliciesConfig{}, fmt.Errorf("encode parsed Slurm config: %w", err)
	}
	var slurmConfig ModuleConfig
	if err := json.Unmarshal(slurmConfigJSON, &slurmConfig); err != nil {
		return BreakfixPoliciesConfig{}, fmt.Errorf("decode parsed Slurm config: %w", err)
	}
	return slurmConfig.BreakfixPolicies, nil
}

// MultipleReservationMetricConfig controls which Slurm reservations contribute to
// the multiple-reservation node metric.
type MultipleReservationMetricConfig struct {
	// AutomationReservations are exact reservation names that opt nodes into conflict counting.
	// The metric only counts nodes with a matching reservation; when this list is empty,
	// the metric is still emitted but always has a value of zero.
	AutomationReservations []string `toml:"automation_reservations" json:"automation_reservations,omitempty"`
	// AllowedOverlapReservations are exact reservation names excluded from conflict counting.
	AllowedOverlapReservations []string `toml:"allowed_overlap_reservations" json:"allowed_overlap_reservations,omitempty"`
	// AllowedOverlapReservationPrefixes exclude matching reservation-name prefixes from conflict counting.
	AllowedOverlapReservationPrefixes []string `toml:"allowed_overlap_reservation_prefixes" json:"allowed_overlap_reservation_prefixes,omitempty"`
}

// Validate checks that a partially configured metric cannot silently emit misleading values.
func (mc MultipleReservationMetricConfig) Validate() error {
	configured := len(mc.AutomationReservations) > 0 || len(mc.AllowedOverlapReservations) > 0 || len(mc.AllowedOverlapReservationPrefixes) > 0
	if !configured {
		return nil
	}
	if len(mc.AutomationReservations) == 0 {
		return errors.New("automation_reservations must be provided when the metric is configured")
	}

	reservationLists := []struct {
		field        string
		reservations []string
	}{
		{field: "automation_reservations", reservations: mc.AutomationReservations},
		{field: "allowed_overlap_reservations", reservations: mc.AllowedOverlapReservations},
		{field: "allowed_overlap_reservation_prefixes", reservations: mc.AllowedOverlapReservationPrefixes},
	}
	for _, reservationList := range reservationLists {
		for _, reservation := range reservationList.reservations {
			if !slurmReservationNamePattern.MatchString(reservation) {
				return fmt.Errorf("%s contains invalid reservation name or prefix %q", reservationList.field, reservation)
			}
		}
	}

	return nil
}

// Dependencies declares the modules a slurm tenant requires for the
// onboarding wizard's stage-order topological sort and the create-time
// dependency check. Slurm activities call into command (shell execution),
// noderegistry (cluster inventory), ssh (transport for control-plane
// commands), history (incident audit trail), and metrics (workflow
// telemetry counters), so a tenant configured for slurm without them is
// structurally incomplete.
func (ModuleConfig) Dependencies() []string {
	return []string{"history", "command", "noderegistry", "ssh", "metrics"}
}

// RackNamingConfig defines how to parse domain, rack, and node information from node IDs.
type RackNamingConfig struct {
	// NodeIDPattern is the regex used to extract the optional domain name, rack name, and node index.
	// Match group positions are configured by the fields below.
	NodeIDPattern string `toml:"node_id_pattern" json:"node_id_pattern,omitempty"`
	// RackNameMatchGroup is the regex match group index for the full rack name (e.g., "nvl72001")
	RackNameMatchGroup int `toml:"rack_name_match_group" json:"rack_name_match_group,omitempty"`
	// DomainNameMatchGroup is the optional regex match group index for the domain name.
	// When omitted, the rack name remains the domain name for flat topologies.
	DomainNameMatchGroup int `toml:"domain_name_match_group" json:"domain_name_match_group,omitempty"`
	// NodeIndexMatchGroup is the regex match group index for the node index
	NodeIndexMatchGroup int `toml:"node_index_match_group" json:"node_index_match_group,omitempty"`
	// NodesPerRack is the number of nodes per rack
	NodesPerRack int `toml:"nodes_per_rack" json:"nodes_per_rack,omitempty"`
}

// RackNamingConfigFromParsedConfig extracts [modules.slurm.rack_naming_pattern]
// from a tenant ParsedConfig. Returns zero value when absent or incomplete.
func RackNamingConfigFromParsedConfig(pc *tenant.ParsedConfig) RackNamingConfig {
	if pc == nil {
		return RackNamingConfig{}
	}
	slurmRaw, ok := pc.Modules["slurm"]
	if !ok {
		return RackNamingConfig{}
	}
	slurmMap, ok := slurmRaw.(map[string]any)
	if !ok {
		return RackNamingConfig{}
	}
	rackRaw, ok := slurmMap["rack_naming_pattern"]
	if !ok {
		return RackNamingConfig{}
	}
	rackMap, ok := rackRaw.(map[string]any)
	if !ok {
		return RackNamingConfig{}
	}
	return RackNamingConfig{
		NodeIDPattern:        stringFromConfigValue(rackMap["node_id_pattern"]),
		DomainNameMatchGroup: intFromConfigValue(rackMap["domain_name_match_group"]),
		RackNameMatchGroup:   intFromConfigValue(rackMap["rack_name_match_group"]),
		NodeIndexMatchGroup:  intFromConfigValue(rackMap["node_index_match_group"]),
		NodesPerRack:         intFromConfigValue(rackMap["nodes_per_rack"]),
	}
}

func stringFromConfigValue(v any) string {
	s, _ := v.(string)
	return s
}

func intFromConfigValue(v any) int {
	switch n := v.(type) {
	case int:
		return n
	case int32:
		return int(n)
	case int64:
		return int(n)
	case float64:
		return int(n)
	default:
		return 0
	}
}

// Validate returns true if rack naming pattern is fully configured
func (sc RackNamingConfig) Validate() bool {
	nodeIDRegex, err := regexp.Compile(sc.NodeIDPattern)
	if err != nil {
		return false
	}

	if sc.RackNameMatchGroup <= 0 || sc.NodeIndexMatchGroup <= 0 || sc.NodesPerRack <= 0 || sc.DomainNameMatchGroup < 0 {
		return false
	}
	if sc.RackNameMatchGroup > nodeIDRegex.NumSubexp() || sc.NodeIndexMatchGroup > nodeIDRegex.NumSubexp() {
		return false
	}
	return sc.DomainNameMatchGroup <= nodeIDRegex.NumSubexp()
}

func (sc ModuleConfig) Validate() error {
	_, err := time.ParseDuration(sc.SyncInterval)
	if err != nil {
		return fmt.Errorf("failed to parse sync interval: %w", err)
	}
	if sc.PollingIntervalOverride != "" {
		if _, err := time.ParseDuration(sc.PollingIntervalOverride); err != nil {
			return fmt.Errorf("failed to parse polling interval override: %w", err)
		}
	}

	// Validate rack naming pattern if any field is set - must have all or none
	rn := sc.RackNamingPattern
	hasAnyRackNamingField := rn.NodeIDPattern != "" || rn.DomainNameMatchGroup > 0 || rn.RackNameMatchGroup > 0 || rn.NodeIndexMatchGroup > 0 || rn.NodesPerRack > 0
	if hasAnyRackNamingField && !rn.Validate() {
		return errors.New("rack_naming_pattern must specify valid node_id_pattern, rack_name_match_group, node_index_match_group, and nodes_per_rack values; domain_name_match_group is optional")
	}

	switch sc.TopologySource {
	case "", TopologySourceSlurm:
	case TopologySourceRackNaming:
		// membership is derived from the pattern alone, so it cannot be empty
		if rn.NodeIDPattern == "" {
			return errors.New("topology_source \"rack_naming\" requires rack_naming_pattern.node_id_pattern")
		}
	default:
		return fmt.Errorf("topology_source %q must be one of %q or %q", sc.TopologySource, TopologySourceSlurm, TopologySourceRackNaming)
	}

	if sc.ClusterID == "" && len(sc.ManagedClusterIDs) == 0 {
		return fmt.Errorf("at least one of cluster_id or managed_cluster_ids must be specified")
	}
	// Slurm now has one active cluster per module; managed_cluster_ids is only a deprecated single-value alias.
	if len(sc.ManagedClusterIDs) > 1 {
		return fmt.Errorf("managed_cluster_ids must specify at most one clusterID (deprecated: use cluster_id)")
	}
	if (len(sc.ClusterID) > 0) && (len(sc.ManagedClusterIDs) == 1) && (sc.ManagedClusterIDs[0] != sc.ClusterID) {
		return fmt.Errorf("if both are specified, cluster_id and the first element of managed_cluster_ids must match (got %s and %s)", sc.ClusterID, sc.ManagedClusterIDs[0])
	}
	if sc.ResolveClusterID() == "" {
		return fmt.Errorf("cluster_id (or the managed_cluster_ids entry) must not be empty")
	}

	if sc.BreakfixBatchSize <= 0 {
		return fmt.Errorf("breakfix batch size must be greater than 0")
	}

	if sc.ExcludeFromSyncNodeIDRegex != "" {
		_, err := regexp.Compile(sc.ExcludeFromSyncNodeIDRegex)
		if err != nil {
			return fmt.Errorf("failed to compile exclude_node_name_regex: %w", err)
		}
	}

	// Validate reservation configuration for available nodes
	if !sc.FilterAvailableNodesByReservation && len(sc.AllowedReservationsForAvailableNodes) > 0 {
		return fmt.Errorf("When FilterAvailableNodesByReservation is false, AllowedReservationsForAvailableNodes can not be provided")
	}
	if reservation := sc.BreakfixPolicies.BreakfixReservation; reservation != "" && !slurmReservationNamePattern.MatchString(reservation) {
		return fmt.Errorf("breakfix_policies.breakfix_reservation contains invalid reservation name %q", reservation)
	}
	for _, reservation := range sc.BreakfixPolicies.AllowedIngestReservations {
		if !slurmReservationNamePattern.MatchString(reservation) {
			return fmt.Errorf("breakfix_policies.allowed_ingest_reservations contains invalid reservation name %q", reservation)
		}
	}

	if err := sc.MultipleReservationMetric.Validate(); err != nil {
		return fmt.Errorf("multiple_reservation_metric: %w", err)
	}

	if sc.ScontrolNodeTag == "" {
		return fmt.Errorf("scontrol_node_tag must be provided")
	}

	if sc.SlurmUpdatesPerSecond < 0 {
		return fmt.Errorf("slurm_calls_per_second must be 0 or greater")
	}

	return nil
}

// ConfigDescriptor returns the slurm onboarding form.
func (ModuleConfig) ConfigDescriptor() modules.ModuleConfigDescriptor {
	return modules.ModuleConfigDescriptor{
		DisplayName: "Slurm Module",
		Description: "Slurm cluster sync, scontrol, and reservation filtering",
		FieldGroups: []modules.FormFieldGroup{
			{
				Rows: []modules.FormRow{
					{Fields: []modules.FormField{
						{
							ID:          "slurm-cluster-id",
							JSONPath:    "cluster_id",
							Label:       "Cluster ID",
							Type:        "text",
							Placeholder: "e.g. pdx-cluster-01",
							HelpText:    "Identifier of the Slurm cluster this tenant manages",
							Required:    true,
						},
						{
							ID:          "slurm-scontrol-node-tag",
							JSONPath:    "scontrol_node_tag",
							Label:       "Scontrol Node Tag",
							Type:        "text",
							Placeholder: "e.g. scontrol",
							HelpText:    "Node tag used to select nodes that can run scontrol",
							Required:    true,
						},
					}},
					{Fields: []modules.FormField{
						{
							ID:          "slurm-sync-interval",
							JSONPath:    "sync_interval",
							Label:       "Sync Interval",
							Type:        "duration",
							Placeholder: "e.g. 5m",
							HelpText:    "How often to sync node state from Slurm (Go duration)",
							Required:    true,
						},
						{
							ID:          "slurm-breakfix-batch-size",
							JSONPath:    "breakfix_batch_size",
							Label:       "Breakfix Batch Size",
							Type:        "number",
							Placeholder: "e.g. 25",
							HelpText:    "Maximum number of nodes processed per breakfix batch (must be > 0)",
							Required:    true,
						},
					}},
				},
			},
			{
				Label: "Advanced",
				Rows: []modules.FormRow{
					{Fields: []modules.FormField{
						{
							ID:       "slurm-sync-enabled",
							JSONPath: "sync_enabled",
							Label:    "Sync Enabled",
							Type:     "checkbox",
							HelpText: "Enable the periodic Slurm node-state sync workflow",
						},
						{
							ID:          "slurm-exclude-from-sync-regex",
							JSONPath:    "exclude_from_sync_node_id_regex",
							Label:       "Exclude From Sync Regex",
							Type:        "text",
							Placeholder: "e.g. ^test-.*",
							HelpText:    "Regex of node IDs to exclude when populating the Slurm table",
						},
					}},
					{Fields: []modules.FormField{
						{
							ID:       "slurm-topology-enabled",
							JSONPath: "topology_enabled",
							Label:    "Topology Enabled",
							Type:     "checkbox",
							HelpText: "Sync the cluster topology in addition to node state",
						},
						{
							ID:          "slurm-topology-source",
							JSONPath:    "topology_source",
							Label:       "Topology Source",
							Type:        "text",
							Placeholder: TopologySourceSlurm,
							HelpText:    "slurm reads domains from the synced Slurm topology; rack_naming derives them from synced node names with the rack naming pattern. Use rack_naming when Slurm has no block topology.",
						},
						{
							ID:          "slurm-topology-name",
							JSONPath:    "topology_name",
							Label:       "Topology Name",
							Type:        "text",
							Placeholder: "e.g. batch",
							HelpText:    "Optional topology name passed to scontrol show topology; set this when the cluster defines multiple topologies",
						},
					}},
					{Fields: []modules.FormField{
						{
							ID:       "slurm-filter-available-by-reservation",
							JSONPath: "filter_available_nodes_by_reservation",
							Label:    "Filter Available Nodes By Reservation",
							Type:     "checkbox",
							HelpText: "Only treat nodes in allowed reservations as available",
						},
						{
							ID:          "slurm-allowed-reservations",
							JSONPath:    "allowed_reservations_for_available_nodes",
							Label:       "Allowed Reservations",
							Type:        "text_list",
							Placeholder: "e.g. res1, res2",
							HelpText:    "Comma-separated reservations that count as available when filtering is enabled",
						},
					}},
				},
			},
			{
				Label: "Breakfix Policies",
				Rows: []modules.FormRow{
					{Fields: []modules.FormField{
						{
							ID:          "slurm-breakfix-reservation",
							JSONPath:    "breakfix_policies.breakfix_reservation",
							Label:       "Breakfix Reservation",
							Type:        "text",
							Placeholder: "e.g. oos_triage_breakfix",
							HelpText:    "Reservation assigned to nodes while they undergo breakfix remediation",
						},
					}},
					{Fields: []modules.FormField{
						{
							ID:          "slurm-breakfix-allowed-ingest-reservations",
							JSONPath:    "breakfix_policies.allowed_ingest_reservations",
							Label:       "Allowed Ingest Reservations",
							Type:        "text_list",
							Placeholder: "e.g. res_1, res_2",
							HelpText:    "Reservations from which nodes may enter a breakfix workflow; nodes without a reservation are also allowed",
						},
					}},
				},
			},
			{
				Label: "Rack Naming",
				Rows: []modules.FormRow{
					{Fields: []modules.FormField{
						{
							ID:          "slurm-rack-node-id-pattern",
							JSONPath:    "rack_naming_pattern.node_id_pattern",
							Label:       "Node ID Pattern",
							Type:        "text",
							Placeholder: "e.g. (nvl72\\d+)-T(\\d+)",
							HelpText:    "Regular expression used to extract rack and node information from Slurm node IDs",
						},
					}},
					{Fields: []modules.FormField{
						{
							ID:          "slurm-rack-name-match-group",
							JSONPath:    "rack_naming_pattern.rack_name_match_group",
							Label:       "Rack Name Match Group",
							Type:        "number",
							Placeholder: "e.g. 1",
							HelpText:    "Capture group number containing the rack name",
						},
						{
							ID:          "slurm-rack-domain-name-match-group",
							JSONPath:    "rack_naming_pattern.domain_name_match_group",
							Label:       "Domain Name Match Group",
							Type:        "number",
							Placeholder: "e.g. 0",
							HelpText:    "Optional capture group number containing the domain name; leave blank for flat topologies",
						},
					}},
					{Fields: []modules.FormField{
						{
							ID:          "slurm-rack-node-index-match-group",
							JSONPath:    "rack_naming_pattern.node_index_match_group",
							Label:       "Node Index Match Group",
							Type:        "number",
							Placeholder: "e.g. 2",
							HelpText:    "Capture group number containing the node index within the rack",
						},
						{
							ID:          "slurm-rack-nodes-per-rack",
							JSONPath:    "rack_naming_pattern.nodes_per_rack",
							Label:       "Nodes Per Rack",
							Type:        "number",
							Placeholder: "e.g. 18",
							HelpText:    "Expected number of nodes in each rack",
						},
					}},
				},
			},
		},
	}
}

func (sc *ModuleConfig) ResolveClusterID() string {
	clusterID := sc.ClusterID
	if clusterID == "" && len(sc.ManagedClusterIDs) == 1 {
		clusterID = sc.ManagedClusterIDs[0]
	}
	return clusterID
}

func (sc *ModuleConfig) UseSudoEnabled() bool {
	if sc.UseSudo == nil {
		return true
	}
	return *sc.UseSudo
}
