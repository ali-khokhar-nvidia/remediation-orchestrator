// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package insights

import (
	"fmt"
	"regexp"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/history"
)

// ModuleConfig configures the insights module.
//
//moduleforms:title Insights
//moduleforms:summary Host determination, breakfix effectiveness metrics and the operator dashboard
type ModuleConfig struct {
	// IntervalSecs is how often host determination and breakfix effectiveness
	// run, in seconds. The default is 300.
	IntervalSecs int `toml:"interval_secs" form:"label=Interval Seconds"`
	// UnattendanceRules decide which hosts automation does not handle. They
	// stay in raw TOML, since a rule's regular expression can hold a comma and
	// the form splits a list on commas.
	// TODO: return them to the form once a list control keeps commas.
	UnattendanceRules []string `toml:"unattendance_rules" form:"-"`
	// SkipNoWorkflow leaves NO_WORKFLOW hosts out of the irregular-host
	// results. The default is false.
	SkipNoWorkflow bool `toml:"skip_no_workflow"`

	// JiraIssueBaseURL is the base URL that Jira issue keys in the Ticket
	// column of the Host Determination page link to, such as the tracker's
	// browse URL.
	JiraIssueBaseURL string `toml:"jira_issue_base_url"`
	// JiraIssueProjects are the Jira project keys whose issue keys the Ticket
	// column turns into links.
	JiraIssueProjects []string `toml:"jira_issue_projects"`
	// ProviderIssueBaseURL is the base URL that provider ticket IDs in the
	// Ticket column link to.
	ProviderIssueBaseURL string `toml:"provider_issue_base_url"`
	// ProviderIssuePrefix is the prefix of provider ticket IDs. Leave it blank
	// when they are numeric or UUIDs.
	ProviderIssuePrefix string `toml:"provider_issue_prefix"`

	// AllowedSlurmReasonTags are the drain reason tags of nodes breakfix
	// automation may pick up. Scripts read them through get_allowed_tags.
	AllowedSlurmReasonTags []string `toml:"allowed_slurm_reason_tags"`

	// AutomationPolicy controls which drain reasons make a node eligible for
	// irregular-host checks and which markers show that automation owns a node.
	AutomationPolicy AutomationPolicy `toml:"automation_policy"`

	// DomainPolicy selects and groups hosts for the domain availability metric.
	DomainPolicy DomainPolicy `toml:"domain_policy"`

	// NodeRoutedConfig configures the node routed metrics.
	NodeRoutedConfig NodeRoutedConfig `toml:"node_routed" form:"label=Node Routed"`

	// DashboardConfig holds operator dashboard display settings.
	DashboardConfig DashboardConfig `toml:"dashboard" form:"label=Dashboard"`

	// NVLHostsPerDomain is the number of hosts required to consider a domain complete.
	// Set to 0 to disable NVL domains metric collection.
	NVLHostsPerDomain int `toml:"nvl_hosts_per_domain"`
	// NVLGPUPerHost is the number of GPUs per host, used to label the domain size
	// (e.g., 16 hosts * 4 GPUs = NVL64).
	NVLGPUPerHost int `toml:"nvl_gpu_per_host" form:"label=NVL GPU Per Host"`
}

// AutomationPolicy configures drain-reason eligibility and automation markers.
// Its lists stay in raw TOML, since a prefix or marker can hold a comma and
// the form splits a list on commas.
//
// TODO: return the lists to the form once a list control keeps commas.
type AutomationPolicy struct {
	// ExcludedReasonPrefixes are drain reason prefixes that automation does
	// not pick up. Used only when allowed_slurm_reason_tags is empty, and then
	// every reason without one of these prefixes is eligible.
	ExcludedReasonPrefixes []string `toml:"excluded_reason_prefixes" form:"-"`
	// ReasonMarkers are drain reason substrings that show automation owns a
	// node. With none, the missing and residual marker checks are off.
	ReasonMarkers []string `toml:"reason_markers" form:"-"`
}

// DomainPolicy configures how hosts are selected, grouped into domains and
// counted as unavailable for the domain availability metric.
type DomainPolicy struct {
	// HostnameLike is the SQL LIKE pattern of the hostnames the metric counts.
	// The default is %, every host.
	HostnameLike string `toml:"hostname_like"`
	// GroupDelimiter splits a hostname into fields to find its domain. The
	// metric is skipped while it is blank.
	GroupDelimiter string `toml:"group_delimiter"`
	// GroupPart is which field of the split hostname, counting from 1, names
	// the host's domain. The default is 1.
	GroupPart int `toml:"group_part"`
	// UnavailableStatePattern is a case-insensitive PostgreSQL regular
	// expression. A host with a Slurm state it matches is unavailable. Leave
	// it blank to mark no state unavailable.
	UnavailableStatePattern string `toml:"unavailable_state_pattern"`
	// UnavailableReservationPattern is a case-insensitive PostgreSQL regular
	// expression. A host in a reservation it matches is unavailable. Leave it
	// blank to mark no reservation unavailable.
	UnavailableReservationPattern string `toml:"unavailable_reservation_pattern"`
}

// DashboardConfig holds operator dashboard display settings.
type DashboardConfig struct {
	// OverdueProviderThresholdHours is how many hours after it was assigned to
	// the provider a node counts as overdue on the Overdue Provider Nodes
	// gauge. The default is 336, two weeks.
	OverdueProviderThresholdHours int `toml:"overdue_provider_threshold_hours"`
}

// NodeRoutedConfig contains configuration for the node routed metrics.
type NodeRoutedConfig struct {
	// ScheduleIntervalMinutes is how often the node routed workflow runs, in
	// minutes. Leave it at 0 to turn the workflow off.
	ScheduleIntervalMinutes int `toml:"schedule_interval_minutes"`
	// QueryWindowHours is how many hours of events each run reads. The
	// default is 12.
	QueryWindowHours int `toml:"query_window_hours"`
	// TimeoutHours is how many hours after a node enters automation a routing
	// decision must be made. The default is 6, and it is capped at
	// query_window_hours.
	TimeoutHours int `toml:"timeout_hours"`
	// InitialEvents are the history event types that start an automation
	// decision path. The default is ENTERED_BREAKFIX, DIAGNOSED, VALIDATION
	// and REPAIR.
	InitialEvents []string `toml:"initial_events"`
	// TerminateEvents are the history event types that end an automation
	// decision path. The default is EXITED_BREAKFIX, ASSIGNED_TO_OPERATOR,
	// ASSIGNED_TO_PROVIDER, ASSIGNED_TO_ENGINEER and QUARANTINE.
	TerminateEvents []string `toml:"terminate_events"`
}

// Dependencies lets onboarding reject an insights table without history,
// whose breakfix events every insight reads. metrics, which it also needs,
// loads on its own.
func (ModuleConfig) Dependencies() []string {
	return []string{"history"}
}

func (mc *ModuleConfig) InitDefaults() {
	if mc.IntervalSecs <= 0 {
		mc.IntervalSecs = 5 * 60 // 5min
	}

	if mc.DomainPolicy.HostnameLike == "" {
		mc.DomainPolicy.HostnameLike = "%"
	}
	if mc.DomainPolicy.GroupPart == 0 {
		mc.DomainPolicy.GroupPart = 1
	}

	// Initialize node routed defaults config
	mc.NodeRoutedConfig.SetDefaults()

	// Initialize dashboard defaults
	mc.DashboardConfig.SetDefaults()
}

func (c *DashboardConfig) SetDefaults() {
	if c.OverdueProviderThresholdHours <= 0 {
		c.OverdueProviderThresholdHours = 14 * 24 // 2 weeks
	}
}

func (nc *NodeRoutedConfig) SetDefaults() {
	if nc.QueryWindowHours <= 0 {
		nc.QueryWindowHours = 12 // Default to 12 hours
	}

	if nc.TimeoutHours <= 0 {
		nc.TimeoutHours = 6 // Default to 6 hours
	}
	// The timeout window cannot be longer than the query window, defaulted or not.
	nc.TimeoutHours = min(nc.TimeoutHours, nc.QueryWindowHours)

	if len(nc.InitialEvents) == 0 {
		nc.InitialEvents = []string{
			history.ENTERED_BREAKFIX,
			history.DIAGNOSED,
			history.VALIDATION,
			history.REPAIR,
		}
	}
	if len(nc.TerminateEvents) == 0 {
		nc.TerminateEvents = []string{
			history.EXITED_BREAKFIX,
			history.ASSIGNED_TO_OPERATOR,
			history.ASSIGNED_TO_PROVIDER,
			history.ASSIGNED_TO_ENGINEER,
			history.QUARANTINE,
		}
	}
}

func (mc ModuleConfig) Validate() error {
	if mc.DomainPolicy.GroupPart < 0 {
		return fmt.Errorf("domain policy: group_part must not be negative")
	}
	// The patterns run in PostgreSQL; compiling them here catches syntax errors at
	// config load instead of failing the domain metric query on every run.
	for key, pattern := range map[string]string{
		"unavailable_state_pattern":       mc.DomainPolicy.UnavailableStatePattern,
		"unavailable_reservation_pattern": mc.DomainPolicy.UnavailableReservationPattern,
	} {
		if _, err := regexp.Compile(pattern); err != nil {
			return fmt.Errorf("domain policy: %s: %w", key, err)
		}
	}
	for _, marker := range mc.AutomationPolicy.ReasonMarkers {
		if marker == "" {
			return fmt.Errorf("automation policy: reason_markers must not contain empty strings")
		}
	}
	for _, prefix := range mc.AutomationPolicy.ExcludedReasonPrefixes {
		if prefix == "" {
			return fmt.Errorf("automation policy: excluded_reason_prefixes must not contain empty strings")
		}
	}
	for i := range mc.UnattendanceRules {
		_, err := ParseRule(mc.UnattendanceRules[i])
		if err != nil {
			return fmt.Errorf("unattendance config: %w", err)
		}
	}
	return nil
}
