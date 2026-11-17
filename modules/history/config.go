// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package history

import "github.com/dsx-ai-factory/remediation-orchestrator/modules"

type ModuleConfig struct {
	ProviderIssueBaseURL string   `toml:"provider_issue_base_url" json:"provider_issue_base_url,omitempty"`
	ProviderIssuePrefix  string   `toml:"provider_issue_prefix" json:"provider_issue_prefix,omitempty"`
	JiraIssueBaseURL     string   `toml:"jira_issue_base_url" json:"jira_issue_base_url,omitempty"`
	JiraIssueProjects    []string `toml:"jira_issue_projects" json:"jira_issue_projects,omitempty"`
}

func (mc ModuleConfig) Validate() error {
	return nil
}

// ConfigDescriptor returns the history onboarding form.
func (ModuleConfig) ConfigDescriptor() modules.ModuleConfigDescriptor {
	return modules.ModuleConfigDescriptor{
		DisplayName: "History Module",
		Description: "Issue tracking links for provider and Jira tickets",
		FieldGroups: []modules.FormFieldGroup{
			{
				Label: "Provider Issues",
				Rows: []modules.FormRow{
					{Fields: []modules.FormField{
						{
							ID:          "history-provider-issue-base-url",
							JSONPath:    "provider_issue_base_url",
							Label:       "Provider Issue Base URL",
							Type:        "text",
							Placeholder: "e.g. https://provider.example.com/issues/",
							HelpText:    "Base URL for linking to provider issue tickets",
						},
						{
							ID:          "history-provider-issue-prefix",
							JSONPath:    "provider_issue_prefix",
							Label:       "Provider Issue Prefix",
							Type:        "text",
							Placeholder: "e.g. SDO-",
							HelpText:    "Optional ticket prefix; leave blank for numeric or UUID provider ticket IDs",
						},
					}},
				},
			},
			{
				Label: "Jira Issues",
				Rows: []modules.FormRow{
					{Fields: []modules.FormField{
						{
							ID:          "history-jira-issue-base-url",
							JSONPath:    "jira_issue_base_url",
							Label:       "Jira Issue Base URL",
							Type:        "text",
							Placeholder: "e.g. https://jira.example.com/browse/",
							HelpText:    "Base URL for linking to Jira issue tickets",
						},
						{
							ID:          "history-jira-issue-projects",
							JSONPath:    "jira_issue_projects",
							Label:       "Jira Issue Projects",
							Type:        "text_list",
							Placeholder: "e.g. PROJ1, PROJ2",
							HelpText:    "Comma-separated list of Jira project keys to surface in node history",
						},
					}},
				},
			},
		},
	}
}
