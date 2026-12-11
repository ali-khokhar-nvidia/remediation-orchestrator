// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"html/template"
	"net/http"
	"regexp"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/slurm/slurmutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/htmlutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/md"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
)

//go:embed templates/*
var templateFS embed.FS

// AgentWorkflowInfo represents agent state for UI rendering
type AgentWorkflowInfo struct {
	Iteration          int
	MaxIterations      int
	LastError          string
	WaitingForApproval bool
	Choices            map[string]string
	InitialPrompt      string
	Result             *AgentWorkflowResults
}

// toolColorRules defines the color mapping for agent tool calls in timeline visualizations.
// First matching pattern determines the color.
// See `ElementsTagColor` in ui/webcomponents/types.ts for available colors.
var toolColorRules = []struct {
	Label   string
	Pattern *regexp.Regexp
	Color   string
}{
	{"Quick-ish checks", regexp.MustCompile(`check|nvidia_smi|^agent_get_`), "lime-pear"},
	{"Tests & Validation", regexp.MustCompile(`test|validat`), "purple-lavender"},
	{"Resets", regexp.MustCompile(`reset|power_cycle`), "pink-rose"},
	{"Other tools", regexp.MustCompile(`.*`), "gray-slate"},
}

// createAgentListTable creates the table configuration for agent list
func (mod *Module) createAgentListTable(ctx context.Context) (*htmlutil.Table, error) {
	temporalUIBaseURL := htmlutil.AuthorizedTemporalUIBaseURL(ctx)
	opts := htmlutil.TableOptions{
		ID:        "agent-list-table",
		BasePath:  "/system/agents",
		PageSizes: []int{25, 50, 100, 200},
		DefaultSort: &htmlutil.SortOption{
			Column:    "started_at",
			Direction: htmlutil.SortDesc,
		},
		Columns: []htmlutil.Column{
			{
				ID:                "agent_label",
				Header:            "Label",
				Field:             "agent_label",
				Sortable:          false,
				Filterable:        true,
				FilterType:        "text",
				FilterDescription: htmlutil.RegexFilterDescription,
				Width:             "140px",
			},
			{
				ID:                                   "workflow_id",
				Header:                               "Workflow ID",
				Field:                                "workflow_id",
				Sortable:                             false,
				Filterable:                           true,
				FilterType:                           "text",
				FilterDescription:                    htmlutil.RegexFilterDescription,
				ShowCopyButtonWithFullContentTooltip: true,
				Width:                                "300px",
				Href: func(row any) string {
					if m, ok := row.(map[string]any); ok {
						workflowID, _ := m["workflow_id"].(string)
						runID, _ := m["run_id"].(string)
						if workflowID != "" {
							return fmt.Sprintf("/system/agents/%s?run_id=%s", workflowID, runID)
						}
					}
					return ""
				},
			},
			{
				ID:                                   "parent_workflow_id",
				Header:                               "Parent",
				Field:                                "parent_workflow_id",
				Sortable:                             false,
				Filterable:                           true,
				FilterType:                           "text",
				FilterDescription:                    slurmutil.NodeListFilterDescription,
				ShowCopyButtonWithFullContentTooltip: true,
				Href: func(row any) string {
					if m, ok := row.(map[string]any); ok {
						parentWorkflowID, _ := m["parent_workflow_id"].(string)
						if parentWorkflowID != "" {
							href := "/script/timeline?workflow_id=" + parentWorkflowID
							if parentRunID, ok := m["parent_run_id"].(string); ok && parentRunID != "" {
								href += "&run_id=" + parentRunID
							}
							return href
						}
					}
					return ""
				},
			},
			{
				ID:                "parent_host",
				HeaderHTML:        template.HTML(`<span interestfor="agent-hostname-tooltip" data-tooltip-content="Blank when the parent workflow has no host recorded, e.g., REPL launches" style="cursor: help;">Hostname</span>`),
				Field:             "parent_host",
				Sortable:          false,
				Filterable:        true,
				FilterType:        "text",
				FilterDescription: slurmutil.NodeListFilterDescription,
				Width:             "180px",
			},
			{
				ID:       "started_at",
				Header:   "Started",
				Field:    "started_at",
				Sortable: false,
				Width:    htmlutil.TimestampColumnWidth,
			},
			{
				ID:     "last_activity_at",
				Header: "Last Activity",
				Field:  "last_activity_at",
				Width:  htmlutil.TimestampColumnWidth,
			},
			{
				ID:         "timeline",
				HeaderHTML: timelineColumnHeader(),
				Field:      "iterations",
				Width:      "180px",
			},
			{
				ID:          "status",
				Header:      "Status",
				Field:       "status",
				Sortable:    false,
				Filterable:  true,
				FilterType:  "select",
				EnumOptions: htmlutil.TemporalWorkflowStatusEnumOptions,
				Width:       htmlutil.TemporalStatusColumnWidth,
			},
			{
				ID:         "final_choice",
				Header:     "Choice",
				Field:      "final_choice",
				Sortable:   false,
				Filterable: true,
				FilterType: "text",
				Width:      "150px",
			},
		},
		FieldFormatters: mod.createAgentTableFormatters(),
		RowActions: []htmlutil.RowAction{
			htmlutil.NewRowAction(htmlutil.TemporalWorkflow(temporalUIBaseURL, htmlutil.ExtractWorkflowIDs)),
		},
	}

	dataProvider := htmlutil.FuncDataProvider(func(ctx context.Context, req htmlutil.TableRequest) (htmlutil.TableData, error) {
		return mod.getAgentTableData(ctx, req)
	})

	return htmlutil.NewTable(opts, dataProvider)
}

// createAgentTableFormatters returns custom formatters for agent table columns
func (mod *Module) createAgentTableFormatters() map[string]htmlutil.FieldFormatter {
	return map[string]htmlutil.FieldFormatter{
		"status": func(value any) template.HTML {
			status := strings.ToUpper(fmt.Sprintf("%v", value))
			return template.HTML(htmlutil.TemporalStatusTagFromString(status))
		},
		"agent_label": func(value any) template.HTML {
			label := fmt.Sprintf("%v", value)
			return template.HTML(fmt.Sprintf(
				`<nve-badge color="purple-plum">%s</nve-badge>`,
				template.HTMLEscapeString(label),
			))
		},
		"final_choice": func(value any) template.HTML {
			if value == nil || value == "" {
				return template.HTML(`<span class="text-gray-400 dark:text-gray-500">-</span>`)
			}
			choice := fmt.Sprintf("%v", value)
			return template.HTML(fmt.Sprintf(
				`<maestro-agent-choice choice="%s"></maestro-agent-choice>`,
				template.HTMLEscapeString(choice),
			))
		},
		"started_at":       timestampFormatter,
		"last_activity_at": timestampFormatter,
		"iterations":       iterationsTimelineFormatter,
	}
}

func timestampFormatter(value any) template.HTML {
	val, ok := value.(time.Time)
	if !ok || val.IsZero() {
		return template.HTML("")
	}
	return htmlutil.RenderTime(val)
}

type TimelineData struct {
	Iterations       []IterationSummary
	FinalChoice      string
	FinalDescription string
	StartedAt        time.Time
	LastActivity     time.Time
}

// Generates a tiny-timeline component from agent iterations.
func iterationsTimelineFormatter(value any) template.HTML {
	data, ok := value.(TimelineData)
	if !ok || len(data.Iterations) == 0 {
		return template.HTML(`<span class="text-xs text-gray-400">No iterations</span>`)
	}

	var sb strings.Builder
	fmt.Fprintf(&sb, `<div style="flex: 1; min-width: 100px;"><tiny-timeline start-time="%s" end-time="%s">`,
		data.StartedAt.Format(time.RFC3339), data.LastActivity.Format(time.RFC3339))

	// Writes a styled <div> to `sb`.
	writeDiv := func(text, color, extraClass string) {
		fmt.Fprintf(&sb, `<div class="text-xs %s" style="color: var(%s); white-space: pre-wrap; max-width: 300px;">%s</div>`,
			extraClass, color, html.EscapeString(text))
	}

	for _, iter := range data.Iterations {
		isChoice := iter.ToolName == "choose"

		var action, color string
		if isChoice {
			action = data.FinalChoice
			color = "blue-cobalt"
		} else {
			action = iter.ToolName + "()"
			color = colorForTool(iter.ToolName)
		}
		fmt.Fprintf(&sb, `<timeline-event timestamp="%s" event-type="%s" color="%s">`,
			iter.CreatedAt.Format(time.RFC3339),
			html.EscapeString(strings.TrimPrefix(action, "agent_")),
			color)

		// Render HTML for UI shown on hover: thinking > action > output
		if iter.Thinking != nil {
			if thinking := extractThinkingBeforeCode(*iter.Thinking); thinking != "" {
				var color string
				if isChoice {
					color = "--nve-sys-text-muted-color"
				} else {
					color = "--nve-sys-text-color"
				}
				writeDiv(thinking, color, "mt-1")
			}
		}
		sb.WriteString(`<div class="text-xs font-mono font-semibold mt-2" style="color: var(--nve-sys-text-color);">`)
		sb.WriteString(html.EscapeString(action))
		if iter.DurationMs > 0 {
			fmt.Fprintf(&sb, `<span class="ml-2 font-sans" style="color: var(--nve-sys-text-muted-color);">%s</span>`,
				htmlutil.FormatDuration(time.Duration(iter.DurationMs)*time.Millisecond))
		}
		sb.WriteString("</div>")

		if iter.Error != nil {
			writeDiv("Error: "+*iter.Error, "--nve-sys-status-failed-color", "mt-2")
		} else if isChoice {
			writeDiv(data.FinalDescription, "--nve-sys-text-color", "ml-2 mt-1")
		} else {
			writeDiv(*iter.ToolOutput, "--nve-sys-text-muted-color", "mt-1")
		}
		sb.WriteString(`</timeline-event>`)
	}

	sb.WriteString(`</tiny-timeline></div>`)
	return template.HTML(sb.String())
}

// extractThinkingBeforeCode returns the reasoning text before any code block,
// which probably repeats the tool name.
func extractThinkingBeforeCode(content string) string {
	if before, _, ok := strings.Cut(content, "```"); ok {
		return strings.TrimSpace(before)
	}
	return strings.TrimSpace(content)
}

// timelineColumnHeader returns the HeaderHTML for the Timeline column,
// including the column title and an info icon with dropdown explaining the visualization.
func timelineColumnHeader() template.HTML {
	var sb strings.Builder
	sb.WriteString(`<span style="display: inline-flex; align-items: center; gap: 4px;">Timeline
<nve-icon-button id="timeline-info-btn" container="flat" icon-name="information-circle-stroke"
  aria-label="Timeline info" popovertarget="timeline-info-dropdown"
  style="cursor: help; --color: var(--nve-sys-text-muted-color);"></nve-icon-button></span>
<nve-dropdown id="timeline-info-dropdown">
  <nve-card style="width: max-content;">
    <nve-card-content nve-layout="column gap:sm" class="text-xs">
      <style>
        .timeline-legend-dot { display: inline-block; width: 10px; height: 10px; border-radius: 50%; margin-right: 6px; }
        .timeline-legend td { padding: 2px 0; }
        .timeline-legend td:first-child { padding-right: 8px; }
      </style>
      <p><strong>Timeline</strong> shows the agent's tool calls over time.</p>
      <div>
        Dot colors are currently based on the tool name:
        <table class="timeline-legend mt-1 ml-2">`)

	for _, rule := range toolColorRules {
		fmt.Fprintf(&sb,
			`<tr><td><span class="timeline-legend-dot" style="background: var(--nve-ref-color-%s-900);"></span>%s</td><td><code class="text-gray-400">%s</code></td></tr>`,
			rule.Color, html.EscapeString(rule.Label), html.EscapeString(rule.Pattern.String()))
	}
	sb.WriteString(`<tr><td><span class="timeline-legend-dot" style="background: var(--nve-ref-color-blue-cobalt-900);"></span>Final choice</td><td></td></tr>`)

	sb.WriteString(`
        </table>
      </div>
    </nve-card-content>
  </nve-card>
</nve-dropdown>`)
	return template.HTML(sb.String())
}

// colorForTool returns the NVE color name for a tool based on toolColorRules.
func colorForTool(tool string) string {
	for _, rule := range toolColorRules {
		if rule.Pattern.MatchString(tool) {
			return rule.Color
		}
	}
	return "gray-slate"
}

// getAgentTableData provides data for the agent table
func (mod *Module) getAgentTableData(ctx context.Context, req htmlutil.TableRequest) (htmlutil.TableData, error) {
	if err := req.ValidateRegexFilters("workflow_id", "agent_label", "parent_workflow_id"); err != nil {
		return htmlutil.TableData{}, err
	}

	opts := ListRunsOptions{
		Page:        req.Page,
		PageSize:    req.PageSize,
		WorkflowID:  req.Filters["workflow_id"],
		AgentLabel:  req.Filters["agent_label"],
		Status:      req.Filters["status"],
		FinalChoice: req.Filters["final_choice"],
	}
	if parentWfID := req.Filters["parent_workflow_id"]; parentWfID != "" {
		nf, err := slurmutil.NewNodeListFilter(parentWfID)
		if err != nil {
			return htmlutil.TableData{}, err
		}
		opts.ParentWorkflowID = nf
	}
	if parentHost := req.Filters["parent_host"]; parentHost != "" {
		nf, err := slurmutil.NewNodeListFilter(parentHost)
		if err != nil {
			return htmlutil.TableData{}, err
		}
		opts.ParentHost = nf
	}

	result, err := mod.indexStore.ListRunsWithPagination(ctx, opts)
	if err != nil {
		return htmlutil.TableData{}, fmt.Errorf("failed to list agents: %w", err)
	}

	rows := make([]any, len(result.Runs))
	for i, run := range result.Runs {
		lastActivity := run.StartedAt
		if run.LastActivityAt != nil {
			lastActivity = *run.LastActivityAt
		}

		status := strings.ToLower(run.Status)
		if run.FinalChoice != nil && *run.FinalChoice == "TIMEOUT" {
			status = "timed_out"
		}

		// If it's still running then stretch the timeline to now.
		var timelineEnd time.Time
		if status == "running" {
			timelineEnd = time.Now()
		} else {
			timelineEnd = lastActivity
		}

		rows[i] = map[string]any{
			"workflow_id":        run.WorkflowID,
			"run_id":             run.RunID,
			"agent_label":        run.AgentLabel,
			"status":             status,
			"iterations":         TimelineData{Iterations: run.Iterations, FinalChoice: valueOrEmpty(run.FinalChoice), FinalDescription: valueOrEmpty(run.FinalDescription), StartedAt: run.StartedAt, LastActivity: timelineEnd},
			"started_at":         run.StartedAt,
			"last_activity_at":   lastActivity,
			"parent_workflow_id": valueOrEmpty(run.ParentWorkflowID),
			"parent_run_id":      valueOrEmpty(run.ParentRunID),
			"parent_host":        valueOrEmpty(run.ParentHost),
			"final_choice":       valueOrEmpty(run.FinalChoice),
		}
	}

	return htmlutil.TableData{
		Rows:       rows,
		TotalItems: result.TotalCount,
	}, nil
}

// getAgentsHandler displays a list of all agents
func (mod *Module) getAgentsHandler(w http.ResponseWriter, r *http.Request) {
	if mod.indexStore == nil {
		htmlutil.WriteServiceUnavailable(w, r, "Agent index store is not configured")
		return
	}

	table, err := mod.createAgentListTable(r.Context())
	if err != nil {
		mod.logger.ErrorContext(r.Context(), "failed to create agent list table", "error", err)
		htmlutil.WriteInternalServerError(w, r, "Failed to create agent list table")
		return
	}

	handler := table.CreateHandler(func(tableHTML template.HTML, r *http.Request) ([]byte, error) {
		data := htmlutil.MapPage{
			"Title":     "Agent Workflows",
			"TableHTML": tableHTML,
		}
		return htmlutil.RenderTemplateBytes(r.Context(), templateFS, "templates/agent_list.html", data)
	})

	handler(w, r)
}

// MessageForUI wraps a message with rendered HTML content
type MessageForUI struct {
	Role        string // Original role from LLM (system, user, assistant)
	Label       string // Display label (system, prompt, execution, agent)
	Content     string
	ContentHTML template.HTML
	Time        string
}

// getAgentDetailHandler displays details of a specific agent workflow
func (mod *Module) getAgentDetailHandler(w http.ResponseWriter, r *http.Request) {
	if mod.indexStore == nil {
		htmlutil.WriteServiceUnavailable(w, r, "Agent index store is not configured")
		return
	}
	workflowID := r.PathValue("workflowID")
	if workflowID == "" {
		http.Error(w, "Workflow ID is required", http.StatusBadRequest)
		return
	}

	runID := r.URL.Query().Get("run_id")
	run, messages, err := mod.indexStore.GetRunWithMessages(r.Context(), workflowID, runID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			htmlutil.WriteNotFound(w, r, "Agent run not found")
			return
		}
		mod.logger.ErrorContext(r.Context(), "failed to load agent run", "error", err, "workflow_id", workflowID, "run_id", runID)
		htmlutil.WriteInternalServerError(w, r, "Failed to load agent run")
		return
	}

	status := strings.ToLower(run.Status)
	// Display timed_out if final_choice indicates timeout
	if run.FinalChoice != nil && *run.FinalChoice == "TIMEOUT" {
		status = "timed_out"
	}

	choices := map[string]string{}
	if len(run.Choices) > 0 {
		_ = json.Unmarshal(run.Choices, &choices)
	}

	var tools []ToolInfo
	if len(run.Tools) > 0 {
		_ = json.Unmarshal(run.Tools, &tools)
	}

	// Build info from run state
	var maxIterations int
	if run.MaxIterations != nil {
		maxIterations = *run.MaxIterations
	}
	var lastError string
	if run.LastError != nil {
		lastError = *run.LastError
	}

	info := AgentWorkflowInfo{
		Iteration:          run.CurrentIteration,
		MaxIterations:      maxIterations,
		LastError:          lastError,
		WaitingForApproval: run.WaitingForApproval,
		Choices:            choices,
		InitialPrompt:      run.InitialPrompt,
	}

	// Build result if completed
	if run.FinalChoice != nil {
		desc := ""
		if run.FinalDescription != nil {
			desc = *run.FinalDescription
		}
		var totalErrors int
		if run.TotalErrors != nil {
			totalErrors = *run.TotalErrors
		}
		info.Result = &AgentWorkflowResults{
			Choice:             *run.FinalChoice,
			Description:        desc,
			IterationsToChoice: run.CurrentIteration,
			TotalErrors:        totalErrors,
		}
	}

	// Convert messages to UI format
	var messagesForUI []MessageForUI
	firstUserSeen := false
	for _, msg := range messages {
		htmlContent, err := renderAgentMessage(msg.Content)
		if err != nil {
			mod.logger.Warn("Failed to render markdown", "error", err)
			htmlutil.WriteInternalServerError(w, r, "Failed to render agent message")
			return
		}

		label := msg.Role
		switch msg.Role {
		case "system":
			label = "system"
		case "assistant":
			label = "agent"
		case "user":
			if !firstUserSeen {
				label = "prompt"
				firstUserSeen = true
			} else {
				label = "execution"
			}
		}

		messagesForUI = append(messagesForUI, MessageForUI{
			Role:        msg.Role,
			Label:       label,
			Content:     msg.Content,
			ContentHTML: htmlContent,
			Time:        msg.CreatedAt.Format("2006-01-02 15:04:05"),
		})
	}

	// Reflection outputs (if the run was launched with reflect_*): render as two
	// extra blocks after the conversation. Best-effort — a load/parse failure just
	// omits them.
	reflections, rerr := mod.indexStore.GetRunReflections(r.Context(), workflowID, run.RunID)
	if rerr != nil {
		mod.logger.Warn("Failed to load reflection", "workflow_id", workflowID, "error", rerr)
	}
	reflectionGaps := parseReflection[GapReport](reflections[ReflectionKindGaps])
	reflectionHandoff := parseReflection[HandoffPlan](reflections[ReflectionKindHandoff])

	lastUpdate := run.StartedAt
	if run.LastActivityAt != nil {
		lastUpdate = *run.LastActivityAt
	}

	var pending *ApprovalRequest
	var approvalUnavailable bool
	if status == "running" {
		state, closed, queryErr := queryAgentApproval(r.Context(), run.WorkflowID, run.RunID)
		if queryErr != nil {
			mod.logger.WarnContext(r.Context(), "failed to query agent approval", "error", queryErr, "workflow_id", run.WorkflowID, "run_id", run.RunID)
			approvalUnavailable = true
		} else if !closed {
			pending = state.Pending
		}
	}

	data := htmlutil.MapPage{
		"Title":               fmt.Sprintf("Agent: %s", workflowID),
		"ContentLayoutType":   "None",
		"WorkflowID":          workflowID,
		"RunID":               run.RunID,
		"AgentLabel":          run.AgentLabel,
		"Usage":               AgentRunUsage{Model: run.Model, TokensInput: run.TokensInput, TokensOutput: run.TokensOutput},
		"Status":              status,
		"ParentWorkflowID":    valueOrEmpty(run.ParentWorkflowID),
		"ParentRunID":         valueOrEmpty(run.ParentRunID),
		"StartTime":           run.StartedAt,
		"LastUpdate":          lastUpdate,
		"Info":                info,
		"PendingApproval":     pending,
		"ApprovalUnavailable": approvalUnavailable,
		"Messages":            messagesForUI,
		"Tools":               tools,
		"TemporalUIBasePath":  mod.temporalUIBaseURL,
		"ReflectionGaps":      reflectionGaps,
		"ReflectionHandoff":   reflectionHandoff,
	}

	// Check if this is an htmx partial request
	if r.Header.Get("HX-Request") != "" {
		err := htmlutil.RenderPartialTemplateWithFuncs(r.Context(), templateFS, "templates/agent_detail.html", "content", w, data, nil)
		if err != nil {
			mod.logger.ErrorContext(r.Context(), "failed to render agent detail partial", "error", err)
			htmlutil.WriteInternalServerError(w, r, "Failed to render agent detail partial")
		}
		return
	}

	// Render the full template
	htmlutil.RenderTemplate(r.Context(), templateFS, "templates/agent_detail.html", w, data)
}

func valueOrEmpty(val *string) string {
	if val == nil {
		return ""
	}
	return *val
}

// parseReflection decodes a stored reflection blob into its typed form; a nil or
// unparseable blob yields nil so the template omits the block.
func parseReflection[T any](raw json.RawMessage) *T {
	if len(raw) == 0 {
		return nil
	}
	var v T
	if err := json.Unmarshal(raw, &v); err != nil {
		return nil
	}
	return &v
}

// Reject closed executions because their query handlers can retain a pending proposal.
func queryAgentApproval(ctx context.Context, workflowID, runID string) (ApprovalState, bool, error) {
	temporalClient := temporalutil.ClientFromContext(ctx)
	if temporalClient == nil {
		return ApprovalState{}, false, errors.New("Temporal client is unavailable")
	}
	// Bound the total wait; the client may use shorter deadlines for individual RPCs.
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	response, err := temporalClient.QueryWorkflowWithOptions(ctx, &client.QueryWorkflowWithOptionsRequest{
		WorkflowID:           workflowID,
		RunID:                runID,
		QueryType:            approvalStateQueryName,
		QueryRejectCondition: enumspb.QUERY_REJECT_CONDITION_NOT_OPEN,
	})
	if err != nil {
		return ApprovalState{}, false, fmt.Errorf("query approval state: %w", err)
	}
	if response == nil {
		return ApprovalState{}, false, errors.New("empty approval query response")
	}
	if response.QueryRejected != nil {
		return ApprovalState{}, true, nil
	}
	if response.QueryResult == nil {
		return ApprovalState{}, false, errors.New("missing approval query result")
	}
	// Require an explicit protocol version before allowing legacy signals.
	var result struct {
		ProtocolVersion *int             `json:"protocol_version"`
		Pending         *ApprovalRequest `json:"pending"`
	}
	if err := response.QueryResult.Get(&result); err != nil {
		return ApprovalState{}, false, fmt.Errorf("decode approval state: %w", err)
	}
	if result.ProtocolVersion == nil || (*result.ProtocolVersion != 0 && *result.ProtocolVersion != 1) {
		return ApprovalState{}, false, errors.New("unsupported approval protocol")
	}
	if *result.ProtocolVersion == 1 && result.Pending != nil && result.Pending.CallID == "" {
		return ApprovalState{}, false, errors.New("pending approval is missing call ID")
	}
	return ApprovalState{ProtocolVersion: *result.ProtocolVersion, Pending: result.Pending}, false, nil
}

// sendApprovalHandler handles approval/denial signals for agent workflows
func (mod *Module) sendApprovalHandler(w http.ResponseWriter, r *http.Request) {
	if err := r.ParseForm(); err != nil {
		http.Error(w, "Invalid form data", http.StatusBadRequest)
		return
	}

	workflowID := r.PathValue("workflowID")
	if workflowID == "" {
		http.Error(w, "Workflow ID is required", http.StatusBadRequest)
		return
	}

	runID := r.FormValue("run_id")
	if runID == "" {
		http.Error(w, "Run ID is required", http.StatusBadRequest)
		return
	}

	decision := r.FormValue("decision")
	if decision != "approve" && decision != "deny" {
		http.Error(w, "Invalid decision. Must be 'approve' or 'deny'", http.StatusBadRequest)
		return
	}

	run, err := mod.indexStore.getRun(r.Context(), workflowID, runID)
	if errors.Is(err, pgx.ErrNoRows) {
		http.Error(w, "Agent run not found", http.StatusNotFound)
		return
	}
	if err != nil {
		mod.logger.ErrorContext(r.Context(), "failed to load agent run for approval", "error", err, "workflow_id", workflowID, "run_id", runID)
		http.Error(w, "Failed to load agent", http.StatusServiceUnavailable)
		return
	}

	state, closed, err := queryAgentApproval(r.Context(), run.WorkflowID, run.RunID)
	if err != nil {
		mod.logger.ErrorContext(r.Context(), "failed to query agent approval", "error", err, "workflow_id", run.WorkflowID, "run_id", run.RunID)
		http.Error(w, "Approval is temporarily unavailable", http.StatusServiceUnavailable)
		return
	}
	if closed || state.Pending == nil {
		http.Error(w, "Agent is not waiting for approval", http.StatusConflict)
		return
	}
	signalName := approveOrDenySignalName
	var payload any = decision
	if state.ProtocolVersion == 1 {
		callID := r.FormValue("call_id")
		if callID == "" {
			http.Error(w, "Call ID is required", http.StatusBadRequest)
			return
		}
		if callID != state.Pending.CallID {
			http.Error(w, "Approval proposal has changed", http.StatusConflict)
			return
		}
		signalName = approveCallSignalName
		payload = ApprovalDecision{CallID: callID, Decision: decision}
	}
	err = temporalutil.ClientFromContext(r.Context()).SignalWorkflow(r.Context(), run.WorkflowID, run.RunID, signalName, payload)
	if err != nil {
		mod.logger.ErrorContext(r.Context(), "failed to send agent approval signal", "error", err, "workflow_id", run.WorkflowID, "run_id", run.RunID)
		http.Error(w, "Failed to send approval signal", http.StatusServiceUnavailable)
		return
	}

	// Return success
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{
		"status":  "success",
		"message": fmt.Sprintf("Sent %s signal to workflow", decision),
	})
}

func renderAgentMessage(content string) (template.HTML, error) {
	rendered, err := md.ConvertToHTMLWithOptions(content, md.RenderOptions{DisableHeadingAnchors: true, Untrusted: true})
	if err != nil {
		return "", err
	}
	return template.HTML(rendered), nil
}
