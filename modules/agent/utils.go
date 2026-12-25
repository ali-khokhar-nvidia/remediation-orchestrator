// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
	"time"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/starlarkutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/wfutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/syntax"
)

func (mod *Module) extractCodeFromResponse(response string) string {
	lines := strings.Split(response, "\n")
	var codeLines []string
	inCodeBlock := false

	for _, line := range lines {
		trimmedLine := strings.TrimSpace(line)

		if !inCodeBlock && strings.HasPrefix(trimmedLine, "```starlark") {
			inCodeBlock = true
			continue
		}
		if inCodeBlock && strings.HasPrefix(trimmedLine, "```") {
			break
		}

		if inCodeBlock {
			codeLines = append(codeLines, line)
		}
	}

	if len(codeLines) > 0 {
		return strings.Join(codeLines, "\n")
	}

	return ""
}

func (mod *Module) removeCodeBlockFromResponse(response string) string {
	lines := strings.Split(response, "\n")
	var resultLines []string
	inCodeBlock := false

	for _, line := range lines {
		trimmedLine := strings.TrimSpace(line)

		// Detect code block boundaries
		if strings.HasPrefix(trimmedLine, "```starlark") {
			inCodeBlock = true
			continue
		}
		if trimmedLine == "```" && inCodeBlock {
			inCodeBlock = false
			continue
		}

		// Keep all lines outside code blocks
		if !inCodeBlock {
			resultLines = append(resultLines, line)
		}
	}

	return strings.Join(resultLines, "\n")
}

// choose is the function `choose(choice, description)` of the agent's code.
func choose(args starlark.Tuple, kwargs []starlark.Tuple) (any, error) {
	var choice, description string
	if err := starlark.UnpackArgs("choose", args, kwargs, "choice", &choice, "description", &description); err != nil {
		return nil, err
	}

	return &ChoiceResult{
		Choice:      choice,
		Description: description,
	}, nil
}

func extractChoiceFromValue(val starlark.Value) *ChoiceResult {
	if choiceResult, ok := val.(*ChoiceResult); ok {
		return choiceResult
	}
	return nil
}

// paramFn returns the function `param(module, key)` of the agent's code.
func paramFn(toolParamsMap map[string]map[string]any) scriptrt.ArgsFn {
	return func(argsT starlark.Tuple, kwargs []starlark.Tuple) (any, error) {
		var modName, key string
		if err := starlark.UnpackArgs("param", argsT, kwargs, "module", &modName, "key", &key); err != nil {
			return nil, err
		}
		modKV, ok := toolParamsMap[modName]
		if !ok {
			return nil, fmt.Errorf("param: unknown module %q", modName)
		}
		val, ok := modKV[key]
		if !ok {
			return nil, fmt.Errorf("param: key %q missing in module %q", key, modName)
		}
		return val, nil
	}
}

// ValidateAgentCode validates generated agent code and returns enhanced errors
func ValidateAgentCode(code string, allowedTools []string, registeredTools map[string]*RegisteredTool, validChoices map[string]string) (*ValidateResult, error) {
	validator := &CodeValidator{
		allowedTools:    allowedTools,
		registeredTools: registeredTools,
		validChoices:    validChoices,
	}
	return validator.Validate(code)
}

// validateToolParams validates that all required parameters are present for the specified tools
func validateToolParams(tools []RegisteredTool, toolParams map[string]map[string]any) error {
	type toolMissing struct {
		tool    string
		missing []string
	}
	var missingList []toolMissing

	for _, tool := range tools {

		var missing []string

		for module, keys := range wfutil.Iterate(tool.RequiredParams) {
			modParams, hasModule := toolParams[module]
			if !hasModule {
				missing = append(missing, fmt.Sprintf("module %q", module))
				continue
			}

			for _, key := range keys {
				if _, hasKey := modParams[key]; !hasKey {
					missing = append(missing, fmt.Sprintf("%s.%s", module, key))
				}
			}
		}

		if len(missing) > 0 {
			missingList = append(missingList, toolMissing{tool: tool.Name, missing: missing})
		}
	}

	if len(missingList) > 0 {
		var errors []string
		for _, tm := range missingList {
			errors = append(errors, fmt.Sprintf("tool %q missing: %s",
				tm.tool, strings.Join(tm.missing, ", ")))
		}
		return fmt.Errorf("tool params validation failed:\n%s",
			strings.Join(errors, "\n"))
	}

	return nil
}

// BuildRegisteredTool creates a RegisteredTool from a ToolDefinition without storing it
func BuildRegisteredTool(toolDef ToolDefinition) (*RegisteredTool, error) {
	trimmed := strings.TrimSpace(toolDef.Source)

	if toolDef.Name == "" {
		return nil, fmt.Errorf("tool name cannot be empty")
	}

	// Try to parse as a function first
	funcInfo, err := starlarkutil.ParseFunction(trimmed, starlarkutil.ParseFunctionOptions{
		ValidateStatements: []func(syntax.Stmt) error{starlarkutil.ValidateNoDangerousStmt},
	})
	if err == nil {
		// Successfully parsed as a function
		// Validate that the function is arg-free
		if len(funcInfo.Params) > 0 {
			return nil, fmt.Errorf("tool %q must be arg-free", funcInfo.Name)
		}

		// Validate that docstring exists and is not empty
		if funcInfo.Docstring == "" {
			return nil, fmt.Errorf("function %q must start with a string literal docstring", funcInfo.Name)
		}

		// Extract param calls from the function
		requiredParams, _ := ExtractParamCallsFromFile(funcInfo.File)

		hash := sha256.Sum256([]byte(trimmed))
		hashStr := hex.EncodeToString(hash[:])

		return &RegisteredTool{
			Name:             funcInfo.Name,
			Docstring:        funcInfo.Docstring,
			ApprovalRequired: toolDef.ApprovalRequired,
			Source:           toolDef.Source,
			SourceHash:       hashStr,
			RequiredParams:   requiredParams,
			ToolType:         ToolTypeFunction,
		}, nil
	}

	// Not a function, try to parse as an expression/call snippet
	snippet, err := starlarkutil.ParseCallSnippet(trimmed, starlarkutil.ParseCallSnippetOptions{
		ValidateExpressions: []func(syntax.Expr) error{starlarkutil.ValidateNoDangerousOperations},
		RequireFunctionCall: true,
		MinArgs:             -1,
	})
	if err != nil {
		return nil, fmt.Errorf("invalid tool source - not a valid function or expression: %w", err)
	}

	// Extract param calls from the expression
	requiredParams := ExtractParamCallsFromExpr(snippet.Expr)

	// The normalized expression string is already computed by ParseCallSnippet
	normalizedHash := sha256.Sum256([]byte(snippet.ExprString))
	normalizedHashStr := hex.EncodeToString(normalizedHash[:])

	return &RegisteredTool{
		Name:             toolDef.Name,
		Docstring:        snippet.Docstring,
		ApprovalRequired: toolDef.ApprovalRequired,
		Source:           snippet.ExprString,
		SourceHash:       normalizedHashStr,
		RequiredParams:   requiredParams,
		ToolType:         ToolTypeExpression,
		ModuleName:       snippet.ModuleName,
		FunctionName:     snippet.FunctionName,
	}, nil
}

// processTools processes tool definitions from execute() and returns RegisteredTools
func processTools(tools map[string]any, toolParams map[string]map[string]any) ([]RegisteredTool, error) {
	toolDefs, err := extractToolDefinitions(tools)
	if err != nil {
		return nil, err
	}

	return buildAndValidateTools(toolDefs, toolParams)
}

// extractToolDefinitions converts map[string]any tool definitions into ToolDefinition structs
func extractToolDefinitions(tools map[string]any) ([]ToolDefinition, error) {
	var toolDefs []ToolDefinition

	for name, toolInfo := range wfutil.Iterate(tools) {
		info, ok := toolInfo.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("invalid tool definition format for %s", name)
		}

		source, sourceOk := info["source"].(string)
		if !sourceOk {
			continue
		}

		approvalRequired, _ := info["approval_required"].(bool)

		toolDefs = append(toolDefs, ToolDefinition{
			Name:             name,
			Source:           source,
			ApprovalRequired: approvalRequired,
		})
	}

	return toolDefs, nil
}

// buildAndValidateTools builds RegisteredTool structs and validates required parameters
func buildAndValidateTools(toolDefs []ToolDefinition, toolParams map[string]map[string]any) ([]RegisteredTool, error) {
	var registeredTools []RegisteredTool
	givenNames, builtNames := make(map[string]bool), make(map[string]bool)

	for _, toolDef := range toolDefs {
		if givenNames[toolDef.Name] {
			return nil, fmt.Errorf("duplicate tool name %q", toolDef.Name)
		}
		givenNames[toolDef.Name] = true
		tool, err := BuildRegisteredTool(toolDef)
		if err != nil {
			return nil, fmt.Errorf("failed to build tool %s: %w", toolDef.Name, err)
		}
		// The source of a function can give the tool another name.
		if builtNames[tool.Name] {
			return nil, fmt.Errorf("duplicate tool name %q", tool.Name)
		}
		builtNames[tool.Name] = true
		registeredTools = append(registeredTools, *tool)
	}

	if err := validateToolParams(registeredTools, toolParams); err != nil {
		return nil, fmt.Errorf("tool validation failed: %w", err)
	}

	return registeredTools, nil
}

// buildAndValidateAllTools builds and validates all tools
func buildAndValidateAllTools(tools []interface{}, toolParams map[string]map[string]any) ([]RegisteredTool, error) {
	if len(tools) == 0 {
		return nil, nil
	}

	// The agent loads tools one by one, and a function can call a tool that is given as text.
	var inlineTools, functionTools []ToolDefinition
	var functions []*starlark.Function // of functionTools

	for i, item := range tools {
		var toolName string
		var approvalRequired, hasSource bool
		var source string
		var fn *starlark.Function

		switch v := item.(type) {
		case string:
			toolName = v

		case *starlark.Function:
			fn = v

		case map[string]any:
			switch tool := v["tool"].(type) {
			case string:
				toolName = tool
			case *starlark.Function:
				fn = tool
			case nil:
				return nil, fmt.Errorf("tool dict at index %d has no tool under 'tool'", i)
			default:
				return nil, fmt.Errorf("tool dict at index %d has invalid 'tool' value: expected string or function, got %T", i, tool)
			}

			// Extract source if present (inline tool)
			if sourceVal, hasSourceVal := v["source"]; hasSourceVal {
				if source, hasSource = sourceVal.(string); !hasSource {
					return nil, fmt.Errorf("tool dict at index %d has non-string 'source' value: %T", i, sourceVal)
				}
			}

			// Extract approval_required
			if approvalVal, hasApproval := v["approval_required"]; hasApproval {
				if approvalBool, ok := approvalVal.(bool); ok {
					approvalRequired = approvalBool
				}
			}

		default:
			return nil, fmt.Errorf("invalid tool at index %d: expected function or dict, got %T", i, item)
		}

		list := &inlineTools
		if fn != nil {
			toolName = fn.Name()
			if !hasSource {
				functions = append(functions, fn)
				list = &functionTools
			}
		} else if !hasSource {
			return nil, fmt.Errorf("tool %q at index %d is only a name: pass the function itself, or its 'source'", toolName, i)
		}

		*list = append(*list, ToolDefinition{
			Name:             toolName,
			Source:           source,
			ApprovalRequired: approvalRequired,
		})
	}

	sources, err := scriptrt.FunctionSources(functions)
	if err != nil {
		return nil, fmt.Errorf("source of the tools: %w", err)
	}
	for i, source := range sources {
		functionTools[i].Source = source
	}
	// Build and validate ALL tools together using the same pipeline
	return buildAndValidateTools(append(inlineTools, functionTools...), toolParams)
}

// performRemainingTimeCheck checks the workflow context and remaining time,
// returns an urgency message if in urgency zone (<=10% remaining), or an error if timed out.
func (mod *Module) performRemainingTimeCheck(
	ctx workflow.Context,
	workflowTimeout time.Duration,
	workflowStartTime time.Time,
) (string, error) {
	if ctx.Err() != nil {
		workflow.GetLogger(ctx).Error("Workflow context canceled or deadline exceeded", "error", ctx.Err())
		mod.recordIterationError(ctx, "workflow_timeout")
		return "", fmt.Errorf("workflow context canceled or deadline exceeded: %w", ctx.Err())
	}

	if workflowTimeout <= 0 {
		return "", nil
	}

	now := workflow.Now(ctx)
	elapsed := now.Sub(workflowStartTime)
	remaining := workflowTimeout - elapsed

	if remaining <= 0 {
		workflow.GetLogger(ctx).Error("Workflow timed out", "elapsed", elapsed, "timeout", workflowTimeout)
		mod.recordIterationError(ctx, "workflow_timeout")
		return "", fmt.Errorf("workflow timed out")
	}

	urgencyThreshold := workflowTimeout / 10
	if remaining <= urgencyThreshold {
		var timeLeftStr string
		if remaining < time.Minute {
			timeLeftStr = fmt.Sprintf("%.0f seconds", remaining.Seconds())
		} else {
			timeLeftStr = fmt.Sprintf("%.1f minutes", remaining.Minutes())
		}

		urgencyMsg := fmt.Sprintf(
			"TIME CRITICAL: Only %s remaining! You MUST call choose(CHOICE, DESCRIPTION) NOW or the workflow will timeout!", timeLeftStr,
		)

		workflow.GetLogger(ctx).Warn("In urgency zone", "remaining", remaining, "threshold", urgencyThreshold)
		return urgencyMsg, nil
	}

	return "", nil
}
