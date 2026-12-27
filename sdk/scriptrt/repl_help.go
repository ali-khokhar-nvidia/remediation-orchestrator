// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptrt

import (
	"fmt"
	"strings"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/wfutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlarkstruct"
)

// makeHelpBuiltin creates a help() builtin function for the REPL.
// It provides documentation for modules and functions.
func makeHelpBuiltin(rt *Runtime) *starlark.Builtin {
	return starlark.NewBuiltin("help", func(thread *starlark.Thread, fn *starlark.Builtin, args starlark.Tuple, kwargs []starlark.Tuple) (starlark.Value, error) {
		if len(kwargs) > 0 {
			return nil, fmt.Errorf("help() does not accept keyword arguments")
		}

		modules := rt.StarModules()

		// No arguments: show all available modules
		if len(args) == 0 {
			return starlark.String(generateAllModulesHelp(modules)), nil
		}

		if len(args) != 1 {
			return nil, fmt.Errorf("help() takes at most 1 argument, got %d", len(args))
		}

		arg := args[0]

		if wrapped, ok := arg.(*wrappedStarStruct); ok && wrapped.name != "" {
			if module, exists := resolveHelpModule(rt, modules, wrapped.name); exists {
				return starlark.String(generateModuleHelp(rt, module)), nil
			}
		}

		// Check if it's a module (struct)
		if s, ok := arg.(*starlarkstruct.Struct); ok {
			return starlark.String(generateModuleHelpFromStruct(rt, modules, s)), nil
		}

		// Check if it's a builtin function
		if b, ok := arg.(*starlark.Builtin); ok {
			return starlark.String(generateFunctionHelp(rt, modules, b.Name())), nil
		}

		// Check if it's a string (module or function name)
		if str, ok := arg.(starlark.String); ok {
			name := string(str)
			// Try to find as module first
			if module, exists := resolveHelpModule(rt, modules, name); exists {
				return starlark.String(generateModuleHelp(rt, module)), nil
			}
			// Try to find as function
			return starlark.String(generateFunctionHelp(rt, modules, name)), nil
		}

		return nil, fmt.Errorf("help() argument must be a module, function, or string, got %s", arg.Type())
	})
}

func resolveHelpModule(rt *Runtime, modules map[string]*StarModule, path string) (*StarModule, bool) {
	parts := strings.Split(path, ".")
	module, exists := modules[parts[0]]
	if !exists {
		return nil, false
	}

	for i, part := range parts[1:] {
		value, exists := module.Constants[part]
		if !exists {
			return nil, false
		}
		typeName, err := value.typeName(rt)
		if err != nil {
			return nil, false
		}
		starType, err := rt.GetStarType(typeName)
		if err != nil {
			return nil, false
		}
		attrs := starType.Attrs()
		module = &StarModule{
			Name:      strings.Join(parts[:i+2], "."),
			Doc:       value.Doc(),
			Functions: attrs.Functions(),
			Constants: attrs.Constants(),
		}
	}
	return module, true
}

// generateAllModulesHelp generates documentation for all available modules
func generateAllModulesHelp(modules map[string]*StarModule) string {
	var sb strings.Builder

	sb.WriteString("Available Modules\n")
	sb.WriteString("=================\n\n")

	// List named modules using deterministic iteration
	for name, module := range wfutil.Iterate(modules) {
		if name == "" { // Skip builtins module for the module list
			continue
		}
		fmt.Fprintf(&sb, "  %s", name)
		if module.Doc != "" {
			// Truncate doc to first line
			doc := strings.Split(module.Doc, "\n")[0]
			if len(doc) > 60 {
				doc = doc[:57] + "..."
			}
			fmt.Fprintf(&sb, " - %s", doc)
		}
		sb.WriteString("\n")
	}

	// Show builtins summary
	if builtins, exists := modules[""]; exists && len(builtins.Functions) > 0 {
		sb.WriteString("\nBuilt-in Functions\n")
		sb.WriteString("------------------\n")

		// Show in columns using deterministic iteration
		i := 0
		for name := range wfutil.Iterate(builtins.Functions) {
			if i > 0 && i%4 == 0 {
				sb.WriteString("\n")
			}
			fmt.Fprintf(&sb, "  %-20s", name)
			i++
		}
		sb.WriteString("\n")
	}

	sb.WriteString("\nUsage: help(module) or help(module.function) for more details\n")
	sb.WriteString("Example: help(noderegistry) or help(noderegistry.get_node)\n")

	return sb.String()
}

// generateModuleHelpFromStruct generates help for a module given its struct
func generateModuleHelpFromStruct(rt *Runtime, modules map[string]*StarModule, s *starlarkstruct.Struct) string {
	// Find the module by matching function names
	structAttrs := s.AttrNames()

	for name, module := range wfutil.Iterate(modules) {
		if name == "" {
			continue
		}

		// Check if all struct attrs match module functions/constants
		matchCount := 0
		for _, attr := range structAttrs {
			if _, exists := module.Functions[attr]; exists {
				matchCount++
			}
			if _, exists := module.Constants[attr]; exists {
				matchCount++
			}
		}

		if matchCount > 0 && matchCount == len(structAttrs) {
			return generateModuleHelp(rt, module)
		}
	}

	// Fallback: just show struct contents
	var sb strings.Builder
	sb.WriteString("Module (unknown)\n")
	sb.WriteString("================\n\n")
	sb.WriteString("Available attributes:\n")
	for _, attr := range structAttrs {
		fmt.Fprintf(&sb, "  %s\n", attr)
	}
	return sb.String()
}

// generateModuleHelp generates detailed documentation for a single module
func generateModuleHelp(rt *Runtime, module *StarModule) string {
	var sb strings.Builder

	// Module header
	name := module.Name
	if name == "" {
		name = "Built-ins"
	}
	fmt.Fprintf(&sb, "%s\n", name)
	sb.WriteString(strings.Repeat("=", len(name)) + "\n\n")

	if module.Doc != "" {
		sb.WriteString(module.Doc + "\n\n")
	}

	// Functions using deterministic iteration - show only names in columns
	if len(module.Functions) > 0 {
		sb.WriteString("Functions\n")
		sb.WriteString("---------\n")

		i := 0
		for fnName := range wfutil.Iterate(module.Functions) {
			if i > 0 && i%4 == 0 {
				sb.WriteString("\n")
			}
			fmt.Fprintf(&sb, "  %-20s", fnName)
			i++
		}
		sb.WriteString("\n\n")
	}

	// Constants using deterministic iteration
	if len(module.Constants) > 0 {
		sb.WriteString("Constants\n")
		sb.WriteString("---------\n\n")

		for name, constant := range wfutil.Iterate(module.Constants) {
			starType, _ := constant.typeName(rt)
			fmt.Fprintf(&sb, "  %s (%s)\n", name, starType)
			if constant.Doc() != "" {
				fmt.Fprintf(&sb, "    %s\n", constant.Doc())
			}
		}
		sb.WriteString("\n")
	}

	// Types using deterministic iteration
	if len(module.Types) > 0 {
		sb.WriteString("Types\n")
		sb.WriteString("-----\n\n")

		for name, starType := range wfutil.Iterate(module.Types) {
			fmt.Fprintf(&sb, "  %s\n", name)
			if starType.Doc() != "" {
				fmt.Fprintf(&sb, "    %s\n", starType.Doc())
			}
		}
		sb.WriteString("\n")
	}

	// Add usage hint for detailed function help
	if module.Name != "" && len(module.Functions) > 0 {
		fmt.Fprintf(&sb, "Use help(%s.<function>) for detailed function info\n", module.Name)
	}

	return sb.String()
}

// generateFunctionSignatureHelp generates help text for a single function
func generateFunctionSignatureHelp(rt *Runtime, moduleName, fnName string, fn StarFn) string {
	var sb strings.Builder

	// Build function signature
	params, _ := fn.paramTypes(rt)
	paramStrs := make([]string, 0, len(params))
	for _, p := range params {
		paramStr := p.Name
		if p.Optional {
			paramStr += fmt.Sprintf("=%v", formatDefault(p.Default))
		}
		paramStrs = append(paramStrs, paramStr)
	}

	prefix := ""
	if moduleName != "" {
		prefix = moduleName + "."
	}
	signature := fmt.Sprintf("%s%s(%s)", prefix, fnName, strings.Join(paramStrs, ", "))
	fmt.Fprintf(&sb, "  %s\n", signature)

	// Description
	if fn.Doc() != "" {
		// Indent doc
		docLines := strings.Split(fn.Doc(), "\n")
		for _, line := range docLines {
			fmt.Fprintf(&sb, "    %s\n", strings.TrimSpace(line))
		}
	}

	// Parameters
	if len(params) > 0 {
		sb.WriteString("\n    Parameters:\n")
		for _, p := range params {
			optStr := ""
			if p.Optional {
				optStr = " (optional)"
			}
			fmt.Fprintf(&sb, "      %s (%s)%s: %s\n", p.Name, p.Type, optStr, p.Doc)
		}
	}

	// Returns
	returns, _ := fn.returnTypes(rt)
	if len(returns) > 0 {
		sb.WriteString("\n    Returns:\n")
		for _, r := range returns {
			fmt.Fprintf(&sb, "      %s (%s): %s\n", r.Name, r.Type, r.Doc)
		}
	}

	// Example
	if moduleName != "" && len(params) > 0 {
		sb.WriteString("\n    Example:\n")
		exampleParams := generateExampleParams(params)
		fmt.Fprintf(&sb, "      %s.%s(%s)\n", moduleName, fnName, exampleParams)
	}

	return sb.String()
}

// generateFunctionHelp finds and generates help for a function by name
func generateFunctionHelp(rt *Runtime, modules map[string]*StarModule, fnName string) string {
	if dot := strings.LastIndex(fnName, "."); dot >= 0 {
		moduleName := fnName[:dot]
		funcName := fnName[dot+1:]

		if module, exists := resolveHelpModule(rt, modules, moduleName); exists {
			if fn, exists := module.Functions[funcName]; exists {
				return generateFunctionSignatureHelp(rt, moduleName, funcName, fn)
			}
		}
		return fmt.Sprintf("Function '%s' not found in module '%s'\n", funcName, moduleName)
	}

	// Search in builtins first
	if builtins, exists := modules[""]; exists {
		if fn, exists := builtins.Functions[fnName]; exists {
			return generateFunctionSignatureHelp(rt, "", fnName, fn)
		}
	}

	// Search in all modules using deterministic iteration
	for moduleName, module := range wfutil.Iterate(modules) {
		if fn, exists := module.Functions[fnName]; exists {
			return generateFunctionSignatureHelp(rt, moduleName, fnName, fn)
		}
	}

	return fmt.Sprintf("Function '%s' not found\n", fnName)
}

// formatDefault formats a default value for display
func formatDefault(val any) string {
	if val == nil {
		return "None"
	}
	switch v := val.(type) {
	case string:
		return fmt.Sprintf("%q", v)
	case bool:
		if v {
			return "True"
		}
		return "False"
	case []string:
		if len(v) == 0 {
			return "[]"
		}
		return fmt.Sprintf("%v", v)
	default:
		return fmt.Sprintf("%v", v)
	}
}

// generateExampleParams generates example parameter values for a function
func generateExampleParams(params []ArgType) string {
	examples := make([]string, 0)
	for _, p := range params {
		if p.Optional {
			continue // Skip optional params in basic example
		}
		if p.Deprecated {
			continue // Don't suggest the deprecated call shape
		}
		examples = append(examples, generateExampleValue(p))
	}
	return strings.Join(examples, ", ")
}

// generateExampleValue generates an example value based on parameter type
func generateExampleValue(p ArgType) string {
	switch p.Type {
	case "string":
		// Use parameter name to generate meaningful example
		switch {
		case strings.Contains(strings.ToLower(p.Name), "hostname"):
			return `"node-01"`
		case strings.Contains(strings.ToLower(p.Name), "cluster"):
			return `"pool0"`
		case strings.Contains(strings.ToLower(p.Name), "id"):
			return `"abc-123"`
		case strings.Contains(strings.ToLower(p.Name), "host"):
			return `"10.0.0.1"`
		default:
			return fmt.Sprintf(`"<%s>"`, p.Name)
		}
	case "int":
		return "1"
	case "float":
		return "1.0"
	case "bool":
		return "True"
	case "list":
		return "[]"
	case "dict":
		return "{}"
	default:
		return fmt.Sprintf("<%s>", p.Name)
	}
}
