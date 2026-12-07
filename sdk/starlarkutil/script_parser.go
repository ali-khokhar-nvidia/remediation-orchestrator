// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package starlarkutil

import (
	"fmt"
	"strings"

	"github.com/google/uuid"

	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/syntax"
)

// ScriptFunction represents a function extracted from a Starlark script
type ScriptFunction struct {
	Name       string    // Function name
	Source     string    // Full source code of the function
	Docstring  string    // Documentation extracted from function
	ScriptID   uuid.UUID // ID of script that defined this function
	ScriptName string    // Name of script that defined this function
	ScriptHash string    // SHA256 hash of script contents (for version tracking)
}

// ExtractFunctions parses a Starlark script and extracts all top-level function definitions
func ExtractFunctions(scriptName, scriptContents string, scriptID uuid.UUID, scriptHash string) ([]*ScriptFunction, error) {
	opts := &syntax.FileOptions{
		Set:       true,
		Recursion: true,
	}
	file, err := opts.Parse(scriptName, scriptContents, 0)
	if err != nil {
		return nil, fmt.Errorf("failed to parse script: %w", err)
	}

	var functions []*ScriptFunction
	for _, stmt := range file.Stmts {
		if defStmt, ok := stmt.(*syntax.DefStmt); ok {
			fn := extractFunctionFromDef(defStmt, scriptName, scriptContents, scriptID, scriptHash)
			functions = append(functions, fn)
		}
	}

	return functions, nil
}

// FunctionSourceAt returns the source of the def statement whose def keyword is
// at pos in the script, at any nesting depth.
func FunctionSourceAt(scriptName, scriptContents string, pos syntax.Position) (string, error) {
	opts := &syntax.FileOptions{
		Set:       true,
		Recursion: true,
	}
	file, err := opts.Parse(scriptName, scriptContents, 0)
	if err != nil {
		return "", fmt.Errorf("failed to parse script: %w", err)
	}

	var def *syntax.DefStmt
	syntax.Walk(file, func(n syntax.Node) bool {
		if def != nil {
			return false
		}
		if d, ok := n.(*syntax.DefStmt); ok && d.Def.Line == pos.Line && d.Def.Col == pos.Col {
			def = d
			return false
		}
		return true
	})
	if def == nil {
		return "", fmt.Errorf("no def statement at %s:%d:%d", scriptName, pos.Line, pos.Col)
	}
	return ExtractFunctionSourceFromDef(def, scriptContents), nil
}

// extractFunctionFromDef extracts a ScriptFunction from a DefStmt
func extractFunctionFromDef(defStmt *syntax.DefStmt, scriptName, scriptContents string, scriptID uuid.UUID, scriptHash string) *ScriptFunction {
	fn := &ScriptFunction{
		Name:       defStmt.Name.Name,
		Source:     ExtractFunctionSourceFromDef(defStmt, scriptContents),
		ScriptID:   scriptID,
		ScriptName: scriptName,
		ScriptHash: scriptHash,
	}

	// Extract docstring from first statement if it's a string literal
	if len(defStmt.Body) > 0 {
		if exprStmt, ok := defStmt.Body[0].(*syntax.ExprStmt); ok {
			if lit, ok := exprStmt.X.(*syntax.Literal); ok && lit.Token == syntax.STRING {
				fn.Docstring = lit.Value.(string)
			}
		}
	}

	return fn
}

// ExtractFunctionSourceFromDef extracts the source code for a function definition
func ExtractFunctionSourceFromDef(defStmt *syntax.DefStmt, scriptContents string) string {
	// Get the span of the function in the original source
	start, end := defStmt.Span()

	// Convert to byte offsets
	lines := strings.Split(scriptContents, "\n")

	var startOffset, endOffset int
	currentLine := 1
	currentOffset := 0

	for _, line := range lines {
		lineLen := len(line) + 1 // +1 for newline
		if currentLine == int(start.Line) {
			startOffset = currentOffset + int(start.Col) - 1
		}
		if currentLine == int(end.Line) {
			endOffset = currentOffset + int(end.Col) - 1
			break
		}
		currentOffset += lineLen
		currentLine++
	}

	if endOffset > len(scriptContents) {
		endOffset = len(scriptContents)
	}
	if startOffset >= endOffset {
		return ""
	}

	return scriptContents[startOffset:endOffset]
}
