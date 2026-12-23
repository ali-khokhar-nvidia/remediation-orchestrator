// The MIT License
//
// Copyright (c) 2022 Temporal Technologies Inc.  All rights reserved.
//
// Permission is hereby granted, free of charge, to any person obtaining a copy
// of this software and associated documentation files (the "Software"), to deal
// in the Software without restriction, including without limitation the rights
// to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
// copies of the Software, and to permit persons to whom the Software is
// furnished to do so, subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in
// all copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
// IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
// OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN
// THE SOFTWARE.

// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package workflow provides a Go analyzer for detecting non-deterministic code in Temporal workflows.
//
// It's a wrapper around Temporal Workflow Check tool which statically analyzes Temporal Workflow
// Definitions written in Go (i.e. functions with workflow.Context as first argument) to check
// for non-deterministic code either directly in the function or in functions called by the Workflow.
//
// Non-deterministic code in Temporal workflows can lead to workflow failures when replaying history.
// This analyzer helps identify potential issues like:
// - Using time.Now()
// - Starting goroutines
// - Iterating over maps
// - Channel operations
// - And other non-deterministic operations
//
// @https://pkg.go.dev/go.temporal.io/sdk/contrib/tools/workflowcheck#section-readme
package workflow

import (
	"go/ast"
	"go/types"
	"log"
	"strings"

	"golang.org/x/tools/go/analysis"
	"golang.org/x/tools/go/types/typeutil"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil/analysis/passes/workflowchecker/determinism"
)

// Analyzer is a Go analysis analyzer for detecting issues with Temporal workflows
var Analyzer = NewChecker(Config{
	IdentRefs: DefaultIdentRefs,
	// Debug:            true,
	// DeterminismDebug: true,
	EnableObjectFacts: true,
}).NewAnalyzer()

// DefaultIdentRefs are additional overrides of determinism.DefaultIdentRefs for
// safe Temporal library functions.
var DefaultIdentRefs = determinism.DefaultIdentRefs.Clone().SetAll(determinism.IdentRefs{
	// Reported as non-deterministic because it internally starts a goroutine, so
	// mark deterministic explicitly
	"go.temporal.io/sdk/internal.propagateCancel": false,
	// Reported as non-deterministic because it iterates over a map, so mark
	// deterministic explicitly
	"(*go.temporal.io/sdk/internal.cancelCtx).cancel": false,
	// Reported as non-deterministic because it iterates over a map, just takes
	// the size of the map, so mark deterministic explicitly
	"(go.temporal.io/sdk/internal.SearchAttributes).Size": false,
	// Reported as non-deterministic because it iterates over a map, result is sorted
	// so mark deterministic explicitly
	"go.temporal.io/sdk/internal.DeterministicKeys": false,
	// Reported as non-deterministic because it iterates over a map, result is sorted
	// so mark deterministic explicitly
	"go.temporal.io/sdk/internal.DeterministicKeysFunc": false,
	// Non-deterministic because it calls Thread.endProfSpan which sends to a channel
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark.Call": false,
	// Non-deterministic because it iterates over maps in StringDict.Freeze
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark.EvalExprOptions": false,
	// Non-deterministic because it iterates over maps in StringDict.Freeze
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark.ExecREPLChunk": false,
	// Non-deterministic because it iterates over maps to create the struct
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlarkstruct.FromStringDict": false,
	// Non-deterministic because it calls StringDict.Freeze which iterates over maps
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark.ExecFileOptions": false,
	// Non-deterministic because it calls FileProgram which uses resolve.File
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark.SourceProgramOptions": false,
	// Non-deterministic because it calls resolve.File
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark.FileProgram": false,
	// Non-deterministic because it iterates over maps during resolution
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/resolve.File": false,
	// Non-deterministic because it generates random UUIDs
	"github.com/google/uuid.New": true,
	// Safe because message IDs are not used in workflow decisions
	"(*github.com/dsx-ai-factory/remediation-orchestrator/sdk/replserver.Chat).AddREPLMessage": false,
})

// Config is config for NewChecker.
type Config struct {
	// If empty, uses DefaultIdentRefs.
	IdentRefs determinism.IdentRefs
	// If nil, uses log.Printf.
	DebugfFunc func(string, ...interface{})
	// Must be set to true to see advanced debug logs.
	Debug bool
	// Must be set to true to see advanced determinism debug logs.
	DeterminismDebug bool
	// If set, the file and line/col position is present on nested errors.
	IncludePosOnMessage bool
	// If set, the determinism checker will include facts per object
	EnableObjectFacts bool
	// If set, the output uses "->" instead of "\n" as the hierarchy separator.
	SingleLine bool
}

// Checker checks if functions passed RegisterWorkflow are non-deterministic
// based on the results from the checker of the adjacent determinism package.
type Checker struct {
	DebugfFunc          func(string, ...interface{})
	Debug               bool
	IncludePosOnMessage bool
	Determinism         *determinism.Checker
	SingleLine          bool
}

// NewChecker creates a Checker for the given config.
func NewChecker(config Config) *Checker {
	// Set default refs but we don't have to clone since the determinism
	// constructor will do that
	if config.IdentRefs == nil {
		config.IdentRefs = DefaultIdentRefs
	}
	// Default debug
	if config.DebugfFunc == nil {
		config.DebugfFunc = log.Printf
	}
	// Build checker
	return &Checker{
		DebugfFunc:          config.DebugfFunc,
		Debug:               config.Debug,
		IncludePosOnMessage: config.IncludePosOnMessage,
		Determinism: determinism.NewChecker(determinism.Config{
			IdentRefs:                         config.IdentRefs,
			DebugfFunc:                        config.DebugfFunc,
			Debug:                             config.DeterminismDebug,
			EnableObjectFacts:                 config.EnableObjectFacts,
			AcceptsNonDeterministicParameters: map[string][]string{"go.temporal.io/sdk/workflow": {"SideEffect", "MutableSideEffect"}},
		}),
	}
}

func (c *Checker) debugf(f string, v ...interface{}) {
	if c.Debug {
		c.DebugfFunc(f, v...)
	}
}

// NewAnalyzer creates a Go analysis analyzer that can be used in existing
// tools. There is a -config flag for setting configuration, a -workflow-debug
// flag for enabling debug logs, a -determinism-debug flag for enabling
// determinism debug logs, and a -show-pos flag for showing position on nested
// errors. This analyzer does not have any results but does set the same
// facts as the determinism analyzer (*determinism.NonDeterminisms).
func (c *Checker) NewAnalyzer() *analysis.Analyzer {
	return &analysis.Analyzer{
		Name:      "workflowcheck",
		Doc:       "Analyzes all Workflow functions for non-determinism",
		Run:       func(p *analysis.Pass) (interface{}, error) { return nil, c.Run(p) },
		FactTypes: []analysis.Fact{&determinism.PackageNonDeterminisms{}, &determinism.NonDeterminisms{}},
	}
}

// Run executes this checker for the given pass.
func (c *Checker) Run(pass *analysis.Pass) error {
	hierarchySeparator, depthRepeat := "\n", "  "
	if c.SingleLine {
		hierarchySeparator, depthRepeat = " -> ", ""
	}

	// If it's the workflow package, we assume the entire package is deterministic
	// so we don't run a pass on it
	if pass.Pkg.Path() == "go.temporal.io/sdk/workflow" || pass.Pkg.Path() == "go.temporal.io/sdk/internal" {
		return nil
	}

	// Run determinism pass first to populate facts
	if _, err := c.Determinism.Run(pass); err != nil {
		return err
	}
	c.debugf("Checking package %v", pass.Pkg.Path())
	lookupCache := determinism.NewPackageLookupCache(pass)
	checkedFuncs := map[*types.Func]bool{} // Keep track of functions already checked

	// Check every node in the file
	for _, file := range pass.Files {
		// Get ignore map for this file
		ignoreMap := map[ast.Node]struct{}{}
		determinism.UpdateIgnoreMap(pass.Fset, file, ignoreMap)

		ast.Inspect(file, func(n ast.Node) bool {
			if n == nil {
				return true
			}
			// Skip ignored nodes
			if _, isIgnored := ignoreMap[n]; isIgnored {
				c.debugf("Node ignored: %T at %s", n, pass.Fset.Position(n.Pos()))
				// Skip children of ignored nodes as well
				return false
			}

			var funcToCheck *types.Func
			funcNode := n // Keep track of the node for reporting position

			switch node := n.(type) {
			case *ast.FuncDecl:
				// Check top-level functions or methods directly
				if wf := isWorkflowFuncDecl(node, pass); wf || isStarDictFunc(node, pass) { // Keep isStarDictFunc check for now, might be useful context
					if wf {
						c.reportStdContextCalls(pass, node)
					}
					obj := pass.TypesInfo.ObjectOf(node.Name)
					if fn, ok := obj.(*types.Func); ok {
						funcToCheck = fn
						c.debugf("Found potential workflow FuncDecl: %s", fn.FullName())
					}
				}
			case *ast.CallExpr:
				// Check for MakeStarFn calls which can contain workflow functions
				// Example: MakeStarFn("name", func(ctx workflow.Context) {...})
				if sel, ok := node.Fun.(*ast.SelectorExpr); ok && sel.Sel.Name == "MakeStarFn" {
					// MakeStarFn's last argument should be the function to check
					if len(node.Args) > 0 {
						lastArg := node.Args[len(node.Args)-1]
						funcNode = lastArg // Track for error reporting location
						// Handle both function literals and named functions
						switch v := lastArg.(type) {
						case *ast.FuncLit:
							// For anonymous functions, check if it has a workflow signature
							// Example: func(ctx workflow.Context) error { ... }
							if tv, ok := pass.TypesInfo.Types[v]; ok {
								if sig, ok := tv.Type.(*types.Signature); ok && isWorkflowSignature(sig, pass) {
									c.reportStdContextCalls(pass, v)
									c.debugf("Found func literal with workflow sig at %s", pass.Fset.Position(v.Pos()))
								}
							}
						case *ast.Ident: // For named functions passed as arguments
							if obj := pass.TypesInfo.ObjectOf(v); obj != nil {
								if fn, ok := obj.(*types.Func); ok {
									if sig, ok := fn.Type().(*types.Signature); ok && isWorkflowSignature(sig, pass) {
										funcToCheck = fn
										c.debugf("Found identifier func with workflow sig: %s", fn.FullName())
									}
								}
							}
						}
					}
				}
			}

			// If we found a function to check and haven't checked it yet
			if funcToCheck != nil && !checkedFuncs[funcToCheck] {
				checkedFuncs[funcToCheck] = true
				c.debugf("Analyzing function: %v at %s", funcToCheck.FullName(), pass.Fset.Position(funcNode.Pos()))

				packageNonDeterminisms := lookupCache.PackageNonDeterminisms(funcToCheck.Pkg()) // Use func's Pkg if available
				lookupName := funcToCheck.FullName()
				c.debugf("Looking up non-determinism facts for: %s", lookupName)
				if nonDeterminisms, found := packageNonDeterminisms[lookupName]; found && len(nonDeterminisms) > 0 {
					c.debugf("Found %d non-determinism reasons for %s", len(nonDeterminisms), lookupName)
					// One report per reason
					for _, reason := range nonDeterminisms {
						lines := determinism.NonDeterminisms{reason}.AppendChildReasonLines(
							funcToCheck.FullName(), nil, 0, depthRepeat, c.IncludePosOnMessage, funcToCheck.Pkg(), lookupCache, map[string]bool{})
						// Report diagnostic at the function declaration/literal/identifier location
						pass.Report(analysis.Diagnostic{Pos: funcNode.Pos(), Message: strings.Join(lines, hierarchySeparator)})
					}
				} else {
					c.debugf("No non-determinism facts found for %s (Found in map: %v)", lookupName, found)
				}
			}

			// UUID.New() check — optional
			// Inspect the AST for direct uuid.New() calls that aren't wrapped in workflow.SideEffect
			// This is a common source of non-determinism in workflows
			ast.Inspect(n, func(node ast.Node) bool {
				// Look for function calls
				if call, ok := node.(*ast.CallExpr); ok {
					// Check if it's a selector expression (e.g., pkg.Func())
					if sel, ok := call.Fun.(*ast.SelectorExpr); ok {
						// Check if it's from the uuid package
						if ident, ok := sel.X.(*ast.Ident); ok {
							if obj := pass.TypesInfo.ObjectOf(ident); obj != nil {
								// Specifically look for uuid.New() calls
								if pkg := obj.Pkg(); pkg != nil && pkg.Path() == "github.com/google/uuid" && sel.Sel.Name == "New" {
									// Verify the uuid.New() call is properly wrapped in workflow.SideEffect
									// Example of correct usage:
									//   workflow.SideEffect(ctx, func(ctx workflow.Context) interface{} {
									//       return uuid.New()
									//   })
									if !determinism.IsInsideSideEffect(call, pass) {
										pos := pass.Fset.Position(call.Pos())
										c.debugf("Found direct uuid.New() call at %s", pos.String())
										pass.Report(analysis.Diagnostic{
											Pos: call.Pos(),
											Message: "uuid.New() must be wrapped in workflow.SideEffect for determinism\n" +
												"  at " + pos.String(),
										})
									}
								}
							}
						}
					}
				}
				return true
			})

			return true
		})
	}
	return nil
}

// reportStdContextCalls reports use of the stdlib context package inside workflow functions.
func (c *Checker) reportStdContextCalls(pass *analysis.Pass, fnNode ast.Node) {
	ast.Inspect(fnNode, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok {
			return true
		}

		callee, _ := typeutil.Callee(pass.TypesInfo, call).(*types.Func)
		if callee == nil || callee.Pkg() == nil || callee.Pkg().Path() != "context" {
			return true
		}

		pass.Report(analysis.Diagnostic{
			Pos: call.Pos(),
			Message: "workflow functions must not use stdlib context." + callee.Name() +
				"; use workflow.Context and Temporal workflow APIs instead",
		})
		return true
	})
}

// isWorkflowFunc checks if a function declaration has workflow.Context as a first parameter.
func isWorkflowFuncDecl(f *ast.FuncDecl, pass *analysis.Pass) bool {
	obj := pass.TypesInfo.ObjectOf(f.Name)
	fn, ok := obj.(*types.Func)
	if !ok {
		return false // Should not happen for a FuncDecl
	}
	sig, ok := fn.Type().(*types.Signature)
	if !ok {
		return false
	}
	return isWorkflowSignature(sig, pass)
}

// isWorkflowSignature checks if a function signature has workflow.Context as a first parameter.
func isWorkflowSignature(sig *types.Signature, pass *analysis.Pass) bool {
	params := sig.Params()
	if params.Len() == 0 {
		return false
	}
	firstParam := params.At(0).Type() // Get type of first parameter

	// Check if it's the specific workflow.Context type or alias
	// Handles cases like *types.Named and *types.Alias
	isWorkflowContext := isSpecificNamedType(firstParam, "go.temporal.io/sdk/workflow", "Context") ||
		isSpecificNamedType(firstParam, "go.temporal.io/sdk/internal", "Context")

	// Check if the function is in a package that uses workflow APIs
	if isWorkflowContext {
		for _, file := range pass.Files {
			for _, imp := range file.Imports {
				if imp.Path != nil && imp.Path.Value == `"go.temporal.io/sdk/workflow"` {
					return true
				}
			}
		}
	}

	return false
}

// isSpecificNamedType checks if a type is a named type (or alias) with the given package path and type name.
func isSpecificNamedType(t types.Type, pkgPath, typeName string) bool {
	var obj *types.TypeName
	switch typ := t.(type) {
	case *types.Named:
		obj = typ.Obj()
	case *types.Alias:
		obj = typ.Obj()
	case *types.Pointer: // Handle pointers like *workflow.Context if needed, though Context is usually passed by value
		return isSpecificNamedType(typ.Elem(), pkgPath, typeName)
	default:
		return false
	}

	if obj == nil || obj.Pkg() == nil {
		return false // Type or package not found
	}
	return obj.Pkg().Path() == pkgPath && obj.Name() == typeName
}

// isStarDictFunc checks if f is a method that returns a module's functions.
// Keeping this simple for now.
func isStarDictFunc(f *ast.FuncDecl, pass *analysis.Pass) (b bool) {
	return f.Name.Name == "ToStarDict" || f.Name.Name == "Bindings"
}
