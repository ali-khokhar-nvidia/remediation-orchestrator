// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptrt

import (
	"encoding/json"
	"log/slog"
	"strings"
	"testing"

	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

// setupREPLTest is a helper to initialize a REPLSession for testing.
func setupREPLTest(t *testing.T) *REPLSession {
	rt := NewRuntime(slog.Default()) // Use a default logger for tests.
	// make sure modules are loaded
	if err := rt.LoadModules(&Modules{}); err != nil {
		t.Fatal(err)
	}
	repl := NewREPLSession(rt, nil)
	if err := repl.initialize(); err != nil {
		t.Fatalf("failed to initialize REPL session: %v", err)
	}
	return repl
}

func TestREPLSession_PrintInCurrentCommand(t *testing.T) {
	repl := setupREPLTest(t)
	if _, _, err := repl.Execute("saved = print\ndef report():\n    print(42)\n"); err != nil {
		t.Fatal(err)
	}

	for _, code := range []string{"print(42)", "saved(42)", "report()"} {
		value, output, err := repl.Execute(code)
		if err != nil || value != starlark.None || output != "42\n" {
			t.Errorf("%s returned (%v, %q, %v), want (None, %q, nil)", code, value, output, err, "42\n")
		}
	}

	if value, _, err := repl.Execute("saved == print"); err != nil || value != starlark.False {
		t.Errorf("each command should bind a fresh print, got %v, %v", value, err)
	}
}

func TestREPLSession_SavedPrintUsesCurrentPrinter(t *testing.T) {
	repl := setupREPLTest(t)
	if _, _, err := repl.Execute("saved = print"); err != nil {
		t.Fatal(err)
	}

	var line string
	_, _, err := repl.Execute("saved(42)", WithREPLThreadModifiers(func(thread *starlark.Thread) {
		thread.Print = func(_ *starlark.Thread, msg string) { line = msg }
	}))
	if err != nil || line != "42" {
		t.Fatalf("current printer received %q, err = %v", line, err)
	}
}

func TestREPLSession_Execute(t *testing.T) {
	tests := []struct {
		name        string
		code        string
		wantOutput  string
		wantResult  starlark.Value
		expectedErr string
	}{
		{
			name:       "simple expression",
			code:       "1 + 1",
			wantOutput: "2",
			wantResult: starlark.MakeInt(2),
		},
		{
			name:       "print statement",
			code:       "print('hello')",
			wantOutput: "hello\n",
			wantResult: starlark.None,
		},
		{
			name:        "syntax error",
			code:        "1 +",
			expectedErr: "error parsing code",
		},
		{
			name:        "evaluation error",
			code:        "1 / 0",
			expectedErr: "error evaluating code",
		},
		{
			name: "multiple statements",
			code: `
x = 10
y = 20
print(x + y)
`,
			wantOutput: "30\n",
			wantResult: starlark.None, // Last statement is print, so result is None
		},
		{
			name:       "print with kwargs",
			code:       "print(1,2,3,a=4,b=5)",
			wantOutput: "1 2 3 \"a\"=4 \"b\"=5\n",
			wantResult: starlark.None,
		},
		{
			name:       "print no args",
			code:       "print()",
			wantOutput: "\n",
			wantResult: starlark.None,
		},
		{
			name:       "assignment",
			code:       "x = 1",
			wantOutput: "",
			wantResult: starlark.None,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			repl := setupREPLTest(t)
			gotResult, gotOutput, err := repl.Execute(tt.code)

			if tt.expectedErr != "" {
				if err == nil {
					t.Fatalf("expected error containing %q, got nil", tt.expectedErr)
				}
				if !strings.Contains(err.Error(), tt.expectedErr) {
					t.Fatalf("expected error containing %q, got %q", tt.expectedErr, err)
				}
				return // Stop here if we expected an error
			} else if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			if gotOutput != tt.wantOutput {
				t.Errorf("Execute() gotOutput = %q, want %q", gotOutput, tt.wantOutput)
			}

			if tt.wantResult == nil {
				return
			}

			if gotResult == nil {
				return
			}

			if gotResult.String() != tt.wantResult.String() {
				t.Errorf("Execute() gotResult = %v, want %v", gotResult, tt.wantResult)
			}
		})
	}
}

// Only a command can ask for help with a question mark at its end.
func TestREPLSession_Define(t *testing.T) {
	session := setupREPLTest(t)
	if err := session.Define("def probe():\n    return 'helper'  # current?\n"); err != nil {
		t.Fatal(err)
	}
	if _, output, err := session.Execute("probe()"); err != nil || output != "helper" {
		t.Errorf("output = %s, err = %v", output, err)
	}
	// An agent run can hold a command that was refused, so that has to stay.
	if _, _, err := session.Execute("probe()  # current?"); err == nil {
		t.Error("the command ran")
	}
}

func TestREPLSession_GetCompletions(t *testing.T) {
	repl := setupREPLTest(t)

	completions, err := repl.GetCompletions()
	if err != nil {
		t.Fatalf("GetCompletions() failed: %v", err)
	}

	if completions == "" {
		t.Error("GetCompletions() returned empty string")
	}

	// Should be valid JSON
	if !strings.HasPrefix(completions, "[") || !strings.HasSuffix(completions, "]") {
		t.Errorf("GetCompletions() should return JSON array, got: %s", completions[:min(100, len(completions))])
	}
}

func TestREPLSession_GetCompletions_IncludesHelp(t *testing.T) {
	repl := setupREPLTest(t)

	completions, err := repl.GetCompletions()
	if err != nil {
		t.Fatalf("GetCompletions() failed: %v", err)
	}

	if !strings.Contains(completions, `"name": "help"`) {
		t.Error("GetCompletions() should include help function in completions")
	}
}

func TestREPLSession_GetCompletions_OmitsModuleMembers(t *testing.T) {
	repl := setupREPLTest(t)

	completions, err := repl.GetCompletions()
	if err != nil {
		t.Fatalf("GetCompletions() failed: %v", err)
	}

	var docs []StarModuleDoc
	if err = json.Unmarshal([]byte(completions), &docs); err != nil {
		t.Fatalf("GetCompletions() returned invalid JSON: %v", err)
	}

	var moduleName string
	for _, doc := range docs {
		if doc.Name == "" {
			if len(doc.Functions) == 0 {
				t.Error("builtins should keep their functions in the index")
			}
			continue
		}
		if len(doc.Functions) != 0 || len(doc.Types) != 0 || len(doc.Constants) != 0 {
			t.Errorf("module %q should not carry members in the index", doc.Name)
		}
		moduleName = doc.Name
	}
	if moduleName == "" {
		t.Skip("test runtime has no named modules")
	}

	moduleDoc, err := repl.GetModuleCompletions(moduleName, 0)
	if err != nil {
		t.Fatalf("GetModuleCompletions(%q) failed: %v", moduleName, err)
	}
	var doc StarModuleDoc
	if err = json.Unmarshal([]byte(moduleDoc), &doc); err != nil {
		t.Fatalf("GetModuleCompletions() returned invalid JSON: %v", err)
	}
	if doc.Name != moduleName {
		t.Errorf("got module %q, want %q", doc.Name, moduleName)
	}

	if _, err := repl.GetModuleCompletions("no_such_module", 0); err == nil {
		t.Error("GetModuleCompletions() should fail for an unknown module")
	}
}

func TestJSONModuleDocPageGenerator_PagesCoverModule(t *testing.T) {
	repl := setupREPLTest(t)
	if _, err := repl.GetCompletions(); err != nil {
		t.Fatalf("GetCompletions() failed: %v", err)
	}
	modules := repl.rt.StarModules()

	readPage := func(moduleName string, cursor, maxBytes int) StarModuleDocPage {
		t.Helper()
		raw, err := JSONModuleDocPageGenerator(moduleName, cursor, maxBytes)(repl.rt, modules)
		if err != nil {
			t.Fatalf("page for %q at cursor %d failed: %v", moduleName, cursor, err)
		}
		var page StarModuleDocPage
		if err = json.Unmarshal([]byte(raw), &page); err != nil {
			t.Fatalf("invalid page JSON: %v", err)
		}
		return page
	}

	checked := 0
	for name := range modules {
		whole := readPage(name, 0, 1<<30)
		if whole.NextCursor != nil {
			t.Fatalf("module %q: unbounded page should not have a next cursor", name)
		}
		want := len(whole.Constants) + len(whole.Functions) + len(whole.Types)
		if want < 2 {
			continue
		}

		// A one-byte budget forces a single item per page.
		got, cursor := 0, 0
		for pages := 0; ; pages++ {
			if pages > want {
				t.Fatalf("module %q: paging did not terminate", name)
			}
			page := readPage(name, cursor, 1)
			got += len(page.Constants) + len(page.Functions) + len(page.Types)
			if page.NextCursor == nil {
				break
			}
			cursor = *page.NextCursor
		}
		if got != want {
			t.Errorf("module %q: pages returned %d items, want %d", name, got, want)
		}
		checked++
	}
	if checked == 0 {
		t.Skip("test runtime has no module with multiple items")
	}

	if _, err := JSONModuleDocPageGenerator("", 1<<20, 1)(repl.rt, modules); err == nil {
		t.Error("expected an out-of-range cursor to fail")
	}
}

func TestREPLSession_GetSessionVariables_Empty(t *testing.T) {
	repl := setupREPLTest(t)

	variables, err := repl.GetSessionVariables()
	if err != nil {
		t.Fatalf("GetSessionVariables() failed: %v", err)
	}

	if variables != "{}" {
		t.Errorf("GetSessionVariables() should return empty object for new session, got: %s", variables)
	}
}

func TestREPLSession_GetSessionVariables_WithUserVariables(t *testing.T) {
	repl := setupREPLTest(t)

	// Execute some code to create user variables
	_, _, err := repl.Execute("foo = 'bar'")
	if err != nil {
		t.Fatalf("Failed to execute code: %v", err)
	}

	_, _, err = repl.Execute("num = 42")
	if err != nil {
		t.Fatalf("Failed to execute code: %v", err)
	}

	variables, err := repl.GetSessionVariables()
	if err != nil {
		t.Fatalf("GetSessionVariables() failed: %v", err)
	}

	// Should contain our user variables
	if !strings.Contains(variables, "foo") {
		t.Errorf("GetSessionVariables() should contain 'foo', got: %s", variables)
	}

	if !strings.Contains(variables, "num") {
		t.Errorf("GetSessionVariables() should contain 'num', got: %s", variables)
	}

	// Should not contain built-ins like 'print'
	if strings.Contains(variables, "print") {
		t.Errorf("GetSessionVariables() should not contain built-ins like 'print', got: %s", variables)
	}
}

func TestREPLSession_GetSessionVariables_FilterBuiltins(t *testing.T) {
	repl := setupREPLTest(t)

	// Execute code that uses built-ins but doesn't create new ones
	_, _, err := repl.Execute("print('hello')")
	if err != nil {
		t.Fatalf("Failed to execute code: %v", err)
	}

	variables, err := repl.GetSessionVariables()
	if err != nil {
		t.Fatalf("GetSessionVariables() failed: %v", err)
	}

	// Should still be empty since we didn't create user variables
	if variables != "{}" {
		t.Errorf("GetSessionVariables() should return empty object when only using built-ins, got: %s", variables)
	}
}
