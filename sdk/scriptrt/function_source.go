// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptrt

import (
	"fmt"
	"strings"

	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/syntax"
)

// Starlark reads each of these as one line end.
var lineEnds = strings.NewReplacer("\r\n", "\n", "\r", "\n")

type linePlace struct{ line, col int32 }

// FunctionSources returns the lines of each function. A script or a REPL command must define the
// functions at its top level. Each file is parsed once.
func FunctionSources(fns []*starlark.Function) ([]string, error) {
	files := make(map[string]map[linePlace]string) // by the text of the file
	sources := make([]string, len(fns))
	for i, fn := range fns {
		text, start := fn.FileSource(), fn.Position()
		if files[text] == nil {
			var err error
			if files[text], err = topLevelFunctions(start.Filename(), text); err != nil {
				return nil, err
			}
		}
		var ok bool
		if sources[i], ok = files[text][linePlace{start.Line, start.Col}]; !ok {
			return nil, fmt.Errorf("%s is not a top-level function of %s", fn.Name(), start.Filename())
		}
	}
	return sources, nil
}

// topLevelFunctions returns the lines of each function that a file defines at its top level.
func topLevelFunctions(filename, text string) (map[linePlace]string, error) {
	file, err := fileOptions.Parse(filename, text, 0)
	if err != nil {
		return nil, err
	}
	lines := strings.Split(lineEnds.Replace(text), "\n")
	sources := make(map[linePlace]string)
	for _, stmt := range file.Stmts {
		if def, ok := stmt.(*syntax.DefStmt); ok {
			_, end := def.Span()
			source := strings.Join(lines[def.Def.Line-1:end.Line], "\n")
			// Spaces can stand before the def when it continues the line above.
			sources[linePlace{def.Def.Line, def.Def.Col}] = strings.TrimLeft(source, " \t")
		}
	}
	return sources, nil
}
