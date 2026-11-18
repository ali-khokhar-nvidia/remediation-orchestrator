// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package docsync

import (
	"fmt"
	"strings"
)

// Splice replaces the lines between the BEGIN and END markers of name with the
// fragment, indented to match the BEGIN marker. Both markers must exist.
func Splice(index []byte, name, fragment string) ([]byte, error) {
	begin, end := "# BEGIN generated: "+name, "# END generated: "+name
	lines := strings.Split(string(index), "\n")
	first, last := -1, -1
	for i, line := range lines {
		switch strings.TrimSpace(line) {
		case begin:
			first = i
		case end:
			last = i
		}
	}
	if first < 0 || last < first {
		return nil, fmt.Errorf("missing %q and %q markers", begin, end)
	}
	indent := lines[first][:len(lines[first])-len(strings.TrimLeft(lines[first], " "))]
	var out []string
	out = append(out, lines[:first+1]...)
	for _, line := range strings.Split(strings.TrimRight(fragment, "\n"), "\n") {
		if line == "" {
			out = append(out, "")
			continue
		}
		out = append(out, indent+line)
	}
	out = append(out, lines[last:]...)
	return []byte(strings.Join(out, "\n")), nil
}
