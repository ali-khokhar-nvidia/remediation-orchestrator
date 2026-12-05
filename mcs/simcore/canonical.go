// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package simcore

import (
	"regexp"
	"strconv"
	"strings"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/shellquote"
)

// CanonicalCommand is a command in the form the simulator reads. command.execute
// sends every arg as one quoted word, and a command that uses an arg in the
// middle of its text defines a run function and calls it with the args.
// Classification, routes and renderers match the words, so a call to run has its
// positional parameters filled in, and a simple command has its quoted words
// written the way renderWords writes them.
func CanonicalCommand(command string) string {
	command = expandRunCommand(command)
	if isGroupScript(command) {
		return command
	}
	return canonicalWords(command)
}

// expandRunCommand is the command with a run call's positional parameters
// filled in, or the command as is
func expandRunCommand(command string) string {
	if expanded, ok := expandRunCall(command); ok {
		return expanded
	}
	return command
}

// canonicalWords is a simple command with its quoted words written the way
// renderWords writes them, or the command as is when it is not one
func canonicalWords(command string) string {
	words, err := shellWords(command)
	if err != nil {
		return command
	}
	return renderWords(words)
}

const (
	runOpen = "run() {"
	runCall = "}; run"
)

// expandRunCall fills in the positional parameters of `PREFIX run() { BODY }; run
// ARGS`. A quoted "$n", "${n}" or "${@:n}" becomes the values as words, a bare
// $n or ${n} (inside a double-quoted string) the value as is, and a `shift N`
// line moves past the values the lines before it used. Text in single quotes is
// left alone. It reports false for any other command.
func expandRunCall(command string) (string, bool) {
	open := strings.Index(command, runOpen)
	call := strings.LastIndex(command, runCall)
	if open < 0 || call < open {
		return "", false
	}
	argText := command[call+len(runCall):]
	var values []string
	if argText != "" {
		if !strings.HasPrefix(argText, " ") {
			return "", false
		}
		words, err := shellWords(argText)
		if err != nil {
			return "", false
		}
		for _, word := range words {
			values = append(values, word.cooked)
		}
	}
	body := strings.TrimSpace(command[open+len(runOpen) : call])
	body = strings.TrimSuffix(body, ";")
	expanded, ok := expandPositional(body, values)
	if !ok {
		return "", false
	}
	return command[:open] + expanded, true
}

var (
	quotedRefRE = regexp.MustCompile(`^"\$(?:([1-9])|\{([1-9][0-9]*)\}|\{@:([1-9][0-9]*)\})"`)
	bareRefRE   = regexp.MustCompile(`^\$(?:([1-9])|\{([1-9][0-9]*)\})`)
	shiftRE     = regexp.MustCompile(`^shift ([0-9]+)$`)
)

func expandPositional(body string, values []string) (string, bool) {
	var out strings.Builder
	offset := 0
	value := func(n int) (string, bool) {
		if offset+n-1 >= len(values) {
			return "", false
		}
		return values[offset+n-1], true
	}
	word := func(v string) string {
		// echo takes one quoted string, and a command reads a plain word bare
		if !strings.HasSuffix(out.String(), "echo ") && plainValueRE.MatchString(v) {
			return v
		}
		return shellquote.Quote(v)
	}
	lines := strings.SplitAfter(body, "\n")
	for _, line := range lines {
		if m := shiftRE.FindStringSubmatch(strings.TrimSpace(line)); m != nil {
			n, _ := strconv.Atoi(m[1])
			offset += n
			continue
		}
		inSingle, inDouble := false, false
		for i := 0; i < len(line); i++ {
			c := line[i]
			switch {
			case inSingle:
				if c == '\'' {
					inSingle = false
				}
			case c == '\'' && !inDouble:
				inSingle = true
			case c == '"' && !inDouble:
				if m := quotedRefRE.FindStringSubmatch(line[i:]); m != nil {
					var words []string
					switch {
					case m[3] != "":
						from, _ := strconv.Atoi(m[3])
						if offset+from-1 > len(values) {
							return "", false
						}
						for _, v := range values[offset+from-1:] {
							words = append(words, word(v))
						}
					default:
						n, _ := strconv.Atoi(m[1] + m[2])
						v, ok := value(n)
						if !ok {
							return "", false
						}
						words = append(words, word(v))
					}
					out.WriteString(strings.Join(words, " "))
					i += len(m[0]) - 1
					continue
				}
				inDouble = true
			case c == '"':
				inDouble = false
			case c == '\\' && i+1 < len(line):
				out.WriteByte(c)
				i++
				c = line[i]
			case c == '$':
				if m := bareRefRE.FindStringSubmatch(line[i:]); m != nil {
					n, _ := strconv.Atoi(m[1] + m[2])
					v, ok := value(n)
					if !ok {
						return "", false
					}
					out.WriteString(v)
					i += len(m[0]) - 1
					continue
				}
			}
			out.WriteByte(c)
		}
	}
	return strings.TrimSuffix(out.String(), "\n"), true
}
