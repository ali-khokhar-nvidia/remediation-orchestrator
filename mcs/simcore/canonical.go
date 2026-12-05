// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package simcore

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
)

// A command reaches the node as fixed text plus args sent as quoted words, in one
// of three shapes: `CMD 'a' 'b'`, where the args are words of the command; `PREFIX
// run() { BODY }; run 'a' 'b'`; or a script whose first line is `set -- 'a' 'b'`.
// The simulator reads the args as values and only the fixed text as shell, then
// puts each value into the word that references it, so a value is never read as
// shell.

// CanonicalCommand is a command in the form the simulator reads: a simple
// command as its words with each value written in (renderWords), and any other
// command as its fixed text with each value shown where it is referenced, for
// classification and routes to match. A command that references a value it was
// not sent comes back as sent.
func CanonicalCommand(command string) string {
	call := splitCall(command)
	if !isGroupScript(call.text) {
		if words, err := lexWords(call.text); err == nil {
			resolved, err := resolveWords(words, call.args)
			if err != nil {
				return command
			}
			return renderWords(resolved)
		}
	}
	shown, ok := showArgs(call.text, call.args)
	if !ok {
		return command
	}
	return shown
}

// call is a command split into its fixed text and the values sent with it
type call struct {
	text string
	// args are "$1" onward
	args []string
}

const (
	runOpen = "run() {"
	runCall = "}; run"
	setArgs = "set -- "
)

// splitCall separates the args a run call or a set line carries from the fixed
// text. The fixed text is read with its quotes up to the end of the run body or
// the set line, so a value cannot end it early.
func splitCall(command string) call {
	if rest, ok := strings.CutPrefix(command, setArgs); ok {
		end := unquotedIndex(rest, "\n")
		if end < 0 {
			return call{text: command}
		}
		args, ok := argValues(rest[:end])
		if !ok {
			return call{text: command}
		}
		return call{text: rest[end+1:], args: args}
	}
	open := unquotedIndex(command, runOpen)
	if open < 0 {
		return call{text: command}
	}
	bodyStart := open + len(runOpen)
	for from := bodyStart; ; {
		end := unquotedIndex(command[from:], runCall)
		if end < 0 {
			return call{text: command}
		}
		end += from
		argText := command[end+len(runCall):]
		if argText != "" && argText[0] != ' ' {
			from = end + len(runCall)
			continue
		}
		args, ok := argValues(argText)
		if !ok {
			return call{text: command}
		}
		body := strings.TrimSuffix(strings.TrimSpace(command[bodyStart:end]), ";")
		return call{text: command[:open] + body, args: args}
	}
}

// argValues are the values of a list of quoted words; a list with no words, as
// `run ` sends with no args, has none
func argValues(argText string) ([]string, bool) {
	argText = strings.TrimSpace(argText)
	if argText == "" {
		return nil, true
	}
	words, err := lexWords(argText)
	if err != nil {
		return nil, false
	}
	values := make([]string, 0, len(words))
	for _, word := range words {
		var value strings.Builder
		for _, part := range word.parts {
			if part.param != 0 {
				return nil, false
			}
			value.WriteString(part.text)
		}
		values = append(values, value.String())
	}
	return values, true
}

// unquotedIndex is the index of the first sep in s outside quotes and escapes,
// or -1
func unquotedIndex(s, sep string) int {
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '\'':
			end := strings.IndexByte(s[i+1:], '\'')
			if end < 0 {
				return -1
			}
			i += end + 1
			continue
		case '"':
			j := i + 1
			for ; j < len(s) && s[j] != '"'; j++ {
				if s[j] == '\\' {
					j++
				}
			}
			if j >= len(s) {
				return -1
			}
			i = j
			continue
		case '\\':
			i++
			continue
		}
		if strings.HasPrefix(s[i:], sep) {
			return i
		}
	}
	return -1
}

// paramRE is a positional parameter reference: $n, ${n} or ${@:n}
var paramRE = regexp.MustCompile(`^\$(?:([1-9])|\{([1-9][0-9]*)\}|\{@:([1-9][0-9]*)\})`)

// paramRef reads the reference at the start of s: its length, its parameter
// number, and whether it is ${@:n}
func paramRef(s string) (length, param int, rest, ok bool) {
	m := paramRE.FindStringSubmatch(s)
	if m == nil {
		return 0, 0, false, false
	}
	n, err := strconv.Atoi(m[1] + m[2] + m[3])
	if err != nil {
		return 0, 0, false, false
	}
	return len(m[0]), n, m[3] != "", true
}

var shiftRE = regexp.MustCompile(`^shift ([0-9]+)$`)

// showArgs is text with each value written where a double-quoted reference reads
// it: a string that is only "$n" or "${@:n}" becomes the values as words, written
// the way renderWords writes them, and a reference inside a longer string the
// value escaped for double quotes. A top-level `shift N` line moves past N values
// and is left out. The result is matched, never read as shell. It reports false
// when a reference or a shift goes past the values.
func showArgs(text string, args []string) (string, bool) {
	var out strings.Builder
	offset := 0
	value := func(n int) (string, bool) {
		if n > len(args)-offset {
			return "", false
		}
		return args[offset+n-1], true
	}
	for _, line := range strings.SplitAfter(text, "\n") {
		if m := shiftRE.FindStringSubmatch(strings.TrimSpace(line)); m != nil {
			n, err := strconv.Atoi(m[1])
			if err != nil || n > len(args)-offset {
				return "", false
			}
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
				if length, n, rest, ok := paramRef(line[i+1:]); ok && i+1+length < len(line) && line[i+1+length] == '"' {
					var words []string
					if rest {
						if n > len(args)-offset+1 {
							return "", false
						}
						for _, v := range args[offset+n-1:] {
							words = append(words, wordText(v))
						}
					} else {
						v, ok := value(n)
						if !ok {
							return "", false
						}
						words = append(words, wordText(v))
					}
					out.WriteString(strings.Join(words, " "))
					i += length + 1
					continue
				}
				inDouble = true
			case c == '"':
				inDouble = false
			case c == '\\' && i+1 < len(line):
				out.WriteByte(c)
				i++
				c = line[i]
			case c == '$' && inDouble:
				if length, n, rest, ok := paramRef(line[i:]); ok && !rest {
					v, ok := value(n)
					if !ok {
						return "", false
					}
					out.WriteString(valueEscaper.Replace(v))
					i += length - 1
					continue
				}
			}
			out.WriteByte(c)
		}
	}
	return strings.TrimSuffix(out.String(), "\n"), true
}

// wordText is a value written as one word: bare when plain, else double-quoted
func wordText(v string) string {
	if plainValueRE.MatchString(v) {
		return v
	}
	return `"` + valueEscaper.Replace(v) + `"`
}

// resolveWords is words with each parameter read from args, "$1" being args[0];
// a value goes into its word as is
func resolveWords(words []lexWord, args []string) ([]shellWord, error) {
	var out []shellWord
	for _, word := range words {
		if part := word.parts[0]; part.rest {
			if part.param > len(args)+1 {
				return nil, fmt.Errorf("${@:%d} is past the %d args", part.param, len(args))
			}
			for _, v := range args[part.param-1:] {
				out = append(out, shellWord{cooked: v, quoted: true})
			}
			continue
		}
		var cooked strings.Builder
		for _, part := range word.parts {
			if part.param == 0 {
				cooked.WriteString(part.text)
				continue
			}
			if part.param > len(args) {
				return nil, fmt.Errorf("$%d is past the %d args", part.param, len(args))
			}
			cooked.WriteString(args[part.param-1])
		}
		out = append(out, shellWord{raw: word.raw, cooked: cooked.String(), quoted: word.quoted})
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("empty command")
	}
	return out, nil
}
