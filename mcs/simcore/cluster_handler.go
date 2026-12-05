// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package simcore

import (
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/dsx-ai-factory/remediation-orchestrator/mcs"
)

// ControlNode is the target the Slurm control node's commands arrive under.
const ControlNode = mcs.ControlNodeName

// ClusterCommandHandler resolves bridge commands against an MCS cluster.
type ClusterCommandHandler struct {
	cluster *mcs.ClusterState
}

// RendererSelector limits snapshot copying to the renderer needed by an executed
// primitive. The command retains its original quoting. A nil renderer uses the
// normal Go path without a snapshot; nil node IDs include all nodes, while an
// empty slice includes only the command node through RenderContext.Node.
type RendererSelector func(command string) (mcs.RendererFunc, []string)

// NewClusterCommandHandler returns a handler that runs commands on cluster.
func NewClusterCommandHandler(cluster *mcs.ClusterState) *ClusterCommandHandler {
	return &ClusterCommandHandler{cluster: cluster}
}

// HandleCommand runs command on the node whose ID or serial is nodeID. The
// bridge's default targets and the Slurm control node run on the first node as
// control commands. A script of grouped steps runs step by step through the same
// path; see runScript
func (h *ClusterCommandHandler) HandleCommand(nodeID, command string) *CommandResult {
	return h.HandleCommandWithRendererSelector(nodeID, command, nil)
}

// HandleCommandWithRendererSelector chooses a snapshot scope before each
// primitive's effects so unrelated commands cannot expand its snapshot. Custom
// renderers see completed effects; declining one never repeats them. Grouped
// scripts preserve shell control flow and select only primitives they execute.
func (h *ClusterCommandHandler) HandleCommandWithRendererSelector(nodeID, command string, selector RendererSelector) *CommandResult {
	if script := splitCall(command); isGroupScript(script.text) {
		return h.runScript(nodeID, script, selector)
	}
	var renderer mcs.RendererFunc
	var snapshotNodeIDs []string
	if selector != nil {
		renderer, snapshotNodeIDs = selector(command)
	}
	canonical := CanonicalCommand(command)
	if renderer != nil && canonical != command {
		selected := renderer
		renderer = func(ctx mcs.RenderContext) (mcs.CommandResponse, bool, error) {
			// Routes are selected on the SSH text as sent; keep that text for
			// callbacks while normal renderers read the canonical command.
			ctx.Event.Command = command
			return selected(ctx)
		}
	}
	return h.handleSingleWithRenderer(nodeID, canonical, renderer, snapshotNodeIDs...)
}

func (h *ClusterCommandHandler) handleSingleWithRenderer(nodeID, command string, renderer mcs.RendererFunc, snapshotNodeIDs ...string) *CommandResult {
	control := isDefaultBridgeNode(nodeID)
	if control {
		if fallbackNodeID, ok := h.cluster.FirstNodeID(); ok {
			nodeID = fallbackNodeID
		}
	} else if resolvedNodeID, ok := h.cluster.ResolveNodeID(nodeID); ok {
		nodeID = resolvedNodeID
	}
	event := mcs.ClassifySSHCommand(nodeID, command)
	event.Control = control
	response, err := h.cluster.ResolveEventWithRenderer(event, renderer, snapshotNodeIDs...)
	if err != nil {
		return &CommandResult{Stderr: err.Error() + "\n", ExitCode: 1}
	}
	return &CommandResult{
		Stdout:   response.Stdout,
		Stderr:   response.Stderr,
		ExitCode: response.ExitCode,
	}
}

func isDefaultBridgeNode(nodeID string) bool {
	return nodeID == "" || nodeID == defaultTargetNode || nodeID == unknownTargetNode || nodeID == ControlNode
}

// The script executor runs exactly the grammar a composed set of scontrol updates
// uses, because classifying a whole script as one event would apply only its first
// step:
//
//	CMD >/dev/null || { A; exit N; } a gate before the first group; `exit N` ends the script
//	(                          a group; its `exit N` ends only the group
//	  CMD || { A; B; exit N; } run the braces when CMD fails
//	  CMD || echo "..."
//	)
//	echo "group ... exit=$?"   $? is the last group's exit
//	shift N                    drops the first N args
//
// A script sent with args reads them as positional parameters: "$n", "${n}" and
// "${@:n}" as words, and $n or ${n} inside an echo's double quotes. Each value is
// put into its word as is, so a value is never read as part of the script.
//
// Every other command goes through the single-command path. Anything outside the
// grammar fails closed instead of being classified as something it is not.

type nodeKind int

const (
	cmdNode nodeKind = iota
	echoNode
	exitNode
	groupNode
	shiftNode
)

type scriptNode struct {
	kind nodeKind
	// text is the command, or the echo text before $? and parameters are
	// substituted
	text string
	// words are the command's words before parameters are read
	words []lexWord
	// code is the exit code, or the shift count
	code int
	// literal is an echo whose text keeps $? as written
	literal bool
	body    []scriptNode
	// orElse runs when a command exits non-zero
	orElse []scriptNode
	// quiet is a command whose stdout goes to /dev/null
	quiet bool
}

// isGroupScript is true for a multi-line command that opens a group; any other
// command keeps the single-command path
func isGroupScript(command string) bool {
	lines := strings.Split(strings.TrimSpace(command), "\n")
	return len(lines) > 1 && slices.ContainsFunc(lines, func(line string) bool { return strings.TrimSpace(line) == "(" })
}

func (h *ClusterCommandHandler) runScript(nodeID string, script call, selector RendererSelector) *CommandResult {
	nodes, err := parseScript(script.text)
	if err != nil {
		return &CommandResult{Stderr: "mcs: unsupported script: " + err.Error() + "\n", ExitCode: 2}
	}
	run := &scriptRun{handler: h, nodeID: nodeID, selector: selector, args: script.args}
	for _, node := range nodes {
		if run.run(node) {
			break
		}
	}
	if run.failure != "" {
		return &CommandResult{Stdout: run.stdout.String(), Stderr: run.stderr.String() + "mcs: unsupported script: " + run.failure + "\n", ExitCode: 2}
	}
	return &CommandResult{Stdout: run.stdout.String(), Stderr: run.stderr.String(), ExitCode: run.status}
}

func parseScript(script string) ([]scriptNode, error) {
	var top []scriptNode
	var open []*scriptNode
	add := func(node scriptNode) {
		if len(open) == 0 {
			top = append(top, node)
			return
		}
		group := open[len(open)-1]
		group.body = append(group.body, node)
	}
	// a group is built in place and appended once it closes
	for _, raw := range strings.Split(script, "\n") {
		line := strings.TrimSpace(raw)
		switch line {
		case "":
			continue
		case "(":
			open = append(open, &scriptNode{kind: groupNode})
			continue
		case ")":
			if len(open) == 0 {
				return nil, fmt.Errorf("`)` closes no group")
			}
			group := open[len(open)-1]
			open = open[:len(open)-1]
			add(*group)
			continue
		}
		node, err := parseStatement(line)
		if err != nil {
			return nil, fmt.Errorf("%q: %w", line, err)
		}
		add(node)
	}
	if len(open) > 0 {
		return nil, fmt.Errorf("a group is never closed")
	}
	return top, nil
}

var exitRE = regexp.MustCompile(`^exit ([0-9]+)$`)

// parseStatement is one `CMD`, `echo "..."`, `exit N`, `shift N`, or `CMD || echo "..."`
// or `CMD || { ...; }`
func parseStatement(s string) (scriptNode, error) {
	parts, err := splitTopLevel(s, "||")
	if err != nil {
		return scriptNode{}, err
	}
	switch len(parts) {
	case 1:
		return parseSimple(parts[0])
	case 2:
		left, err := parseSimple(parts[0])
		if err != nil {
			return scriptNode{}, err
		}
		if left.kind != cmdNode {
			return scriptNode{}, fmt.Errorf("`||` follows a command only")
		}
		right := strings.TrimSpace(parts[1])
		if strings.HasPrefix(right, "{") {
			left.orElse, err = parseBraces(right)
			return left, err
		}
		echo, err := parseSimple(right)
		if err != nil {
			return scriptNode{}, err
		}
		if echo.kind != echoNode {
			return scriptNode{}, fmt.Errorf("`||` is followed by braces or echo only")
		}
		left.orElse = []scriptNode{echo}
		return left, nil
	default:
		return scriptNode{}, fmt.Errorf("more than one `||` outside braces")
	}
}

func parseBraces(s string) ([]scriptNode, error) {
	if !strings.HasPrefix(s, "{ ") || !strings.HasSuffix(s, " }") {
		return nil, fmt.Errorf("braces are written `{ A; B; }`")
	}
	items, err := splitTopLevel(s[2:len(s)-2], ";")
	if err != nil {
		return nil, err
	}
	var body []scriptNode
	for _, item := range items {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		node, err := parseStatement(item)
		if err != nil {
			return nil, err
		}
		body = append(body, node)
	}
	return body, nil
}

func parseSimple(s string) (scriptNode, error) {
	s = strings.TrimSpace(s)
	if m := exitRE.FindStringSubmatch(s); m != nil {
		code, _ := strconv.Atoi(m[1])
		return scriptNode{kind: exitNode, code: code}, nil
	}
	if m := shiftRE.FindStringSubmatch(s); m != nil {
		count, err := strconv.Atoi(m[1])
		if err != nil {
			return scriptNode{}, fmt.Errorf("shift count %s is out of range", m[1])
		}
		return scriptNode{kind: shiftNode, code: count}, nil
	}
	if rest, ok := strings.CutPrefix(s, "echo "); ok {
		arg := strings.TrimSpace(rest)
		text, err := echoText(arg)
		return scriptNode{kind: echoNode, text: text, literal: strings.HasPrefix(arg, "'")}, err
	}
	if s == "" {
		return scriptNode{}, fmt.Errorf("empty command")
	}
	command, quiet := strings.CutSuffix(s, " >/dev/null")
	words, err := lexWords(command)
	if err != nil {
		return scriptNode{}, err
	}
	return scriptNode{kind: cmdNode, text: command, words: words, quiet: quiet}, nil
}

// echoText is the text of one quoted word; only $? and parameters are expanded
func echoText(arg string) (string, error) {
	if len(arg) < 2 || arg[0] != arg[len(arg)-1] || (arg[0] != '"' && arg[0] != '\'') {
		return "", fmt.Errorf("echo takes one quoted string")
	}
	inner := arg[1 : len(arg)-1]
	if strings.ContainsRune(inner, rune(arg[0])) {
		return "", fmt.Errorf("echo takes one quoted string")
	}
	if arg[0] == '"' {
		for i := 0; i < len(inner); i++ {
			switch inner[i] {
			case '\\', '`':
				return "", fmt.Errorf("echo text has an escape or backtick")
			case '$':
				if strings.HasPrefix(inner[i:], "$?") {
					i++
					continue
				}
				length, _, rest, ok := paramRef(inner[i:])
				if !ok || rest {
					return "", fmt.Errorf("echo text expands something other than $? and $n")
				}
				i += length - 1
			}
		}
		return inner, nil
	}
	return inner, nil
}

type scriptRun struct {
	handler  *ClusterCommandHandler
	nodeID   string
	selector RendererSelector
	stdout   strings.Builder
	stderr   strings.Builder
	status   int
	failure  string
	// args are the positional parameters left after the shifts so far
	args []string
}

// run reports whether an `exit` ended the enclosing group or script
func (r *scriptRun) run(node scriptNode) bool {
	if r.failure != "" {
		return true
	}
	switch node.kind {
	case groupNode:
		// a group is a subshell, so its shifts end with it
		args := r.args
		for _, inner := range node.body {
			if r.run(inner) {
				break
			}
		}
		r.args = args
		return r.failure != ""
	case shiftNode:
		if node.code > len(r.args) {
			r.failure = fmt.Sprintf("shift %d is past the %d args", node.code, len(r.args))
			return true
		}
		r.args = r.args[node.code:]
		r.status = 0
		return false
	case exitNode:
		r.status = node.code
		return true
	case echoNode:
		text := node.text
		if !node.literal {
			var err error
			if text, err = r.echoed(text); err != nil {
				r.failure = err.Error()
				return true
			}
		}
		r.stdout.WriteString(text + "\n")
		r.status = 0
		return false
	}
	words, err := resolveWords(node.words, r.args)
	if err != nil {
		r.failure = err.Error()
		return true
	}
	// the command as the script's canonical form shows it, which routes match
	shown, ok := showArgs(node.text, r.args)
	if !ok {
		r.failure = fmt.Sprintf("%q reads an arg past the %d args", node.text, len(r.args))
		return true
	}
	var renderer mcs.RendererFunc
	var snapshotNodeIDs []string
	if r.selector != nil {
		renderer, snapshotNodeIDs = r.selector(shown)
	}
	if renderer != nil {
		selected := renderer
		renderer = func(ctx mcs.RenderContext) (mcs.CommandResponse, bool, error) {
			// Route matching uses the command as the script shows it. Preserve
			// that spelling for callbacks while normal renderers keep the
			// canonical command.
			ctx.Event.Command = shown
			return selected(ctx)
		}
	}
	result := r.handler.handleSingleWithRenderer(r.nodeID, renderWords(words), renderer, snapshotNodeIDs...)
	if !node.quiet {
		r.stdout.WriteString(result.Stdout)
	}
	r.stderr.WriteString(result.Stderr)
	r.status = result.ExitCode
	if r.status == 0 {
		return false
	}
	for _, inner := range node.orElse {
		if r.run(inner) {
			return true
		}
	}
	return false
}

// echoed is double-quoted echo text with $? and each parameter read in one pass,
// so a value is written as is
func (r *scriptRun) echoed(text string) (string, error) {
	var out strings.Builder
	for i := 0; i < len(text); i++ {
		switch {
		case text[i] != '$':
			out.WriteByte(text[i])
		case strings.HasPrefix(text[i:], "$?"):
			out.WriteString(strconv.Itoa(r.status))
			i++
		default:
			// echoText let through only $? and $n or ${n}
			length, n, _, _ := paramRef(text[i:])
			if n > len(r.args) {
				return "", fmt.Errorf("$%d is past the %d args", n, len(r.args))
			}
			out.WriteString(r.args[n-1])
			i += length - 1
		}
	}
	return out.String(), nil
}

type shellWord struct {
	raw    string
	cooked string
	quoted bool
}

// a wordPart is literal text, or a positional parameter the word reads
type wordPart struct {
	text string
	// param is the parameter number, 0 for literal text
	param int
	// rest is ${@:param}: that parameter and every one after it, each its own word
	rest bool
}

// a lexWord is one word of fixed text, before its parameters are read
type lexWord struct {
	raw    string
	parts  []wordPart
	quoted bool
}

// lexWords splits a command into words the way a shell would, and refuses what
// the grammar does not use: pipes, redirects, backgrounding and any expansion but
// the literal $(...) that locates scontrol and, inside double quotes, the
// positional parameters $n, ${n} and a whole-word "${@:n}"
func lexWords(s string) ([]lexWord, error) {
	var words []lexWord
	var raw, literal strings.Builder
	var parts []wordPart
	quoted, inWord := false, false
	endLiteral := func() {
		if literal.Len() > 0 {
			parts = append(parts, wordPart{text: literal.String()})
			literal.Reset()
		}
	}
	flush := func() error {
		if inWord {
			endLiteral()
			if len(parts) == 0 {
				parts = []wordPart{{}}
			}
			for _, part := range parts {
				if part.rest && len(parts) > 1 {
					return fmt.Errorf("\"${@:%d}\" is not a word of its own", part.param)
				}
			}
			words = append(words, lexWord{raw: raw.String(), parts: parts, quoted: quoted})
		}
		raw.Reset()
		literal.Reset()
		parts = nil
		quoted, inWord = false, false
		return nil
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c == ' ' || c == '\t':
			if err := flush(); err != nil {
				return nil, err
			}
		case c == '\'':
			end := strings.IndexByte(s[i+1:], '\'')
			if end < 0 {
				return nil, fmt.Errorf("unterminated single quote")
			}
			raw.WriteString(s[i : i+end+2])
			literal.WriteString(s[i+1 : i+1+end])
			quoted, inWord = true, true
			i += end + 1
		case c == '"':
			j := i + 1
			for ; j < len(s) && s[j] != '"'; j++ {
				switch s[j] {
				case '\\':
					j++
					if j < len(s) {
						literal.WriteByte(s[j])
					}
				case '$':
					length, param, rest, ok := paramRef(s[j:])
					if !ok {
						return nil, fmt.Errorf("expansion inside double quotes")
					}
					endLiteral()
					parts = append(parts, wordPart{param: param, rest: rest})
					j += length - 1
				case '`':
					return nil, fmt.Errorf("expansion inside double quotes")
				default:
					literal.WriteByte(s[j])
				}
			}
			if j >= len(s) {
				return nil, fmt.Errorf("unterminated double quote")
			}
			raw.WriteString(s[i : j+1])
			quoted, inWord = true, true
			i = j
		case c == '\\':
			if i+1 >= len(s) {
				return nil, fmt.Errorf("trailing backslash")
			}
			i++
			raw.WriteString(s[i-1 : i+1])
			literal.WriteByte(s[i])
			quoted, inWord = true, true
		case c == '$' && strings.HasPrefix(s[i:], "$(which scontrol)"):
			const sub = "$(which scontrol)"
			raw.WriteString(sub)
			literal.WriteString(sub)
			inWord = true
			i += len(sub) - 1
		case strings.IndexByte("|&;<>`$(){}", c) >= 0:
			return nil, fmt.Errorf("unsupported shell syntax %q", string(c))
		default:
			raw.WriteByte(c)
			literal.WriteByte(c)
			inWord = true
		}
	}
	if err := flush(); err != nil {
		return nil, err
	}
	if len(words) == 0 {
		return nil, fmt.Errorf("empty command")
	}
	return words, nil
}

var plainValueRE = regexp.MustCompile(`^[A-Za-z0-9_.,:/@%+\[\]-]+$`)

var valueEscaper = strings.NewReplacer(`\`, `\\`, `"`, `\"`, `$`, `\$`, "`", "\\`")

// renderWords is the command in the form the single-command path reads: a quoted
// value becomes bare when plain and double-quoted otherwise, which is what the
// workflow's own scontrol commands look like
func renderWords(words []shellWord) string {
	out := make([]string, len(words))
	for i, word := range words {
		if !word.quoted {
			out[i] = word.raw
			continue
		}
		key, value, hasKey := strings.Cut(word.cooked, "=")
		if !hasKey {
			key, value = "", word.cooked
		} else {
			key += "="
		}
		if !plainValueRE.MatchString(value) {
			value = `"` + valueEscaper.Replace(value) + `"`
		}
		out[i] = key + value
	}
	return strings.Join(out, " ")
}

// splitTopLevel splits s on sep outside quotes, outside $(...) and outside braces
func splitTopLevel(s, sep string) ([]string, error) {
	var parts []string
	start, parens, braces := 0, 0, 0
	for i := 0; i < len(s); i++ {
		switch c := s[i]; {
		case c == '\'':
			end := strings.IndexByte(s[i+1:], '\'')
			if end < 0 {
				return nil, fmt.Errorf("unterminated single quote")
			}
			i += end + 1
		case c == '"':
			j := i + 1
			for ; j < len(s) && s[j] != '"'; j++ {
				if s[j] == '\\' {
					j++
				}
			}
			if j >= len(s) {
				return nil, fmt.Errorf("unterminated double quote")
			}
			i = j
		case c == '\\':
			i++
		case c == '$' && i+1 < len(s) && s[i+1] == '(':
			parens++
			i++
		case c == ')' && parens > 0:
			parens--
		case c == '{' && parens == 0 && (i == 0 || s[i-1] == ' '):
			braces++
		case c == '}' && parens == 0 && braces > 0 && (i == len(s)-1 || s[i+1] == ' ' || s[i+1] == ';'):
			braces--
		case parens == 0 && braces == 0 && strings.HasPrefix(s[i:], sep):
			parts = append(parts, s[start:i])
			start = i + len(sep)
			i += len(sep) - 1
		}
	}
	if parens != 0 || braces != 0 {
		return nil, fmt.Errorf("unbalanced $( or braces")
	}
	return append(parts, s[start:]), nil
}
