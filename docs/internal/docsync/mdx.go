// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package docsync

import (
	"bytes"
	"fmt"
	"regexp"
	"slices"
	"strings"

	"github.com/yuin/goldmark/ast"
	"github.com/yuin/goldmark/parser"
	"github.com/yuin/goldmark/text"
	"golang.org/x/net/html"
)

// htmlTags are the inline HTML tags that remain valid in MDX. Any other tag-shaped text,
// such as a <placeholder> in prose, would parse as an unclosed JSX element.
var htmlTags = map[string]bool{
	"a": true, "b": true, "br": true, "code": true, "details": true, "em": true, "i": true,
	"img": true, "kbd": true, "p": true, "pre": true, "span": true, "strong": true,
	"sub": true, "summary": true, "sup": true,
}

var voidTags = map[string]bool{"br": true, "img": true}

// detailsOpen matches the start of a collapsible section: <details> followed by its
// <summary>. Fern renders these as accordions.
var (
	detailsOpen = regexp.MustCompile(`(?s)\A<details>\s*<summary>(.*?)</summary>`)
	anyTag      = regexp.MustCompile(`</?[A-Za-z][^>]*>`)
)

var tagEscaper = strings.NewReplacer("<", "&lt;", ">", "&gt;", "{", "\\{", "}", "\\}")

var tagName = regexp.MustCompile(`^<(/?)([A-Za-z][A-Za-z0-9-]*)`)

var jsxComment = regexp.MustCompile(`(?s)\{/\*.*?\*/\}`)

type edit struct {
	start, stop int
	text        string
}

func markdownTree(data []byte) ast.Node {
	return parser.NewParser(
		parser.WithBlockParsers(parser.DefaultBlockParsers()...),
		parser.WithInlineParsers(parser.DefaultInlineParsers()...),
		parser.WithParagraphTransformers(parser.DefaultParagraphTransformers()...),
	).Parse(text.NewReader(data))
}

// Code spans come from CommonMark so nested fences and indentation stay literal.
func codeBlockLines(data []byte) []bool {
	var segments []text.Segment
	_ = ast.Walk(markdownTree(data), func(n ast.Node, entering bool) (ast.WalkStatus, error) {
		if !entering {
			return ast.WalkContinue, nil
		}
		switch n.(type) {
		case *ast.CodeBlock, *ast.FencedCodeBlock:
			for i := 0; i < n.Lines().Len(); i++ {
				segments = append(segments, n.Lines().At(i))
			}
			return ast.WalkSkipChildren, nil
		}
		return ast.WalkContinue, nil
	})
	lines := bytes.Split(data, []byte("\n"))
	protected := make([]bool, len(lines))
	offset, segment := 0, 0
	for i, line := range lines {
		end := offset + len(line) + 1
		for segment < len(segments) && segments[segment].Stop <= offset {
			segment++
		}
		protected[i] = segment < len(segments) && segments[segment].Start < end
		offset = end
	}
	return protected
}

// Blank lines expose accordion contents to CommonMark instead of keeping
// fenced examples inside an opaque HTML block.
func componentEdit(data []byte, start, stop int, tag string) edit {
	before, after := data[:start], data[stop:]
	if len(before) > 0 && !bytes.HasSuffix(before, []byte("\n\n")) {
		if bytes.HasSuffix(before, []byte("\n")) {
			tag = "\n" + tag
		} else {
			tag = "\n\n" + tag
		}
	}
	if len(bytes.TrimSpace(after)) > 0 && !bytes.HasPrefix(after, []byte("\n\n")) {
		if bytes.HasPrefix(after, []byte("\n")) {
			tag += "\n"
		} else {
			tag += "\n\n"
		}
	}
	return edit{start, stop, tag}
}

func convertedDetailsClosings(data []byte, tree ast.Node, openings map[int]bool) map[int]bool {
	view := slices.Clone(data)
	hide := func(start, stop int) {
		for i := start; i < stop; i++ {
			if view[i] != '\n' && view[i] != '\r' {
				view[i] = ' '
			}
		}
	}
	_ = ast.Walk(tree, func(n ast.Node, entering bool) (ast.WalkStatus, error) {
		if !entering {
			return ast.WalkContinue, nil
		}
		switch n := n.(type) {
		case *ast.CodeSpan:
			for child := n.FirstChild(); child != nil; child = child.NextSibling() {
				if text, ok := child.(*ast.Text); ok {
					hide(text.Segment.Start, text.Segment.Stop)
				}
			}
			return ast.WalkSkipChildren, nil
		case *ast.CodeBlock, *ast.FencedCodeBlock:
			if fence, ok := n.(*ast.FencedCodeBlock); ok && fence.Info != nil {
				hide(fence.Info.Segment.Start, fence.Info.Segment.Stop)
			}
			for i := 0; i < n.Lines().Len(); i++ {
				segment := n.Lines().At(i)
				hide(segment.Start, segment.Stop)
			}
			return ast.WalkSkipChildren, nil
		}
		return ast.WalkContinue, nil
	})
	for _, span := range jsxComment.FindAllIndex(data, -1) {
		hide(span[0], span[1])
	}
	closings := make(map[int]bool)
	var stack []bool
	tokens := html.NewTokenizer(bytes.NewReader(view))
	for offset := 0; ; {
		kind := tokens.Next()
		start := offset
		offset += len(tokens.Raw())
		if kind == html.ErrorToken {
			return closings
		}
		tag := tokens.Token().Data
		if tag != "details" && tag != "accordion" {
			continue
		}
		switch kind {
		case html.StartTagToken:
			stack = append(stack, tag == "accordion" || openings[start])
		case html.EndTagToken:
			if len(stack) > 0 {
				closings[start] = tag == "details" && stack[len(stack)-1]
				stack = stack[:len(stack)-1]
			}
		}
	}
}

func convertDetails(data []byte) []byte {
	for {
		var edits []edit
		var closingOffsets []int
		openings := make(map[int]bool)
		tree := markdownTree(data)
		comments := jsxComment.FindAllIndex(data, -1)
		convert := func(start, stop int) {
			if len(edits) > 0 && start < edits[len(edits)-1].stop {
				return
			}
			for _, span := range comments {
				if start >= span[0] && start < span[1] {
					return
				}
			}
			block := data[start:stop]
			if match := detailsOpen.FindSubmatchIndex(block); match != nil {
				title := strings.TrimSpace(anyTag.ReplaceAllString(string(block[match[2]:match[3]]), ""))
				title = strings.NewReplacer("&", "&amp;", "\"", "&quot;", "{", "&#123;", "}", "&#125;").Replace(title)
				edits = append(edits, componentEdit(data, start, start+match[1], fmt.Sprintf("<Accordion title=%q>", title)))
				openings[start] = true
			} else if bytes.HasPrefix(block, []byte("</details>")) {
				closingOffsets = append(closingOffsets, start)
			}
		}
		_ = ast.Walk(tree, func(n ast.Node, entering bool) (ast.WalkStatus, error) {
			if !entering {
				return ast.WalkContinue, nil
			}
			switch n := n.(type) {
			case *ast.CodeSpan, *ast.CodeBlock, *ast.FencedCodeBlock:
				return ast.WalkSkipChildren, nil
			case *ast.HTMLBlock:
				if n.Lines().Len() > 0 {
					convert(n.Lines().At(0).Start, n.Lines().At(n.Lines().Len()-1).Stop)
				}
			case *ast.RawHTML:
				for i := 0; i < n.Segments.Len(); i++ {
					convert(n.Segments.At(i).Start, len(data))
				}
			}
			return ast.WalkContinue, nil
		})
		closings := convertedDetailsClosings(data, tree, openings)
		for _, start := range closingOffsets {
			if closings[start] {
				edits = append(edits, componentEdit(data, start, start+len("</details>"), "</Accordion>"))
			}
		}
		if len(edits) == 0 {
			return data
		}
		// An opening tag can hide nested sections and their code in the same
		// HTML block. Reparse after exposing their Markdown boundaries.
		data = applyEdits(data, edits)
	}
}

// MDXSafe makes CommonMark prose valid MDX, which treats braces and angle brackets as
// code. In prose, outside code spans and blocks, it escapes braces and "<", escapes
// inline tags that are not common HTML, and self-closes void elements. It turns
// <details> blocks into Fern accordions. Other block HTML and code are kept exactly.
func MDXSafe(data []byte) []byte {
	data = convertDetails(data)
	comments := jsxComment.FindAllIndex(data, -1)
	tree := markdownTree(data)

	var edits []edit
	escape := func(start, stop int, replacer *strings.Replacer) {
		segment := data[start:stop]
		out := replacer.Replace(string(segment))
		if out != string(segment) {
			edits = append(edits, edit{start, stop, out})
		}
	}
	_ = ast.Walk(tree, func(n ast.Node, entering bool) (ast.WalkStatus, error) {
		if !entering {
			return ast.WalkContinue, nil
		}
		switch n := n.(type) {
		case *ast.CodeSpan:
			return ast.WalkSkipChildren, nil
		case *ast.Text:
			// A backslash already escapes the character after it.
			for i := n.Segment.Start; i < n.Segment.Stop; i++ {
				inComment := false
				for _, span := range comments {
					if i >= span[0] && i < span[1] {
						inComment = true
						break
					}
				}
				if inComment {
					continue
				}
				switch data[i] {
				case '{', '}', '<':
					if i == 0 || data[i-1] != '\\' {
						replacement := "\\" + string(data[i])
						if data[i] == '<' {
							replacement = "&lt;"
						}
						edits = append(edits, edit{i, i + 1, replacement})
					}
				}
			}
		case *ast.RawHTML:
			for i := 0; i < n.Segments.Len(); i++ {
				segment := n.Segments.At(i)
				tag := data[segment.Start:segment.Stop]
				match := tagName.FindSubmatch(tag)
				switch {
				case match == nil || !htmlTags[strings.ToLower(string(match[2]))]:
					escape(segment.Start, segment.Stop, tagEscaper)
				case voidTags[strings.ToLower(string(match[2]))] && len(match[1]) == 0 && bytes.HasSuffix(tag, []byte(">")) && !bytes.HasSuffix(tag, []byte("/>")):
					edits = append(edits, edit{segment.Stop - 1, segment.Stop, " />"})
				}
			}
		}
		return ast.WalkContinue, nil
	})
	return applyEdits(data, edits)
}

func applyEdits(data []byte, edits []edit) []byte {
	slices.SortFunc(edits, func(a, b edit) int { return a.start - b.start })
	var out bytes.Buffer
	previous := 0
	for _, e := range edits {
		out.Write(data[previous:e.start])
		out.WriteString(e.text)
		previous = e.stop
	}
	out.Write(data[previous:])
	return out.Bytes()
}
