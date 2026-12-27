// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptrt

import (
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/md"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/wfutil"
)

type DocGenerator func(rt *Runtime, modules map[string]*StarModule) (string, error)

// buildTypeRewriter returns a function that rewrites generic module type prefixes
// to instance-specific prefixes. For example, if modulePrefix is "jirasm_laz" and
// the types map contains "jirasm_laz.Request" backed by a generic "jirasm.Request",
// the returned function rewrites "jirasm.Request" to "jirasm_laz.Request" in any
// type string. Returns a no-op for modules where the prefix already matches.
func buildTypeRewriter(rt *Runtime, modulePrefix string, types map[string]StarType) func(string) string {
	var oldNew []string

	for instanceType, star := range types {
		genericType, err := star.typeName(rt)
		if err != nil {
			continue
		}

		if !strings.Contains(instanceType, ".") || !strings.Contains(genericType, ".") {
			continue
		}

		genericPrefix := strings.Split(genericType, ".")[0]
		if genericPrefix != modulePrefix {
			oldNew = append(oldNew, genericPrefix+".", modulePrefix+".")
		}
	}

	if len(oldNew) > 0 {
		return strings.NewReplacer(oldNew...).Replace
	}

	return func(s string) string { return s }
}

func GenerateModuleDocs(rt *Runtime, gen DocGenerator) (string, error) {
	return gen(rt, rt.StarModules())
}

func MarkdownDocGenerator() DocGenerator {
	md := &markdownDocGenerator{}
	return md.Generate
}

// NavHTMLGenerator generates navigation HTML directly from the module structure
func NavHTMLGenerator() DocGenerator {
	return func(rt *Runtime, modules map[string]*StarModule) (string, error) {
		sb := strings.Builder{}
		sb.WriteString(`<ul nve-text="list nav">`)

		for _, module := range wfutil.Iterate(modules) {
			if len(module.Functions)+len(module.Constants)+len(module.Types) == 0 && module.Doc == "" {
				continue
			}

			moduleName := module.Name
			modulePrefix := module.Name
			if moduleName == "" {
				moduleName = "Built-ins"
				modulePrefix = "builtins"
			}
			moduleID := md.ToAnchorID(moduleName + " Module")
			if moduleName == "Built-ins" {
				moduleID = "built-ins"
			}

			fmt.Fprintf(&sb, `<li><a nve-text="link" href="#%s">%s</a></li>`, moduleID, moduleName)

			// Add sub-items for functions, constants, types
			hasSubItems := len(module.Functions) > 0 || len(module.Constants) > 0 || len(module.Types) > 0
			if hasSubItems {
				sb.WriteString(`<li><ul>`)

				// Functions section with nested function names
				if len(module.Functions) > 0 {
					functionsID := md.ToAnchorID(modulePrefix + " Functions")
					fmt.Fprintf(&sb, `<li><a nve-text="link" href="#%s">Functions</a></li>`, functionsID)
					sb.WriteString(`<li><ul>`)
					for name := range wfutil.Iterate(module.Functions) {
						fnID := md.ToAnchorID(modulePrefix + "." + name)
						fmt.Fprintf(&sb, `<li><a nve-text="link" href="#%s">%s</a></li>`, fnID, name)
					}
					sb.WriteString(`</ul></li>`)
				}

				// Constants section with nested constant names
				if len(module.Constants) > 0 {
					constantsID := md.ToAnchorID(modulePrefix + " Constants")
					fmt.Fprintf(&sb, `<li><a nve-text="link" href="#%s">Constants</a></li>`, constantsID)
					sb.WriteString(`<li><ul>`)
					for name := range wfutil.Iterate(module.Constants) {
						// Constants are list items, not headings, so they don't have anchors
						fmt.Fprintf(&sb, `<li>%s</li>`, name)
					}
					sb.WriteString(`</ul></li>`)
				}

				// Types section with nested type names
				if len(module.Types) > 0 {
					typesID := md.ToAnchorID(modulePrefix + " Types")
					fmt.Fprintf(&sb, `<li><a nve-text="link" href="#%s">Types</a></li>`, typesID)
					sb.WriteString(`<li><ul>`)
					for name := range wfutil.Iterate(module.Types) {
						// Type names may already include module prefix, strip it for display and ID
						typeName := name
						if strings.HasPrefix(name, modulePrefix+".") {
							typeName = strings.TrimPrefix(name, modulePrefix+".")
						}
						typeID := md.ToAnchorID(modulePrefix + "." + typeName)
						fmt.Fprintf(&sb, `<li><a nve-text="link" href="#%s">%s</a></li>`, typeID, typeName)
					}
					sb.WriteString(`</ul></li>`)
				}

				sb.WriteString(`</ul></li>`)
			}
		}

		sb.WriteString(`</ul>`)
		return sb.String(), nil
	}
}

type markdownDocGenerator struct{}

func (g *markdownDocGenerator) Generate(rt *Runtime, modules map[string]*StarModule) (string, error) {
	sb := strings.Builder{}

	for name, module := range wfutil.Iterate(modules) {
		if len(module.Functions)+len(module.Constants)+len(module.Types) == 0 && module.Doc == "" {
			continue
		}

		moduleDoc, err := g.generateModuleDoc(rt, module)
		if err != nil {
			return "", fmt.Errorf("couldn't generate module doc for %s: %w", name, err)
		}

		sb.WriteString(moduleDoc)
	}

	return sb.String(), nil
}

func (g *markdownDocGenerator) generateModuleDoc(rt *Runtime, m *StarModule) (string, error) {
	sb := strings.Builder{}
	modulePrefix := m.Name
	moduleName := m.Name
	rewriteType := buildTypeRewriter(rt, m.Name, m.Types)
	if m.Name != "" {
		moduleID := md.ToAnchorID(moduleName + " Module")
		sb.WriteString(md.HeadingWithAnchor(2, moduleID, m.Name+" Module") + "\n\n")
		sb.WriteString(m.Doc + "\n\n")
	} else {
		modulePrefix = "builtins"
		moduleName = "Built-ins"
		sb.WriteString(md.HeadingWithAnchor(2, "built-ins", "Built-ins") + "\n\n")
		if m.Doc != "" {
			sb.WriteString(m.Doc + "\n\n")
		}
	}

	if len(m.Functions) > 0 {
		functionsID := md.ToAnchorID(modulePrefix + " Functions")
		sb.WriteString(md.HeadingWithAnchor(3, functionsID, modulePrefix+" Functions") + "\n\n")
		for name, fn := range wfutil.Iterate(m.Functions) {
			fnDoc, err := g.generateFnDoc(rt, fn, 4, name, modulePrefix, rewriteType)
			if err != nil {
				return "", fmt.Errorf("couldn't get doc for fn %s: %w", name, err)
			}
			sb.WriteString(fnDoc + "\n")
		}
	}

	if len(m.Constants) > 0 {
		constantsID := md.ToAnchorID(modulePrefix + " Constants")
		sb.WriteString(md.HeadingWithAnchor(3, constantsID, modulePrefix+" Constants") + "\n\n")
		for name, constant := range wfutil.Iterate(m.Constants) {
			doc, err := g.generateGenericDoc(rt, constant, 4, name, modulePrefix, rewriteType)
			if err != nil {
				return "", fmt.Errorf("couldn't get doc for constant %s: %w", name, err)
			}
			sb.WriteString(doc + "\n")
		}
	}

	if len(m.Types) > 0 {
		typesID := md.ToAnchorID(modulePrefix + " Types")
		sb.WriteString(md.HeadingWithAnchor(3, typesID, modulePrefix+" Types") + "\n\n")
		for name, starType := range wfutil.Iterate(m.Types) {
			doc, err := g.generateTypeDoc(rt, starType, 4, name, modulePrefix, rewriteType)
			if err != nil {
				return "", fmt.Errorf("couldn't get doc for type %s: %w", name, err)
			}
			sb.WriteString(doc + "\n")
		}
	}

	return sb.String(), nil
}

func (g *markdownDocGenerator) generateFnDoc(rt *Runtime, fn StarFn, level int, name string, modulePrefix string, rewriteType func(string) string) (string, error) {
	sb := strings.Builder{}
	fnPrefix := modulePrefix + "." + name
	fnID := md.ToAnchorID(fnPrefix)
	sb.WriteString(md.HeadingWithAnchor(level, fnID, fnPrefix) + "\n\n")
	sb.WriteString(fn.Doc() + "\n\n")

	params, err := fn.paramTypes(rt)
	if err != nil {
		return "", fmt.Errorf("couldn't get param types: %w", err)
	}

	if len(params) > 0 {
		paramsID := md.ToAnchorID(fnPrefix + " Parameters")
		sb.WriteString(md.HeadingWithAnchor(level+1, paramsID, "Parameters") + "\n\n")
		for _, param := range params {
			optional := ""
			if param.Optional {
				optional = " (optional)"
			}
			fmt.Fprintf(&sb, "- `%s` (%s)%s: %s\n", param.Name, rewriteType(param.Type), optional, param.Doc)
		}
		sb.WriteString("\n")
	}

	returns, err := fn.returnTypes(rt)
	if err != nil {
		return "", fmt.Errorf("couldn't get return types: %w", err)
	}

	if len(returns) > 0 {
		returnsID := md.ToAnchorID(fnPrefix + " Returns")
		sb.WriteString(md.HeadingWithAnchor(level+1, returnsID, "Returns") + "\n\n")
		for _, ret := range returns {
			fmt.Fprintf(&sb, "- `%s` (%s): %s\n", ret.Name, rewriteType(ret.Type), ret.Doc)
		}
		sb.WriteString("\n")
	}

	return sb.String(), nil
}

func (g *markdownDocGenerator) generateGenericDoc(rt *Runtime, star StarValue, level int, name string, modulePrefix string, rewriteType func(string) string) (string, error) {
	starType, err := star.typeName(rt)
	if err != nil {
		return "", fmt.Errorf("couldn't get star type for %s: %w", name, err)
	}
	return fmt.Sprintf("- `%s.%s` (%s): %s\n", modulePrefix, name, rewriteType(starType), star.Doc()), nil
}

func (g *markdownDocGenerator) generateTypeDoc(rt *Runtime, star StarType, level int, name string, modulePrefix string, rewriteType func(string) string) (string, error) {
	sb := strings.Builder{}
	// Type names may already include the module prefix (e.g., "jirasm.Request"), so strip it if present
	typeName := name
	if strings.HasPrefix(name, modulePrefix+".") {
		typeName = strings.TrimPrefix(name, modulePrefix+".")
	}
	typePrefix := modulePrefix + "." + typeName
	typeID := md.ToAnchorID(typePrefix)

	k := star.ReflectType().Kind()
	basicType := ""
	if strings.Contains(k.String(), "int") {
		basicType = " (int)"
	} else if strings.Contains(k.String(), "float") {
		basicType = " (float)"
	} else if k == reflect.Bool {
		basicType = " (bool)"
	} else if k == reflect.String {
		basicType = " (string)"
	}

	sb.WriteString(md.HeadingWithAnchor(level, typeID, typePrefix+basicType) + "\n\n")
	sb.WriteString(star.Doc() + "\n\n")

	starAttrs := star.Attrs()
	functions := starAttrs.Functions()
	attrs := starAttrs.Constants()

	for attrName, attr := range wfutil.Iterate(attrs) {
		attrDoc, err := g.generateGenericDoc(rt, attr, level+1, attrName, typePrefix, rewriteType)
		if err != nil {
			return "", fmt.Errorf("couldn't get attr doc for %s: %w", attrName, err)
		}
		sb.WriteString(attrDoc)
	}

	if len(functions) > 0 {
		typeFunctionsID := md.ToAnchorID(typePrefix + " Functions")
		sb.WriteString(md.HeadingWithAnchor(level+1, typeFunctionsID, typePrefix+" Functions") + "\n\n")
		for fnName, fn := range wfutil.Iterate(functions) {
			fnDoc, err := g.generateFnDoc(rt, fn, level+2, fnName, typePrefix, rewriteType)
			if err != nil {
				return "", fmt.Errorf("couldn't get fn doc for %s: %w", fnName, err)
			}
			sb.WriteString(fnDoc)
		}
	}

	return sb.String(), nil
}

type StarFnDoc struct {
	Name     string           `json:"name"`
	Doc      string           `json:"doc"`
	Params   []StarGenericDoc `json:"params"`
	Returns  []StarGenericDoc `json:"returns"`
	Location *SourceLocation  `json:"location,omitempty"`
}

type StarTypeDoc struct {
	Name       string           `json:"name"`
	Doc        string           `json:"doc"`
	Attributes []StarGenericDoc `json:"attributes"`
	Functions  []StarFnDoc      `json:"functions"`
	Location   *SourceLocation  `json:"location,omitempty"`
}

type StarGenericDoc struct {
	Name     string          `json:"name"`
	Type     string          `json:"type"`
	Doc      string          `json:"doc"`
	Optional *bool           `json:"optional,omitempty"`
	Location *SourceLocation `json:"location,omitempty"`
}

type StarModuleDoc struct {
	Name       string           `json:"name"`
	Doc        string           `json:"doc"`
	Constants  []StarGenericDoc `json:"constants"`
	Functions  []StarFnDoc      `json:"functions"`
	Types      []StarTypeDoc    `json:"types"`
	AutoLoaded bool             `json:"autoLoaded,omitempty"`
}

type StarDocs []StarModuleDoc

func JSONDocGenerator() DocGenerator {
	json := &jsonDocGenerator{}
	return json.Generate
}

// JSONDocIndexGenerator generates the module list with full docs only for the
// unnamed builtins module. Other modules carry just their name and description
// so the result stays small enough for a Temporal query response; use
// JSONModuleDocGenerator to fetch a module's members.
func JSONDocIndexGenerator() DocGenerator {
	return func(rt *Runtime, modules map[string]*StarModule) (string, error) {
		docs := make(StarDocs, 0, len(modules))
		for name, module := range wfutil.Iterate(modules) {
			if name == "" {
				moduleDoc, err := (&jsonDocGenerator{}).generateModuleDoc(rt, module)
				if err != nil {
					return "", fmt.Errorf("couldn't generate module doc for %s: %w", name, err)
				}
				docs = append(docs, *moduleDoc)
				continue
			}
			docs = append(docs, StarModuleDoc{
				Name:      module.Name,
				Doc:       module.Doc,
				Constants: []StarGenericDoc{},
				Functions: []StarFnDoc{},
				Types:     []StarTypeDoc{},
			})
		}

		b, err := json.MarshalIndent(docs, "", "    ")
		if err != nil {
			return "", fmt.Errorf("couldn't marshal module docs: %w", err)
		}
		return string(b), nil
	}
}

// StarModuleDocPage is one page of a module's doc. NextCursor is set when more
// items remain and is the cursor to request for the following page.
type StarModuleDocPage struct {
	StarModuleDoc
	NextCursor *int `json:"nextCursor,omitempty"`
}

type moduleDocItem struct {
	kind string
	name string
}

// build generates the doc for a single module member.
func (g *jsonDocGenerator) buildItem(rt *Runtime, m *StarModule, item moduleDocItem, rewriteType func(string) string) (any, error) {
	switch item.kind {
	case "constant":
		doc, err := g.generateGenericDoc(rt, item.name, m.Constants[item.name], rewriteType)
		if err != nil {
			return nil, fmt.Errorf("couldn't get doc for constant %s: %w", item.name, err)
		}
		return *doc, nil
	case "function":
		doc, err := g.generateFnDoc(rt, item.name, m.Functions[item.name], rewriteType)
		if err != nil {
			return nil, fmt.Errorf("couldn't get doc for fn %s: %w", item.name, err)
		}
		return *doc, nil
	default:
		doc, err := g.generateTypeDoc(rt, item.name, m.Types[item.name], rewriteType)
		if err != nil {
			return nil, fmt.Errorf("couldn't get doc for type %s: %w", item.name, err)
		}
		return *doc, nil
	}
}

// JSONModuleDocPageGenerator generates one page of a single module's doc as
// compact JSON. Items (constants, then functions, then types) are added until
// the page reaches maxBytes, so each page fits in a Temporal query response
// even when the whole module does not. cursor is the index of the first item.
func JSONModuleDocPageGenerator(moduleName string, cursor, maxBytes int) DocGenerator {
	return func(rt *Runtime, modules map[string]*StarModule) (string, error) {
		m, ok := modules[moduleName]
		if !ok {
			return "", fmt.Errorf("module %q not found", moduleName)
		}

		g := &jsonDocGenerator{}
		rewriteType := buildTypeRewriter(rt, m.Name, m.Types)

		var items []moduleDocItem
		for _, name := range slices.Sorted(maps.Keys(m.Constants)) {
			items = append(items, moduleDocItem{kind: "constant", name: name})
		}
		for _, name := range slices.Sorted(maps.Keys(m.Functions)) {
			items = append(items, moduleDocItem{kind: "function", name: name})
		}
		for _, name := range slices.Sorted(maps.Keys(m.Types)) {
			items = append(items, moduleDocItem{kind: "type", name: name})
		}

		if cursor < 0 || cursor > len(items) {
			return "", fmt.Errorf("cursor %d out of range for module %q with %d items", cursor, moduleName, len(items))
		}

		page := StarModuleDocPage{StarModuleDoc: StarModuleDoc{
			Name:      m.Name,
			Doc:       m.Doc,
			Constants: []StarGenericDoc{},
			Functions: []StarFnDoc{},
			Types:     []StarTypeDoc{},
		}}
		size := 0
		next := cursor
		for ; next < len(items); next++ {
			item, err := g.buildItem(rt, m, items[next], rewriteType)
			if err != nil {
				return "", err
			}
			encoded, err := json.Marshal(item)
			if err != nil {
				return "", fmt.Errorf("couldn't marshal module doc item: %w", err)
			}
			// Always include at least one item so a page makes progress.
			if next > cursor && size+len(encoded) > maxBytes {
				break
			}
			size += len(encoded)
			switch v := item.(type) {
			case StarGenericDoc:
				page.Constants = append(page.Constants, v)
			case StarFnDoc:
				page.Functions = append(page.Functions, v)
			case StarTypeDoc:
				page.Types = append(page.Types, v)
			}
		}
		if next < len(items) {
			nextCursor := next
			page.NextCursor = &nextCursor
		}

		b, err := json.Marshal(page)
		if err != nil {
			return "", fmt.Errorf("couldn't marshal module doc: %w", err)
		}
		return string(b), nil
	}
}

type jsonDocGenerator struct{}

func (g *jsonDocGenerator) Generate(rt *Runtime, modules map[string]*StarModule) (string, error) {
	docs := make(StarDocs, 0)

	for name, module := range wfutil.Iterate(modules) {
		moduleDoc, err := g.generateModuleDoc(rt, module)
		if err != nil {
			return "", fmt.Errorf("couldn't generate module doc for %s: %w", name, err)
		}
		docs = append(docs, *moduleDoc)
	}

	b, err := json.MarshalIndent(docs, "", "    ")
	if err != nil {
		return "", fmt.Errorf("couldn't marshal module docs: %w", err)
	}

	return string(b), nil
}

func (g *jsonDocGenerator) generateModuleDoc(rt *Runtime, m *StarModule) (*StarModuleDoc, error) {
	rewriteType := buildTypeRewriter(rt, m.Name, m.Types)

	functions := make([]StarFnDoc, 0)
	for name, fn := range wfutil.Iterate(m.Functions) {
		fnDoc, err := g.generateFnDoc(rt, name, fn, rewriteType)
		if err != nil {
			return nil, fmt.Errorf("couldn't get doc for fn %s: %w", name, err)
		}
		functions = append(functions, *fnDoc)
	}

	constants := make([]StarGenericDoc, 0)
	for name, constant := range wfutil.Iterate(m.Constants) {
		constantDoc, err := g.generateGenericDoc(rt, name, constant, rewriteType)
		if err != nil {
			return nil, fmt.Errorf("couldn't get doc for constant %s: %w", name, err)
		}
		constants = append(constants, *constantDoc)
	}

	types := make([]StarTypeDoc, 0)
	for name, starType := range wfutil.Iterate(m.Types) {
		typeDoc, err := g.generateTypeDoc(rt, name, starType, rewriteType)
		if err != nil {
			return nil, fmt.Errorf("couldn't get doc for type %s: %w", name, err)
		}
		types = append(types, *typeDoc)
	}

	return &StarModuleDoc{
		Name:      m.Name,
		Doc:       m.Doc,
		Functions: functions,
		Constants: constants,
		Types:     types,
	}, nil
}

func (g *jsonDocGenerator) generateFnDoc(rt *Runtime, name string, fn StarFn, rewriteType func(string) string) (*StarFnDoc, error) {
	paramTypes, err := fn.paramTypes(rt)
	if err != nil {
		return nil, fmt.Errorf("couldn't get params: %w", err)
	}
	params := make([]StarGenericDoc, 0)
	for _, param := range paramTypes {
		optional := param.Optional || param.Deprecated
		params = append(params, StarGenericDoc{
			Name:     param.Name,
			Type:     rewriteType(param.Type),
			Optional: &optional,
			Doc:      param.Doc,
		})
	}

	returnTypes, err := fn.returnTypes(rt)
	if err != nil {
		return nil, fmt.Errorf("couldn't get returns: %w", err)
	}
	returns := make([]StarGenericDoc, 0)
	for _, ret := range returnTypes {
		returns = append(returns, StarGenericDoc{
			Name: ret.Name,
			Type: rewriteType(ret.Type),
			Doc:  ret.Doc,
		})
	}

	return &StarFnDoc{
		Name:    name,
		Doc:     fn.Doc(),
		Params:  params,
		Returns: returns,
	}, nil
}

func (g *jsonDocGenerator) generateGenericDoc(rt *Runtime, name string, star StarValue, rewriteType func(string) string) (*StarGenericDoc, error) {
	starType, err := star.typeName(rt)
	if err != nil {
		return nil, fmt.Errorf("couldn't get star type: %w", err)
	}
	return &StarGenericDoc{
		Name: name,
		Doc:  star.Doc(),
		Type: rewriteType(starType),
	}, nil
}

func (g *jsonDocGenerator) generateTypeDoc(rt *Runtime, name string, star StarType, rewriteType func(string) string) (*StarTypeDoc, error) {
	starDict := star.Attrs()

	starFns := starDict.Functions()
	functions := make([]StarFnDoc, 0)
	for name, fn := range wfutil.Iterate(starFns) {
		fnDoc, err := g.generateFnDoc(rt, name, fn, rewriteType)
		if err != nil {
			return nil, fmt.Errorf("couldn't get fn doc for attr %s: %w", name, err)
		}
		functions = append(functions, *fnDoc)
	}

	starAttrs := starDict.Constants()
	attrs := make([]StarGenericDoc, 0)
	for name, attr := range wfutil.Iterate(starAttrs) {
		attrDoc, err := g.generateGenericDoc(rt, name, attr, rewriteType)
		if err != nil {
			return nil, fmt.Errorf("couldn't get doc for attr %s: %w", name, err)
		}
		attrs = append(attrs, *attrDoc)
	}

	return &StarTypeDoc{
		Name:       name,
		Doc:        star.Doc(),
		Attributes: attrs,
		Functions:  functions,
	}, nil
}

// JSONDocWithLocationGenerator returns a DocGenerator that produces JSON documentation
// enriched with source location metadata for LSP/IDE integration.
func JSONDocWithLocationGenerator() DocGenerator {
	g := &jsonDocWithLocationGenerator{}
	return g.Generate
}

type jsonDocWithLocationGenerator struct{}

func (g *jsonDocWithLocationGenerator) Generate(rt *Runtime, modules map[string]*StarModule) (string, error) {
	docs := make(StarDocs, 0)

	for name, module := range wfutil.Iterate(modules) {
		moduleDoc, err := g.generateModuleDoc(rt, module)
		if err != nil {
			return "", fmt.Errorf("couldn't generate module doc for %s: %w", name, err)
		}
		docs = append(docs, *moduleDoc)
	}

	b, err := json.MarshalIndent(docs, "", "    ")
	if err != nil {
		return "", fmt.Errorf("couldn't marshal module docs: %w", err)
	}

	return string(b), nil
}

func (g *jsonDocWithLocationGenerator) generateModuleDoc(rt *Runtime, m *StarModule) (*StarModuleDoc, error) {
	rewriteType := buildTypeRewriter(rt, m.Name, m.Types)

	functions := make([]StarFnDoc, 0)
	for name, fn := range wfutil.Iterate(m.Functions) {
		fnDoc, err := g.generateFnDoc(rt, name, fn, rewriteType)
		if err != nil {
			return nil, fmt.Errorf("couldn't get doc for fn %s: %w", name, err)
		}
		functions = append(functions, *fnDoc)
	}

	constants := make([]StarGenericDoc, 0)
	for name, constant := range wfutil.Iterate(m.Constants) {
		constantDoc, err := g.generateGenericDoc(rt, name, constant, rewriteType)
		if err != nil {
			return nil, fmt.Errorf("couldn't get doc for constant %s: %w", name, err)
		}
		constants = append(constants, *constantDoc)
	}

	types := make([]StarTypeDoc, 0)
	for name, starType := range wfutil.Iterate(m.Types) {
		typeDoc, err := g.generateTypeDoc(rt, name, starType, rewriteType)
		if err != nil {
			return nil, fmt.Errorf("couldn't get doc for type %s: %w", name, err)
		}
		types = append(types, *typeDoc)
	}

	return &StarModuleDoc{
		Name:      m.Name,
		Doc:       m.Doc,
		Functions: functions,
		Constants: constants,
		Types:     types,
	}, nil
}

func (g *jsonDocWithLocationGenerator) generateFnDoc(rt *Runtime, name string, fn StarFn, rewriteType func(string) string) (*StarFnDoc, error) {
	paramTypes, err := fn.paramTypes(rt)
	if err != nil {
		return nil, fmt.Errorf("couldn't get params: %w", err)
	}
	params := make([]StarGenericDoc, 0)
	for _, param := range paramTypes {
		optional := param.Optional || param.Deprecated
		params = append(params, StarGenericDoc{
			Name:     param.Name,
			Type:     rewriteType(param.Type),
			Optional: &optional,
			Doc:      param.Doc,
		})
	}

	returnTypes, err := fn.returnTypes(rt)
	if err != nil {
		return nil, fmt.Errorf("couldn't get returns: %w", err)
	}
	returns := make([]StarGenericDoc, 0)
	for _, ret := range returnTypes {
		returns = append(returns, StarGenericDoc{
			Name: ret.Name,
			Type: rewriteType(ret.Type),
			Doc:  ret.Doc,
		})
	}

	return &StarFnDoc{
		Name:     name,
		Doc:      fn.Doc(),
		Params:   params,
		Returns:  returns,
		Location: extractLocation(fn),
	}, nil
}

func (g *jsonDocWithLocationGenerator) generateGenericDoc(rt *Runtime, name string, star StarValue, rewriteType func(string) string) (*StarGenericDoc, error) {
	starType, err := star.typeName(rt)
	if err != nil {
		return nil, fmt.Errorf("couldn't get star type: %w", err)
	}
	return &StarGenericDoc{
		Name:     name,
		Doc:      star.Doc(),
		Type:     rewriteType(starType),
		Location: extractLocation(star),
	}, nil
}

func (g *jsonDocWithLocationGenerator) generateTypeDoc(rt *Runtime, name string, star StarType, rewriteType func(string) string) (*StarTypeDoc, error) {
	starDict := star.Attrs()

	starFns := starDict.Functions()
	functions := make([]StarFnDoc, 0)
	for name, fn := range wfutil.Iterate(starFns) {
		fnDoc, err := g.generateFnDoc(rt, name, fn, rewriteType)
		if err != nil {
			return nil, fmt.Errorf("couldn't get fn doc for attr %s: %w", name, err)
		}
		functions = append(functions, *fnDoc)
	}

	starAttrs := starDict.Constants()
	attrs := make([]StarGenericDoc, 0)
	for name, attr := range wfutil.Iterate(starAttrs) {
		attrDoc, err := g.generateGenericDoc(rt, name, attr, rewriteType)
		if err != nil {
			return nil, fmt.Errorf("couldn't get doc for attr %s: %w", name, err)
		}
		attrs = append(attrs, *attrDoc)
	}

	return &StarTypeDoc{
		Name:       name,
		Doc:        star.Doc(),
		Attributes: attrs,
		Functions:  functions,
		Location:   extractLocation(star),
	}, nil
}

func extractLocation(v any) *SourceLocation {
	if locatable, ok := v.(HasSourceLocation); ok {
		loc := locatable.SourceLocation()
		if loc.File != "" {
			loc.File = relativePath(loc.File)
			return &loc
		}
	}
	return nil
}

func relativePath(absPath string) string {
	const repoModulePath = "github.com/dsx-ai-factory/remediation-orchestrator/"
	if idx := strings.Index(absPath, repoModulePath); idx >= 0 {
		return absPath[idx+len(repoModulePath):]
	}
	// Bazel records the sources of an external repository as external/<repo>/<path>.
	if rest, ok := strings.CutPrefix(absPath, "external/"); ok {
		if _, rel, ok := strings.Cut(rest, "/"); ok {
			return rel
		}
	}
	if rel, ok := repoRelativePath(absPath); ok {
		return rel
	}
	return absPath
}

// repoRelativePath makes an absolute filesystem path relative to the repository
// root, found by walking up to the enclosing go.mod. This covers source
// locations reported by `go test` runs outside bazel, where paths are absolute
// rather than module-qualified.
func repoRelativePath(absPath string) (string, bool) {
	dir := filepath.Dir(absPath)
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			rel, relErr := filepath.Rel(dir, absPath)
			if relErr != nil {
				return "", false
			}
			return filepath.ToSlash(rel), true
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", false
		}
		dir = parent
	}
}

// ModuleFunctionRef contains a reference to a function within a module
type ModuleFunctionRef struct {
	ToolName     string
	ModuleName   string
	FunctionName string
}

// FunctionDocs returns the docstrings of functions by their tool name.
func (r REPL) FunctionDocs(refs []ModuleFunctionRef) map[string]string {
	docs := make(map[string]string)
	modules := r.rt.StarModules()

	moduleGroups := make(map[string][]ModuleFunctionRef)
	for _, ref := range refs {
		moduleGroups[ref.ModuleName] = append(moduleGroups[ref.ModuleName], ref)
	}

	for moduleName, functionRefs := range wfutil.Iterate(moduleGroups) {
		if module, exists := modules[moduleName]; exists {
			for _, ref := range functionRefs {
				if fn, exists := module.Functions[ref.FunctionName]; exists {
					docs[ref.ToolName] = fn.Doc()
				}
			}
		}
	}

	return docs
}
