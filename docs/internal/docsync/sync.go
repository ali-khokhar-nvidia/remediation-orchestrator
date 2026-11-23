// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package docsync exports the canonical documentation to Fern while Pages
// continues to use Docusaurus during the publishing transition.
package docsync

import (
	"encoding/json"
	"fmt"
	"io/fs"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strings"

	"gopkg.in/yaml.v3"

	"github.com/dsx-ai-factory/remediation-orchestrator/docs/internal/fernreference"
	"github.com/dsx-ai-factory/remediation-orchestrator/docs/internal/helmdocs"
	"github.com/dsx-ai-factory/remediation-orchestrator/docs/internal/starlarkreference"
)

const githubSource = "https://github.com/dsx-ai-factory/remediation-orchestrator/blob/main/"

// fernRESTAPIPath matches the REST API slug in fern/index.yml.
const fernRESTAPIPath = "/remediation-orchestrator/reference/rest-api"

// ModuleRoot supports both Bazel workspace layouts without writing into the
// private monorepo's root docs directory.
func ModuleRoot(workspace string) (string, error) {
	if workspace == "" {
		return "", fmt.Errorf("run docsync through Bazel")
	}
	for _, root := range []string{workspace, filepath.Join(workspace, "remediation-orchestrator")} {
		if _, err := os.Stat(filepath.Join(root, "docs", "helm_docs.json")); err == nil {
			return root, nil
		}
	}
	return "", fmt.Errorf("no Remediation Orchestrator documentation in workspace %q", workspace)
}

// Sync rejects private reference inputs before replacing any published output.
func Sync(root, referenceFile, helmDir, apiFile string) error {
	var ref starlarkreference.Reference
	if operationErr := readJSON(referenceFile, &ref); operationErr != nil {
		return operationErr
	}
	var scope struct {
		Modules map[string]string `json:"modules"`
	}
	if operationErr := readJSON(filepath.Join(root, "docs", "public-scope.json"), &scope); operationErr != nil {
		return operationErr
	}
	if len(scope.Modules) == 0 || len(ref.MaestroModules) == 0 {
		return fmt.Errorf("public documentation scope and reference must not be empty")
	}
	for _, module := range ref.MaestroModules {
		if scope.Modules[module.Name] == "" {
			return fmt.Errorf("reference contains unreviewed module %q", module.Name)
		}
	}
	inventory, err := os.ReadFile(filepath.Join(root, "docs", "helm_docs.json"))
	if err != nil {
		return err
	}
	helm, err := helmdocs.Load(inventory)
	if err != nil {
		return err
	}
	helm, externalRoutes := operatorHelmDocuments(helm)
	tmp, err := os.MkdirTemp("", "nro-fern-sync-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmp)
	pages := filepath.Join(tmp, "pages")
	starDir := filepath.Join(pages, filepath.FromSlash(fernreference.NavRoot))
	if operationErr := fernreference.WritePages(starDir, &ref); operationErr != nil {
		return operationErr
	}
	starNav, err := os.ReadFile(filepath.Join(starDir, fernreference.NavFile))
	if err != nil {
		return err
	}
	if operationErr := os.Remove(filepath.Join(starDir, fernreference.NavFile)); operationErr != nil {
		return operationErr
	}
	inputs := map[string][]byte{}
	if walkErr := filepath.WalkDir(filepath.Join(root, "docs", "docs"), func(file string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.Type()&os.ModeSymlink != 0 {
			return fmt.Errorf("documentation source is a symbolic link: %s", file)
		}
		if entry.IsDir() || (filepath.Ext(file) != ".md" && filepath.Ext(file) != ".mdx") {
			return nil
		}
		rel, relativeErr := filepath.Rel(filepath.Join(root, "docs", "docs"), file)
		if relativeErr != nil {
			return relativeErr
		}
		rel = filepath.ToSlash(rel)
		if strings.HasPrefix(rel, "contributing/") {
			return nil
		}
		data, readErr := os.ReadFile(file)
		inputs[rel] = data
		return readErr
	}); walkErr != nil {
		return walkErr
	}
	for _, doc := range helm {
		data, readErr := os.ReadFile(filepath.Join(helmDir, filepath.FromSlash(doc.Page)+".md"))
		if readErr != nil {
			return readErr
		}
		inputs["deployment/helm/"+doc.Page+".md"] = data
	}
	routes := externalRoutes
	for name := range inputs {
		addRoute(routes, name)
	}
	if walkErr := filepath.WalkDir(starDir, func(file string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		rel, err := filepath.Rel(pages, file)
		if err == nil {
			addRoute(routes, filepath.ToSlash(rel))
		}
		return err
	}); walkErr != nil {
		return walkErr
	}
	for name, data := range inputs {
		converted, convertErr := Convert(data, name, routes)
		if convertErr != nil {
			return fmt.Errorf("%s: %w", name, convertErr)
		}
		if operationErr := write(filepath.Join(pages, filepath.FromSlash(name)), converted); operationErr != nil {
			return operationErr
		}
	}
	if operationErr := write(filepath.Join(pages, filepath.FromSlash(restAPIOverviewPage)), []byte(restAPIOverview)); operationErr != nil {
		return operationErr
	}
	index, err := os.ReadFile(filepath.Join(root, "fern", "index.template.yml"))
	if err != nil {
		return err
	}
	for name, fragment := range map[string]string{"deployment/helm": helmNavigation(helm), fernreference.NavRoot: string(starNav)} {
		fragment = regexp.MustCompile(`(?m)^(\s*path: )`).ReplaceAllString(fragment, "${1}./pages/")
		index, err = Splice(index, name, fragment)
		if err != nil {
			return err
		}
	}
	api, err := os.ReadFile(apiFile)
	if err != nil {
		return err
	}
	api, err = CanonicalSpec(api)
	if err != nil {
		return err
	}
	// All inputs are converted before removing the previous generated pages.
	if operationErr := os.RemoveAll(filepath.Join(root, "fern", "pages")); operationErr != nil {
		return operationErr
	}
	if operationErr := copyPages(pages, filepath.Join(root, "fern", "pages")); operationErr != nil {
		return operationErr
	}
	if operationErr := write(filepath.Join(root, "fern", "index.yml"), index); operationErr != nil {
		return operationErr
	}
	return write(filepath.Join(root, "fern", "apis", "rest", "openapi", "openapi.json"), api)
}

func readJSON(file string, value any) error {
	data, err := os.ReadFile(file)
	if err != nil {
		return err
	}
	return json.Unmarshal(data, value)
}

func write(file string, data []byte) error {
	if err := os.MkdirAll(filepath.Dir(file), 0o755); err != nil {
		return err
	}
	return os.WriteFile(file, data, 0o644)
}

func copyPages(from, to string) error {
	return filepath.WalkDir(from, func(file string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		rel, err := filepath.Rel(from, file)
		if err != nil {
			return err
		}
		data, err := os.ReadFile(file)
		if err != nil {
			return err
		}
		return write(filepath.Join(to, rel), data)
	})
}

func addRoute(routes map[string]string, name string) {
	route := strings.TrimSuffix(name, path.Ext(name))
	routes[route] = name
	if strings.HasSuffix(route, "/index") || strings.HasSuffix(route, "/overview") {
		routes[path.Dir(route)] = name
	}
}

// Convert preserves code examples while changing renderer-specific markup and links.
func Convert(data []byte, name string, routes map[string]string) ([]byte, error) {
	var metadata map[string]any
	body := string(data)
	if strings.HasPrefix(body, "---\n") {
		end := strings.Index(body[4:], "\n---\n")
		if end < 0 {
			return nil, fmt.Errorf("unterminated page front matter")
		}
		if err := yaml.Unmarshal(data[4:4+end], &metadata); err != nil {
			return nil, err
		}
		body = body[4+end+5:]
	}
	if metadata == nil {
		metadata = make(map[string]any)
	}
	for key := range metadata {
		if key != "title" && key != "description" {
			delete(metadata, key)
		}
	}
	body = strings.ReplaceAll(body, "import Link from '@docusaurus/Link';\n", "")
	body = strings.ReplaceAll(body, `<Link to="pathname:///docker-compose.yml" target="_self" download>docker-compose.yml</Link>`, "[docker-compose.yml]("+githubSource+"docker-compose.yml)")
	body = string(MDXSafe([]byte(body)))
	lines := strings.Split(body, "\n")
	code := codeBlockLines([]byte(body))
	var admonitions []string
	droppedTitle := false
	for i, line := range lines {
		if code[i] {
			continue
		}
		trimmed := strings.TrimSpace(line)
		if trimmed == "" {
			lines[i] = ""
		}
		if !strings.HasSuffix(line, "  ") {
			lines[i] = strings.TrimRight(lines[i], " \t")
		}
		if !droppedTitle && strings.HasPrefix(line, "# ") {
			if metadata["title"] == nil {
				metadata["title"] = strings.TrimSpace(strings.TrimPrefix(line, "# "))
			}
			lines[i], droppedTitle = "", true
		}
		if strings.HasPrefix(trimmed, ":::") {
			text := strings.TrimLeft(trimmed, ":")
			if text == "" {
				if len(admonitions) == 0 {
					return nil, fmt.Errorf("unmatched admonition delimiter")
				}
				lines[i] = "</" + admonitions[len(admonitions)-1] + ">"
				admonitions = admonitions[:len(admonitions)-1]
				continue
			}
			kind, title, _ := strings.Cut(text, " ")
			component, ok := map[string]string{"note": "Note", "info": "Info", "tip": "Tip", "warning": "Warning", "danger": "Warning", "caution": "Warning"}[kind]
			if !ok {
				return nil, fmt.Errorf("unsupported admonition %q", kind)
			}
			admonitions = append(admonitions, component)
			lines[i] = "<" + component + ">"
			if title != "" {
				quoted, _ := json.Marshal(title)
				lines[i] = "<" + component + " title=" + string(quoted) + ">"
			}
		}
	}
	if len(admonitions) != 0 {
		return nil, fmt.Errorf("unclosed admonition")
	}
	if title, ok := metadata["title"].(string); !ok || strings.TrimSpace(title) == "" {
		return nil, fmt.Errorf("missing page title")
	}
	header, err := yaml.Marshal(metadata)
	if err != nil {
		return nil, err
	}
	converted, err := helmdocs.RewriteLinks([]byte(strings.Join(lines, "\n")), func(raw string) (string, error) {
		u, parseErr := url.Parse(raw)
		if parseErr != nil || u.IsAbs() || u.Host != "" || u.Path == "" {
			return raw, parseErr
		}
		if u.Path == "/docs/reference/api" || strings.HasPrefix(u.Path, "/docs/reference/api/") {
			// Fern and Docusaurus name endpoint pages differently, so API links land on the REST API root.
			return fernRESTAPIPath, nil
		}
		if strings.HasPrefix(u.Path, "/docs/") {
			route := strings.TrimSuffix(strings.TrimPrefix(u.Path, "/docs/"), "/")
			if target := routes[route]; target != "" {
				if strings.HasPrefix(target, githubSource) {
					return target + fragment(u), nil
				}
				rel, relativeErr := filepath.Rel(filepath.FromSlash(path.Dir(name)), filepath.FromSlash(target))
				if relativeErr != nil {
					return "", relativeErr
				}
				u.Path = filepath.ToSlash(rel)
			} else if route == "contributing" {
				return githubSource + "CONTRIBUTING.md" + fragment(u), nil
			} else {
				return "", fmt.Errorf("no Fern page for route %q", route)
			}
		} else if !strings.HasPrefix(u.Path, "/") {
			route := path.Clean(path.Join(path.Dir(name), u.Path))
			if target := routes[route]; target != "" {
				if strings.HasPrefix(target, githubSource) {
					return target + fragment(u), nil
				}
				rel, relativeErr := filepath.Rel(filepath.FromSlash(path.Dir(name)), filepath.FromSlash(target))
				if relativeErr != nil {
					return "", relativeErr
				}
				u.Path = filepath.ToSlash(rel)
				return u.String(), nil
			}
			if route == "reference/api" || strings.HasPrefix(route, "reference/api/") {
				return fernRESTAPIPath, nil
			}
			target := path.Clean(path.Join("docs/docs", path.Dir(name), u.Path))
			if strings.HasPrefix(target, "docs/docs/contributing/") {
				return githubSource + target + fragment(u), nil
			}
			if !strings.HasPrefix(target, "docs/docs/") {
				if target == ".." || strings.HasPrefix(target, "../") {
					return "", fmt.Errorf("link leaves the repository")
				}
				return githubSource + target + fragment(u), nil
			}
		}
		return u.String(), nil
	})
	if err != nil {
		return nil, err
	}
	converted = []byte(strings.Trim(string(converted), "\n") + "\n")
	return append(append([]byte("---\n"), header...), append([]byte("---\n\n"), converted...)...), nil
}

func fragment(u *url.URL) string {
	copy := *u
	copy.Scheme, copy.Host, copy.Path = "", "", ""
	return copy.String()
}

// operatorHelmDocuments keeps developer manuals in the shared inventory for
// Docusaurus consumers and sends Fern links to their canonical source instead.
func operatorHelmDocuments(docs []helmdocs.Document) ([]helmdocs.Document, map[string]string) {
	var operator []helmdocs.Document
	external := map[string]string{}
	for _, doc := range docs {
		if doc.Audience == "developer" {
			for _, extension := range []string{"", ".md", ".mdx"} {
				external["deployment/helm/"+doc.Page+extension] = githubSource + "helm/" + doc.Source
			}
			continue
		}
		operator = append(operator, doc)
	}
	return operator, external
}
