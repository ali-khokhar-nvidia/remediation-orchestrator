// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package app

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/dsx-ai-factory/remediation-orchestrator/docs/internal/modulecatalog"
	"github.com/dsx-ai-factory/remediation-orchestrator/docs/internal/starlarkreference"
)

// Run generates the Starlark reference from os.Args and exits the process on
// failure. extraModuleConfig is appended to the -module-config file, so a
// binary that links more modules can document their tables too.
func Run(extraModuleConfig string) {
	outJSON := flag.String("out-json", "", "output JSON file")
	outDocsDir := flag.String("out-docs-dir", "", "output directory for generated MDX pages")
	starlarkSpec := flag.String("starlark-spec", "", "vendored Starlark spec.md file")
	moduleConfig := flag.String("module-config", "", "Remediation Orchestrator module TOML config for static module docs")
	outCatalog := flag.String("out-catalog", "", "output module catalog Markdown file")
	catalogOnly := flag.Bool("catalog-only", false, "write catalog without constructing modules or reading a Starlark spec")
	flag.Parse()
	if root := os.Getenv("BUILD_WORKSPACE_DIRECTORY"); root != "" && *outCatalog != "" && !filepath.IsAbs(*outCatalog) {
		*outCatalog = filepath.Join(root, *outCatalog)
	}
	writeCatalog := func() {
		if *outCatalog != "" {
			entries, err := modulecatalog.Load()
			if err != nil {
				exitf("%v", err)
			}
			if err := os.WriteFile(*outCatalog, []byte(modulecatalog.Markdown(entries)), 0o644); err != nil {
				exitf("write catalog: %v", err)
			}
		}
	}
	if *catalogOnly {
		if *outCatalog == "" {
			exitf("-catalog-only requires -out-catalog")
		}
		writeCatalog()
		return
	}

	if *outJSON == "" {
		exitf("-out-json is required")
	}
	if *outDocsDir == "" {
		exitf("-out-docs-dir is required")
	}
	if *starlarkSpec == "" {
		exitf("-starlark-spec is required")
	}

	if *outCatalog != "" {
		catalogPath, err := filepath.Abs(*outCatalog)
		if err != nil {
			exitf("resolve catalog path: %v", err)
		}
		docsPath, err := filepath.Abs(*outDocsDir)
		if err != nil {
			exitf("resolve docs path: %v", err)
		}
		relative, err := filepath.Rel(docsPath, catalogPath)
		if err != nil {
			exitf("compare output paths: %v", err)
		}
		if relative != ".." && !strings.HasPrefix(relative, ".."+string(filepath.Separator)) {
			exitf("-out-catalog must be outside -out-docs-dir; choose another catalog path")
		}
	}

	specData, err := os.ReadFile(*starlarkSpec)
	if err != nil {
		exitf("read Starlark spec: %v", err)
	}

	var moduleConfigData []byte
	if *moduleConfig != "" {
		moduleConfigData, err = os.ReadFile(*moduleConfig)
		if err != nil {
			exitf("read module config: %v", err)
		}
	}

	ref, err := starlarkreference.Generate(starlarkreference.ParseSpecDocs(specData), string(moduleConfigData)+"\n"+extraModuleConfig)
	if err != nil {
		exitf("%v", err)
	}

	writeCatalog()

	if err := starlarkreference.WriteJSON(*outJSON, ref); err != nil {
		exitf("%v", err)
	}
	if err := starlarkreference.WritePages(*outDocsDir, ref); err != nil {
		exitf("%v", err)
	}
}

func exitf(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "genstarlarkreference: "+format+"\n", args...)
	os.Exit(1)
}
