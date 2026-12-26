// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package starlarkreference

import (
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"strings"

	"github.com/dsx-ai-factory/remediation-orchestrator/docs/internal/modulecatalog"
	"github.com/dsx-ai-factory/remediation-orchestrator/moduleloader"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/builtins"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/workflows"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

type Reference struct {
	Catalog        []modulecatalog.Entry    `json:"moduleCatalog"`
	SchemaVersion  int                      `json:"schemaVersion"`
	Language       LanguageReference        `json:"language"`
	CoreModules    []scriptrt.StarModuleDoc `json:"coreModules"`
	MaestroModules []scriptrt.StarModuleDoc `json:"maestroModules"`
	MaestroGlobals scriptrt.StarModuleDoc   `json:"maestroGlobals"`
}

type LanguageReference struct {
	Constants []LanguageSymbol `json:"constants"`
	Functions []LanguageSymbol `json:"functions"`
	Types     []LanguageType   `json:"types"`
}

type LanguageSymbol struct {
	Name        string `json:"name"`
	Type        string `json:"type,omitempty"`
	Signature   string `json:"signature,omitempty"`
	Description string `json:"description"`
}

type LanguageType struct {
	Name        string           `json:"name"`
	Description string           `json:"description"`
	Methods     []LanguageSymbol `json:"methods"`
}

func Generate(specDocs SpecDocs, moduleConfigTOML ...string) (*Reference, error) {
	catalog, err := modulecatalog.Load()
	if err != nil {
		return nil, err
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	rt := scriptrt.NewRuntime(logger)

	builtinModule, err := builtins.NewModule(builtins.BuiltinModuleConfig{
		ClusterIdGetter: func() string {
			return "docs"
		},
	}, worker.NewMockWorker())
	if err != nil {
		return nil, fmt.Errorf("create builtin module: %w", err)
	}

	if err = rt.LoadModules(scriptrt.NewModules(
		scriptrt.WithBuiltin(builtinModule),
		scriptrt.WithBuiltin(workflows.NewModule(nil)),
	)); err != nil {
		return nil, err
	}

	docs, err := generateDocs(rt)
	if err != nil {
		return nil, err
	}

	featuresByName := map[string]modules.ModuleFeatures{}
	if len(moduleConfigTOML) > 0 && strings.TrimSpace(moduleConfigTOML[0]) != "" {
		moduleRT, features, rtErr := moduleloader.ConstructDocsRuntimeFromTOML(logger, moduleConfigTOML[0])
		if rtErr != nil {
			return nil, fmt.Errorf("construct docs runtime: %w", rtErr)
		}
		featuresByName = features
		moduleDocs, docsErr := generateDocs(moduleRT)
		if docsErr != nil {
			return nil, docsErr
		}
		docs = mergeModuleDocs(docs, moduleDocs)
	}

	sortModuleDocs(docs)

	coreModules := make([]scriptrt.StarModuleDoc, 0, 3)
	maestroModules := make([]scriptrt.StarModuleDoc, 0, len(docs))
	var maestroGlobals *scriptrt.StarModuleDoc
	for i := range docs {
		if f, ok := featuresByName[docs[i].Name]; ok {
			docs[i].AutoLoaded = f.AutoLoaded
		}
		switch docs[i].Name {
		case "globals", "json", "math", "time":
			coreModules = append(coreModules, docs[i])
		case "":
			maestroGlobals = &docs[i]
		default:
			maestroModules = append(maestroModules, docs[i])
		}
	}
	slices.SortFunc(coreModules, func(a, b scriptrt.StarModuleDoc) int {
		return strings.Compare(a.Name, b.Name)
	})
	slices.SortFunc(maestroModules, func(a, b scriptrt.StarModuleDoc) int {
		return strings.Compare(a.Name, b.Name)
	})

	if maestroGlobals == nil {
		return nil, fmt.Errorf("generated docs did not include Maestro globals")
	}
	sortModuleDoc(maestroGlobals)

	return &Reference{
		Catalog:        catalog,
		SchemaVersion:  2,
		Language:       languageReference(specDocs),
		CoreModules:    coreModules,
		MaestroModules: maestroModules,
		MaestroGlobals: *maestroGlobals,
	}, nil
}

func generateDocs(rt *scriptrt.Runtime) (scriptrt.StarDocs, error) {
	docsJSON, err := scriptrt.GenerateModuleDocs(rt, scriptrt.JSONDocWithLocationGenerator())
	if err != nil {
		return nil, fmt.Errorf("generate module docs: %w", err)
	}

	var docs scriptrt.StarDocs
	if err := json.Unmarshal([]byte(docsJSON), &docs); err != nil {
		return nil, fmt.Errorf("parse module docs: %w", err)
	}
	return docs, nil
}

func mergeModuleDocs(baseDocs, moduleDocs scriptrt.StarDocs) scriptrt.StarDocs {
	mergedByName := make(map[string]scriptrt.StarModuleDoc, len(baseDocs)+len(moduleDocs))
	for _, doc := range baseDocs {
		mergedByName[doc.Name] = doc
	}
	for _, doc := range moduleDocs {
		mergedByName[doc.Name] = doc
	}

	merged := make(scriptrt.StarDocs, 0, len(mergedByName))
	for _, doc := range mergedByName {
		merged = append(merged, doc)
	}
	return merged
}

func Marshal(ref *Reference) ([]byte, error) {
	b, err := json.MarshalIndent(ref, "", "  ")
	if err != nil {
		return nil, fmt.Errorf("marshal reference: %w", err)
	}
	return append(b, '\n'), nil
}

func sortModuleDocs(docs []scriptrt.StarModuleDoc) {
	for i := range docs {
		sortModuleDoc(&docs[i])
	}
	slices.SortFunc(docs, func(a, b scriptrt.StarModuleDoc) int {
		return strings.Compare(a.Name, b.Name)
	})
}

func sortModuleDoc(doc *scriptrt.StarModuleDoc) {
	if doc.Constants == nil {
		doc.Constants = []scriptrt.StarGenericDoc{}
	}
	if doc.Functions == nil {
		doc.Functions = []scriptrt.StarFnDoc{}
	}
	if doc.Types == nil {
		doc.Types = []scriptrt.StarTypeDoc{}
	}

	slices.SortFunc(doc.Constants, func(a, b scriptrt.StarGenericDoc) int {
		return strings.Compare(a.Name, b.Name)
	})
	for i := range doc.Functions {
		normalizeFnDoc(&doc.Functions[i])
	}
	slices.SortFunc(doc.Functions, func(a, b scriptrt.StarFnDoc) int {
		return strings.Compare(a.Name, b.Name)
	})
	for i := range doc.Types {
		sortTypeDoc(&doc.Types[i])
	}
	slices.SortFunc(doc.Types, func(a, b scriptrt.StarTypeDoc) int {
		return strings.Compare(a.Name, b.Name)
	})
}

func sortTypeDoc(doc *scriptrt.StarTypeDoc) {
	if doc.Attributes == nil {
		doc.Attributes = []scriptrt.StarGenericDoc{}
	}
	if doc.Functions == nil {
		doc.Functions = []scriptrt.StarFnDoc{}
	}

	slices.SortFunc(doc.Attributes, func(a, b scriptrt.StarGenericDoc) int {
		return strings.Compare(a.Name, b.Name)
	})
	for i := range doc.Functions {
		normalizeFnDoc(&doc.Functions[i])
	}
	slices.SortFunc(doc.Functions, func(a, b scriptrt.StarFnDoc) int {
		return strings.Compare(a.Name, b.Name)
	})
}

func normalizeFnDoc(doc *scriptrt.StarFnDoc) {
	if doc.Params == nil {
		doc.Params = []scriptrt.StarGenericDoc{}
	}
	if doc.Returns == nil {
		doc.Returns = []scriptrt.StarGenericDoc{}
	}
}
