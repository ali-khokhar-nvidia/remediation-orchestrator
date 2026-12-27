// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package knowledgestar

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/google/uuid"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/knowledge"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/starvalue"
)

// FactCatalog exposes named Knowledge Graph selectors as provider.facts.<name>.
// Names label registrations; selectors contain a system and fixed property values,
// without imposing a schema on observations published by the provider.
type FactCatalog struct {
	facts map[string]*knowledge.Fact
}

// NewFactCatalog snapshots provider selectors before exposing them to scripts.
func NewFactCatalog(facts map[string]*knowledge.Fact) (*FactCatalog, error) {
	catalog := &FactCatalog{facts: make(map[string]*knowledge.Fact, len(facts))}
	for _, name := range slices.Sorted(maps.Keys(facts)) {
		if strings.TrimSpace(name) == "" {
			return nil, fmt.Errorf("fact catalog name must not be empty")
		}
		fact := facts[name]
		if err := ValidateFactSelector(fact); err != nil {
			return nil, fmt.Errorf("fact %q: %w", name, err)
		}
		snapshot := *fact
		snapshot.Properties = slices.Clone(fact.Properties)
		catalog.facts[name] = &snapshot
	}
	return catalog, nil
}

// ValidateFactSelector rejects observation metadata that would be ambiguous in a
// provider selector. Empty property values and repeated properties remain valid.
func ValidateFactSelector(fact *knowledge.Fact) error {
	if fact == nil {
		return fmt.Errorf("fact selector is required")
	}
	if strings.TrimSpace(fact.System) == "" {
		return fmt.Errorf("fact selector system must not be empty")
	}
	if fact.ID != 0 || fact.TenantUUID != uuid.Nil || fact.SystemKey != "" || !fact.ValidFrom.IsZero() || fact.ValidTo != nil {
		return fmt.Errorf("fact selector must not contain observation identity or validity fields")
	}
	for _, property := range fact.Properties {
		if strings.TrimSpace(property.Type) == "" {
			return fmt.Errorf("fact selector property name must not be empty")
		}
	}
	return nil
}

// StarTypes registers the catalog and its presentation of Knowledge Graph selectors.
// Providers include these types when exposing a catalog to scripts.
func StarTypes() []scriptrt.StarType {
	return []scriptrt.StarType{
		scriptrt.MakeStarTypeWithName("A named Knowledge Graph selector.", &factValue{}, "knowledge.Fact"),
		scriptrt.MakeStarType("A provider's named Knowledge Graph selectors. Each provider supplies catalog members at runtime; see that module's facts attribute for available selector names. Runtime selectors are not listed in the generated Members section.", &FactCatalog{}),
	}
}

// Attrs preserves catalog labels without adding fields to knowledge.Fact.
func (c *FactCatalog) Attrs() scriptrt.StarDict {
	attrs := make(scriptrt.StarDict, len(c.facts))
	for name, fact := range c.facts {
		attrs[name] = scriptrt.MakeStarValue("Knowledge Graph fact selector.", &factValue{name: name, fact: fact})
	}
	return attrs
}

// factValue holds only presentation metadata; graph filters stay in knowledge.Fact.
type factValue struct {
	name string
	fact *knowledge.Fact
}

func (v *factValue) Attrs() scriptrt.StarDict {
	properties := make(map[string][]string)
	if v.fact != nil {
		for _, property := range v.fact.Properties {
			properties[property.Type] = append(properties[property.Type], property.Value)
		}
	}
	system := ""
	if v.fact != nil {
		system = v.fact.System
	}
	return scriptrt.StarDict{
		"name":       scriptrt.MakeStarValue("Catalog label retained in run metadata.", v.name),
		"system":     scriptrt.MakeStarValue("Provider publishing matching observations.", system),
		"properties": scriptrt.MakeStarValue("Fixed property values required by this selector.", properties),
	}
}

// FactFromStarValue recovers a provider selector and its catalog label for
// registration. The returned selector is read-only; consumers must snapshot it.
func FactFromStarValue(value starvalue.Value) (string, *knowledge.Fact, error) {
	raw, err := scriptrt.FromStarValue(value)
	if err != nil {
		return "", nil, err
	}
	named, ok := raw.(*factValue)
	if !ok {
		return "", nil, fmt.Errorf("fact must be a Knowledge Graph selector from a provider catalog")
	}
	return named.name, named.fact, nil
}
