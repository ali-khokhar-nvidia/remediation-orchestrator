// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package orchestration

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/knowledge"
	knowledgestar "github.com/dsx-ai-factory/remediation-orchestrator/sdk/knowledge/starlark"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

func (c *Controller) validateTrigger(trigger Trigger) error {
	if strings.TrimSpace(trigger.Source) == "" || strings.TrimSpace(trigger.FactName) == "" {
		return fmt.Errorf("trigger source and fact name are required")
	}
	if err := knowledgestar.ValidateFactSelector(trigger.Fact); err != nil {
		return err
	}
	if trigger.Source != trigger.Fact.System {
		return fmt.Errorf("trigger source differs from fact system")
	}
	for _, property := range slices.Sorted(maps.Keys(trigger.Match)) {
		if strings.TrimSpace(property) == "" {
			return fmt.Errorf("match property name must not be empty")
		}
	}
	return nil
}

// validateFact checks dispatch identity and filters; payload requirements belong to admission.
func validateFact(trigger Trigger, fact *knowledge.Fact) error {
	if fact == nil || strings.TrimSpace(fact.SystemKey) == "" || fact.ValidFrom.IsZero() {
		return fmt.Errorf("fact system key and observation time are required")
	}
	if fact.System != trigger.Source || !factMatches(fact.Properties, trigger.Match) {
		return fmt.Errorf("observation does not match fact %s.%s", trigger.Source, trigger.FactName)
	}
	if !factHasProperties(fact.Properties, trigger.Fact.Properties) {
		return fmt.Errorf("observation does not match selector %s.%s", trigger.Source, trigger.FactName)
	}
	return nil
}

// factQueryKey groups equivalent graph queries independently of catalog names or
// filter order. Repeated identical filters impose the same constraint as one.
func factQueryKey(fact *knowledge.Fact) (string, error) {
	properties := slices.Clone(fact.Properties)
	slices.SortFunc(properties, func(a, b knowledge.Property) int {
		if compared := strings.Compare(a.Type, b.Type); compared != 0 {
			return compared
		}
		return strings.Compare(a.Value, b.Value)
	})
	properties = slices.Compact(properties)
	if len(properties) == 0 {
		properties = nil
	}
	key, err := json.Marshal(struct {
		System     string
		Properties []knowledge.Property
	}{fact.System, properties})
	return string(key), err
}

func factMatches(properties []knowledge.Property, match map[string]string) bool {
	for property, wanted := range match {
		if !slices.Contains(properties, knowledge.Property{Type: property, Value: wanted}) {
			return false
		}
	}
	return true
}

func factHasProperties(properties, filters []knowledge.Property) bool {
	for _, filter := range filters {
		if !slices.Contains(properties, filter) {
			return false
		}
	}
	return true
}

func (c *Controller) queryFacts(ctx context.Context, trigger Trigger) ([]*knowledge.Fact, error) {
	tenantID, err := runTenantUUID(ctx)
	if err != nil {
		return nil, err
	}
	// Graph.Query matches any supplied property. One filter avoids multiplying
	// property rows; the complete selector is checked on each candidate below.
	properties := slices.Clone(trigger.Fact.Properties)
	if len(properties) > 1 {
		properties = properties[:1]
	}
	seq, _, err := c.config.Runtime.Graph.Query(ctx, &knowledge.Query{
		System: trigger.Fact.System, Properties: properties,
	})
	if err != nil {
		return nil, err
	}
	var facts []*knowledge.Fact
	for fact, factErr := range seq {
		if factErr != nil {
			return nil, factErr
		}
		if fact == nil {
			return nil, fmt.Errorf("knowledge graph returned a nil fact")
		}
		if fact.TenantUUID != tenantID {
			return nil, fmt.Errorf("knowledge graph returned a fact for a different tenant")
		}
		if !factHasProperties(fact.Properties, trigger.Fact.Properties) {
			continue
		}
		facts = append(facts, fact)
	}
	slices.SortFunc(facts, func(a, b *knowledge.Fact) int {
		if compared := b.ValidFrom.Compare(a.ValidFrom); compared != 0 {
			return compared
		}
		return strings.Compare(a.SystemKey, b.SystemKey)
	})
	return facts, nil
}

// workflowID separates registrations, providers, tenants, and observation times.
// Script revisions share the identity so editing a script does not readmit an
// unchanged fact; Run.ScriptID preserves the revision that actually launched.
func (c *Controller) workflowID(ctx context.Context, entrypoint *scriptrt.Entrypoint, fact *knowledge.Fact) (string, error) {
	tenantID, err := runTenantUUID(ctx)
	if err != nil {
		return "", err
	}
	key, err := json.Marshal([]string{
		tenantID.String(), c.orchestrationType, entrypoint.ScriptName(),
		entrypoint.Name(), fact.System, fact.SystemKey, fact.ValidFrom.UTC().Format(time.RFC3339Nano),
	})
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(key)
	return c.config.Runtime.WorkflowExecutor.ResolveID(ctx, workflowexec.LogicalID(fmt.Sprintf("%s-%x", c.orchestrationType, sum)))
}
