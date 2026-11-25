// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package screentest

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/touchless"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/slurm/slurmutil"
)

type phaseResetLookup struct {
	PipelineName string
	Phase        pipeline.PhaseType
}

func (sta *screentestActivities) resolvePhaseReset(ctx context.Context, args phaseResetLookup) (*pipeline.PhaseResetDefinition, error) {
	specs, err := pipeline.ActivePipelineSpecs(ctx, sta.module.pool, args.PipelineName)
	if err != nil {
		if errors.Is(err, pipeline.ErrResetValidation) {
			return nil, temporal.NewNonRetryableApplicationError(err.Error(), "InvalidArgument", err)
		}
		return nil, err
	}
	def := pipeline.PhaseResetDefinition{Scope: pipeline.PipelineScope{ScriptName: specs[0].ScriptName, EntrypointName: specs[0].EntrypointName}}
	for _, spec := range specs {
		phases, err := touchless.ResetPhasesFromSpec(spec.Spec, args.Phase)
		if err != nil {
			return nil, temporal.NewNonRetryableApplicationError(err.Error(), "InvalidArgument", err)
		}
		if def.Phases != nil && !reflect.DeepEqual(def.Phases, phases) {
			return nil, temporal.NewNonRetryableApplicationError(fmt.Sprintf("active definitions of %q disagree on reset to %q", args.PipelineName, args.Phase), "InvalidArgument", nil)
		}
		def.Phases = phases
	}
	return &def, nil
}

// The general-purpose Slurm enumerator skips empty elements. An operator's
// explicit selection must either resolve in full or fail before any writes.
var emptyHostlistElement = regexp.MustCompile(`(^|,|\[)\s*(,|\]|$)`)

func (m *Module) resetDomainToPhase(ctx workflow.Context, name, nodes, phase string) (map[string]any, error) {
	if strings.TrimSpace(name) == "" || strings.TrimSpace(phase) == "" {
		return nil, fmt.Errorf("pipeline_name and phase are required")
	}
	if m.nodeRegistryProvider == nil || m.getHostnamesInDomainFn == nil {
		return nil, fmt.Errorf("node registry and topology providers are required")
	}
	if emptyHostlistElement.MatchString(nodes) {
		return nil, fmt.Errorf("nodes must be a nonempty Slurm hostlist without empty elements")
	}
	seq, err := slurmutil.EnumerateNodeList(nodes)
	if err != nil {
		return nil, fmt.Errorf("invalid nodes: %w", err)
	}
	// The first host bounds expansion by real domain membership, even for a
	// mistyped range with millions of hosts. Only explicit members become targets.
	var domain string
	var members map[string]bool
	selected := map[string]bool{}
	for host := range seq {
		if members == nil {
			res, domainErr := m.getHostnamesInDomainFn(ctx, getHostnamesInDomainArgs{Hostname: host, RequireDomainName: true}).Get(ctx)
			if domainErr != nil {
				return nil, fmt.Errorf("resolve domain for %q: %w", host, domainErr)
			}
			if res == nil || strings.TrimSpace(res.DomainName) == "" {
				return nil, fmt.Errorf("no topology domain for %q", host)
			}
			domain = res.DomainName
			members = make(map[string]bool, len(res.Hostnames))
			for _, member := range res.Hostnames {
				members[member] = true
			}
		}
		if !members[host] {
			return nil, fmt.Errorf("hostname %q is not in domain %q", host, domain)
		}
		selected[host] = true
	}
	if len(selected) == 0 {
		return nil, fmt.Errorf("nodes selected no hosts")
	}
	hosts := slices.Sorted(maps.Keys(selected))
	// Some topology providers list a host in multiple domains. Verify the
	// canonical location of each selected host before writing.
	locations, err := m.NodeLocations(ctx, hosts)
	if err != nil {
		return nil, err
	}
	for _, host := range hosts {
		location, ok := locations[host]
		if !ok || location.DomainName == "" {
			return nil, fmt.Errorf("no topology domain for %q", host)
		}
		if location.DomainName != domain {
			return nil, fmt.Errorf("hostname %q belongs to domain %q, expected %q", host, location.DomainName, domain)
		}
	}
	ids, byID, missing, err := m.resolveResetTargets(ctx, hosts)
	if err != nil {
		return nil, err
	}
	if len(missing) > 0 {
		return nil, fmt.Errorf("hostnames missing from node registry: %v", missing)
	}
	if len(ids) != len(byID) {
		return nil, fmt.Errorf("selected hostnames resolve to duplicate node IDs")
	}
	slices.Sort(ids)
	def, err := m.resolvePhaseResetFn(ctx, phaseResetLookup{PipelineName: name, Phase: pipeline.PhaseType(phase)}).Get(ctx)
	if err != nil {
		return nil, err
	}
	at := workflow.Now(ctx).UTC().Truncate(time.Microsecond)
	_, err = m.resetDomainToPhaseFn(ctx, pipeline.ResetDomainToPhaseArgs{
		Definition:              *def,
		DomainName:              domain,
		DatacenterNodeIDs:       ids,
		DatacenterNodeHostnames: byID,
		CreatedBy:               resolveResetCreatedBy(ctx),
		ResetAt:                 at,
	}).Get(ctx)
	if err != nil {
		return nil, err
	}
	phases := make([]string, len(def.Phases))
	for i, part := range def.Phases {
		phases[i] = string(part.Phase)
	}
	return map[string]any{
		"pipeline_name":   name,
		"domain_name":     domain,
		"reset_hostnames": hosts,
		"phases":          phases,
		"reset_at":        at.Format(time.RFC3339Nano),
	}, nil
}
