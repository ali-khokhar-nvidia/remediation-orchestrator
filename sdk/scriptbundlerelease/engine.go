// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptbundlerelease

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/BurntSushi/toml"
	"github.com/google/uuid"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptbundle"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptruntimedigest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
)

const maxDeployDuration = 2 * time.Minute

// Store supplies the active runtime and atomically activates releases.
type Store interface {
	ReadBundleSnapshot(context.Context, uuid.UUID) (scriptbundle.Snapshot, error)
	ActivateBundleRelease(context.Context, ReleaseWrite) (Deployment, error)
}

// RuntimeBuilder returns the selected tenant's validation runtime for active TOML.
type RuntimeBuilder func(context.Context, uuid.UUID, string) (*scriptrt.Runtime, error)

// Engine validates, materializes, and atomically activates bundles.
type Engine struct {
	store          Store
	runtimeBuilder RuntimeBuilder
}

// New returns a bundle release engine.
func New(store Store, runtimeBuilder RuntimeBuilder) *Engine {
	return &Engine{
		store:          store,
		runtimeBuilder: runtimeBuilder,
	}
}

// Deploy activates payload when its release identity and generation allow it.
func (e *Engine) Deploy(
	ctx context.Context,
	tenantUUID uuid.UUID,
	payload scriptbundle.ScriptBundlePayload,
	baseGeneration int64,
	actor Actor,
) (Deployment, error) {
	return e.deploy(ctx, tenantUUID, payload, baseGeneration, actor, SourceUpload)
}

// DeployEdit activates an editor's complete bundle, including intentional removals.
func (e *Engine) DeployEdit(
	ctx context.Context,
	tenantUUID uuid.UUID,
	payload scriptbundle.ScriptBundlePayload,
	baseGeneration int64,
	actor Actor,
) (Deployment, error) {
	return e.deploy(ctx, tenantUUID, payload, baseGeneration, actor, SourceEdit)
}

func (e *Engine) deploy(
	ctx context.Context,
	tenantUUID uuid.UUID,
	payload scriptbundle.ScriptBundlePayload,
	baseGeneration int64,
	actor Actor,
	source WriteSource,
) (Deployment, error) {
	ctx, cancel := context.WithTimeout(ctx, maxDeployDuration)
	defer cancel()

	bundle, err := scriptbundle.Validate(ctx, payload)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return Deployment{}, ctxErr
		}
		return Deployment{}, fmt.Errorf("%w: %v", ErrInvalidBundle, err)
	}
	if err = validateActor(actor); err != nil {
		return Deployment{}, err
	}

	snapshot, err := e.store.ReadBundleSnapshot(ctx, tenantUUID)
	if err != nil {
		return Deployment{}, fmt.Errorf("read tenant script state: %w", err)
	}
	if snapshot.ConfigID == nil || snapshot.ConfigTOML == nil {
		return Deployment{}, ErrRuntimeNotConfigured
	}
	var config tenant.ParsedConfig
	if _, err = toml.Decode(*snapshot.ConfigTOML, &config); err != nil {
		return Deployment{}, fmt.Errorf("%w: %v", ErrInvalidRuntime, err)
	}
	if source == SourceUpload && !config.UploadsRemoveOmittedScripts {
		bundle, err = scriptbundle.PreserveOmitted(ctx, bundle, snapshot.Scripts)
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return Deployment{}, ctxErr
			}
			return Deployment{}, fmt.Errorf("%w: %v", ErrInvalidBundle, err)
		}
	}
	identity, err := releaseIdentity(bundle.Digest, *snapshot.ConfigTOML)
	if err != nil {
		return Deployment{}, err
	}
	runtime, err := e.runtimeBuilder(ctx, tenantUUID, *snapshot.ConfigTOML)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return Deployment{}, ctxErr
		}
		return Deployment{}, fmt.Errorf("%w: %v", ErrInvalidRuntime, err)
	}
	for _, name := range bundle.Payload.Manifest.Compatibility.RequiredModules {
		if !runtime.ModuleLoaded(name) {
			return Deployment{}, fmt.Errorf("%w: required module %q is not loaded", ErrInvalidRuntime, name)
		}
	}

	write, err := materialize(runtime, tenantUUID, actor, bundle)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return Deployment{}, ctxErr
		}
		return Deployment{}, fmt.Errorf("%w: %v", ErrInvalidBundle, err)
	}
	write.BaseGeneration = baseGeneration
	write.PreparedGeneration = snapshot.Generation
	write.Source = source
	write.RuntimeConfigID = *snapshot.ConfigID
	write.Identity = identity
	return e.store.ActivateBundleRelease(ctx, write)
}

func validateActor(actor Actor) error {
	if strings.TrimSpace(actor.Issuer) == "" || strings.TrimSpace(actor.Subject) == "" {
		return errors.New("release actor issuer and subject are required")
	}
	return nil
}

func materialize(
	runtime *scriptrt.Runtime,
	tenantUUID uuid.UUID,
	actor Actor,
	bundle *scriptbundle.Bundle,
) (ReleaseWrite, error) {
	manifest, err := json.Marshal(bundle.Payload.Manifest)
	if err != nil {
		return ReleaseWrite{}, fmt.Errorf("encode manifest: %w", err)
	}
	sessions, validationErrors := LoadScripts(runtime, tenantUUID, bundle)
	if len(validationErrors) != 0 {
		return ReleaseWrite{}, errors.Join(validationErrors...)
	}
	scripts := make([]ScriptWrite, 0, len(bundle.Scripts))
	for _, script := range bundle.Scripts {
		scripts = append(scripts, ScriptWrite{
			ID:           sessions[script.Name].GetScript().ID,
			Name:         script.Name,
			Contents:     script.Content,
			Dependencies: slices.Clone(script.Dependencies),
		})
	}

	entrypoints := make([]EntrypointWrite, 0)
	workflows := make(map[string]WorkflowWrite)
	for _, name := range bundle.DependencyOrder {
		entries, entryErr := sessions[name].GetEntrypoints()
		if entryErr != nil {
			return ReleaseWrite{}, fmt.Errorf("script %q entrypoints: %w", name, entryErr)
		}
		slices.SortFunc(entries, func(a, b *scriptrt.Entrypoint) int {
			if order := strings.Compare(string(a.Type()), string(b.Type())); order != 0 {
				return order
			}
			return strings.Compare(a.WorkflowName(), b.WorkflowName())
		})
		seenTypes := make(map[scriptrt.EntrypointType]struct{}, len(entries))
		for _, entrypoint := range entries {
			if _, seen := seenTypes[entrypoint.Type()]; !seen {
				entrypoints = append(entrypoints, EntrypointWrite{
					ScriptID: entrypoint.ScriptID(),
					Type:     entrypoint.Type(),
				})
				seenTypes[entrypoint.Type()] = struct{}{}
			}
			workflow := entrypoint.Workflow()
			key := name + "\x00" + workflow.MainFn.Name()
			workflows[key] = WorkflowWrite{
				ScriptName:     name,
				WorkflowName:   workflow.MainFn.Name(),
				MaxConcurrency: workflow.MaxConcurrency,
			}
		}
	}

	workflowWrites := make([]WorkflowWrite, 0, len(workflows))
	for _, workflow := range workflows {
		workflowWrites = append(workflowWrites, workflow)
	}
	slices.SortFunc(workflowWrites, func(a, b WorkflowWrite) int {
		if order := strings.Compare(a.ScriptName, b.ScriptName); order != 0 {
			return order
		}
		return strings.Compare(a.WorkflowName, b.WorkflowName)
	})

	return ReleaseWrite{
		TenantUUID:  tenantUUID,
		Manifest:    manifest,
		Actor:       actor,
		Scripts:     scripts,
		Entrypoints: entrypoints,
		Workflows:   workflowWrites,
	}, nil
}

// LoadScripts loads every bundle script on the tenant runtime exactly as
// activation does and returns the resulting sessions by script name. Scripts
// load in dependency order, collecting independent failures and skipping
// dependents of failed scripts. Plan uses this so it rejects what deploy would
// reject. No sessions are returned when any script fails validation.
func LoadScripts(
	runtime *scriptrt.Runtime,
	tenantUUID uuid.UUID,
	bundle *scriptbundle.Bundle,
) (map[string]*scriptrt.Session, []error) {
	scriptsByName := make(map[string]*scriptrt.Script, len(bundle.Scripts))
	dependenciesByName := make(map[string][]string, len(bundle.Scripts))
	createdAt := time.Now()
	for _, script := range bundle.Scripts {
		dependenciesByName[script.Name] = script.Dependencies
		scriptsByName[script.Name] = &scriptrt.Script{
			ID:             uuid.New(),
			CreatedAt:      createdAt,
			Name:           script.Name,
			Contents:       script.Content,
			ContentsSHA256: scriptrt.ContentsToHash(script.Content),
			TenantUUID:     tenantUUID,
		}
	}

	sessions := make(map[string]*scriptrt.Session, len(bundle.Scripts))
	// closures holds the scripts each loaded script loads, directly or not. A
	// session gets only its closure, as a script workflow run does.
	closures := make(map[string]map[string]*scriptrt.Script, len(bundle.Scripts))
	var validationErrors []error
	for _, name := range bundle.DependencyOrder {
		var failedDependencies []string
		for _, dependency := range dependenciesByName[name] {
			if _, loaded := sessions[dependency]; !loaded {
				failedDependencies = append(failedDependencies, dependency)
			}
		}
		if len(failedDependencies) != 0 {
			validationErrors = append(validationErrors, fmt.Errorf(
				"script %q was not validated because dependencies failed: %s",
				name, strings.Join(failedDependencies, ", "),
			))
			continue
		}
		closure := make(map[string]*scriptrt.Script)
		for _, dependency := range dependenciesByName[name] {
			closure[dependency] = scriptsByName[dependency]
			maps.Copy(closure, closures[dependency])
		}
		session, err := runtime.LoadScript(
			scriptsByName[name],
			scriptrt.WithMetadataValidationSession(),
			scriptrt.WithDependencyScripts(closure),
		)
		if err != nil {
			validationErrors = append(validationErrors, fmt.Errorf("script %q failed validation: %w", name, err))
			continue
		}
		sessions[name] = session
		closures[name] = closure
	}
	if len(validationErrors) != 0 {
		return nil, validationErrors
	}
	return sessions, nil
}

func releaseIdentity(
	bundleDigest scriptbundle.Digest,
	configTOML string,
) (scriptbundle.ReleaseIdentity, error) {
	runtimeDigestBytes, err := scriptruntimedigest.Compute(configTOML)
	if err != nil {
		return scriptbundle.ReleaseIdentity{}, fmt.Errorf("%w: %v", ErrInvalidRuntime, err)
	}
	return scriptbundle.ReleaseIdentity{
		BundleDigest:        bundleDigest,
		ScriptRuntimeDigest: scriptbundle.Digest(fmt.Sprintf("%x", runtimeDigestBytes)),
	}, nil
}
