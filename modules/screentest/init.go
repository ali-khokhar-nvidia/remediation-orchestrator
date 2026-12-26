// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package screentest

import (
	"encoding/json"
	"fmt"
	"log/slog"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/history"
	httpmodule "github.com/dsx-ai-factory/remediation-orchestrator/modules/http"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/nautobot"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/nico"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/objectstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/results"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/sharedresultstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/slack"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/slurm"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

// init registers the screentest module with the platform module registry so a
// tenant admin can enable and configure it through the onboarding form rather
// than hand-editing TOML. The same descriptor backs the day-2 config-edit UI.
//
// No field is required at onboarding: execution parameters are pre-filled with
// the module's runtime defaults (kept in sync with applyRuntimeDefaults via the
// shared default* consts, asserted in init_test.go), and the sync, threshold,
// and notification features are opt-in and left blank. Operators retain full
// configurability of every ModuleConfig field via TOML.
//
// It also registers the results and screentest constructors that both loaders
// build from.
func init() {
	// results registers here because it cannot import the screentest metrics
	// bundle it reads.
	modules.RegisterConstruct(results.ModuleName, func(_ *results.ModuleConfig, _ *modules.Loader, infra modules.Infra, w worker.Worker) (scriptrt.Module, error) {
		metricsBundle, err := InitMetrics(infra.Config.Datacenter)
		if err != nil {
			return nil, err
		}
		return results.NewModule(results.ModuleConfig{}, infra.Pool, infra.Logger, w, metricsBundle.Parser, metricsBundle.Store)
	})
	modules.RegisterConstruct(ModuleName, newModuleFromConfig)
	modules.RegisterModuleDescriptor(ModuleName, modules.ModuleRegistration{
		ParseConfig: func(raw json.RawMessage) (modules.ModuleConfig, error) {
			// ModuleConfig.UnmarshalJSON bridges the two time.Duration fields.
			// TODO: move its negative-interval check into Validate.
			// UnmarshalJSON is the only place that check runs, so wizard and
			// loader input, which decode TOML through toml tags, skip it today.
			var c ModuleConfig
			if err := json.Unmarshal(raw, &c); err != nil {
				return nil, err
			}
			return &c, nil
		},
		ConfigDescriptor: &modules.ModuleConfigDescriptor{
			DisplayName: "Screen Test Module",
			Description: "Screen testing execution, node-health-history sync, threshold generation, and completion notifications. Default values are shown as placeholder hints; leave a field blank to keep the default.",
			FieldGroups: []modules.FormFieldGroup{
				{
					Label: "Execution",
					Rows: []modules.FormRow{
						{Fields: []modules.FormField{
							{ID: "screentest-max-parallel-tests", JSONPath: "max_parallel_tests", Label: "Max Parallel Tests", Type: "number", Placeholder: "50", HelpText: "Default maximum number of parallel test executions."},
							{ID: "screentest-max-parallel-tests-cap", JSONPath: "max_parallel_tests_cap", Label: "Max Parallel Tests Cap", Type: "number", Placeholder: "5000", HelpText: "Upper bound a user may set for parallel test executions."},
						}},
						{Fields: []modules.FormField{
							{ID: "screentest-retry-attempts", JSONPath: "retry_attempts", Label: "Retry Attempts", Type: "number", Placeholder: "3", HelpText: "Default number of retry attempts for failed tests."},
							{ID: "screentest-node-lock-cleanup-interval", JSONPath: "node_lock_cleanup_interval", Label: "Node Lock Cleanup Interval", Type: "duration", Placeholder: "10m", HelpText: "How often to clean up stale node locks (Go duration)."},
						}},
					},
				},
				{
					Label: "Shared Result Store Publisher",
					Rows: []modules.FormRow{
						{Fields: []modules.FormField{
							{ID: "screentest-publication-uri", JSONPath: "shared_result_store_publisher.publish_uri", Label: "Publish URI", Type: "text", Placeholder: "s3://example-results/screen-test-results/", HelpText: "Use https:// for a complete posting URL. For object storage, use s3:// or gs:// with the bucket and optional key prefix. Leave the publisher section unset to disable uploads."},
						}},
						{Fields: []modules.FormField{
							{ID: "screentest-shared-store-http-auth-profile", JSONPath: "shared_result_store_publisher.http_auth_profile", Label: "Optional HTTP Auth Profile", Type: "text", Placeholder: "e.g. shared_result_store", HelpText: "For HTTPS publication only: an existing modules.http.auth profile. Leave blank to send without a bearer token."},
						}},
						{Fields: []modules.FormField{
							{ID: "screentest-publication-s3-objectstore-module", JSONPath: "shared_result_store_publisher.s3_objectstore_module", Label: "S3 Objectstore Module", Type: "text", Placeholder: "objectstore_results", HelpText: "Required for s3:// publication. Select an S3 objectstore module configured for the URI bucket."},
						}},
						{Fields: []modules.FormField{
							{ID: "screentest-publication-gcs-objectstore-module", JSONPath: "shared_result_store_publisher.gcs_objectstore_module", Label: "GCS Objectstore Module", Type: "text", Placeholder: "objectstore_archive", HelpText: "Required for gs:// publication. Select a GCS objectstore module configured for the URI bucket."},
						}},
						{Fields: []modules.FormField{
							{ID: "screentest-publication-format", JSONPath: "shared_result_store_publisher.format", Label: "Publication Format", Type: "text", Placeholder: "raw", HelpText: "raw (default) sends original JSON; envelope adds indexed metadata. HTTP raw accepts 2xx; HTTP envelope requires 201 with status Created. Objectstore succeeds when upload completes. Publication does not confirm downstream ingestion."},
						}},
					},
				},
				// Node-history sync authentication belongs together in the full configuration.
				// Onboarding has no authentication enablement, credential, or scope fields,
				// so exposing only the provider tenant would imply authentication can be
				// configured here.
				{
					Label: "Node Health History Sync",
					Rows: []modules.FormRow{
						{Fields: []modules.FormField{
							{ID: "screentest-sync-node-health-history-enabled", JSONPath: "sync_node_health_history_enabled", Label: "Enable Node Health History Sync", Type: "checkbox", HelpText: "Periodically sync node health history from another Remediation Orchestrator instance."},
						}},
						{Fields: []modules.FormField{
							{ID: "screentest-sync-node-health-history-interval", JSONPath: "sync_node_health_history_interval", Label: "Sync Interval", Type: "duration", Placeholder: "30m", HelpText: "How often to sync node health history (Go duration). Only used when sync is enabled."},
							{ID: "screentest-sync-node-health-history-base-url", JSONPath: "sync_node_health_history_base_url", Label: "Source Base URL", Type: "text", Placeholder: "e.g. http://maestro:8080", HelpText: "Base URL of the Remediation Orchestrator instance serving node health history. Required when sync is enabled."},
						}},
					},
				},
				{
					Label: "Node Selection",
					Rows: []modules.FormRow{
						{Fields: []modules.FormField{
							{ID: "screentest-claim-scoped-selection-enabled", JSONPath: "claim_scoped_selection_enabled", Label: "Claim-Scoped Node Selection", Type: "checkbox", HelpText: "Scope every node selection to nodes claimed for validation in NICo (DSX-class deployments). Requires the nico module; loading nico alone does not enable this."},
						}},
					},
				},
				{
					Label: "Thresholds",
					Rows: []modules.FormRow{
						{Fields: []modules.FormField{
							{ID: "screentest-min-samples-for-threshold", JSONPath: "min_samples_for_threshold", Label: "Min Samples For Threshold", Type: "number", Placeholder: "50", HelpText: "Minimum sample count for an aggregate to be eligible for threshold generation."},
							{ID: "screentest-threshold-generation-cron", JSONPath: "threshold_generation_cron", Label: "Threshold Generation Cron", Type: "text", Placeholder: "e.g. 0 2 * * *", HelpText: "Cron expression driving daily threshold regeneration. Leave blank to disable the schedule."},
						}},
					},
				},
				{
					Label: "Notifications",
					Rows: []modules.FormRow{
						{Fields: []modules.FormField{
							{ID: "screentest-notification-slack-channel-v2", JSONPath: "notification_slack_channel_v2", Label: "Slack Notification Channel", Type: "text", Placeholder: "e.g. #screentest-alerts", HelpText: "Slack channel for run-completion notifications. Only set this on an instance whose Slack integration supports direct sends; setting it otherwise fails this module's load for the tenant. Leave blank to disable."},
						}},
					},
				},
			},
		},
	})
}

func newModuleFromConfig(cfg *ModuleConfig, l *modules.Loader, infra modules.Infra, w worker.Worker) (scriptrt.Module, error) {
	slurmMod, _, err := modules.LoadOptionalDependency[*slurm.Module](l, "slurm")
	if err != nil {
		return nil, err
	}
	nautobotMod, _, err := modules.LoadOptionalDependency[*nautobot.Module](l, "nautobot")
	if err != nil {
		return nil, err
	}
	nrMod, err := modules.LoadDependency[*noderegistry.Module](l, "noderegistry")
	if err != nil {
		return nil, err
	}
	topologyProvider, slurmProvider := pickTopologyProvider(infra.Logger, infra.Config.Datacenter, nrMod, slurmMod, nautobotMod)
	if topologyProvider == nil {
		// No topology provider is configured. Surface the not-configured
		// sentinel so LoadAll skips screentest instead of failing the whole
		// tenant runtime, the contract ModuleConfig.Dependencies documents.
		return nil, fmt.Errorf("screentest needs a topology provider: %w: %q, %q, or [modules.noderegistry] topology_provider = %q", modules.ErrDependencyNotConfigured, "slurm", "nautobot.topology", noderegistry.TopologyProviderPerNode)
	}
	if _, perNode := topologyProvider.(*noderegistry.PerNodeTopologyProvider); perNode {
		if groupingErr := cfg.disableSlurmTopologyGrouping(); groupingErr != nil {
			return nil, groupingErr
		}
	}
	resultsMod, err := modules.LoadDependency[*results.Module](l, results.ModuleName)
	if err != nil {
		return nil, err
	}
	// Optional: only the burnup chart reads the node census, and that page
	// 404s without it rather than blocking the whole module.
	historyMod, _, err := modules.LoadOptionalDependency[*history.Module](l, "history")
	if err != nil {
		return nil, err
	}
	// Assign only when history is configured: a nil *history.Module stored
	// in the interface would be non-nil at the interface level.
	var nodePresenceProvider NodePresenceProvider
	if historyMod != nil {
		nodePresenceProvider = historyMod
	}

	// Optional: only data-hall-scoped (DSX) node selection reads the claimed
	// set; selections without a data_hall never touch it.
	nicoMod, nicoConfigured, err := modules.LoadOptionalDependency[*nico.Module](l, "nico")
	if err != nil {
		return nil, err
	}
	// Assign only when nico is configured: a nil *nico.Module stored in the
	// interface would be non-nil at the interface level.
	var nicoProvider NicoProvider
	if nicoConfigured {
		nicoProvider = nicoMod
	}

	objectstoreMod, _, err := modules.LoadOptionalDependency[*objectstore.Module](l, "objectstore")
	if err != nil {
		return nil, err
	}
	// Retain an available HTTP module when publishing is disabled, because
	// in-flight workflows may replay a previously enabled configuration.
	httpMod, _, err := modules.LoadOptionalDependency[*httpmodule.Module](l, "http")
	if err != nil {
		return nil, fmt.Errorf("load shared result-store HTTP dependency: %w", err)
	}
	publisherOptions, err := loadPublisherObjectstore(l, infra, cfg.SharedResultStorePublisher)
	if err != nil {
		return nil, err
	}
	slackModule, slackConfigured, err := modules.LoadOptionalDependency[*slack.Module](l, "slack")
	if err != nil {
		return nil, err
	}
	// Assign only when slack is configured: a nil *slack.Module stored in the
	// interface would be a non-nil SlackSender wrapping a nil pointer, which
	// screentest's nil checks must not see.
	var slackSender SlackSender
	if slackConfigured {
		slackSender = slackModule
	}

	metricsBundle, err := InitMetrics(infra.Config.Datacenter)
	if err != nil {
		return nil, err
	}

	// The workflow-flavored constructor is enough: none of the methods of
	// core.Maestro below needs a Temporal client.
	m := infra.Maestro(w)
	wfOps := WorkflowOps{
		GetLatestScriptFn:          m.GetLatestScript,
		ExecuteChildWorkflowFn:     m.ExecuteChildWorkflow,
		QueryWorkflowResultFn:      m.QueryWorkflowResult,
		HasEntrypointFn:            m.HasEntrypoint,
		GetEntrypointsFn:           m.GetEntrypoints,
		GetEntrypointFn:            m.GetEntrypoint,
		GetEntrypointsByScriptIDFn: m.GetEntrypointsByScriptID,
		LoadEntrypointFn:           m.LoadEntrypoint,
		GetWorkflowArgsFn:          infra.GetWorkflowArgs,
	}

	return NewModule(
		cfg,
		w,
		infra.Logger,
		topologyProvider,
		slurmProvider,
		infra.Config.TemporalUIBaseURL,
		infra.Config.WorkflowLogsBaseURL,
		infra.Pool,
		infra.Store,
		nrMod,
		nodePresenceProvider,
		nicoProvider,
		infra.Config.Datacenter,
		infra.Config.MaestroHostname,
		objectstoreMod,
		httpMod,
		resultsMod,
		wfOps,
		slackSender,
		metricsBundle,
		infra.TenantWorkflowExecutor,
		publisherOptions...,
	)
}

// registryTopologySource yields the topology provider the registry's config
// declares, nil when it declares none. Satisfied by *noderegistry.Module.
type registryTopologySource interface {
	Topology() noderegistry.TopologyProvider
}

// pickTopologyProvider selects screentest's topology provider. The registry's
// explicit topology_provider declaration wins; otherwise whichever candidate
// module loaded, slurm first by decision.
func pickTopologyProvider(logger *slog.Logger, datacenter string, nodeRegistry registryTopologySource, slurmModule *slurm.Module, nautobotModule *nautobot.Module) (TopologyProvider, SlurmProvider) {
	if registryTopology := nodeRegistry.Topology(); registryTopology != nil {
		// Topology and reservations are separate roles: slurm stays the
		// reservation source when the registry answers topology (e.g.
		// Slinky). Assign only when non-nil: a nil *slurm.Module in the
		// interface would be non-nil at the interface level.
		var slurmProvider SlurmProvider
		if slurmModule != nil {
			slurmProvider = slurmModule
			logger.Info("screentest registry topology overrides slurm topology, slurm reservations kept", "datacenter", datacenter)
		}
		logger.Info("screentest topology provider selected", "provider", "noderegistry", "type", fmt.Sprintf("%T", registryTopology), "datacenter", datacenter)
		return registryTopology, slurmProvider
	}
	if slurmModule != nil {
		logger.Info("screentest topology provider selected", "provider", "slurm", "datacenter", datacenter)
		return slurmModule, slurmModule
	}
	if nautobotModule != nil && nautobotModule.HasTopology() {
		logger.Info("screentest topology provider selected", "provider", "nautobot", "datacenter", datacenter)
		return nautobotModule, nil
	}
	return nil, nil
}

func loadPublisherObjectstore(l *modules.Loader, infra modules.Infra, config *sharedresultstore.Config) ([]sharedresultstore.Option, error) {
	if config == nil {
		return nil, nil
	}
	resolved, err := config.Resolve()
	if err != nil {
		return nil, err
	}
	if resolved.TransportType() != sharedresultstore.TransportObjectstore || resolved.ObjectstoreModule == "objectstore" {
		return nil, nil
	}
	name := resolved.ObjectstoreModule
	setting := "modules.screentest.shared_result_store_publisher.s3_objectstore_module"
	if config.GCSObjectstoreModule != "" {
		setting = "modules.screentest.shared_result_store_publisher.gcs_objectstore_module"
	}
	store, loaded, err := modules.LoadConfiguredNamed[*objectstore.Module](l, infra, setting, name)
	if err != nil {
		return nil, fmt.Errorf("load publisher objectstore module %q: %w", name, err)
	}
	if !loaded {
		return nil, fmt.Errorf("publisher objectstore module %q is not available", name)
	}
	return []sharedresultstore.Option{sharedresultstore.WithObjectStore(name, store)}, nil
}
