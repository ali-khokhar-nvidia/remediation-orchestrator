// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package config

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/BurntSushi/toml"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/rbac"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalstorage"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
)

// Accepted values for Config.AuthorizationProvider. The empty string behaves like AuthorizationProviderNone.
// The option's allowed list in newConfigOptions decides what is accepted.
const (
	AuthorizationProviderNone = "none"
	AuthorizationProviderRBAC = "rbac"
)

// InvalidOptionError reports a configuration value outside the option's accepted set. The value can
// come from the flag, the environment variable or the default, so the error names both inputs.
type InvalidOptionError struct {
	Flag    string
	Env     string
	Value   string
	Allowed []string
}

func (e *InvalidOptionError) Error() string {
	return fmt.Sprintf("invalid value %q for -%s (%s): must be one of %q", e.Value, e.Flag, e.Env, e.Allowed)
}

type Config struct {
	ConfigFile                      string
	SiteConfigFile                  string
	SiteRoleMapping                 *rbac.RoleMapping
	TemporalURI                     string
	TemporalNamespace               string // Temporal namespace; empty means SDK default ("default")
	TemporalAPIKey                  string // Temporal API key; empty uses unauthenticated local/self-hosted Temporal
	TemporalPayloadCompression      bool
	TemporalExternalStorage         temporalstorage.Config
	TemporalTLSEnabled              bool   // Enable mTLS for the Temporal client connection
	TemporalTLSCertFile             string // Path to the client certificate presented to Temporal
	TemporalTLSKeyFile              string // Path to the private key for the client certificate
	TemporalTLSCAFile               string // Path to the CA bundle used to verify Temporal's server certificate
	TemporalTLSServerName           string // Expected server name on Temporal's certificate (overrides SNI from host)
	TemporalStickyWorkflowCacheSize int    // Positive values override the Temporal SDK default
	TemporalTaskPollerCount         int    // Workflow and activity task pollers per worker
	GoMemoryLimitRatio              float64
	GoMemoryLimitRefreshInterval    time.Duration
	DBConnectionString              string
	DBPoolMaxConnections            int
	LoadScriptsFromFolder           string
	LoadLatestScriptsAtStartup      string
	OpenTelemetryMetricsDestination string
	OpenTelemetryTracesDestination  string
	PopulateSlurmDB                 bool   // Flag to populate Slurm DB with test data
	SyncSlurmDBToNodeRegistry       bool   // Flag to sync Slurm DB to NodeRegistry DB after generating test data
	SlurmTestNodeCount              int    // Number of test nodes to create in Slurm DB
	PopulateHistoryDB               bool   // Flag to populate History DB with test data
	HistoryTestNodeCount            int    // Number of nodes to create history for
	PopulateSeedType                string // When populating: "h100" (gpu-x100 / mixed CPU-GPU) or "nvl72" (nvl72001-T01 rack-style). Default is h100 when unset.
	PopulateNodeCount               int    // When > 0, use for both Slurm and History node count when populating (optional)
	PopulateNodeRegistryDB          bool   // Flag to populate NodeRegistry DB with test data
	NodeRegistryTestNodeCount       int    // Number of test nodes to create in NodeRegistry DB
	RequireUIAuth                   bool   // Flag to require authentication for UI access
	DexIssuerURL                    string // Dex OIDC issuer URL; empty disables Dex auth
	DexClientID                     string // Dex client ID for token audience validation
	EnvironmentID                   string // Stable deployment identifier supplied by the deployment configuration
	MaestroHostname                 string // Hostname for the Remediation Orchestrator instance (not used for listening)
	MaestroListenAddress            string // Address for the Remediation Orchestrator instance to listen on
	MaestroListenPort               int    // Port for the Remediation Orchestrator instance to listen on
	EnableAgentCallHome             bool   // Keeps Agent sessions and replica forwarding under one mTLS and lifecycle policy
	AgentCallHomeListenAddress      string
	AgentCallHomeListenPort         int
	AgentCallHomeReplicaID          string
	AgentCallHomeReplicaDNSDomain   string
	AgentCallHomeReplicaTLSName     string
	AgentCallHomeTrustDomain        string
	AgentCallHomeTLSCertFile        string
	AgentCallHomeTLSKeyFile         string
	AgentCallHomeTLSCAFile          string
	AgentCallHomeHeartbeatInterval  time.Duration
	AgentCallHomeLeaseDuration      time.Duration
	AgentCallHomeOperationTimeout   time.Duration
	FrontendDevServerHost           string        // Host for the frontend dev server (default: localhost)
	FrontendDevServerPort           int           // Port for the frontend dev server; 0 = production mode (use manifest)
	StaticDir                       string        // Filesystem path for frontend production assets (e.g. /var/static in OCI)
	DexBackendURL                   string        // Internal Dex address for proxy + token exchange; empty = no browser login
	DexGRPCAddr                     string        // Dex gRPC address for listing connectors
	DexClientSecret                 string        // OAuth2 client secret
	AuthRedirectURL                 string        // OAuth2 callback URL (e.g. https://maestro.example.com/auth/callback)
	DisableNVProxyAuth              bool          // Remove NVProxy from chain
	EnableOIDCAuth                  bool          // Accept OIDC bearer tokens from a trusted JWT issuer
	EnableTeleportAuth              bool          // Add the validated Teleport-Jwt-Assertion provider to the chain
	EnableKubernetesAuth            bool          // Validate ServiceAccount tokens using Kubernetes TokenReview
	KubernetesAuthIssuer            string        // ServiceAccount token issuer used to select Kubernetes authentication
	KubernetesAuthAudience          string        // Required audience for ServiceAccount tokens
	KubernetesAuthReviewTimeout     time.Duration // Deadline for Kubernetes token validation
	TeleportIssuer                  string        // Expected Teleport JWT issuer
	TeleportAudience                string        // Expected Teleport application audience
	TeleportJWKSURL                 string        // Teleport JWKS URL; empty derives it from the issuer
	TrustedJWTIssuers               string        // JSON array of {issuer, audience, jwksUrl} that NVProxy and OIDC tokens must verify against
	EnablePprof                     bool          // Serve Go runtime profiles on the loopback interface
	DisableStartupSchemaMigrations  bool          // Verify schema version instead of migrating during serving startup
	UseStructuredLogging            bool          // Flag to use structured logging; ONLY FOR LOCAL DEVELOPMENT
	EnableOnboardingUI              bool          // Flag to enable the tenant onboarding UI at /onboarding
	EnableDynamicModules            bool          // Enable dynamic module loading via TOML config
	AmplitudeAPIKey                 string        // Amplitude analytics API key; empty disables tracking
	AuthorizationProvider           string        // Authorization provider: "none" (default) or "" disables authorization, "rbac" enables built-in RBAC
	SiteAdminGroups                 string        // Comma-separated OIDC groups allowed to administer tenants across the deployment
	TenantReaperStaleAfterDays      int           // Days a tenant may sit in configuring with no updates before the reaper soft-deletes it
	TenantReaperIntervalHours       int           // How often, in hours, the onboarding reaper runs

	TemporalResourceTunerTargetMemory         float64       // Target memory utilization for the Temporal resource-based worker tuner
	TemporalResourceTunerTargetCPU            float64       // Target CPU utilization for the Temporal resource-based worker tuner
	TemporalResourceTunerActivityRampThrottle time.Duration // Minimum delay between activity slot issuances
}

// configOption represents a generic configuration option that can be set via flag or environment variable
type configOption[T comparable] struct {
	destination   *T
	defaultValue  T
	description   string
	flagName      string
	envName       string
	parseEnvValue func(string) (T, error) // Optional override for the legacy environment parser.
	allowed       []T                     // Optional closed set; the resolved value must be one of these.
}

type configOptions struct {
	stringOptions   []configOption[string]
	boolOptions     []configOption[bool]
	intOptions      []configOption[int]
	float64Options  []configOption[float64]
	durationOptions []configOption[time.Duration]
}

func (options configOptions) registerFlags(fs *flag.FlagSet) {
	for _, opt := range options.stringOptions {
		fs.StringVar(opt.destination, opt.flagName, opt.defaultValue, opt.description)
	}

	for _, opt := range options.boolOptions {
		fs.BoolVar(opt.destination, opt.flagName, opt.defaultValue, opt.description)
	}

	for _, opt := range options.intOptions {
		fs.IntVar(opt.destination, opt.flagName, opt.defaultValue, opt.description)
	}

	for _, opt := range options.float64Options {
		fs.Float64Var(opt.destination, opt.flagName, opt.defaultValue, opt.description)
	}

	for _, opt := range options.durationOptions {
		fs.DurationVar(opt.destination, opt.flagName, opt.defaultValue, opt.description)
	}
}

func (options configOptions) processEnvVars(fs *flag.FlagSet) error {
	explicitFlags := map[string]bool{}
	fs.Visit(func(visitedFlag *flag.Flag) {
		explicitFlags[visitedFlag.Name] = true
	})

	if err := processEnvVars(options.stringOptions, explicitFlags); err != nil {
		return err
	}
	if err := processEnvVars(options.boolOptions, explicitFlags); err != nil {
		return err
	}
	if err := processEnvVars(options.intOptions, explicitFlags); err != nil {
		return err
	}
	if err := processEnvVars(options.float64Options, explicitFlags); err != nil {
		return err
	}
	if err := processEnvVars(options.durationOptions, explicitFlags); err != nil {
		return err
	}
	// Validated only after every override is applied, so a rejected value still leaves the rest
	// of the config, such as the log settings, loaded.
	return errors.Join(
		validateAllowed(options.stringOptions),
		validateAllowed(options.boolOptions),
		validateAllowed(options.intOptions),
		validateAllowed(options.float64Options),
		validateAllowed(options.durationOptions),
	)
}

// NewConfigFromFlagSet creates a config and registers all config flags on fs.
func NewConfigFromFlagSet(fs *flag.FlagSet) *Config {
	c := Config{}
	newConfigOptions(&c).registerFlags(fs)
	return &c
}

// FinalizeConfigFromFlagsAndEnv applies environment variables after command-line flags are parsed,
// rejects values outside an option's allowed set and loads site policy before commands can change
// the database.
func FinalizeConfigFromFlagsAndEnv(c *Config, fs *flag.FlagSet) error {
	if err := newConfigOptions(c).processEnvVars(fs); err != nil {
		return err
	}
	if c.AuthorizationProvider == AuthorizationProviderRBAC && c.SiteConfigFile != "" {
		path := c.SiteConfigFile
		// Serving startup changes to the workspace directory under bazel run.
		if workspaceDir := os.Getenv("BUILD_WORKSPACE_DIRECTORY"); workspaceDir != "" && !filepath.IsAbs(path) {
			path = filepath.Join(workspaceDir, path)
		}
		mapping, err := loadSiteRoleMappingFile(path)
		if err != nil {
			return fmt.Errorf("configure site RBAC: %w", err)
		}
		c.SiteRoleMapping = mapping
	}
	return nil
}

func newConfigOptions(c *Config) configOptions {
	stringOptions := []configOption[string]{
		{
			destination:  &c.ConfigFile,
			defaultValue: "config_files/local_config.toml",
			description:  "path to config file",
			flagName:     "config",
			envName:      "MAESTRO_CONFIG_FILE",
		},
		{
			destination:  &c.TemporalURI,
			defaultValue: "127.0.0.1:7233", // an empty string will tell temporal to use reasonable defaults for local dev
			description:  "URI for temporal server",
			flagName:     "temporal-uri",
			envName:      "MAESTRO_TEMPORAL_URI",
		},
		{
			destination:  &c.TemporalNamespace,
			defaultValue: "",
			description:  "Temporal namespace for the worker and client (empty uses the SDK default \"default\")",
			flagName:     "temporal-namespace",
			envName:      "MAESTRO_TEMPORAL_NAMESPACE",
		},
		{
			destination:  &c.TemporalAPIKey,
			defaultValue: "",
			description:  "Temporal API key; when set, Remediation Orchestrator uses API key credentials and TLS for the Temporal client",
			flagName:     "temporal-api-key",
			envName:      "MAESTRO_TEMPORAL_API_KEY",
		},
		{
			destination:  &c.TemporalTLSCertFile,
			defaultValue: "",
			description:  "path to the client certificate file for mTLS with Temporal",
			flagName:     "temporal-tls-cert-file",
			envName:      "MAESTRO_TEMPORAL_TLS_CERT_FILE",
		},
		{
			destination:  &c.TemporalTLSKeyFile,
			defaultValue: "",
			description:  "path to the private key file for mTLS with Temporal",
			flagName:     "temporal-tls-key-file",
			envName:      "MAESTRO_TEMPORAL_TLS_KEY_FILE",
		},
		{
			destination:  &c.TemporalTLSCAFile,
			defaultValue: "",
			description:  "path to the CA bundle file used to verify Temporal's server certificate",
			flagName:     "temporal-tls-ca-file",
			envName:      "MAESTRO_TEMPORAL_TLS_CA_FILE",
		},
		{
			destination:  &c.TemporalTLSServerName,
			defaultValue: "",
			description:  "expected server name on Temporal's TLS certificate; overrides SNI derived from the host",
			flagName:     "temporal-tls-server-name",
			envName:      "MAESTRO_TEMPORAL_TLS_SERVER_NAME",
		},
		{
			destination:  &c.DBConnectionString,
			defaultValue: "user=maestro password=maestro host=127.0.0.1 port=5432 dbname=maestro", // an empty string will tell temporal to use reasonable defaults for local dev
			description:  "connection string for the Remediation Orchestrator Postgres database",
			flagName:     "db-connection-string",
			envName:      "MAESTRO_DB_CONNECTION_STRING",
		},
		{
			destination:  &c.LoadScriptsFromFolder,
			defaultValue: "",
			description:  "folder to load scripts from upon program startup. this probably shouldn't be set to anything in an actual prod environment, as we want to be more careful about script versioning",
			flagName:     "load-scripts-from-folder",
			envName:      "MAESTRO_LOAD_SCRIPTS_FROM_FOLDER",
		},
		{
			destination:  &c.LoadLatestScriptsAtStartup,
			defaultValue: "",
			description:  "load the latest scripts at startup",
			flagName:     "load-latest-scripts-at-startup",
			envName:      "MAESTRO_LOAD_LATEST_SCRIPTS_AT_STARTUP",
		},
		{
			destination:  &c.OpenTelemetryMetricsDestination,
			defaultValue: "127.0.0.1:4318",
			description:  "endpoint to send opentelemetry metrics",
			flagName:     "open-telemetry-metrics-destination",
			envName:      "MAESTRO_OPEN_TELEMETRY_METRICS_DESTINATION",
		},
		{
			destination:  &c.OpenTelemetryTracesDestination,
			defaultValue: "127.0.0.1:4318",
			description:  "endpoint to send opentelemetry traces",
			flagName:     "open-telemetry-traces-destination",
			envName:      "MAESTRO_OPEN_TELEMETRY_TRACES_DESTINATION",
		},
		{
			destination:  &c.EnvironmentID,
			defaultValue: "",
			description:  "stable identifier for the Remediation Orchestrator deployment",
			flagName:     "environment-id",
			envName:      "MAESTRO_ENVIRONMENT_ID",
		},
		{
			destination:  &c.MaestroHostname,
			defaultValue: "localhost:6787",
			description:  "hostname for the Remediation Orchestrator instance",
			flagName:     "maestro-hostname",
			envName:      "MAESTRO_HOST",
		},
		{
			destination:  &c.MaestroListenAddress,
			defaultValue: "0.0.0.0",
			description:  "address for the Remediation Orchestrator instance to listen on",
			flagName:     "maestro-listen-address",
			envName:      "MAESTRO_LISTEN_ADDRESS",
		},
		{
			destination:  &c.AgentCallHomeListenAddress,
			defaultValue: "0.0.0.0",
			description:  "address for the Agent call-home gRPC server to listen on",
			flagName:     "agent-call-home-listen-address",
			envName:      "MAESTRO_AGENT_CALL_HOME_LISTEN_ADDRESS",
		},
		{
			destination:  &c.AgentCallHomeReplicaID,
			defaultValue: "",
			description:  "stable DNS-label identity of this Remediation Orchestrator replica",
			flagName:     "agent-call-home-replica-id",
			envName:      "MAESTRO_AGENT_CALL_HOME_REPLICA_ID",
		},
		{
			destination:  &c.AgentCallHomeReplicaDNSDomain,
			defaultValue: "",
			description:  "DNS suffix used to reach individual Remediation Orchestrator replicas for call-home forwarding",
			flagName:     "agent-call-home-replica-dns-domain",
			envName:      "MAESTRO_AGENT_CALL_HOME_REPLICA_DNS_DOMAIN",
		},
		{
			destination:  &c.AgentCallHomeReplicaTLSName,
			defaultValue: "",
			description:  "optional TLS server name used to verify Remediation Orchestrator replicas during call-home forwarding",
			flagName:     "agent-call-home-replica-tls-server-name",
			envName:      "MAESTRO_AGENT_CALL_HOME_REPLICA_TLS_SERVER_NAME",
		},
		{
			destination:  &c.AgentCallHomeTrustDomain,
			defaultValue: "",
			description:  "SPIFFE trust domain asserted by Agent and Remediation Orchestrator replica certificates",
			flagName:     "agent-call-home-trust-domain",
			envName:      "MAESTRO_AGENT_CALL_HOME_TRUST_DOMAIN",
		},
		{
			destination:  &c.AgentCallHomeTLSCertFile,
			defaultValue: "",
			description:  "path to the certificate presented by this Remediation Orchestrator replica for call-home mTLS",
			flagName:     "agent-call-home-tls-cert-file",
			envName:      "MAESTRO_AGENT_CALL_HOME_TLS_CERT_FILE",
		},
		{
			destination:  &c.AgentCallHomeTLSKeyFile,
			defaultValue: "",
			description:  "path to the private key for this Remediation Orchestrator replica's call-home certificate",
			flagName:     "agent-call-home-tls-key-file",
			envName:      "MAESTRO_AGENT_CALL_HOME_TLS_KEY_FILE",
		},
		{
			destination:  &c.AgentCallHomeTLSCAFile,
			defaultValue: "",
			description:  "path to the CA bundle used to verify call-home peers and Remediation Orchestrator servers",
			flagName:     "agent-call-home-tls-ca-file",
			envName:      "MAESTRO_AGENT_CALL_HOME_TLS_CA_FILE",
		},
		{
			destination:  &c.StaticDir,
			defaultValue: "/var/static",
			description:  "filesystem path for frontend production assets (OCI layer mount point)",
			flagName:     "static-dir",
			envName:      "MAESTRO_STATIC_DIR",
		},
		{
			destination:  &c.PopulateSeedType,
			defaultValue: "",
			description:  "seed topology when populating Slurm/History: \"h100\" (gpu-x100 / mixed CPU-GPU) or \"nvl72\" (nvl72001-T01 rack-style). Default is h100 when unset.",
			flagName:     "populate-seed-type",
			envName:      "MAESTRO_POPULATE_SEED_TYPE",
		},
		{
			destination:  &c.DexIssuerURL,
			defaultValue: "",
			description:  "dex OIDC issuer URL for token validation (empty disables dex auth)",
			flagName:     "dex-issuer-url",
			envName:      "MAESTRO_DEX_ISSUER_URL",
		},
		{
			destination:  &c.DexClientID,
			defaultValue: "maestro",
			description:  "dex client ID for token audience validation",
			flagName:     "dex-client-id",
			envName:      "MAESTRO_DEX_CLIENT_ID",
		},
		{
			destination:  &c.FrontendDevServerHost,
			defaultValue: "localhost",
			description:  "host for the frontend dev server",
			flagName:     "frontend-dev-server-host",
			envName:      "MAESTRO_FRONTEND_DEV_SERVER_HOST",
		},
		{
			destination:  &c.DexBackendURL,
			defaultValue: "",
			description:  "internal Dex address for proxy and token exchange (empty disables browser login)",
			flagName:     "dex-backend-url",
			envName:      "MAESTRO_DEX_BACKEND_URL",
		},
		{
			destination:  &c.DexGRPCAddr,
			defaultValue: "",
			description:  "Dex gRPC address for listing SSO connectors on the login page",
			flagName:     "dex-grpc-addr",
			envName:      "MAESTRO_DEX_GRPC_ADDR",
		},
		{
			destination:  &c.DexClientSecret,
			defaultValue: "",
			description:  "OAuth2 client secret for Dex token exchange",
			flagName:     "dex-client-secret",
			envName:      "MAESTRO_DEX_CLIENT_SECRET",
		},
		{
			destination:  &c.AuthRedirectURL,
			defaultValue: "http://localhost:6787/auth/callback",
			description:  "OAuth2 callback URL for Dex token exchange (must match Dex staticClients redirectURIs)",
			flagName:     "auth-redirect-url",
			envName:      "MAESTRO_AUTH_REDIRECT_URL",
		},
		{
			destination:  &c.AmplitudeAPIKey,
			defaultValue: "",
			description:  "Amplitude analytics API key; empty disables frontend tracking",
			flagName:     "amplitude-api-key",
			envName:      "MAESTRO_AMPLITUDE_API_KEY",
		},
		{
			destination:  &c.AuthorizationProvider,
			defaultValue: AuthorizationProviderNone,
			description:  fmt.Sprintf("authorization provider: %q (allow all) or %q (built-in RBAC)", AuthorizationProviderNone, AuthorizationProviderRBAC),
			flagName:     "authorization-provider",
			envName:      "MAESTRO_AUTHORIZATION_PROVIDER",
			allowed:      []string{AuthorizationProviderNone, AuthorizationProviderRBAC, ""},
		},
		{
			destination:  &c.SiteAdminGroups,
			defaultValue: "",
			description:  "comma-separated OIDC groups allowed to administer tenants across the deployment; set when authorization-provider is rbac",
			flagName:     "site-admin-groups",
			envName:      "MAESTRO_SITE_ADMIN_GROUPS",
		},
		{
			destination:  &c.SiteConfigFile,
			defaultValue: "",
			description:  "path to site-wide role-mapping TOML loaded at startup; requires RBAC authorization",
			flagName:     "site-config",
			envName:      "MAESTRO_SITE_CONFIG_FILE",
		},
		{
			destination:  &c.KubernetesAuthIssuer,
			defaultValue: "",
			description:  "ServiceAccount token issuer; required when Kubernetes authentication is enabled",
			flagName:     "kubernetes-auth-issuer",
			envName:      "MAESTRO_KUBERNETES_AUTH_ISSUER",
		},
		{
			destination:  &c.KubernetesAuthAudience,
			defaultValue: "",
			description:  "required ServiceAccount token audience; required when Kubernetes authentication is enabled",
			flagName:     "kubernetes-auth-audience",
			envName:      "MAESTRO_KUBERNETES_AUTH_AUDIENCE",
		},
		{
			destination:  &c.TeleportIssuer,
			defaultValue: "",
			description:  "expected Teleport JWT issuer; required when Teleport authentication is enabled",
			flagName:     "teleport-issuer",
			envName:      "MAESTRO_TELEPORT_ISSUER",
		},
		{
			destination:  &c.TeleportAudience,
			defaultValue: "",
			description:  "expected Teleport application JWT audience; required when Teleport authentication is enabled",
			flagName:     "teleport-audience",
			envName:      "MAESTRO_TELEPORT_AUDIENCE",
		},
		{
			destination:  &c.TeleportJWKSURL,
			defaultValue: "",
			description:  "Teleport JWKS URL; empty uses https://<issuer>/.well-known/jwks.json",
			flagName:     "teleport-jwks-url",
			envName:      "MAESTRO_TELEPORT_JWKS_URL",
		},
		{
			destination:  &c.TrustedJWTIssuers,
			defaultValue: "",
			description:  "JSON array of {issuer, audience, jwksUrl} objects, one per issuer; NVProxy and OIDC tokens must verify against their issuer's object",
			flagName:     "trusted-jwt-issuers",
			envName:      "MAESTRO_TRUSTED_JWT_ISSUERS",
		},
	}

	boolOptions := []configOption[bool]{
		{
			destination:  &c.TemporalPayloadCompression,
			defaultValue: true,
			description:  "compress Temporal payloads when smaller; applies to all tenants and requires a restart",
			flagName:     "temporal-payload-compression",
			envName:      "MAESTRO_TEMPORAL_PAYLOAD_COMPRESSION",
		},
		{
			destination:  &c.EnableAgentCallHome,
			defaultValue: false,
			description:  "accept outbound Agent call-home sessions over authenticated gRPC",
			flagName:     "enable-agent-call-home",
			envName:      "MAESTRO_ENABLE_AGENT_CALL_HOME",
		},
		{
			destination:  &c.TemporalTLSEnabled,
			defaultValue: false,
			description:  "enable mTLS for the Temporal client; requires temporal-tls-cert-file and temporal-tls-key-file",
			flagName:     "temporal-tls-enabled",
			envName:      "MAESTRO_TEMPORAL_TLS_ENABLED",
		},
		{
			destination:  &c.RequireUIAuth,
			defaultValue: false,
			description:  "whether to require authentication for UI access (set to true in production, default false for local development)",
			flagName:     "require-ui-auth",
			envName:      "MAESTRO_REQUIRE_UI_AUTH",
		},
		{
			destination:  &c.PopulateSlurmDB,
			defaultValue: false,
			description:  "populate the Slurm database with test data for UI development",
			flagName:     "populate-slurm-db",
			envName:      "MAESTRO_POPULATE_SLURM_DB",
		},
		{
			destination:  &c.SyncSlurmDBToNodeRegistry,
			defaultValue: false,
			description:  "sync the Slurm database to the NodeRegistry DB after generating test data",
			flagName:     "sync-slurm-to-noderegistry",
			envName:      "MAESTRO_SYNC_SLURM_DB_TO_NODEREGISTRY",
		},
		{
			destination:  &c.PopulateHistoryDB,
			defaultValue: false,
			description:  "populate the node history database with test data for UI development",
			flagName:     "populate-history-db",
			envName:      "MAESTRO_POPULATE_HISTORY_DB",
		},
		{
			destination:  &c.UseStructuredLogging,
			defaultValue: false,
			description:  "use structured logging, useful in deployed environments that use log aggregation",
			flagName:     "use-structured-logging",
			envName:      "MAESTRO_USE_STRUCTURED_LOGGING",
		},
		{
			destination:  &c.DisableStartupSchemaMigrations,
			defaultValue: false,
			description:  "verify schema version instead of running migrations during serving startup",
			flagName:     "disable-startup-schema-migrations",
			envName:      "MAESTRO_DISABLE_STARTUP_SCHEMA_MIGRATIONS",
		},
		{
			destination:  &c.EnableOnboardingUI,
			defaultValue: false,
			description:  "enable the tenant onboarding UI at /onboarding",
			flagName:     "enable-onboarding-ui",
			envName:      "MAESTRO_ENABLE_ONBOARDING_UI",
		},
		{
			destination:  &c.PopulateNodeRegistryDB,
			defaultValue: false,
			description:  "populate the node registry database with test data for UI development",
			flagName:     "populate-noderegistry-db",
			envName:      "MAESTRO_POPULATE_NODEREGISTRY_DB",
		},
		{
			destination:  &c.EnableDynamicModules,
			defaultValue: false,
			description:  "enable dynamic module loading via tenant TOML config",
			flagName:     "enable-dynamic-modules",
			envName:      "MAESTRO_ENABLE_DYNAMIC_MODULES",
		},
		{
			destination:  &c.DisableNVProxyAuth,
			defaultValue: true,
			description:  "disable NVProxy header and cookie authentication (false requires trusted JWT issuers)",
			flagName:     "disable-nvproxy-auth",
			envName:      "MAESTRO_DISABLE_NVPROXY_AUTH",
		},
		{
			destination:  &c.EnableOIDCAuth,
			defaultValue: false,
			description:  "accept OIDC bearer tokens that verify against the trusted JWT issuers (set true only behind an exclusive validating proxy)",
			flagName:     "enable-oidc-auth",
			envName:      "MAESTRO_ENABLE_OIDC_AUTH",
		},
		{
			destination:  &c.EnableKubernetesAuth,
			defaultValue: false,
			description:  "validate ServiceAccount bearer tokens using the in-cluster Kubernetes API",
			flagName:     "enable-kubernetes-auth",
			envName:      "MAESTRO_ENABLE_KUBERNETES_AUTH",
		},
		{
			destination:  &c.EnableTeleportAuth,
			defaultValue: false,
			description:  "add the validated Teleport-Jwt-Assertion provider to the auth chain",
			flagName:     "enable-teleport-auth",
			envName:      "MAESTRO_ENABLE_TELEPORT_AUTH",
		},
		{
			destination:  &c.EnablePprof,
			defaultValue: true,
			description:  "serve Go runtime profiles on 127.0.0.1:6060",
			flagName:     "enable-pprof",
			envName:      "MAESTRO_ENABLE_PPROF",
		},
	}

	intOptions := []configOption[int]{
		{
			destination:  &c.DBPoolMaxConnections,
			defaultValue: 0,
			description:  "maximum number of Remediation Orchestrator database connections per process; zero preserves the pgx default",
			flagName:     "db-pool-max-connections",
			envName:      "MAESTRO_DB_POOL_MAX_CONNECTIONS",
		},
		{
			destination:  &c.TemporalStickyWorkflowCacheSize,
			defaultValue: 0,
			description:  "maximum number of workflow executions retained in the Temporal sticky cache per process; non-positive values use the SDK default",
			flagName:     "temporal-sticky-workflow-cache-size",
			envName:      "MAESTRO_TEMPORAL_STICKY_WORKFLOW_CACHE_SIZE",
		},
		{
			destination:  &c.TemporalTaskPollerCount,
			defaultValue: 2,
			description:  "maximum number of concurrent workflow and activity task pollers per worker",
			flagName:     "temporal-task-poller-count",
			envName:      "MAESTRO_TEMPORAL_TASK_POLLER_COUNT",
		},
		{
			destination:  &c.SlurmTestNodeCount,
			defaultValue: 250,
			description:  "number of test nodes to create when populating Slurm DB",
			flagName:     "slurm-test-node-count",
			envName:      "MAESTRO_SLURM_TEST_NODE_COUNT",
		},
		{
			destination:  &c.HistoryTestNodeCount,
			defaultValue: 250,
			description:  "number of nodes to create history for",
			flagName:     "history-test-node-count",
			envName:      "MAESTRO_HISTORY_TEST_NODE_COUNT",
		},
		{
			destination:  &c.PopulateNodeCount,
			defaultValue: 0,
			description:  "when > 0, use for both Slurm and History node count when populating (convenience; else use slurm-test-node-count / history-test-node-count)",
			flagName:     "populate-node-count",
			envName:      "MAESTRO_POPULATE_NODE_COUNT",
		},
		{
			destination:  &c.NodeRegistryTestNodeCount,
			defaultValue: 10,
			description:  "number of test nodes to create in node registry database",
			flagName:     "noderegistry-test-node-count",
			envName:      "MAESTRO_NODEREGISTRY_TEST_NODE_COUNT",
		},
		{
			destination:  &c.MaestroListenPort,
			defaultValue: 6787,
			description:  "port for the Remediation Orchestrator instance to listen on",
			flagName:     "maestro-listen-port",
			envName:      "MAESTRO_LISTEN_PORT",
		},
		{
			destination:  &c.AgentCallHomeListenPort,
			defaultValue: 9443,
			description:  "port for Agent and replica call-home gRPC traffic",
			flagName:     "agent-call-home-listen-port",
			envName:      "MAESTRO_AGENT_CALL_HOME_LISTEN_PORT",
		},
		{
			destination:  &c.FrontendDevServerPort,
			defaultValue: 0,
			description:  "port for the frontend dev server; 0 = production mode, non-zero = dev mode pointing to http://<host>:<port>",
			flagName:     "frontend-dev-server-port",
			envName:      "MAESTRO_FRONTEND_DEV_SERVER_PORT",
		},
		{
			destination:  &c.TenantReaperStaleAfterDays,
			defaultValue: 14,
			description:  "days a tenant may sit in configuring with no updates before the onboarding reaper soft-deletes it",
			flagName:     "tenant-reaper-stale-after-days",
			envName:      "MAESTRO_TENANT_REAPER_STALE_AFTER_DAYS",
		},
		{
			destination:  &c.TenantReaperIntervalHours,
			defaultValue: 24,
			description:  "how often, in hours, the onboarding reaper runs to soft-delete stale configuring tenants",
			flagName:     "tenant-reaper-interval-hours",
			envName:      "MAESTRO_TENANT_REAPER_INTERVAL_HOURS",
		},
	}

	float64Options := []configOption[float64]{
		{
			destination:  &c.TemporalResourceTunerTargetMemory,
			defaultValue: 0.8,
			description:  "target memory utilization for the Temporal resource-based worker tuner",
			flagName:     "temporal-resource-tuner-target-memory",
			envName:      "MAESTRO_TEMPORAL_RESOURCE_TUNER_TARGET_MEMORY",
		},
		{
			destination:  &c.TemporalResourceTunerTargetCPU,
			defaultValue: 0.9,
			description:  "target CPU utilization for the Temporal resource-based worker tuner",
			flagName:     "temporal-resource-tuner-target-cpu",
			envName:      "MAESTRO_TEMPORAL_RESOURCE_TUNER_TARGET_CPU",
		},
		{
			destination:  &c.GoMemoryLimitRatio,
			defaultValue: 0,
			description:  "fraction of the cgroup memory limit applied to the Go runtime; zero disables automatic memory limiting",
			flagName:     "go-memory-limit-ratio",
			envName:      "MAESTRO_GO_MEMORY_LIMIT_RATIO",
		},
	}

	durationOptions := []configOption[time.Duration]{
		{
			destination:  &c.KubernetesAuthReviewTimeout,
			defaultValue: 5 * time.Second,
			description:  "deadline for Kubernetes token review, including retries",
			flagName:     "kubernetes-auth-review-timeout",
			envName:      "MAESTRO_KUBERNETES_AUTH_REVIEW_TIMEOUT",
		},
		{
			destination:  &c.AgentCallHomeHeartbeatInterval,
			defaultValue: 10 * time.Second,
			description:  "heartbeat interval advertised to connected Agents",
			flagName:     "agent-call-home-heartbeat-interval",
			envName:      "MAESTRO_AGENT_CALL_HOME_HEARTBEAT_INTERVAL",
		},
		{
			destination:  &c.AgentCallHomeLeaseDuration,
			defaultValue: 30 * time.Second,
			description:  "duration for which an Agent session ownership lease remains valid",
			flagName:     "agent-call-home-lease-duration",
			envName:      "MAESTRO_AGENT_CALL_HOME_LEASE_DURATION",
		},
		{
			destination:  &c.AgentCallHomeOperationTimeout,
			defaultValue: 30 * time.Second,
			description:  "default deadline for an Agent call-home operation",
			flagName:     "agent-call-home-operation-timeout",
			envName:      "MAESTRO_AGENT_CALL_HOME_OPERATION_TIMEOUT",
		},
		{
			destination:  &c.TemporalResourceTunerActivityRampThrottle,
			defaultValue: 10 * time.Millisecond,
			description:  "minimum delay between activity slot issuances",
			flagName:     "temporal-resource-tuner-activity-ramp-throttle",
			envName:      "MAESTRO_TEMPORAL_RESOURCE_TUNER_ACTIVITY_RAMP_THROTTLE",
		},
		{
			destination:  &c.GoMemoryLimitRefreshInterval,
			defaultValue: 0,
			description:  "interval for refreshing the Go memory limit from the cgroup; zero disables refresh",
			flagName:     "go-memory-limit-refresh-interval",
			envName:      "MAESTRO_GO_MEMORY_LIMIT_REFRESH_INTERVAL",
		},
	}

	storageOptions := newTemporalExternalStorageOptions(&c.TemporalExternalStorage)
	return configOptions{
		stringOptions:   append(stringOptions, storageOptions.stringOptions...),
		boolOptions:     append(boolOptions, storageOptions.boolOptions...),
		intOptions:      append(intOptions, storageOptions.intOptions...),
		float64Options:  float64Options,
		durationOptions: durationOptions,
	}
}

// processEnvVars handles environment variable overrides for configuration options
func processEnvVars[T comparable](options []configOption[T], explicitFlags map[string]bool) error {
	for _, opt := range options {
		if explicitFlags[opt.flagName] {
			continue
		}
		if envValue, ok := os.LookupEnv(opt.envName); ok {
			if opt.parseEnvValue != nil {
				value, err := opt.parseEnvValue(envValue)
				if err != nil {
					return fmt.Errorf("parse %s: %w", opt.envName, err)
				}
				*opt.destination = value
				continue
			}
			switch dest := any(opt.destination).(type) {
			case *string:
				*dest = envValue
			case *bool:
				val, err := strconv.ParseBool(envValue)
				if err != nil {
					return fmt.Errorf("parse %s: %w", opt.envName, err)
				}
				*dest = val
			case *int:
				var val int
				fmt.Sscanf(envValue, "%d", &val)
				*dest = val
			case *float64:
				val, err := strconv.ParseFloat(envValue, 64)
				if err != nil {
					return fmt.Errorf("parse %s: %w", opt.envName, err)
				}
				*dest = val
			case *time.Duration:
				val, err := time.ParseDuration(envValue)
				if err != nil {
					return fmt.Errorf("parse %s: %w", opt.envName, err)
				}
				*dest = val
			}
		}
	}
	return nil
}

type siteConfig struct {
	RBAC tenant.RBACConfig `toml:"rbac"`
}

// siteConfigKeys lists exact key names, because the TOML decoder falls back to
// case-insensitive matching and would let Role and role fill the same field.
var siteConfigKeys = map[string]bool{
	"rbac": true, "default_role": true, "group_mappings": true, "role_mappings": true, "client_mappings": true,
	"group": true, "claim_role": true, "client_id": true, "role": true,
}

// loadSiteRoleMappingFile rejects invalid policy at startup rather than silently
// falling through to tenant defaults when a deployment intended to deny access.
func loadSiteRoleMappingFile(path string) (*rbac.RoleMapping, error) {
	var c siteConfig
	metadata, err := toml.DecodeFile(path, &c)
	if err != nil {
		return nil, fmt.Errorf("read site config %q: %w", path, err)
	}
	if unknown := metadata.Undecoded(); len(unknown) > 0 {
		return nil, fmt.Errorf("site config %q: unknown field %s", path, unknown[0])
	}
	for _, key := range metadata.Keys() {
		for _, part := range key {
			if !siteConfigKeys[part] {
				return nil, fmt.Errorf("site config %q: field %s must use lowercase names exactly", path, key)
			}
		}
	}
	if err := validateSiteRBAC(c.RBAC); err != nil {
		return nil, fmt.Errorf("site config %q: %w", path, err)
	}
	mapping, problems := tenant.RoleMappingFromRBACConfig(&c.RBAC)
	if len(problems) > 0 {
		return nil, fmt.Errorf("site config %q: invalid RBAC roles: %s", path, strings.Join(rbac.ProblemStrings(problems), "; "))
	}
	return mapping, nil
}

// validateSiteRBAC keeps defaults tenant-owned and rejects ambiguous keys.
func validateSiteRBAC(c tenant.RBACConfig) error {
	if c.DefaultRole != "" {
		return errors.New("rbac.default_role is tenant-owned and cannot be set in the site config")
	}
	if err := validateKeys(c.GroupMappings, func(m tenant.GroupMapping) string { return m.Group }, "group_mappings"); err != nil {
		return err
	}
	if err := validateKeys(c.ClaimRoleMappings, func(m tenant.ClaimRoleMapping) string { return m.ClaimRole }, "role_mappings"); err != nil {
		return err
	}
	return validateKeys(c.ClientMappings, func(m tenant.ClientMapping) string { return m.ClientID }, "client_mappings")
}

func validateKeys[T any](entries []T, key func(T) string, field string) error {
	seen := make(map[string]bool, len(entries))
	for _, entry := range entries {
		value := key(entry)
		if strings.TrimSpace(value) == "" {
			return fmt.Errorf("rbac.%s: mapping key must not be empty", field)
		}
		if seen[value] {
			return fmt.Errorf("rbac.%s: duplicate mapping key %q", field, value)
		}
		seen[value] = true
	}
	return nil
}

// validateAllowed rejects the first option whose resolved value is outside its allowed set.
func validateAllowed[T comparable](options []configOption[T]) error {
	for _, opt := range options {
		if opt.allowed == nil || slices.Contains(opt.allowed, *opt.destination) {
			continue
		}
		allowed := make([]string, len(opt.allowed))
		for i, value := range opt.allowed {
			allowed[i] = fmt.Sprint(value)
		}
		return &InvalidOptionError{
			Flag:    opt.flagName,
			Env:     opt.envName,
			Value:   fmt.Sprint(*opt.destination),
			Allowed: allowed,
		}
	}
	return nil
}
