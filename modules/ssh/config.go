// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package ssh

import (
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"time"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
)

const (
	defaultGroupName                    = "maestro-svc-users"
	defaultExecutionManagementDirectory = "/tmp/maestro_svc-maestro-ssh-sudo"
	defaultPort                         = 22
	defaultConnectTimeout               = 30 * time.Second
	defaultAgentDialTimeout             = 5 * time.Second
	defaultCommandRetryWait             = 30 * time.Second
)

const (
	clientOptionsNameDefault        = "default"
	clientOptionsNameTeleportDirect = "teleport_direct_connection"
)

// ClientOptions defines the configuration for the SSH client.
type ClientOptions struct {
	User            string  `toml:"user,omitempty" json:"user,omitempty"` // Overrides ModuleConfig.User for this connection profile.
	Password        string  `toml:"password,omitempty" json:"password,omitempty"`
	IdentityFile    string  `toml:"identity_file,omitempty" json:"identity_file,omitempty"`
	CertificateFile string  `toml:"certificate_file,omitempty" json:"certificate_file,omitempty"`
	KnownHostsFile  *string `toml:"known_hosts_file,omitempty" json:"known_hosts_file,omitempty"`
	// HostKeyAlias    string  `toml:"host_key_alias,omitempty" json:"host_key_alias,omitempty"` // Might need this if we want to use Teleport's known_hosts file in the future.
	Port int `toml:"port,omitempty" json:"port,omitempty"`
}

// TeleportConfig defines the configuration for Teleport-based SSH connections.
type TeleportConfig struct {
	IdentityPath string            `toml:"identity_path" json:"identity_path,omitempty"` // Path to the Teleport identity file.
	ProxyAddress string            `toml:"proxy_address" json:"proxy_address,omitempty"` // Teleport proxy address (e.g., "teleport.example.com:443").
	Labels       map[string]string `toml:"labels" json:"labels,omitempty"`               // Label filters for node resolution. If empty, connects directly by hostname.
	Jumpbox      string            `toml:"jumpbox" json:"jumpbox,omitempty"`             // Hostname of the Teleport jumpbox. If empty, uses the SSH jumpbox value before the first dot.
}

// ClusterName returns the cluster name (host portion) from the proxy address.
// For example, "teleport.example.com:443" returns "teleport.example.com".
func (tc TeleportConfig) ClusterName() string {
	host, _, err := net.SplitHostPort(tc.ProxyAddress)
	if err != nil {
		// If no port, return as-is
		return tc.ProxyAddress
	}
	return host
}

// ModuleConfig defines the configuration for the SSH module.
type ModuleConfig struct {
	User                         string         `toml:"user" json:"user,omitempty"`                                                     // Username for SSH authentication.
	GroupName                    string         `toml:"group_name" json:"group_name,omitempty"`                                         // Group name to set as the default group when executing commands.
	UseTeleport                  *bool          `toml:"use_teleport,omitempty" json:"use_teleport,omitempty"`                           // Whether to use Teleport for SSH connections. When unset, the ssh_use_teleport feature flag is used.
	UseTeleportDirect            *bool          `toml:"use_teleport_direct,omitempty" json:"use_teleport_direct,omitempty"`             // Whether to use the Teleport direct client options. When unset, the ssh_use_teleport_direct feature flag is used.
	TunnelUseTeleport            *bool          `toml:"tunnel_use_teleport,omitempty" json:"tunnel_use_teleport,omitempty"`             // Whether SSH tunnels use Teleport. When unset, the ssh_tunnel_use_teleport feature flag is used.
	TeleportSkipJumpbox          *bool          `toml:"teleport_skip_jumpbox,omitempty" json:"teleport_skip_jumpbox,omitempty"`         // Whether Teleport connects directly to the target. When unset, the ssh_teleport_skip_jumpbox feature flag is used.
	UseSSHAgent                  bool           `toml:"use_ssh_agent" json:"use_ssh_agent,omitempty"`                                   // Whether to use ssh-agent for authentication.
	Password                     string         `toml:"password" json:"password,omitempty"`                                             // Password for authentication (if not using agent or key).
	PrivateKeyPath               string         `toml:"private_key_path" json:"private_key_path,omitempty"`                             // Path to the private key file for authentication.
	AllowInsecureHostKey         bool           `toml:"allow_insecure_host_key" json:"allow_insecure_host_key,omitempty"`               // If true, host key will not be verified. Use with caution.
	KnownHostsFile               string         `toml:"known_hosts_file,omitempty" json:"known_hosts_file,omitempty"`                   // Path to a known_hosts file for host key verification.
	ExecutionManagementDirectory string         `toml:"execution_management_directory" json:"execution_management_directory,omitempty"` // Directory on the remote host for storing execution management files.
	Jumpbox                      string         `toml:"jumpbox" json:"jumpbox,omitempty"`                                               // If provided, route connections through this jumpbox.
	JumpboxClusterID             string         `toml:"jumpbox_cluster_id" json:"jumpbox_cluster_id,omitempty"`                         // Cluster ID for looking up jumpbox's cached Teleport node ID.
	JumpboxToWorkerOptions       string         `toml:"jumpbox_to_worker_options" json:"jumpbox_to_worker_options,omitempty"`           // Named client_options profile to use for the jumpbox -> worker hop. If unset, uses client_options.default.
	ConnectTimeout               time.Duration  `toml:"connect_timeout,omitempty" json:"connect_timeout,omitempty"`                     // Timeout for establishing the SSH connection.
	AgentDialTimeout             time.Duration  `toml:"agent_dial_timeout,omitempty" json:"agent_dial_timeout,omitempty"`               // Timeout for dialing the SSH agent socket.
	DefaultPort                  string         `toml:"default_port,omitempty" json:"default_port,omitempty"`                           // Port for the SSH server.
	SmokeTestHost                string         `toml:"smoke_test_host,omitempty" json:"smoke_test_host,omitempty"`                     // Host the ssh.connectivity onboarding smoke test connects to. Not used by runtime SSH operations.
	CommandRetryWait             time.Duration  `toml:"command_retry_wait,omitempty" json:"command_retry_wait,omitempty"`               // Wait between attempts to launch a command or read its output. Provided so tests against an SSH simulator need not wait. Not in the onboarding form because only test configs set it.
	DialAddress                  string         `toml:"dial_address,omitempty" json:"dial_address,omitempty"`                           // If set, direct connections dial this host:port and commands receive the target in MAESTRO_TARGET_NODE unless the script set it. Jumpbox and Teleport connections still dial their own addresses. Provided for testing against one SSH simulator. Not in the onboarding form because only test configs set it.
	Teleport                     TeleportConfig `toml:"teleport" json:"teleport,omitempty"`                                             // Teleport configuration for proxy-based SSH connections.

	ClientOptions map[string]*ClientOptions `toml:"client_options,omitempty" json:"client_options,omitempty"` // Named client options for the SSH connection.
}

// Validate checks if the ModuleConfig is valid.
func (mc ModuleConfig) Validate() error {
	_, err := mc.normalize()
	return err
}

// ConfigDescriptor returns the ssh onboarding form.
func (ModuleConfig) ConfigDescriptor() modules.ModuleConfigDescriptor {
	return modules.ModuleConfigDescriptor{
		DisplayName: "SSH Module",
		Description: "SSH user, keys, host verification, and Teleport",
		FieldGroups: []modules.FormFieldGroup{
			{
				Rows: []modules.FormRow{
					{Fields: []modules.FormField{
						{ID: "ssh-user", JSONPath: "user", Label: "SSH User", Type: "text", Placeholder: "e.g. svc-automation", HelpText: "The username used to authenticate SSH connections to nodes", Required: true},
						{ID: "ssh-group-name", JSONPath: "group_name", Label: "Group Name", Type: "text", Placeholder: defaultGroupName, HelpText: "Default group used when executing commands; leave blank to use the displayed default"},
						{ID: "ssh-private-key-path", JSONPath: "private_key_path", Label: "Private Key Path", Type: "text", Placeholder: "e.g. /home/user/.ssh/id_rsa", HelpText: "Absolute path to the SSH private key file on the Remediation Orchestrator host"},
					}},
					{Fields: []modules.FormField{
						{ID: "ssh-known-hosts", JSONPath: "known_hosts_file", Label: "Known Hosts File", Type: "text", Placeholder: "e.g. /home/user/.ssh/known_hosts", HelpText: "Path to the known_hosts file for host key verification; required unless insecure host keys are allowed or Client Options supplies the value"},
						{ID: "ssh-allow-insecure", JSONPath: "allow_insecure_host_key", Label: "Allow Insecure Host Key", Type: "checkbox", HelpText: "Skip host key verification (not recommended for production)"},
					}},
					{Fields: []modules.FormField{
						{ID: "ssh-execution-management-directory", JSONPath: "execution_management_directory", Label: "Execution Management Directory", Type: "text", Placeholder: "e.g. /tmp/maestro-svc-automation", HelpText: "Directory on the remote host where Remediation Orchestrator stores execution-management files"},
						{ID: "ssh-jumpbox", JSONPath: "jumpbox", Label: "Jumpbox", Type: "text", Placeholder: "e.g. cluster-login-01", HelpText: "If set, route SSH connections through this jumpbox host"},
					}},
					{Fields: []modules.FormField{
						{ID: "ssh-smoke-test-host", JSONPath: "smoke_test_host", Label: "Smoke Test Host", Type: "text", Placeholder: "e.g. cluster-login-01", HelpText: "Hostname the SSH connectivity smoke test connects to when verifying this config. Not used by workflows.", Required: true},
					}},
				},
			},
			{
				Label: "Client Options",
				Rows: []modules.FormRow{
					{Fields: []modules.FormField{
						{ID: "ssh-client-options-default-user", JSONPath: "client_options.default.user", Label: "User", Type: "text", Placeholder: "e.g. root", HelpText: "SSH username for the default connection profile; leave blank to use the top-level SSH user"},
						{ID: "ssh-client-options-default-identity-file", JSONPath: "client_options.default.identity_file", Label: "Identity File", Type: "text", Placeholder: "e.g. {jsonfile_as_file:/etc/secrets/...:svc-automation.privatekey}", HelpText: "Path to the private-key file, or a secret reference that resolves to a file path, for the default SSH connection profile. When private_key_path is also set, the two must match."},
					}},
					{Fields: []modules.FormField{
						{ID: "ssh-client-options-default-port", JSONPath: "client_options.default.port", Label: "Port", Type: "number", Placeholder: "e.g. 2223", HelpText: "SSH port for the default connection profile"},
						{ID: "ssh-client-options-default-known-hosts", JSONPath: "client_options.default.known_hosts_file", Label: "Known Hosts File", Type: "text", Placeholder: "e.g. /etc/maestro/ssh/known_hosts", HelpText: "known_hosts file for the default connection profile. It does not inherit the top-level file. A blank value turns off host key verification for this profile and is valid only when the top-level known_hosts_file is also blank. A non-blank value is invalid when Allow Insecure Host Key is checked."},
					}},
				},
			},
			{
				Label: "Teleport",
				Rows: []modules.FormRow{
					{Fields: []modules.FormField{
						{ID: "ssh-use-teleport", JSONPath: "use_teleport", Label: "Use Teleport", Type: "tristate", HelpText: "Route SSH connections through Teleport. Unset follows the ssh_use_teleport feature flag"},
						{ID: "ssh-use-teleport-direct", JSONPath: "use_teleport_direct", Label: "Use Teleport Direct Client Options", Type: "tristate", HelpText: "Use the Teleport direct client options. Unset follows the ssh_use_teleport_direct feature flag"},
					}},
					{Fields: []modules.FormField{
						{ID: "ssh-tunnel-use-teleport", JSONPath: "tunnel_use_teleport", Label: "Use Teleport For Tunnels", Type: "tristate", HelpText: "Route SSH tunnels through Teleport. Unset follows the ssh_tunnel_use_teleport feature flag"},
						{ID: "ssh-teleport-skip-jumpbox", JSONPath: "teleport_skip_jumpbox", Label: "Skip Teleport Jumpbox", Type: "tristate", HelpText: "Connect Teleport directly to the target. Unset follows the ssh_teleport_skip_jumpbox feature flag"},
					}},
					{Fields: []modules.FormField{
						{ID: "ssh-teleport-identity", JSONPath: "teleport.identity_path", Label: "Identity Path", Type: "text", Placeholder: "e.g. /etc/teleport/identity", HelpText: "Path to the Teleport identity file for authentication"},
						{ID: "ssh-teleport-proxy", JSONPath: "teleport.proxy_address", Label: "Proxy Address", Type: "text", Placeholder: "e.g. teleport.example.com:443", HelpText: "Address of the Teleport proxy server including port"},
					}},
					{Fields: []modules.FormField{
						{ID: "ssh-teleport-jumpbox", JSONPath: "teleport.jumpbox", Label: "Teleport Jumpbox", Type: "text", Placeholder: "e.g. cluster-login-01", HelpText: "Hostname of the Teleport jumpbox; setting it enables the Teleport jumpbox path even when the SSH jumpbox is unset. With configured labels, it must exactly match the node's hostname label or real hostname field. If unset, uses the SSH jumpbox value before the first dot"},
					}},
				},
			},
		},
	}
}

// Dependencies declares the modules an ssh tenant must also configure. The
// ssh.connectivity smoke test calls command.execute against the configured
// host to verify command transport, and scriptrt resolves the command module
// name at load time. ssh also resolves Teleport node IDs and jumpbox routing
// through noderegistry at runtime (see NewModule). Both must be loaded
// alongside ssh.
func (ModuleConfig) Dependencies() []string {
	return []string{"command", "noderegistry"}
}

// normalize creates a new, more focused ModuleConfig, mapping deprecated fields to the new ones.
func (mc ModuleConfig) normalize() (*ModuleConfig, error) {
	if mc.User == "" {
		return nil, errors.New("ssh config: user is required")
	}

	normalizedCfg := &ModuleConfig{
		// Primary fields
		User:                         mc.User,
		GroupName:                    mc.GroupName,
		UseTeleport:                  mc.UseTeleport,
		UseTeleportDirect:            mc.UseTeleportDirect,
		TunnelUseTeleport:            mc.TunnelUseTeleport,
		TeleportSkipJumpbox:          mc.TeleportSkipJumpbox,
		ExecutionManagementDirectory: mc.ExecutionManagementDirectory,
		Teleport:                     mc.Teleport,
		ClientOptions:                mc.ClientOptions,
		ConnectTimeout:               mc.ConnectTimeout,
		CommandRetryWait:             mc.CommandRetryWait,
		DialAddress:                  mc.DialAddress,

		// Jumpbox fields
		Jumpbox:                mc.Jumpbox,
		JumpboxClusterID:       mc.JumpboxClusterID, // TODO: remove
		JumpboxToWorkerOptions: mc.JumpboxToWorkerOptions,

		// SSH-Agent fields
		UseSSHAgent:      mc.UseSSHAgent,
		AgentDialTimeout: mc.AgentDialTimeout,
	}

	if normalizedCfg.ExecutionManagementDirectory == "" {
		normalizedCfg.ExecutionManagementDirectory = defaultExecutionManagementDirectory
	}
	if normalizedCfg.GroupName == "" {
		normalizedCfg.GroupName = defaultGroupName
	}
	if normalizedCfg.ConnectTimeout == 0 {
		normalizedCfg.ConnectTimeout = defaultConnectTimeout
	}
	if normalizedCfg.AgentDialTimeout == 0 {
		normalizedCfg.AgentDialTimeout = defaultAgentDialTimeout
	}
	if normalizedCfg.CommandRetryWait == 0 {
		normalizedCfg.CommandRetryWait = defaultCommandRetryWait
	}

	if len(normalizedCfg.ClientOptions) == 0 {
		port := defaultPort
		if mc.DefaultPort != "" {
			parsedPort, err := strconv.Atoi(mc.DefaultPort)
			if err != nil {
				return nil, fmt.Errorf("ssh config: default_port must be a valid integer: %w", err)
			}
			if parsedPort <= 0 || parsedPort > 65535 {
				return nil, errors.New("ssh config: default_port must be between 1 and 65535")
			}
			port = parsedPort
		}
		knownHostsFile := mc.KnownHostsFile
		if !mc.AllowInsecureHostKey && knownHostsFile == "" {
			return nil, errors.New("ssh config: known_hosts_file is required when allow_insecure_host_key is false")
		}
		defaultClientOptionsFromLegacyFields := &ClientOptions{
			Password:       mc.Password,
			IdentityFile:   mc.PrivateKeyPath,
			KnownHostsFile: &knownHostsFile,
			Port:           port,
		}
		normalizedCfg.ClientOptions = map[string]*ClientOptions{
			clientOptionsNameDefault: defaultClientOptionsFromLegacyFields,
		}
	} else {
		var defaultClientOptions *ClientOptions
		for clientOptionsName, clientOptions := range normalizedCfg.ClientOptions {
			if clientOptions.Port == 0 {
				clientOptions.Port = defaultPort
			}
			if clientOptions.KnownHostsFile == nil {
				// A missing known_hosts_file is treated as an explicit empty
				// string: host key verification is skipped for this profile.
				// Warn so an operator who forgot the field can spot the
				// implicit downgrade in logs.
				slog.Warn("ssh client_options has no known_hosts_file; host key verification is disabled for this profile",
					"profile", clientOptionsName)
				empty := ""
				clientOptions.KnownHostsFile = &empty
			}
			if clientOptions.CertificateFile != "" && clientOptions.IdentityFile == "" {
				return nil, errors.New("ssh config: client_options." + clientOptionsName + ".certificate_file requires identity_file")
			}
			if clientOptionsName == clientOptionsNameDefault {
				defaultClientOptions = clientOptions
			}
		}
		if defaultClientOptions == nil {
			return nil, errors.New("ssh config: client_options.default is required")
		}
		// Check if there's any conflicts with the legacy fields
		if mc.Password != "" && mc.Password != defaultClientOptions.Password {
			return nil, errors.New("ssh config: client_options.default.password conflicts with legacy password field")
		}
		if mc.PrivateKeyPath != "" && mc.PrivateKeyPath != defaultClientOptions.IdentityFile {
			return nil, errors.New("ssh config: client_options.default.identity_file conflicts with legacy private_key_path field")
		}
		if mc.AllowInsecureHostKey && *defaultClientOptions.KnownHostsFile != "" {
			return nil, errors.New("ssh config: client_options.default.known_hosts_file conflicts with legacy allow_insecure_host_key field")
		}
		if mc.KnownHostsFile != "" && *defaultClientOptions.KnownHostsFile == "" {
			return nil, errors.New("ssh config: client_options.default.known_hosts_file conflicts with legacy known_hosts_file field")
		}
	}

	if normalizedCfg.JumpboxToWorkerOptions != "" {
		if normalizedCfg.Jumpbox == "" {
			return nil, errors.New("ssh config: jumpbox_to_worker_options requires jumpbox to be set")
		}
		if _, ok := normalizedCfg.ClientOptions[normalizedCfg.JumpboxToWorkerOptions]; !ok {
			return nil, errors.New("ssh config: jumpbox_to_worker_options references unknown client_options profile: " + normalizedCfg.JumpboxToWorkerOptions)
		}
	}

	return normalizedCfg, nil
}

// GetUseTeleport returns the configured Teleport preference while preserving
// the value used by a running workflow across tenant configuration changes.
func (mc *ModuleConfig) GetUseTeleport(ctx workflow.Context) (*bool, error) {
	return optionalBoolSideEffect(ctx, "useTeleport", mc.UseTeleport)
}

// GetUseTeleportDirect is the use_teleport_direct counterpart of GetUseTeleport.
func (mc *ModuleConfig) GetUseTeleportDirect(ctx workflow.Context) (*bool, error) {
	return optionalBoolSideEffect(ctx, "useTeleportDirect", mc.UseTeleportDirect)
}

func optionalBoolSideEffect(ctx workflow.Context, name string, value *bool) (*bool, error) {
	var result *bool
	encoded := workflow.SideEffect(ctx, func(workflow.Context) interface{} {
		return value
	})
	if err := encoded.Get(&result); err != nil {
		return nil, fmt.Errorf("failed to get %s from SideEffect: %w", name, err)
	}
	return result, nil
}
