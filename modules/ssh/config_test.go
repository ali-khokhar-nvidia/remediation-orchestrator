// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package ssh

import (
	"crypto/rand"
	"encoding/json"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/BurntSushi/toml"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
)

func TestConfigNormalization(t *testing.T) {
	// Generate credentials so normalization coverage never depends on stored secrets.
	password, otherPassword := rand.Text(), rand.Text()
	testCases := []struct {
		name        string
		toml        string
		expectedCfg *ModuleConfig
		expectError bool
	}{
		{
			name: "basic config with client options and matching legacy identity",
			toml: `
user = "svc-maestro-ssh-sudo"
private_key_path = "/etc/maestro/ssh/id_rsa"
[client_options.default]
identity_file = "/etc/maestro/ssh/id_rsa"
known_hosts_file = "/etc/maestro/ssh/known_hosts"
port = 2200
`,
			expectedCfg: &ModuleConfig{
				User:                         "svc-maestro-ssh-sudo",
				GroupName:                    defaultGroupName,
				ExecutionManagementDirectory: defaultExecutionManagementDirectory,
				ConnectTimeout:               defaultConnectTimeout,
				CommandRetryWait:             defaultCommandRetryWait,
				AgentDialTimeout:             defaultAgentDialTimeout,
				ClientOptions: map[string]*ClientOptions{
					clientOptionsNameDefault: {
						IdentityFile:   "/etc/maestro/ssh/id_rsa",
						KnownHostsFile: knownHosts("/etc/maestro/ssh/known_hosts"),
						Port:           2200,
					},
				},
			},
		},
		{
			name: "simulator settings are kept",
			toml: `
user = "maestro"
allow_insecure_host_key = true
dial_address = "127.0.0.1:2222"
command_retry_wait = "1s"
`,
			expectedCfg: &ModuleConfig{
				User:                         "maestro",
				GroupName:                    defaultGroupName,
				ExecutionManagementDirectory: defaultExecutionManagementDirectory,
				ConnectTimeout:               defaultConnectTimeout,
				CommandRetryWait:             time.Second,
				AgentDialTimeout:             defaultAgentDialTimeout,
				DialAddress:                  "127.0.0.1:2222",
				ClientOptions: map[string]*ClientOptions{
					clientOptionsNameDefault: {
						KnownHostsFile: knownHosts(""),
						Port:           defaultPort,
					},
				},
			},
		},
		{
			name: "config with legacy fields",
			toml: `
user = "maestro"
private_key_path = "/etc/maestro/ssh/id_rsa"
known_hosts_file = "/etc/maestro/ssh/known_hosts"
default_port = "2200"
connect_timeout = "45s"
agent_dial_timeout = "7s"
use_ssh_agent = true
jumpbox = "jumpbox.example.com"
jumpbox_cluster_id = "cluster-1"
`,
			expectedCfg: &ModuleConfig{
				User:                         "maestro",
				GroupName:                    defaultGroupName,
				ExecutionManagementDirectory: defaultExecutionManagementDirectory,
				Jumpbox:                      "jumpbox.example.com",
				JumpboxClusterID:             "cluster-1",
				UseSSHAgent:                  true,
				AgentDialTimeout:             7 * time.Second,
				ConnectTimeout:               45 * time.Second,
				CommandRetryWait:             defaultCommandRetryWait,
				ClientOptions: map[string]*ClientOptions{
					clientOptionsNameDefault: {
						IdentityFile:   "/etc/maestro/ssh/id_rsa",
						KnownHostsFile: knownHosts("/etc/maestro/ssh/known_hosts"),
						Port:           2200,
					},
				},
			},
		},
		{
			name: "config with separate teleport jumpbox name",
			toml: `
user = "maestro"
private_key_path = "/etc/maestro/ssh/id_rsa"
known_hosts_file = "/etc/maestro/ssh/known_hosts"
jumpbox = "ssh-jumpbox.example.com"
[teleport]
proxy_address = "teleport.example.com:443"
jumpbox = "teleport-jumpbox"
`,
			expectedCfg: &ModuleConfig{
				User:                         "maestro",
				GroupName:                    defaultGroupName,
				ExecutionManagementDirectory: defaultExecutionManagementDirectory,
				ConnectTimeout:               defaultConnectTimeout,
				CommandRetryWait:             defaultCommandRetryWait,
				AgentDialTimeout:             defaultAgentDialTimeout,
				Jumpbox:                      "ssh-jumpbox.example.com",
				Teleport: TeleportConfig{
					ProxyAddress: "teleport.example.com:443",
					Jumpbox:      "teleport-jumpbox",
				},
				ClientOptions: map[string]*ClientOptions{
					clientOptionsNameDefault: {
						IdentityFile:   "/etc/maestro/ssh/id_rsa",
						KnownHostsFile: knownHosts("/etc/maestro/ssh/known_hosts"),
						Port:           defaultPort,
					},
				},
			},
		},
		{
			name: "legacy password with insecure host key defaults",
			toml: fmt.Sprintf(`
user = "maestro"
password = %q
allow_insecure_host_key = true
`, password),
			expectedCfg: &ModuleConfig{
				User:                         "maestro",
				GroupName:                    defaultGroupName,
				ExecutionManagementDirectory: defaultExecutionManagementDirectory,
				ConnectTimeout:               defaultConnectTimeout,
				CommandRetryWait:             defaultCommandRetryWait,
				AgentDialTimeout:             defaultAgentDialTimeout,
				ClientOptions: map[string]*ClientOptions{
					clientOptionsNameDefault: {
						Password:       password,
						KnownHostsFile: knownHosts(""),
						Port:           defaultPort,
					},
				},
			},
		},
		{
			name: "explicit Teleport preference is preserved",
			toml: `
user = "maestro"
use_teleport = false
use_teleport_direct = true
tunnel_use_teleport = true
teleport_skip_jumpbox = false
allow_insecure_host_key = true
`,
			expectedCfg: &ModuleConfig{
				User:                         "maestro",
				GroupName:                    defaultGroupName,
				UseTeleport:                  boolPointer(false),
				UseTeleportDirect:            boolPointer(true),
				TunnelUseTeleport:            boolPointer(true),
				TeleportSkipJumpbox:          boolPointer(false),
				ExecutionManagementDirectory: defaultExecutionManagementDirectory,
				ConnectTimeout:               defaultConnectTimeout,
				CommandRetryWait:             defaultCommandRetryWait,
				AgentDialTimeout:             defaultAgentDialTimeout,
				ClientOptions: map[string]*ClientOptions{
					clientOptionsNameDefault: {
						KnownHostsFile: knownHosts(""),
						Port:           defaultPort,
					},
				},
			},
		},
		{
			name: "client options with extra named config and defaulted ports",
			toml: fmt.Sprintf(`
user = "maestro"
password = %q

[client_options.default]
password = %q
known_hosts_file = ""

[client_options.jumpbox]
identity_file = "/etc/maestro/ssh/jumpbox_id"
known_hosts_file = "/etc/maestro/ssh/jumpbox_known_hosts"
`, password, password),
			expectedCfg: &ModuleConfig{
				User:                         "maestro",
				GroupName:                    defaultGroupName,
				ExecutionManagementDirectory: defaultExecutionManagementDirectory,
				ConnectTimeout:               defaultConnectTimeout,
				CommandRetryWait:             defaultCommandRetryWait,
				AgentDialTimeout:             defaultAgentDialTimeout,
				ClientOptions: map[string]*ClientOptions{
					"default": {
						Password:       password,
						KnownHostsFile: knownHosts(""),
						Port:           defaultPort,
					},
					"jumpbox": {
						IdentityFile:   "/etc/maestro/ssh/jumpbox_id",
						KnownHostsFile: knownHosts("/etc/maestro/ssh/jumpbox_known_hosts"),
						Port:           defaultPort,
					},
				},
			},
		},
		{
			name: "error missing user",
			toml: `
allow_insecure_host_key = true
`,
			expectError: true,
		},
		{
			name: "error default port is not integer",
			toml: `
user = "maestro"
allow_insecure_host_key = true
default_port = "not-int"
`,
			expectError: true,
		},
		{
			name: "error default port out of range",
			toml: `
user = "maestro"
allow_insecure_host_key = true
default_port = "70000"
`,
			expectError: true,
		},
		{
			name: "error legacy known hosts required when insecure disabled",
			toml: fmt.Sprintf(`
user = "maestro"
password = %q
`, password),
			expectError: true,
		},
		{
			name: "error client options missing default entry",
			toml: `
user = "maestro"
[client_options.alt]
known_hosts_file = ""
`,
			expectError: true,
		},
		{
			name: "client option missing known hosts defaults to empty",
			toml: fmt.Sprintf(`
user = "maestro"
[client_options.default]
password = %q
`, password),
			expectedCfg: &ModuleConfig{
				User:                         "maestro",
				GroupName:                    defaultGroupName,
				ExecutionManagementDirectory: defaultExecutionManagementDirectory,
				ConnectTimeout:               defaultConnectTimeout,
				CommandRetryWait:             defaultCommandRetryWait,
				AgentDialTimeout:             defaultAgentDialTimeout,
				ClientOptions: map[string]*ClientOptions{
					clientOptionsNameDefault: {
						Password:       password,
						KnownHostsFile: knownHosts(""),
						Port:           defaultPort,
					},
				},
			},
		},
		{
			name: "error certificate file requires identity file",
			toml: `
user = "maestro"
[client_options.default]
certificate_file = "/tmp/maestro-cert.pub"
known_hosts_file = ""
`,
			expectError: true,
		},
		{
			name: "error password conflict between legacy and default",
			toml: fmt.Sprintf(`
user = "maestro"
password = %q
[client_options.default]
password = %q
known_hosts_file = ""
`, password, otherPassword),
			expectError: true,
		},
		{
			name: "error identity conflict between legacy and default",
			toml: `
user = "maestro"
private_key_path = "/etc/maestro/ssh/id_legacy"
[client_options.default]
identity_file = "/etc/maestro/ssh/id_new"
known_hosts_file = ""
`,
			expectError: true,
		},
		{
			name: "error known hosts conflict with insecure legacy flag",
			toml: `
user = "maestro"
allow_insecure_host_key = true
[client_options.default]
known_hosts_file = "/etc/maestro/ssh/known_hosts"
`,
			expectError: true,
		},
		{
			name: "error known hosts conflict with legacy known hosts field",
			toml: `
user = "maestro"
known_hosts_file = "/etc/maestro/ssh/legacy_known_hosts"
[client_options.default]
known_hosts_file = ""
`,
			expectError: true,
		},
		{
			name: "jumpbox_to_worker_options with valid profile",
			toml: `
user = "svc-maestro"
jumpbox = "jumpbox.example.com"
jumpbox_to_worker_options = "worker"

[client_options.default]
identity_file = "/etc/maestro/ssh/id_rsa"
known_hosts_file = ""
port = 2223

[client_options.worker]
user = "root"
identity_file = "/etc/maestro/ssh/id_rsa"
known_hosts_file = ""
port = 2223
`,
			expectedCfg: &ModuleConfig{
				User:                         "svc-maestro",
				GroupName:                    defaultGroupName,
				ExecutionManagementDirectory: defaultExecutionManagementDirectory,
				ConnectTimeout:               defaultConnectTimeout,
				CommandRetryWait:             defaultCommandRetryWait,
				AgentDialTimeout:             defaultAgentDialTimeout,
				Jumpbox:                      "jumpbox.example.com",
				JumpboxToWorkerOptions:       "worker",
				ClientOptions: map[string]*ClientOptions{
					"default": {
						IdentityFile:   "/etc/maestro/ssh/id_rsa",
						KnownHostsFile: knownHosts(""),
						Port:           2223,
					},
					"worker": {
						User:           "root",
						IdentityFile:   "/etc/maestro/ssh/id_rsa",
						KnownHostsFile: knownHosts(""),
						Port:           2223,
					},
				},
			},
		},
		{
			name: "error jumpbox_to_worker_options without jumpbox",
			toml: `
user = "maestro"
jumpbox_to_worker_options = "worker"

[client_options.default]
known_hosts_file = ""

[client_options.worker]
user = "root"
known_hosts_file = ""
`,
			expectError: true,
		},
		{
			name: "error jumpbox_to_worker_options references unknown profile",
			toml: `
user = "maestro"
jumpbox = "jumpbox.example.com"
jumpbox_to_worker_options = "nonexistent"

[client_options.default]
known_hosts_file = ""
`,
			expectError: true,
		},
		{
			name: "client_options user override is preserved",
			toml: `
user = "svc-maestro"

[client_options.default]
user = "root"
identity_file = "/etc/maestro/ssh/id_rsa"
known_hosts_file = ""
`,
			expectedCfg: &ModuleConfig{
				User:                         "svc-maestro",
				GroupName:                    defaultGroupName,
				ExecutionManagementDirectory: defaultExecutionManagementDirectory,
				ConnectTimeout:               defaultConnectTimeout,
				CommandRetryWait:             defaultCommandRetryWait,
				AgentDialTimeout:             defaultAgentDialTimeout,
				ClientOptions: map[string]*ClientOptions{
					"default": {
						User:           "root",
						IdentityFile:   "/etc/maestro/ssh/id_rsa",
						KnownHostsFile: knownHosts(""),
						Port:           defaultPort,
					},
				},
			},
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			cfg := mustDecodeModuleConfigFromTOML(t, testCase.toml)
			gotCfg, err := cfg.normalize()
			if testCase.expectError {
				if err == nil {
					t.Errorf("expected error, got nil")
				}
			} else {
				if err != nil {
					t.Errorf("expected no error, got %v", err)
				}
				if !reflect.DeepEqual(gotCfg, testCase.expectedCfg) {
					t.Errorf("expected %v, got %v", testCase.expectedCfg, gotCfg)
				}
			}
		})
	}
}

// The tenant API accepts module_configs as JSON, where operators write
// durations the way the TOML table does.
func TestParseConfigDecodesDurationStrings(t *testing.T) {
	got, err := modules.ParseModuleInput("ssh", json.RawMessage(`{
		"user": "svc-ssh",
		"connect_timeout": "30s",
		"agent_dial_timeout": "2s",
		"command_retry_wait": "500ms"
	}`))
	if err != nil {
		t.Fatalf("ParseModuleInput: %v", err)
	}
	cfg, ok := got.(*ModuleConfig)
	if !ok {
		t.Fatalf("ParseModuleInput returned %T, want *ModuleConfig", got)
	}
	if cfg.User != "svc-ssh" || cfg.ConnectTimeout != 30*time.Second || cfg.AgentDialTimeout != 2*time.Second || cfg.CommandRetryWait != 500*time.Millisecond {
		t.Fatalf("decoded user %q, connect_timeout %v, agent_dial_timeout %v, command_retry_wait %v; want svc-ssh, 30s, 2s, 500ms",
			cfg.User, cfg.ConnectTimeout, cfg.AgentDialTimeout, cfg.CommandRetryWait)
	}
}

func mustDecodeModuleConfigFromTOML(t *testing.T, raw string) ModuleConfig {
	t.Helper()

	var cfg ModuleConfig
	if _, err := toml.Decode(raw, &cfg); err != nil {
		t.Fatalf("failed to decode TOML config: %v\nconfig:\n%s", err, raw)
	}
	return cfg
}

// Helper function to convert a string to a pointer to a string.
func knownHosts(s string) *string {
	return &s
}

func boolPointer(value bool) *bool {
	return &value
}
