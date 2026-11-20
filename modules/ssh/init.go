// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package ssh

import (
	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/featureflags"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

// command cannot import ssh, so it loads ssh through an interface. This line
// makes the build check that ssh satisfies it.
var _ command.CommandExecutor = (*Module)(nil)

func init() {
	modules.RegisterConstruct("ssh", func(cfg *ModuleConfig, l *modules.Loader, infra modules.Infra, w worker.Worker) (scriptrt.Module, error) {
		nr, err := modules.LoadDependency[*noderegistry.Module](l, "noderegistry")
		if err != nil {
			return nil, err
		}
		// featureflags is a hard dependency because both loaders auto-load it
		// and ExecuteCommand calls IsEnabled on it without a nil check.
		ff, err := modules.LoadDependency[*featureflags.Module](l, "featureflags")
		if err != nil {
			return nil, err
		}
		return NewModule(cfg, w, nr, ff, infra.Config.Datacenter)
	})
	modules.RegisterModuleDescriptor("ssh", modules.ModuleRegistration{
		ConfigDescriptor: &modules.ModuleConfigDescriptor{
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
							{ID: "ssh-client-options-default-identity-file", JSONPath: "client_options.default.identity_file", Label: "Identity File", Type: "text", Placeholder: "e.g. {jsonfile_as_file:/etc/secrets/...:svc-automation.privatekey}", HelpText: "Private key (or secret reference) for the default SSH connection profile; overrides the top-level private key for this profile"},
						}},
						{Fields: []modules.FormField{
							{ID: "ssh-client-options-default-port", JSONPath: "client_options.default.port", Label: "Port", Type: "number", Placeholder: "e.g. 2223", HelpText: "SSH port for the default connection profile"},
							{ID: "ssh-client-options-default-known-hosts", JSONPath: "client_options.default.known_hosts_file", Label: "Known Hosts File", Type: "text", Placeholder: "e.g. /etc/maestro/ssh/known_hosts", HelpText: "known_hosts file for the default connection profile; leave blank to use the top-level known_hosts file"},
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
		},
	})
}
