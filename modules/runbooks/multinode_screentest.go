// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runbooks

import (
	"bytes"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"text/template"
	"time"
	"unicode"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
	report "github.com/dsx-ai-factory/remediation-orchestrator/sdk/testreport"
)

const defaultPlaceholder string = "default_placeholder"

// Single quotes suppress expansion, so the exit code is spliced out of them and
// back in — '"$_mnst_ec"'. Written inside, the message records the variable
// name.
//
// A failed exit code alone cannot tell a test that missed its limits from an
// srun that never got the nodes, so Slurm's allocation error is carried over
// from the harness output when there is one. The character class stops at the
// backslash of the JSON-escaped newline and admits no quote, so the excerpt
// needs no escaping to sit inside the message string. grep's own status is kept
// so a report that could not be read is named rather than read as "no error".
const mnstResultsFromExtended = `; _mnst_ec=$?; _mnst_alloc=$(grep -o 'Unable to allocate resources: [A-Za-z0-9 ,.()/_-]*' /logs/extended_results.json | head -n 1; exit ${PIPESTATUS[0]}); _mnst_grep=$?; if [ $_mnst_ec -eq 0 ]; then echo '{"result":"PASS","category":"SCREEN_TEST","message":""}' > /logs/results.json; elif [ $_mnst_grep -eq 0 ]; then echo '{"result":"FAIL","category":"SCREEN_TEST","message":"MNST exit code '"$_mnst_ec"': '"$_mnst_alloc"'"}' > /logs/results.json; elif [ $_mnst_grep -eq 1 ]; then echo '{"result":"FAIL","category":"SCREEN_TEST","message":"MNST exit code '"$_mnst_ec"'"}' > /logs/results.json; else echo '{"result":"FAIL","category":"SCREEN_TEST","message":"MNST exit code '"$_mnst_ec"' (extended results unreadable, grep exit '"$_mnst_grep"')"}' > /logs/results.json; fi; exit $_mnst_ec`

// Exit code 3 is multiperf's HOST_KEY_REJECTED_EXIT_CODE. Its message is a
// fixed phrase so a workflow can match it and treat the run as one that never
// tested the nodes: a rejected key says nothing about node health.
const mnstIperfResultsFromExtended = `; _mnst_ec=$?; if [ $_mnst_ec -eq 0 ]; then echo '{"result":"PASS","category":"SCREEN_TEST","message":""}' > /logs/results.json; elif [ $_mnst_ec -eq 3 ]; then echo '{"result":"FAIL","category":"SCREEN_TEST","message":"MNST SSH host key not trusted (exit code 3)"}' > /logs/results.json; else echo '{"result":"FAIL","category":"SCREEN_TEST","message":"MNST exit code '"$_mnst_ec"'"}' > /logs/results.json; fi; exit $_mnst_ec`

type MNSTConfig struct {
	Iperf    MNSTIperfConfig    `toml:"iperf"`
	Nvlink   MNSTNVLinkConfig   `toml:"nvlink"`
	Megatron MNSTMegatronConfig `toml:"megatron"`
}

func syslog(ctx workflow.Context, m *Module, node *noderegistry.DatacenterNode, message string) error {
	_, err := m.command.ExecuteCommand(ctx, command.ExecuteCommandArgs{
		NodeID:  node.DatacenterNodeID,
		Command: `run() { echo "Maestro $1 \| $2" |systemd-cat --priority=info; }; run`,
		Args:    []string{workflow.GetInfo(ctx).WorkflowExecution.RunID, message},
		Timeout: 15 * time.Second,
	})
	return err
}

func syslog_slice(ctx workflow.Context, m *Module, nodes []*noderegistry.DatacenterNode, message string) error {
	for _, node := range nodes {
		err := syslog(ctx, m, node, message)
		if err != nil {
			return err
		}
	}
	return nil
}

func deployImageSqfs(ctx workflow.Context, m *Module, hosts []*noderegistry.DatacenterNode, imageUrl string) (string, error) {
	tmpDir := "/tmp/breakfix-image-sqfs"
	credentialsCommand, credentialsArgs, credentialsEnvironment, err := registryCredentialsCommand(m, tmpDir)
	if err != nil {
		return "", err
	}
	sqfsFilename := filepath.Base(imageUrl) + ".sqfs"
	sqfsPath := filepath.Join(tmpDir, sqfsFilename)

	for _, host := range hosts {
		_, err := m.command.ExecuteCommand(ctx, command.ExecuteCommandArgs{
			NodeID:      host.DatacenterNodeID,
			Command:     credentialsCommand,
			Args:        credentialsArgs,
			Environment: credentialsEnvironment,
			Timeout:     1 * time.Minute,
		})
		if err != nil {
			return "", fmt.Errorf("failed to execute command: %w", err)
		}

		_, err = m.command.ExecuteCommand(ctx, command.ExecuteCommandArgs{
			NodeID: host.DatacenterNodeID,
			Environment: map[string]string{
				"ENROOT_CONFIG_PATH": tmpDir,
			},
			Command: `run() { rm -f "$1" &&enroot import --output "$1" "$2"; }; run`,
			Args:    []string{sqfsPath, imageUrl},
			Timeout: 15 * time.Minute,
		})
		if err != nil {
			return "", fmt.Errorf("failed to execute command: %w", err)
		}
	}

	return sqfsPath, nil
}

// registryCredentialsCommand writes the enroot credentials file in tmpDir with
// one netrc line per registry that has a host and login configured. Hosts and
// logins go in Args; each password is the token the returned Environment
// carries, which holds only the configured registries' secrets.
func registryCredentialsCommand(m *Module, tmpDir string) (string, []string, map[string]string, error) {
	registries := []struct{ name, host, login, tokenVariable, secret string }{
		{"artifactory_registry", m.artifactoryRegistryHost, m.artifactoryRegistryLogin, "ARTIFACTORY_TOKEN", "{secret:RUNBOOKS_ARTIFACTORY_TOKEN}"},
		{"nvcr_registry", m.nvcrRegistryHost, m.nvcrRegistryLogin, "NVCR_TOKEN", "{secret:RUNBOOKS_NVCR_TOKEN}"},
	}
	var lines []string
	var args []string
	environment := map[string]string{}
	for _, registry := range registries {
		if (registry.host == "") != (registry.login == "") {
			return "", nil, nil, fmt.Errorf("%s_host and %s_login must be set together", registry.name, registry.name)
		}
		if registry.host == "" {
			continue
		}
		lines = append(lines, fmt.Sprintf(`printf 'machine %%s login %%s password %%s\n' "$%d" "$%d" "$%s"`, len(args)+1, len(args)+2, registry.tokenVariable))
		args = append(args, registry.host, registry.login)
		environment[registry.tokenVariable] = registry.secret
	}
	if len(lines) == 0 {
		return "", nil, nil, fmt.Errorf("registry credentials are not configured")
	}
	script := fmt.Sprintf(`run() { mkdir -p %s &&install --mode=600 <(%s) %s/.credentials; }; run`, tmpDir, strings.Join(lines, "; "), tmpDir)
	return script, args, environment, nil
}

func getSlurmConfigPath(ctx workflow.Context, m *Module, node noderegistry.DatacenterNode) (string, error) {
	slurmConfResult, err := m.command.ExecuteCommand(ctx, command.ExecuteCommandArgs{
		NodeID:  node.DatacenterNodeID,
		Command: "echo $SLURM_CONF",
		Timeout: 1 * time.Minute,
	})
	if err != nil {
		return "", fmt.Errorf("failed to read SLURM_CONF environment variable from '%s': %w", node.Hostname, err)
	}
	return strings.TrimSpace(slurmConfResult.Stdout), nil
}

func checkHostname(nodeID, hostname string) error {
	if hostname != "" && !safeNamePattern.MatchString(hostname) {
		return fmt.Errorf("node %s has invalid hostname %q", nodeID, hostname)
	}
	return nil
}

func datacenterNodesToCommaSeparated(hosts []*noderegistry.DatacenterNode) (string, error) {
	hostnames := make([]string, 0, len(hosts))
	for _, host := range hosts {
		if err := checkHostname(host.DatacenterNodeID, host.Hostname); err != nil {
			return "", err
		}
		hostnames = append(hostnames, host.Hostname)
	}
	return strings.Join(hostnames, ","), nil
}

func renderTemplate(templateString string, vars any) (string, error) {
	tmpl, err := template.New("command").Parse(templateString)
	if err != nil {
		return "", fmt.Errorf("failed to parse template: %w", err)
	}
	var buf bytes.Buffer
	err = tmpl.Execute(&buf, vars)
	if err != nil {
		return "", fmt.Errorf("failed to execute template: %w", err)
	}
	return buf.String(), nil
}

func getOrchestratorNode(ctx workflow.Context, m *Module, clusterID string, fallbackHostname string) (*noderegistry.DatacenterNode, error) {
	orchestratorNodes, err := m.nodeRegistry.ListNodesWithFilters(ctx, noderegistry.ListNodesWithFiltersArgs{
		Tags:       []string{"management-host"},
		SyncStatus: noderegistry.SyncStatusCurrent,
		ClusterIDs: []string{clusterID},
		Randomize:  true,
		Page:       1,
		PageSize:   50,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to retrieve management node from node registry: %w", err)
	}

	var orchestratorNode *noderegistry.DatacenterNode
	if len(orchestratorNodes.Nodes) > 0 {
		orchestratorNode = orchestratorNodes.Nodes[0]
	} else {
		orchestratorNode, err = m.nodeRegistry.GetNodeByHostname(ctx, clusterID, fallbackHostname)
		if err != nil || orchestratorNode.Sync.Status != noderegistry.SyncStatusCurrent {
			return nil, fmt.Errorf("failed to retrieve node %s from node registry: %w", fallbackHostname, err)
		}
	}

	return orchestratorNode, nil
}

type MNSTIperfArgs struct {
	ClusterConfig *ClusterConfig
	Hosts         []*noderegistry.DatacenterNode
}

type MNSTIperfConfig struct {
	OrchestratorNode  string `toml:"orchestrator_node"`
	OrchestratorImage string `toml:"orchestrator_image"`
	IperfImage        string `toml:"iperf_image"`
	Tests             string `toml:"tests"`
	WfrunTimeout      string `toml:"wfrun_timeout"`
	// Absolute path, on the orchestrator node, of the SSH known-hosts file
	// multiperf trusts. Empty keeps multiperf's default, ~/.ssh/known_hosts.
	SSHKnownHosts string `toml:"ssh_known_hosts"`
}

// validateSSHKnownHostsPath keeps the path safe to splice into the
// single-quoted shell command and to pass as an enroot src mount.
func validateSSHKnownHostsPath(path string) error {
	if !filepath.IsAbs(path) {
		return fmt.Errorf("ssh_known_hosts %q must be an absolute path", path)
	}
	if strings.ContainsAny(path, "'\\:") || strings.ContainsFunc(path, unicode.IsSpace) {
		return fmt.Errorf("ssh_known_hosts %q must not contain quotes, backslashes, colons, or whitespace", path)
	}
	return nil
}

func MNSTIperfConfigDefault(ctx workflow.Context, m *Module, config *MNSTIperfConfig) (*MNSTIperfConfig, error) {
	if m.mnstConfig == nil {
		return nil, errors.New("No MNST configuration found in ModuleConfig.")
	}
	if config == nil {
		copy := m.mnstConfig.Iperf
		return &copy, nil
	} else {
		if config.OrchestratorNode == "" || config.OrchestratorNode == defaultPlaceholder {
			config.OrchestratorNode = m.mnstConfig.Iperf.OrchestratorNode
		}
		if config.OrchestratorImage == "" || config.OrchestratorImage == defaultPlaceholder {
			config.OrchestratorImage = m.mnstConfig.Iperf.OrchestratorImage
		}
		if config.IperfImage == "" || config.IperfImage == defaultPlaceholder {
			config.IperfImage = m.mnstConfig.Iperf.IperfImage
		}
		if config.Tests == "" || config.Tests == defaultPlaceholder {
			config.Tests = m.mnstConfig.Iperf.Tests
		}
		if config.WfrunTimeout == "" || config.WfrunTimeout == defaultPlaceholder {
			config.WfrunTimeout = m.mnstConfig.Iperf.WfrunTimeout
		}
		if config.SSHKnownHosts == "" || config.SSHKnownHosts == defaultPlaceholder {
			config.SSHKnownHosts = m.mnstConfig.Iperf.SSHKnownHosts
		}
		return config, nil
	}
}

// sshKnownHostsMount returns the enroot mount for the trust file, or "" when
// the file is missing on the orchestrator node. A missing source would fail the
// container start instead; without the mount, multiperf finds no file and
// exits 3, the same signal as a rejected host key.
func sshKnownHostsMount(ctx workflow.Context, m *Module, orchestratorNode *noderegistry.DatacenterNode, path string) (string, error) {
	if err := validateSSHKnownHostsPath(path); err != nil {
		return "", err
	}
	check, err := m.command.ExecuteCommand(ctx, command.ExecuteCommandArgs{
		NodeID:  orchestratorNode.DatacenterNodeID,
		Command: "test -f",
		Args:    []string{path},
		Timeout: 15 * time.Second,
	})
	if err != nil {
		return "", fmt.Errorf("failed to check for ssh_known_hosts file: %w", err)
	}
	if check.ExitCode != 0 {
		workflow.GetLogger(ctx).Warn("ssh_known_hosts file missing on orchestrator node", "path", path, "node", orchestratorNode.DatacenterNodeID)
		return "", nil
	}
	return path, nil
}

func MNSTIperfTestImpl(
	ctx workflow.Context,
	m *Module,
	args *MNSTIperfArgs,
	config *MNSTIperfConfig,
) (*report.Report, error) {
	config, err := MNSTIperfConfigDefault(ctx, m, config)
	if err != nil {
		return nil, err
	}

	orchestratorNode, err := getOrchestratorNode(ctx, m, args.ClusterConfig.ClusterID, config.OrchestratorNode)
	if err != nil {
		return nil, err
	}

	// Parse wfrun timeout - default to 30 minutes if not configured
	var wfrunTimeout time.Duration
	if config.WfrunTimeout != "" {
		wfrunTimeout, err = time.ParseDuration(config.WfrunTimeout)
		if err != nil {
			return nil, fmt.Errorf("failed to parse config.WfrunTimeout: %w", err)
		}
	} else {
		wfrunTimeout = 30 * time.Minute
	}

	nodeList, err := datacenterNodesToCommaSeparated(args.Hosts)
	if err != nil {
		return nil, fmt.Errorf("failed to build MNST node list: %w", err)
	}

	syslog_slice(ctx, m, args.Hosts, "MNST | Iperf Start")

	// Write a static SQFS out to each of the test hosts containing iperf so we don't hit the registry for every test call
	imageSqfs, err := deployImageSqfs(ctx, m, args.Hosts, config.IperfImage)
	if err != nil {
		syslog_slice(ctx, m, args.Hosts, "MNST | Iperf End")
		return nil, fmt.Errorf("failed to deploy image sqfs: %w", err)
	}

	syslog(ctx, m, orchestratorNode, "MNST | Iperf Start")

	mountCheck, err := m.command.ExecuteCommand(ctx, command.ExecuteCommandArgs{
		NodeID:  orchestratorNode.DatacenterNodeID,
		Command: "ls /automation",
		Timeout: 15 * time.Second,
	})
	if err != nil {
		syslog_slice(ctx, m, args.Hosts, "MNST | Iperf End")
		syslog(ctx, m, orchestratorNode, "MNST | Iperf End")
		return nil, fmt.Errorf("failed to check for /automation mount: %w", err)
	}

	mounts := []string{}
	if mountCheck.ExitCode == 0 {
		mounts = append(mounts, "/automation")
	}

	knownHostsArg := ""
	if workflow.GetVersion(ctx, "mnst_iperf_ssh_known_hosts", workflow.DefaultVersion, 1) == 1 && config.SSHKnownHosts != "" {
		knownHostsMount, mountErr := sshKnownHostsMount(ctx, m, orchestratorNode, config.SSHKnownHosts)
		if mountErr != nil {
			syslog_slice(ctx, m, args.Hosts, "MNST | Iperf End")
			syslog(ctx, m, orchestratorNode, "MNST | Iperf End")
			return nil, mountErr
		}
		if knownHostsMount != "" {
			mounts = append(mounts, knownHostsMount)
		}
		knownHostsArg = fmt.Sprintf(" --ssh-known-hosts='%s'", config.SSHKnownHosts)
	}

	result, err := m.wfrunExecImpl(ctx, m, &wfrunExecArgs{
		nodeID: NodeID(orchestratorNode.DatacenterNodeID),
		config: args.ClusterConfig,
		options: WfrunOptions{
			Image: config.OrchestratorImage,
			EnvironmentVars: map[string]string{
				"ENROOT_REMAP_ROOT":        "no",
				"NVIDIA_VISIBLE_DEVICES":   "",
				"MELLANOX_VISIBLE_DEVICES": "",
			},
			Name:    "multinode_network_ns",
			Mounts:  mounts,
			Timeout: wfrunTimeout,
			Command: fmt.Sprintf(`multiperf \
				--targets='%s' \
				--tests='%s' \
				--output-file='/logs/extended_results.json' \
				--startup-command='numactl --cpunodebind=0 --localalloc enroot start --mount="/tmp:/tmp" %s' \
				--json%s`, nodeList, config.Tests, imageSqfs, knownHostsArg) + mnstIperfResultsFromExtended,
			IgnoreOutput: true,
		},
	})

	syslog(ctx, m, orchestratorNode, "MNST | Iperf End")
	syslog_slice(ctx, m, args.Hosts, "MNST | Iperf End")

	if err != nil {
		return nil, err
	} else {
		return result.resultsReport, err
	}
}

type MNSTNVLinkArgs struct {
	ClusterConfig *ClusterConfig
	Hosts         []*noderegistry.DatacenterNode
}

type MNSTNVLinkConfig struct {
	OrchestratorNode  string `toml:"orchestrator_node"`
	OrchestratorImage string `toml:"orchestrator_image"`
	PytorchImage      string `toml:"pytorch_image"`

	NCCLTests     string `toml:"nccl_tests"`
	NCCLTestsArgs string `toml:"nccl_tests_args"`
	Constraints   string `toml:"constraints"`

	SlurmReservation string `toml:"slurm_reservation"`
	SlurmTimeout     string `toml:"slurm_timeout"`

	WfrunTimeout string `toml:"wfrun_timeout"`
}

func MNSTNVLinkConfigDefault(ctx workflow.Context, m *Module, config *MNSTNVLinkConfig) (*MNSTNVLinkConfig, error) {
	if m.mnstConfig == nil {
		return nil, errors.New("No MNST configuration found in ModuleConfig.")
	}
	if config == nil {
		copy := m.mnstConfig.Nvlink
		return &copy, nil
	} else {
		if config.OrchestratorNode == "" || config.OrchestratorNode == defaultPlaceholder {
			config.OrchestratorNode = m.mnstConfig.Nvlink.OrchestratorNode
		}
		if config.OrchestratorImage == "" || config.OrchestratorImage == defaultPlaceholder {
			config.OrchestratorImage = m.mnstConfig.Nvlink.OrchestratorImage
		}
		if config.PytorchImage == "" || config.PytorchImage == defaultPlaceholder {
			config.PytorchImage = m.mnstConfig.Nvlink.PytorchImage
		}
		if config.NCCLTests == "" || config.NCCLTests == defaultPlaceholder {
			config.NCCLTests = m.mnstConfig.Nvlink.NCCLTests
		}
		if config.NCCLTestsArgs == "" || config.NCCLTestsArgs == defaultPlaceholder {
			config.NCCLTestsArgs = m.mnstConfig.Nvlink.NCCLTestsArgs
		}
		if config.Constraints == "" || config.Constraints == defaultPlaceholder {
			config.Constraints = m.mnstConfig.Nvlink.Constraints
		}
		if config.SlurmReservation == "" || config.SlurmReservation == defaultPlaceholder {
			config.SlurmReservation = m.mnstConfig.Nvlink.SlurmReservation
		}
		if config.SlurmTimeout == "" || config.SlurmTimeout == defaultPlaceholder {
			config.SlurmTimeout = m.mnstConfig.Nvlink.SlurmTimeout
		}
		if config.WfrunTimeout == "" || config.WfrunTimeout == defaultPlaceholder {
			config.WfrunTimeout = m.mnstConfig.Nvlink.WfrunTimeout
		}
		return config, nil
	}
}

func MNSTNVLinkTestImpl(
	ctx workflow.Context,
	m *Module,
	args *MNSTNVLinkArgs,
	config *MNSTNVLinkConfig,
) (*report.Report, error) {
	config, err := MNSTNVLinkConfigDefault(ctx, m, config)
	if err != nil {
		return nil, err
	}

	orchestratorNode, err := getOrchestratorNode(ctx, m, args.ClusterConfig.ClusterID, config.OrchestratorNode)
	if err != nil {
		return nil, err
	}

	wfrunTimeout, err := time.ParseDuration(config.WfrunTimeout)
	if err != nil {
		return nil, fmt.Errorf("failed to parse config.wfrunTimeout: %w", err)
	}

	nodeList, err := datacenterNodesToCommaSeparated(args.Hosts)
	if err != nil {
		return nil, fmt.Errorf("failed to build MNST node list: %w", err)
	}

	slurmConfigPath, err := getSlurmConfigPath(ctx, m, *orchestratorNode)
	if err != nil {
		return nil, fmt.Errorf("failed to retrieve cluster slurm configuration file path: %w", err)
	}

	const commandTempate = `multinccl \
	--env-var='SLURM_CONF={{.SlurmConf}}' \
	--command-prefix='/cm/local/apps/slurm/current/bin/srun
	--job-name=mnst_nccl-tests_nvl
	--disable-status
	--input=none
	--immediate=600
	--exclusive
	--gres=gpu:4
	--time="{{.SlurmTimeout}}"
	--account="{{.SlurmAccount}}"
	--reservation="{{.SlurmReservation}}"
	--nodelist="{{.NodeList}}"
	--container-image="{{.PytorchImage}}"
	--no-container-mount-home
	--no-container-remap-root
	--container-entrypoint-log' \
	--nodes='{{.NodeList}}' \
	--nccl-tests='{{.NcclTests}}' \
	--nccl-tests-args='{{.NcclTestsArgs}}' \
	--constraints='{{.Constraints}}' \
	--output-file='/logs/extended_results.json' \
	--loglevel=DEBUG \
	--json`

	type CommandVars struct {
		SlurmConf        string
		SlurmTimeout     string
		SlurmAccount     string
		SlurmReservation string
		NodeList         string
		PytorchImage     string
		NcclTests        string
		NcclTestsArgs    string
		Constraints      string
	}

	cmd, err := renderTemplate(commandTempate, &CommandVars{
		SlurmConf:        slurmConfigPath,
		SlurmTimeout:     config.SlurmTimeout,
		SlurmAccount:     "root",
		SlurmReservation: config.SlurmReservation,
		NodeList:         nodeList,
		PytorchImage:     config.PytorchImage,
		NcclTests:        config.NCCLTests,
		NcclTestsArgs:    config.NCCLTestsArgs,
		Constraints:      config.Constraints,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to render command template: %w", err)
	}

	syslog(ctx, m, orchestratorNode, "MNST | NVLink Test Start")
	syslog_slice(ctx, m, args.Hosts, "MNST | NVLink Test Start")
	result, err := m.wfrunExecImpl(ctx, m, &wfrunExecArgs{
		nodeID: NodeID(orchestratorNode.DatacenterNodeID),
		config: args.ClusterConfig,
		options: WfrunOptions{
			Name:     "multinode_network_nvl",
			Image:    config.OrchestratorImage,
			WithSudo: true,
			Timeout:  wfrunTimeout,
			Mounts: []string{
				"/var/run/munge",
				"/cm",
				"/etc/passwd",
				"/etc/group",
				"/usr/lib/aarch64-linux-gnu/",
			},
			Command: cmd + mnstResultsFromExtended,
			EnvironmentVars: map[string]string{
				"ENROOT_REMAP_ROOT":        "no",
				"NVIDIA_VISIBLE_DEVICES":   "",
				"MELLANOX_VISIBLE_DEVICES": "",
			},
		},
	})

	syslog(ctx, m, orchestratorNode, "MNST | NVLink Test End")
	syslog_slice(ctx, m, args.Hosts, "MNST | NVLink Test End")

	if err != nil {
		return nil, err
	} else {
		return result.resultsReport, err
	}
}

type MNSTMegatronArgs struct {
	ClusterConfig *ClusterConfig
	Hosts         []*noderegistry.DatacenterNode
}

type MNSTMegatronConfig struct {
	OrchestratorNode  string `toml:"orchestrator_node"`
	OrchestratorImage string `toml:"orchestrator_image"`
	PytorchImage      string `toml:"pytorch_image"`

	EnvVars      string `toml:"env_vars"`
	MegatronArgs string `toml:"megatron_args"`
	PretrainGPT  string `toml:"pretrain_gpt"`
	Throughput   string `toml:"throughput"`

	SlurmReservation string `toml:"slurm_reservation"`
	SlurmTimeout     string `toml:"slurm_timeout"`

	WfrunTimeout string `toml:"wfrun_timeout"`
}

func MNSTMegatronConfigDefault(ctx workflow.Context, m *Module, config *MNSTMegatronConfig) (*MNSTMegatronConfig, error) {
	if m.mnstConfig == nil {
		return nil, errors.New("No MNST configuration found in ModuleConfig.")
	}
	if config == nil {
		copy := m.mnstConfig.Megatron
		return &copy, nil
	} else {
		if config.OrchestratorNode == "" || config.OrchestratorNode == defaultPlaceholder {
			config.OrchestratorNode = m.mnstConfig.Megatron.OrchestratorNode
		}
		if config.OrchestratorImage == "" || config.OrchestratorImage == defaultPlaceholder {
			config.OrchestratorImage = m.mnstConfig.Megatron.OrchestratorImage
		}
		if config.PytorchImage == "" || config.PytorchImage == defaultPlaceholder {
			config.PytorchImage = m.mnstConfig.Megatron.PytorchImage
		}
		if config.EnvVars == "" || config.EnvVars == defaultPlaceholder {
			config.EnvVars = m.mnstConfig.Megatron.EnvVars
		}
		if config.MegatronArgs == "" || config.MegatronArgs == defaultPlaceholder {
			config.MegatronArgs = m.mnstConfig.Megatron.MegatronArgs
		}
		if config.PretrainGPT == "" || config.PretrainGPT == defaultPlaceholder {
			config.PretrainGPT = m.mnstConfig.Megatron.PretrainGPT
		}
		if config.Throughput == "" || config.Throughput == defaultPlaceholder {
			config.Throughput = m.mnstConfig.Megatron.Throughput
		}
		if config.SlurmReservation == "" || config.SlurmReservation == defaultPlaceholder {
			config.SlurmReservation = m.mnstConfig.Megatron.SlurmReservation
		}
		if config.SlurmTimeout == "" || config.SlurmTimeout == defaultPlaceholder {
			config.SlurmTimeout = m.mnstConfig.Megatron.SlurmTimeout
		}
		if config.WfrunTimeout == "" || config.WfrunTimeout == defaultPlaceholder {
			config.WfrunTimeout = m.mnstConfig.Megatron.WfrunTimeout
		}
		return config, nil
	}
}

func MNSTMegatronTestImpl(
	ctx workflow.Context,
	m *Module,
	args *MNSTMegatronArgs,
	config *MNSTMegatronConfig,
) (*report.Report, error) {
	config, err := MNSTMegatronConfigDefault(ctx, m, config)
	if err != nil {
		return nil, err
	}

	orchestratorNode, err := getOrchestratorNode(ctx, m, args.ClusterConfig.ClusterID, config.OrchestratorNode)
	if err != nil {
		return nil, err
	}

	wfrunTimeout, err := time.ParseDuration(config.WfrunTimeout)
	if err != nil {
		return nil, fmt.Errorf("failed to parse config.wfrunTimeout: %w", err)
	}

	nodeList, err := datacenterNodesToCommaSeparated(args.Hosts)
	if err != nil {
		return nil, fmt.Errorf("failed to build MNST node list: %w", err)
	}

	slurmConfigPath, err := getSlurmConfigPath(ctx, m, *orchestratorNode)
	if err != nil {
		return nil, fmt.Errorf("failed to retrieve cluster slurm configuration file path: %w", err)
	}

	const commandTempate = `multimegatron \
	--env-var='SLURM_CONF={{.SlurmConf}}' \
	--command-prefix='/cm/local/apps/slurm/current/bin/srun
	--job-name=mnst_megatron
	--disable-status
	--input=none
	--immediate=120
	--exclusive
	--gres=gpu:4
	--time="{{.SlurmTimeout}}"
	--account="{{.SlurmAccount}}"
	--reservation="{{.SlurmReservation}}"
	--nodelist="{{.NodeList}}"
	--container-image="{{.PytorchImage}}"
	--no-container-mount-home
	--no-container-remap-root
	--container-entrypoint-log' \
	--nodes='{{.NodeList}}' \
	--test-args='{{.MegatronArgs}}' \
	--pretrain-gpt='{{.PretrainGPT}}' \
	--throughput_per_gpu='{{.Throughput}}' \
	--output-file='/logs/extended_results.json' \
	--loglevel=DEBUG \
	--json`

	type CommandVars struct {
		SlurmConf        string
		SlurmTimeout     string
		SlurmAccount     string
		SlurmReservation string
		NodeList         string
		PytorchImage     string
		MegatronArgs     string
		PretrainGPT      string
		Throughput       string
	}

	cmd, err := renderTemplate(commandTempate, &CommandVars{
		SlurmConf:        slurmConfigPath,
		SlurmTimeout:     config.SlurmTimeout,
		SlurmAccount:     "root",
		SlurmReservation: config.SlurmReservation,
		NodeList:         nodeList,
		PytorchImage:     config.PytorchImage,
		MegatronArgs:     config.MegatronArgs,
		PretrainGPT:      config.PretrainGPT,
		Throughput:       config.Throughput,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to render command template: %w", err)
	}

	syslog(ctx, m, orchestratorNode, "MNST | Megatron Test Start")
	syslog_slice(ctx, m, args.Hosts, "MNST | Megatron Test Start")
	result, err := m.wfrunExecImpl(ctx, m, &wfrunExecArgs{
		nodeID: NodeID(orchestratorNode.DatacenterNodeID),
		config: args.ClusterConfig,
		options: WfrunOptions{
			Name:     "multinode_megatron",
			Image:    config.OrchestratorImage,
			WithSudo: true,
			Timeout:  wfrunTimeout,
			Mounts: []string{
				"/var/run/munge",
				"/cm",
				"/etc/passwd",
				"/etc/group",
				"/usr/lib/aarch64-linux-gnu/",
			},
			Command: cmd + mnstResultsFromExtended,
			EnvironmentVars: map[string]string{
				"ENROOT_REMAP_ROOT":        "no",
				"NVIDIA_VISIBLE_DEVICES":   "",
				"MELLANOX_VISIBLE_DEVICES": "",
			},
		},
	})

	syslog(ctx, m, orchestratorNode, "MNST | Megatron Test End")
	syslog_slice(ctx, m, args.Hosts, "MNST | Megatron Test End")

	if err != nil {
		return nil, err
	} else {
		return result.resultsReport, err
	}
}
