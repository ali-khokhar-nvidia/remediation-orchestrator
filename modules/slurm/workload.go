// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package slurm

import (
	"context"
	"errors"
	"io"
	"net"
	"slices"
	"strings"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
	"golang.org/x/crypto/ssh"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

type workloadProbeArgs struct {
	Host     string `json:"host"`
	Hostname string `json:"hostname"`
}

func (sm *Module) registerWorkloadActivities(w worker.Worker) {
	timeout := temporalutil.Timeout{StartToClose: 2 * time.Minute, ScheduleToClose: 2 * time.Minute}
	once := temporalutil.WithActivityMaximumAttempts(1)
	sm.inspectSchedulerFn = temporalutil.RegisterActivity(w, "slurm", "inspect_scheduler_workload",
		workloadActivity(sm, inspectScheduler), timeout, once)
	sm.inspectLocalFn = temporalutil.RegisterActivity(w, "slurm", "inspect_local_workload",
		workloadActivity(sm, inspectLocal), timeout, once)
}

// InspectNodeWorkload reads two independent sources. In particular a controller
// failure must not prevent collecting evidence from a compute node that still
// has tasks from a released allocation.
func (sm *Module) InspectNodeWorkload(ctx workflow.Context, hostname string) (*NodeWorkload, error) {
	// squeue maps "localhost" to the host running the command.
	if !validResolveIdentifier.MatchString(hostname) || strings.EqualFold(hostname, "localhost") {
		return nil, errors.New("expected one literal Slurm hostname other than localhost")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	local, done := workflow.NewFuture(ctx)
	workflow.Go(ctx, func(ctx workflow.Context) {
		done.Set(sm.localWorkload(ctx, hostname), nil)
	})
	scheduler := sm.schedulerWorkload(ctx, hostname)
	var scan *LocalWorkload
	if err := local.Get(ctx, &scan); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return summarizeWorkload(scheduler, scan), nil
}

func (sm *Module) schedulerWorkload(ctx workflow.Context, hostname string) *SchedulerWorkload {
	// GetScontrolNode can fall back to a compute node. These reads must use
	// the same tagged control host and local Slurm configuration throughout.
	var filters noderegistry.ListNodesWithFiltersArgs
	err := workflow.SideEffect(ctx, func(workflow.Context) any { return sm.scontrolHostFilters() }).Get(&filters)
	if err != nil || len(filters.Tags) != 1 || strings.TrimSpace(filters.Tags[0]) == "" {
		return &SchedulerWorkload{Status: workloadUnknown, Reason: "control_tag_unavailable"}
	}
	nodes, err := sm.noderegistry.ListNodesWithFilters(ctx, filters)
	if err != nil || nodes == nil || len(nodes.Nodes) == 0 || !currentWorkloadHost(nodes.Nodes[0]) ||
		!slices.Contains(nodes.Nodes[0].Tags, filters.Tags[0]) {
		return &SchedulerWorkload{Status: workloadUnknown, Reason: "control_host_unavailable"}
	}
	host, err := sm.resolveWorkloadHost(ctx, nodes.Nodes[0])
	if err != nil || host == "" {
		return &SchedulerWorkload{Status: workloadUnknown, Reason: "control_address_unavailable"}
	}
	sm.waitForRateLimitPermission(ctx)
	result, err := sm.inspectSchedulerFn(ctx, workloadProbeArgs{Host: host, Hostname: hostname}).Get(ctx)
	if err != nil || result == nil {
		return &SchedulerWorkload{Status: workloadUnknown, Reason: workloadFailure(err, "scheduler_probe_failed")}
	}
	return result
}

func (sm *Module) localWorkload(ctx workflow.Context, hostname string) *LocalWorkload {
	nodes, err := sm.noderegistry.ListNodesWithFilters(ctx, noderegistry.ListNodesWithFiltersArgs{
		ExactHostnamesFilter: []string{hostname}, SyncStatus: noderegistry.SyncStatusCurrent,
		Page: 1, PageSize: 2,
	})
	// Count and page can see different snapshots. Neither alone proves uniqueness.
	if err != nil || nodes == nil || nodes.Total != 1 || len(nodes.Nodes) != 1 ||
		!currentWorkloadHost(nodes.Nodes[0]) || nodes.Nodes[0].Hostname != hostname {
		return &LocalWorkload{Status: workloadUnknown, Reason: "target_identity_unverified"}
	}
	host, err := sm.resolveWorkloadHost(ctx, nodes.Nodes[0])
	if err != nil || host == "" {
		return &LocalWorkload{Status: workloadUnknown, Reason: "target_address_unavailable"}
	}
	result, err := sm.inspectLocalFn(ctx, workloadProbeArgs{Host: host, Hostname: hostname}).Get(ctx)
	if err != nil || result == nil {
		return &LocalWorkload{Status: workloadUnknown, Reason: workloadFailure(err, "local_probe_failed")}
	}
	return result
}

func currentWorkloadHost(n *noderegistry.DatacenterNode) bool {
	return n != nil && n.Sync.Status == noderegistry.SyncStatusCurrent && strings.TrimSpace(n.DatacenterNodeID) != ""
}

func (sm *Module) resolveWorkloadHost(ctx workflow.Context, node *noderegistry.DatacenterNode) (string, error) {
	// Passing the ID would let SSH use a newer registry row whose control
	// tag or compute hostname we didn't verify.
	return sm.ssh.ResolveHostAddress(ctx, "", node.Hostname, node.IP)
}

const workloadSSHTimeoutType = "SlurmWorkloadSSHConnectionTimeout"

func workloadFailure(err error, reason string) string {
	if temporal.IsTimeoutError(err) || errors.Is(err, context.DeadlineExceeded) {
		return "timeout"
	}
	if app, ok := errors.AsType[*temporal.ApplicationError](err); ok && app.Type() == workloadSSHTimeoutType {
		return "timeout"
	}
	return reason
}

type workloadCommand func(ctx context.Context, command string, read func(io.Reader) error) error

func workloadActivity[T any](sm *Module, inspect func(context.Context, string, workloadCommand) *T) func(context.Context, workloadProbeArgs) (*T, error) {
	return func(ctx context.Context, args workloadProbeArgs) (*T, error) {
		var result *T
		err := sm.ssh.ExecuteWith(ctx, args.Host, sm.GetClusterID(), func(client *ssh.Client) error {
			result = inspect(ctx, args.Hostname, streamWorkloadCommand(client))
			return nil
		})
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if err != nil {
			return nil, workloadConnectionError(err)
		}
		return result, nil
	}
}

// Temporal records the cause chain. Preserve the shorter SSH timeout
// by type without putting the host details in workflow history.
func workloadConnectionError(err error) error {
	netErr, ok := errors.AsType[net.Error](err)
	if errors.Is(err, context.DeadlineExceeded) || ok && netErr.Timeout() {
		return temporal.NewApplicationError("workload probe SSH connection timed out", workloadSSHTimeoutType)
	}
	return errors.New("workload probe SSH connection failed")
}

// A full inventory can be large. Consume stdout while the command runs and
// require a successful exit even when it printed a complete-looking response.
func streamWorkloadCommand(client *ssh.Client) workloadCommand {
	return func(ctx context.Context, command string, read func(io.Reader) error) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		// ExecuteWith owns this connection exclusively. Closing it also
		// interrupts a blocked NewSession or Start before a pipe is available.
		stop := context.AfterFunc(ctx, func() { client.Close() })
		defer stop()
		session, err := client.NewSession()
		if err != nil {
			return err
		}
		defer session.Close()
		stdout, err := session.StdoutPipe()
		if err != nil {
			return err
		}
		if err = session.Start(command); err != nil {
			return err
		}
		if err = read(stdout); err != nil {
			return err
		}
		err = session.Wait()
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return err
	}
}
