// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"context"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	kwait "k8s.io/apimachinery/pkg/util/wait"

	"github.com/dsx-ai-factory/remediation-orchestrator/integration/sim/sshdockersim"
)

func TestSSHModuleCancellationFinishesAfterRemoteProcessGroupStops(t *testing.T) {
	t.Parallel()

	simulator, err := sshdockersim.NewSSHDockerSimulator(sshdockersim.WithContainers("target"))
	if err != nil {
		t.Fatalf("create SSH simulator: %v", err)
	}
	if startErr := simulator.Start(t); startErr != nil {
		t.Fatalf("start SSH simulator: %v", startErr)
	}
	targetAddress, sshConfig, err := simulator.SSHTarget("target")
	if err != nil {
		t.Fatalf("resolve SSH simulator target: %v", err)
	}

	script := fmt.Sprintf(`
def test_cancel():
    ssh.bash("%s", "tail -f /dev/null & echo $! > /tmp/maestro_cancel_child; wait")

register_workflow(test_cancel)
`, targetAddress)
	environment := NewTestEnvironment(t,
		WithMockDB(),
		WithScript("ssh_cancellation_test.star", script),
		WithModuleConfig("testing", ""),
		WithModuleConfig("ssh", sshConfig),
	)
	run := environment.RunWorkflow("ssh_cancellation_test.star", "test_cancel", nil)
	if run == nil {
		t.Fatal("SSH cancellation workflow was not started")
	}

	container := simulator.GetContainer("target")
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanupCancel()
		_, output, execErr := container.Container.Exec(cleanupCtx, []string{
			"bash", "-c", `test -f /tmp/maestro_cancel_child && kill "$(cat /tmp/maestro_cancel_child)" 2>/dev/null || true`,
		})
		if output != nil {
			_, _ = io.Copy(io.Discard, output)
		}
		if execErr != nil {
			t.Logf("clean up canceled SSH child: %v", execErr)
		}
	})

	if err := kwait.PollUntilContextTimeout(t.Context(), 100*time.Millisecond, 30*time.Second, true, func(ctx context.Context) (bool, error) {
		_, output, execErr := container.Container.Exec(ctx, []string{"bash", "-c", `test -s /tmp/maestro_cancel_child`})
		if output != nil {
			_, _ = io.Copy(io.Discard, output)
		}
		return execErr == nil, nil
	}); err != nil {
		t.Fatalf("wait for remote child process marker: %v", err)
	}
	if err := environment.TemporalService.GetClient().CancelWorkflow(t.Context(), run.GetID(), run.GetRunID()); err != nil {
		t.Fatalf("cancel SSH workflow: %v", err)
	}
	waitCtx, waitCancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer waitCancel()
	if err := run.Get(waitCtx, nil); err == nil || !strings.Contains(strings.ToLower(err.Error()), "canceled") {
		t.Fatalf("canceled SSH workflow error = %v, want cancellation", err)
	}

	_, output, execErr := container.Container.Exec(t.Context(), []string{
		"bash", "-c", `state=$(ps -o stat= -p "$(cat /tmp/maestro_cancel_child)" 2>/dev/null) || exit 0; case "$state" in Z*) exit 0 ;; *) exit 1 ;; esac`,
	})
	if output != nil {
		_, _ = io.Copy(io.Discard, output)
	}
	if execErr != nil {
		t.Fatalf("remote child was still alive after workflow cancellation completed: %v", execErr)
	}
}
