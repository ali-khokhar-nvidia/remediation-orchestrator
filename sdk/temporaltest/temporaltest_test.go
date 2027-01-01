// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package temporaltest

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
)

func TestStartServerRespectsCancelledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := StartServer(ctx, slogt.New(t))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("StartServer error = %v, want context.Canceled", err)
	}
}

func TestInProcessTemporalFrontendBindsLoopback(t *testing.T) {
	instance, err := StartServer(t.Context(), slogt.New(t))
	if err != nil {
		t.Fatalf("setup in-process Temporal: %v", err)
	}
	t.Cleanup(instance.Shutdown)

	frontend := instance.serverConf.Services["frontend"].RPC
	if !frontend.BindOnLocalHost {
		t.Fatal("frontend BindOnLocalHost = false, want true")
	}
	if frontend.BindOnIP != "" {
		t.Fatalf("frontend BindOnIP = %q, want empty", frontend.BindOnIP)
	}

	host, _, err := net.SplitHostPort(instance.GetAddress())
	if err != nil {
		t.Fatalf("split Temporal address %q: %v", instance.GetAddress(), err)
	}
	ip := net.ParseIP(host)
	if ip == nil || !ip.IsLoopback() {
		t.Fatalf("Temporal frontend address = %q, want loopback IP", instance.GetAddress())
	}
	namespace, err := instance.NewNamespace(t.Context(), slogt.New(t), t.Name())
	if err != nil {
		t.Fatal(err)
	}
	namespace.Shutdown()
	if err = instance.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestNamespacesUseTheirOwnersLogger(t *testing.T) {
	newLogger := func(t *testing.T, messages *atomic.Int32) *slog.Logger {
		return slogt.New(t, slogt.Factory(func(w io.Writer) slog.Handler {
			return slog.NewTextHandler(w, &slog.HandlerOptions{
				ReplaceAttr: func(groups []string, attr slog.Attr) slog.Attr {
					if attr.Key == slog.MessageKey {
						switch attr.Value.String() {
						case "namespace client marker", "Namespace-specific Temporal instance shutdown complete":
							messages.Add(1)
						}
					}
					return attr
				},
			})
		}))
	}
	var serverMessages atomic.Int32
	server, err := StartServer(t.Context(), newLogger(t, &serverMessages))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(server.Shutdown)
	for _, name := range []string{"first", "second"} {
		t.Run(name, func(t *testing.T) {
			var messages atomic.Int32
			namespace, err := server.NewNamespace(t.Context(), newLogger(t, &messages), t.Name())
			if err != nil {
				t.Fatal(err)
			}
			namespace.(*namespaceTemporalInstance).clientOpts.Logger.Info("namespace client marker")
			namespace.Shutdown()
			if got := messages.Load(); got != 2 {
				t.Errorf("owner received %d namespace messages, want 2", got)
			}
		})
	}
	if got := serverMessages.Load(); got != 0 {
		t.Errorf("shared server received %d namespace messages, want 0", got)
	}
}

func TestNewNamespaceRunsSchedulesPromptly(t *testing.T) {
	server, err := StartServer(t.Context(), slogt.New(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(server.Shutdown)
	// The server runs a namespace's schedules only after its namespace cache
	// refreshes. The first schedule starts right after a refresh, so each later
	// namespace waits for a whole interval. Only the fastest of them has to be
	// quick, so a busy machine does not fail the test.
	var waits []time.Duration
	for range 4 {
		namespace, err := server.NewNamespace(t.Context(), slogt.New(t), t.Name())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(namespace.Shutdown)
		_, err = namespace.GetClient().ScheduleClient().Create(t.Context(), client.ScheduleOptions{
			ID:     "schedule",
			Paused: true,
			Action: &client.ScheduleWorkflowAction{Workflow: "workflow", TaskQueue: "queue"},
		})
		if err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		if _, err = TriggerScheduledWorkflow(t.Context(), namespace.GetClient(), "schedule", client.ScheduleTriggerOptions{}); err != nil {
			t.Fatal(err)
		}
		waits = append(waits, time.Since(start))
	}
	if fastest := slices.Min(waits[1:]); fastest > time.Second {
		t.Fatalf("schedules in new namespaces started after %v, want at least one within a second", waits[1:])
	}
}

func TestSharedServerRunsTimersWhenTheyAreDue(t *testing.T) {
	tc := GetSharedTemporal(t).GetClient()
	w := worker.New(tc, t.Name(), worker.Options{})
	const timers = 10
	w.RegisterWorkflowWithOptions(func(ctx workflow.Context) error {
		for range timers {
			if err := workflow.Sleep(ctx, time.Millisecond); err != nil {
				return err
			}
		}
		return nil
	}, workflow.RegisterOptions{Name: "sleep"})
	if err := w.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(w.Stop)

	start := time.Now()
	run, err := tc.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{TaskQueue: t.Name()}, "sleep")
	if err != nil {
		t.Fatal(err)
	}
	if err := run.Get(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
	elapsed := time.Since(start)
	t.Logf("%d timers of 1ms took %v", timers, elapsed)
	// Temporal's default settings fire each timer up to a second late.
	if limit := 3 * time.Second; elapsed > limit {
		t.Fatalf("%d timers of 1ms took %v, want less than %v", timers, elapsed, limit)
	}
}

func TestNamespaceDialRespectsCallerCancellation(t *testing.T) {
	server, err := StartServer(t.Context(), slogt.New(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(server.Shutdown)
	namespace, err := server.NewNamespace(t.Context(), slogt.New(t), t.Name())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(namespace.Shutdown)
	for _, mode := range []string{"new", "connect"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			// Cancel after registration/description, immediately before the final dial.
			option := TemporalClientOption(func(*client.Options) { cancel() })
			var instance TemporalInstance
			var dialErr error
			if mode == "new" {
				instance, dialErr = server.NewNamespace(ctx, slogt.New(t), t.Name(), option)
			} else {
				instance, dialErr = server.ConnectNamespace(ctx, slogt.New(t), namespace.GetNamespace(), option)
			}
			if instance != nil {
				instance.Shutdown()
			}
			if dialErr == nil || ctx.Err() != context.Canceled || !strings.Contains(dialErr.Error(), context.Canceled.Error()) {
				t.Fatalf("namespace dial error = %v, want context.Canceled", dialErr)
			}
		})
	}
}
