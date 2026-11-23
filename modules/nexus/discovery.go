// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nexus

import (
	"errors"
	"strings"
	"time"

	"go.temporal.io/sdk/temporal"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/nexusdiscovery"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/nexuslifecycle"
)

const (
	DiscoveryWorkflowID  = nexusdiscovery.WorkflowID
	discoveryRegister    = "register"
	discoveryFlush       = "flush"
	discoveryQueryName   = "discovery"
	nexusDiscoveryBudget = 4 * time.Hour
)

type discoveryService struct {
	Service  nexuslifecycle.Service
	Result   nexusdiscovery.LookupResult
	Deadline time.Time
	Next     time.Time
	Delay    time.Duration
}

type discoveryState struct {
	Services    []discoveryService
	Generation  int64
	NextService int
}

type discoveryQuery struct {
	Service nexuslifecycle.Service
}

type discoveryReply struct {
	Registered bool
	Result     nexusdiscovery.LookupResult
}

type discoveryCompletion struct {
	Index       int
	Generation  int64
	Description nexusdiscovery.Description
	Err         error
}

// discoveryWorkflow shares one ID across tenants and is started by Nexus maintenance.
// Ordinary module loading registers its handler. Maintenance supplies resolved
// registrations; state survives worker replacement and continue-as-new while the
// initiating tenant can still load Nexus. A fresh execution rediscovers its cache.
func (m *Module) discoveryWorkflow(ctx workflow.Context, state discoveryState) (*struct{}, error) {
	if err := workflow.SetQueryHandler(ctx, discoveryQueryName, func(in discoveryQuery) (discoveryReply, error) {
		out := discoveryReply{}
		for _, entry := range state.Services {
			if entry.Service == in.Service {
				out.Registered = true
				out.Result = entry.Result
				break
			}
		}
		return out, nil
	}); err != nil {
		return nil, err
	}
	registrations := workflow.GetSignalChannel(ctx, discoveryRegister)
	flushes := workflow.GetSignalChannel(ctx, discoveryFlush)
	completed := workflow.NewBufferedChannel(ctx, 4)
	running := map[int]workflow.CancelFunc{}
	register := func(services []nexuslifecycle.Service) {
		for _, svc := range services {
			found := false
			for _, entry := range state.Services {
				if entry.Service == svc {
					found = true
					break
				}
			}
			if !found {
				state.Services = append(state.Services, discoveryService{Service: svc, Deadline: workflow.Now(ctx).Add(nexusDiscoveryBudget), Delay: time.Second})
			}
		}
	}
	flush := func() {
		state.Generation++
		for i := range state.Services {
			if cancel := running[i]; cancel != nil {
				cancel()
			}
			state.Services[i].Result = nexusdiscovery.LookupResult{}
			state.Services[i].Deadline = workflow.Now(ctx).Add(nexusDiscoveryBudget)
			state.Services[i].Next = time.Time{}
			state.Services[i].Delay = time.Second
		}
	}
	var dispatchErr error
	for {
		// Drain accepted signals before carrying state into a new execution.
		var services []nexuslifecycle.Service
		for registrations.ReceiveAsync(&services) {
			register(services)
		}
		for flushes.ReceiveAsync(nil) {
			flush()
		}
		rotate := workflow.GetInfo(ctx).GetContinueAsNewSuggested()
		if rotate {
			for i := range state.Services {
				if cancel := running[i]; cancel != nil {
					cancel()
				}
			}
			if len(running) == 0 {
				return nil, workflow.NewContinueAsNewError(ctx, DiscoveryWorkflowID, state)
			}
		}
		now := workflow.Now(ctx)
		wait := nexusDiscoveryBudget
		needsTimer := false
		if !rotate {
			// Resume after the last dispatch so earlier retries cannot keep
			// taking slots ahead of later services. Preserve this cursor in
			// continue-as-new state as well.
			start := state.NextService
			for offset := range state.Services {
				i := (start + offset) % len(state.Services)
				entry := &state.Services[i]
				if entry.Result.Ready || entry.Result.Exhausted {
					continue
				}
				if !now.Before(entry.Deadline) {
					entry.Result.Exhausted = true
					if cancel := running[i]; cancel != nil {
						cancel()
					}
					continue
				}
				needsTimer = true
				wait = min(wait, entry.Deadline.Sub(now))
				if running[i] != nil {
					continue
				}
				if now.Before(entry.Next) {
					wait = min(wait, entry.Next.Sub(now))
					continue
				}
				if len(running) >= 4 {
					continue
				}
				jobCtx, cancel := workflow.WithCancel(ctx)
				running[i] = cancel
				state.NextService = (i + 1) % len(state.Services)
				index, generation, svc := i, state.Generation, entry.Service
				workflow.Go(jobCtx, func(jobCtx workflow.Context) {
					description, err := m.discoverService(jobCtx, svc.Endpoint, svc.Name)
					completed.SendAsync(discoveryCompletion{Index: index, Generation: generation, Description: description, Err: err})
				})
			}
		}
		selector := workflow.NewSelector(ctx)
		selector.AddReceive(ctx.Done(), func(workflow.ReceiveChannel, bool) {})
		selector.AddReceive(registrations, func(ch workflow.ReceiveChannel, _ bool) {
			var services []nexuslifecycle.Service
			ch.Receive(ctx, &services)
			register(services)
		})
		selector.AddReceive(flushes, func(ch workflow.ReceiveChannel, _ bool) { ch.Receive(ctx, nil); flush() })
		selector.AddReceive(completed, func(ch workflow.ReceiveChannel, _ bool) {
			var done discoveryCompletion
			ch.Receive(ctx, &done)
			running[done.Index]()
			delete(running, done.Index)
			if done.Generation != state.Generation || rotate {
				return
			}
			// If the initiating tenant cannot load or dispatch module activities,
			// fail discovery so another tenant's maintenance can restart it with
			// a fresh cache. These failures must not consume service retry budgets.
			if app, ok := errors.AsType[*temporal.ApplicationError](done.Err); ok && strings.HasPrefix(app.Type(), "DynamicActivity") {
				dispatchErr = done.Err
				return
			}
			entry := &state.Services[done.Index]
			if entry.Result.Exhausted {
				return
			}
			// The budget bounds retry work, not the freshness of a valid result.
			// Accept success at the deadline boundary unless already exhausted.
			if done.Err == nil {
				entry.Result = nexusdiscovery.LookupResult{Ready: true, Description: done.Description}
			} else {
				entry.Next = workflow.Now(ctx).Add(entry.Delay)
				entry.Delay = min(2*entry.Delay, 30*time.Second)
			}
		})
		timerCtx, cancelTimer := workflow.WithCancel(ctx)
		if needsTimer {
			selector.AddFuture(workflow.NewTimer(timerCtx, wait), func(workflow.Future) {})
		}
		selector.Select(ctx)
		cancelTimer()
		if dispatchErr != nil {
			return nil, dispatchErr
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
	}
}
