// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package patterns

import (
	"iter"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

// Releasable is an optional interface for event sources that hold a resource
// (like a semaphore token) that should be returned after use. Pool calls
// Release automatically when an item's work completes.
type Releasable interface {
	Release(ctx workflow.Context)
}

type poolResult struct {
	value any
	err   error
}

// PoolIter maps an iterator of items through a concurrency gate, yielding
// results in completion order. Items that implement EventSourceProvider are
// waited on; all other values pass through immediately. Errors from the
// input iterator are forwarded to the output.
//
// When gate is non-nil, pool waits on the gate before pulling each item.
// If the gate implements Releasable, Release is called when each item completes.
// When gate is nil, all items launch immediately (unbounded).
//
// precursor is forwarded to inner Wait calls so metadata propagates through to
// handler scenarios. Inside a handler, pass the one that the handler got. Everywhere else pass nil.
func PoolIter(ctx workflow.Context, scenario string, items iter.Seq2[any, error], gate EventSourceProvider, precursor *Precursor) iter.Seq2[any, error] {
	release := func(ctx workflow.Context) {}
	if gate != nil {
		if r, ok := gate.(Releasable); ok {
			release = func(ctx workflow.Context) { r.Release(ctx) }
		}
	}

	return func(yield func(any, error) bool) {
		results := workflow.NewBufferedChannel(ctx, 100)
		inflight := 0
		exhausted := false

		next, stop := iter.Pull2(items)
		defer stop()

		// All sends into `results` run in a coroutine so fillSlots never blocks
		// when the buffer fills. Without this, an unbounded pool with many
		// pass-through items deadlocks: fillSlots blocks on a full buffer
		// before the main loop can drain.
		fillSlots := func() {
			for !exhausted {
				if gate != nil {
					if _, err := Wait(ctx, scenario+" (acquire)", gate).Value(ctx, precursor); err != nil {
						exhausted = true
						break
					}
				}

				item, itemErr, ok := next()
				if !ok {
					exhausted = true
					release(ctx)
					break
				}

				if source, isSource := item.(EventSourceProvider); isSource {
					workflow.Go(ctx, func(gctx workflow.Context) {
						val, err := Wait(gctx, scenario, source).Value(gctx, precursor)
						release(gctx)
						results.(workflow.SendChannel).Send(gctx, poolResult{value: val, err: err})
					})
				} else {
					release(ctx)
					workflow.Go(ctx, func(gctx workflow.Context) {
						results.(workflow.SendChannel).Send(gctx, poolResult{value: item, err: itemErr})
					})
				}
				inflight++
			}
		}

		fillSlots()

		for inflight > 0 {
			var r poolResult
			results.Receive(ctx, &r)
			inflight--

			if !yield(r.value, r.err) {
				// Drain remaining in-flight results so buffered sends complete
				// and their coroutines exit. Receive returns immediately once
				// ctx is cancelled -- the protected Send in each coroutine
				// handles the cancellation case.
				for inflight > 0 {
					var discard poolResult
					if !results.Receive(ctx, &discard) {
						break
					}
					inflight--
				}
				return
			}

			fillSlots()
		}
	}
}

// poolItems calls fn with each of the script's items. Errors from fn are carried in the
// error channel.
func poolItems(ctx workflow.Context, items starlark.Iterable, fn scriptrt.Function) iter.Seq2[any, error] {
	return func(yield func(any, error) bool) {
		it := items.Iterate()
		defer it.Done()
		var item starlark.Value
		for it.Next(&item) {
			if !yield(callFunction(ctx, fn, item)) {
				return
			}
		}
	}
}

func (m *Module) poolAttrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"pool": scriptrt.MakeStarFn(
			"Map an iterable through a function with bounded concurrency. Returns an iterable that yields results in completion order.",
			[]scriptrt.Param{
				{Name: "scenario", Doc: "A title for the pool scenario, used for identification in logs."},
				{Name: "items", Doc: "An iterable of items to process."},
				{Name: "fn", Doc: "A callable that takes an item and returns an EventSourceProvider (or any value for pass-through)."},
				{Name: "concurrency", Doc: "Max concurrent operations. 0 or omitted = unbounded.", Optional: true, Default: 0},
			},
			[]scriptrt.Return{
				{Name: "pool", Doc: "An iterable that yields results in completion order."},
			},
			func(ctx workflow.Context, scenario string, items starlark.Iterable, fn scriptrt.Function, concurrency int) (*scriptrt.ListIterator[any], error) {
				var gate EventSourceProvider
				if concurrency > 0 {
					gate = NewSemaphore(ctx, concurrency)
				}
				return scriptrt.NewListIterator(func(yield func(any) bool) {
					pctx, cancel := workflow.WithCancel(ctx)
					// Only for a panic, which the workflow survives. Temporal ends the goroutine without
					// one when it drops the run from memory. A cancel would panic then, and the workflow
					// would go on instead of ending.
					defer func() {
						if p := recover(); p != nil {
							cancel()
							panic(p)
						}
					}()
					for value, err := range PoolIter(pctx, scenario, poolItems(ctx, items, fn), gate, precursorOf(ctx)) {
						if err != nil {
							value = err.Error()
						}
						if !yield(value) {
							// Cancel before PoolIter waits for the items in flight.
							cancel()
							return
						}
					}
					cancel()
				}), nil
			}),
	}
}
