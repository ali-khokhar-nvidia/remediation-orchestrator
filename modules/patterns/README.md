# Patterns Module

Event-driven concurrency primitives for Starlark workflows. Each pattern has both a Go API and a Starlark binding.

## select

Wait for the first of N event sources to fire. Each case maps an event source to a handler.

```python
result = patterns.select("wait for status change", {
    wi.case_jql('status = "CLOSED"'): lambda p: "closed",
    wi.case_jql('status = "OPEN"'):   lambda p: "opened",
    patterns.timeout("24h"):          lambda p: "timed_out",
})
```

Any value that implements `EventSourceProvider` can be a case key. Non-event-source keys become defaults (selected immediately if no event source fires first).

If the winning event source implements `EventSourceResultProvider`, `p.value` is the result of `Result()` instead of the raw event source object.

## wait

Sugar over select for a single event source with optional timeout.

```python
result = patterns.wait("wait for approval", event_source)
result = patterns.wait("wait for approval", event_source, timeout="30m")
```

Returns the resolved value on success, `None` on timeout.

## timeout

Event source that fires after a duration.

```python
timer = patterns.timeout("30s")
```

Durations use Go's `time.ParseDuration` format: `"100ms"`, `"5s"`, `"30m"`, `"24h"`.

## spawn

Launch a function asynchronously in a Temporal coroutine. Returns an event source that fires when the function completes.

```python
future = patterns.spawn(lambda p: wi.read(fields=["summary"]))
result = patterns.wait("read issue", future)
```

Each spawn gets a cloned Starlark thread with its own `workflow.Context`, so activities use the coroutine's cancellable context. When a competing case wins in select/wait, the coroutine is cancelled.

Works with named functions:

```python
def fetch_details(p):
    revs = wi.read(fields=["summary", "status", "comment"])
    return struct(key=wi.key, revisions=revs)

result = patterns.wait("fetch", patterns.spawn(fetch_details))
```

Closures capture variables from the parent scope:

```python
shared = []
def worker(p):
    shared.append("from_child")
    return "done"

patterns.wait("work", patterns.spawn(worker))
# shared == ["from_child"]
```

## semaphore

Bounded concurrency token. Acquire by using the semaphore as an event source in wait or select. Release explicitly with `release()`.

```python
sem = patterns.semaphore(8)

# Acquire a token (blocks until available)
patterns.wait("acquire slot", sem)

# Do work that holds the token
step_one()
step_two()

# Return the token
sem.release()
```

Semaphore + spawn for manual bounded concurrency:

```python
sem = patterns.semaphore(8)
futures = []
for wi in conn.workitems(jql):
    futures.append(patterns.spawn(lambda p, w=wi: _read_with_sem(sem, w)))

def _read_with_sem(sem, wi):
    patterns.wait("acquire", sem)
    revs = wi.read(fields=["summary", "status"])
    sem.release()
    return struct(key=wi.key, revisions=revs)

for f in futures:
    result = patterns.wait("collect", f)
```

## pool

Map an iterable through a function with bounded concurrency. Returns an iterable that yields results in completion order.

```python
for result in patterns.pool("read issues", workitems, lambda wi: patterns.spawn(
    lambda p, w=wi: w.read(fields=["summary"]),
), concurrency=8):
    print(jira.field_value(result, "summary"))
```

Parameters:
- `scenario` -- string, for logging
- `items` -- any iterable (list, iterator, generator)
- `fn` -- callable, takes an item and returns an `EventSourceProvider` or any value
- `concurrency` -- optional int, max concurrent operations (0 = unbounded)

### fn return type

If `fn` returns an `EventSourceProvider` (spawn, child workflow handle, etc.), pool waits for it to fire and yields the resolved value. If `fn` returns anything else (including `None`), pool yields it immediately as a pass-through.

```python
# Event source: pool waits for each spawn to complete
patterns.pool("async work", items, lambda x: patterns.spawn(lambda p: process(x)), concurrency=4)

# Pass-through: fn returns a value directly, no async
patterns.pool("transform", items, lambda x: x * 2, concurrency=4)
```

### Completion order

Results yield in completion order (first finished = first yielded), not input order.

### Break early

Breaking from the pool iterator cancels in-flight work via context cancellation. Blocking operations (sleep, activity calls) in cancelled spawns return immediately.

```python
for result in patterns.pool("find match", candidates, lambda c: patterns.spawn(
    lambda p, x=c: check(x),
), concurrency=4):
    if is_match(result):
        break  # in-flight spawns are cancelled, workflow exits cleanly
```

### Works with child workflows

```python
for result in patterns.pool("update nodes", nodes, lambda node: childworkflow.run_workflow(
    "child.star", "update", {"node": node},
), concurrency=50):
    if result.status != "passed":
        print("failed: %s" % result.err)
```

### Unbounded concurrency

Omit the `concurrency` parameter to launch all items immediately:

```python
all_results = list(patterns.pool("read all", workitems, lambda wi: patterns.spawn(
    lambda p, w=wi: w.read(fields=["summary"]),
)))
```

## Go API

All patterns have a Go-level API that the Starlark bindings wrap.

```go
// Select
patterns.Select(ctx, conditionals, &patterns.Options{Scenario: "my select"})

// Wait
patterns.Wait(ctx, "my wait", eventSource, 30*time.Minute)

// Timeout
patterns.Timeout(5 * time.Minute)

// Spawn
patterns.Spawn("my-id", func(gctx workflow.Context) (any, error) {
    return doWork(gctx)
})

// Semaphore
sem := patterns.NewSemaphore(ctx, 8)

// Pool -- items and results both use iter.Seq2[any, error]
items := func(yield func(any, error) bool) {
    for _, node := range nodes {
        source, err := createWorkForNode(node)
        if !yield(source, err) { return }
    }
}
for val, err := range patterns.PoolIter(ctx, "update", items, sem, nil) {
    if err != nil { /* handle */ }
    // process val
}
```

`PoolIter` accepts any `EventSourceProvider` as a gate (not just semaphore). Pass `nil` for unbounded concurrency. Errors from the input iterator are forwarded to the output. The final `precursor` argument is forwarded to inner `Wait` calls so metadata propagates through handler scenarios. Inside a handler, pass the `Precursor` that the handler got. Everywhere else pass `nil`.
