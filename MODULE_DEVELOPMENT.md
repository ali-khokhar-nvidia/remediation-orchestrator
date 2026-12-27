<a id="developing-and-testing-a-new-maestro-module"></a>

# Developing a New Remediation Orchestrator Module

This document provides a step-by-step guide for developing a new module within the Remediation Orchestrator framework. This guide assumes you are familiar with Go, Temporal, and the Starlark syntax.

## Prerequisites

- This repository checked out and a basic familiarity with bazel
- Basic understanding of Temporal Workflows and Activities
- Basic understanding of the Starlark syntax

## Step 1: Define the Module Structure

Create a new directory for your module within the `modules` directory. For example, if your module is named `example`, create a directory named `example`. Inside this directory, create a file named `example.go`.

## Step 2: Define the Module Configuration

Define a configuration struct for your module. This struct will hold the configuration parameters required by your module.

```go
package example

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"

	"go.temporal.io/sdk/workflow"
)

type ModuleConfig struct {
	URL   string
	Token string
}

func (ec ModuleConfig) Validate() error {
	if ec.Token == "" {
		return errors.New("example config must have token")
	}
	return nil
}
```

## Step 3: Define Activities

Define the Activities that your module will expose. Activities are functions that perform the core logic of your module.

```go
type exampleActivities struct {
	url   string
	token string
}

type (
	exampleActivityArgs struct {
		Param string
	}
	exampleActivityResult struct {
		CompletedAt time.Time
		LogFileID   string
	}
)

func (ea *exampleActivities) exampleActivity(ctx context.Context, args exampleActivityArgs) (*exampleActivityResult, error) {
	time.Sleep(time.Second * 12)
	if param != "success" {
		return nil, errors.New("activity failed")
	}

	return &exampleActivityResult{
		CompletedAt: time.Now(),
		LogFileID:   "/blob/example-123",
	}, nil
}
```

## Step 4: Expose Module

Define the module itself, which Step 6 registers with Remediation Orchestrator.

```go
type Module struct {
	exampleActivityFn temporalutil.ExecuteActivityFunc[exampleActivityArgs, exampleActivityResult]
}

func NewModule(mc *ModuleConfig, w worker.Worker) (*Module, error) {
	ea := &exampleActivities{
		url:   ec.URL,
		token: ec.Token,
	}

	m := &Module{}

	m.exampleActivityFn = temporalutil.RegisterActivity(w, "example", "example_activity", ea.exampleActivity, temporalutil.DefaultFastTimeout)

	return m, nil
}
```

Note the use of `temporalutil.RegisterActivity`, which registers the activity to Temporal and returns a callback function which makes it easy to execute temporal activities.

## Step 5: Implement `scriptrt.Module`

Give the module a `Doc()` method and a `Bindings()` method that returns its functions. A runtime calls `Bindings()` when it loads the module, not for each script, and all its scripts use the same functions. A process can build several runtimes, such as one for each tenant. Each function lists what it needs, such as `workflow.Context`, and `scriptrt.MakeStarFn` describes what it can list. Starlark's values, such as `starvalue.String`, come from [sdk/starvalue](./sdk/starvalue/starvalue.go), because Bazel does not let a module import the `starlark` package. A module does not keep anything that belongs to one script or one run. Return it to the script instead. The script can pass it to the next call, or keep it with `globals`.

See [example/module.go](./modules/example/module.go) for an example module.

## Step 6: Register your module

In an `init.go` in your module's package, call `modules.RegisterConstruct` with the module's name and a constructor that builds it from its config, the module loader, the shared infrastructure and the worker:

```go
func init() {
	modules.RegisterConstruct("example", func(cfg *ModuleConfig, l *modules.Loader, infra modules.Infra, w worker.Worker) (scriptrt.Module, error) {
		return NewModule(cfg, w)
	})
}
```

A binary builds a registered module only when the module's package is linked into it. The public binary links [modules/all](./modules/all/modules_generated.go), the generated list of the public modules that register themselves.

The constructor loads the modules it depends on with `modules.LoadDependency`, as [ssh/init.go](./modules/ssh/init.go) does. A module that loads without a TOML table implements `AutoLoad() bool` on its config, as [metrics](./modules/metrics/config.go) does. A module that needs `Infra.Core`, which only the single-tenant loader sets, implements `SingleTenantOnly() bool`, and tenant runtimes skip it. A builtin, whose functions scripts call by bare name, implements `Builtin() bool` and is built into the process-wide runtime that compiles scripts before any tenant loads. Any other module that runtime needs implements `ProcessRuntime() bool`, as [metrics](./modules/metrics/config.go) does.

A module that a deployment configures once per table, under table names the operator picks, registers a family instead. `modules.RegisterFamily("objectstore_", construct)` builds one module for each `[modules.objectstore_*]` table, named after the table, and `construct` takes that name after the config. A table with an exact registration is never a family member, so a module can also register its plain table through `RegisterConstruct`. Tenant create rejects a member table until the family opts in, so a family that runs per tenant calls `modules.OnboardFamily("objectstore_")` right after `RegisterFamily`, and a single-tenant family does not.

Keep the constructor free of I/O and goroutines. The loader builds a tenant's modules many times in one process, for example on every dynamic workflow run, and a lint check fails the build when a registered constructor starts a goroutine or calls an external service.
