// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scripttest

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/sdk/client"

	"github.com/dsx-ai-factory/remediation-orchestrator/moduleloader"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptbundle"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptprepare"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalcodec"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporaltest"
	"github.com/dsx-ai-factory/remediation-orchestrator/testenv"
	"github.com/dsx-ai-factory/remediation-orchestrator/testenv/mcsenv"
	"github.com/dsx-ai-factory/remediation-orchestrator/testenv/postgres"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlarkstruct"
)

func (e *execution) environment(thread *starlark.Thread, _ *starlark.Builtin, args starlark.Tuple, kwargs []starlark.Tuple) (starlark.Value, error) {
	if err := checkRenderOperation(thread, "test.environment"); err != nil {
		return nil, err
	}
	if e.loading != 0 {
		return nil, errors.New("create test environments inside test functions, not during module loading")
	}
	var manifest string
	var scripts, templateConfig, forwardValues *starlark.Dict
	var mockDB, skipSleep bool
	var configValue, clusterValue, jiraValue starlark.Value
	var grpcFakes *starlark.Dict
	// None leaves an argument unset, so a helper can pass its own through.
	kwargs = slices.DeleteFunc(slices.Clone(kwargs), func(kwarg starlark.Tuple) bool { return kwarg[1] == starlark.None })
	if err := starlark.UnpackArgs("test.environment", args, kwargs, "manifest?", &manifest, "scripts?", &scripts, "config?", &configValue, "mock_db?", &mockDB, "mcs?", &clusterValue,
		"template_config?", &templateConfig, "forwards?", &forwardValues, "skip_sleep?", &skipSleep, "grpc_fakes?", &grpcFakes, "jira?", &jiraValue); err != nil {
		return nil, err
	}
	// A list of configs merges each over the ones before it.
	var configs []string
	switch value := configValue.(type) {
	case nil:
	case starlark.String:
		configs = []string{string(value)}
	case *starlark.List:
		for item := range value.Elements() {
			config, ok := starlark.AsString(item)
			if !ok {
				return nil, fmt.Errorf("config list items must be strings, got %s", item.Type())
			}
			configs = append(configs, config)
		}
	default:
		return nil, fmt.Errorf("config must be a string or a list of strings, got %s", configValue.Type())
	}
	var config string
	var overrides []string
	if len(configs) > 0 {
		config, overrides = configs[0], configs[1:]
	}
	var cluster *mcsCluster
	if clusterValue != nil {
		var ok bool
		if cluster, ok = clusterValue.(*mcsCluster); !ok {
			return nil, fmt.Errorf("mcs must come from test.mcs, got %s", clusterValue.Type())
		}
		if mockDB {
			return nil, errors.New("mcs needs PostgreSQL for the node registry; remove mock_db")
		}
		if cluster.env != nil {
			return nil, errors.New("this MCS cluster already serves an environment")
		}
	}
	forwards := map[string]string{}
	if forwardValues != nil {
		for _, item := range forwardValues.Items() {
			target, ok := starlark.AsString(item[0])
			if _, _, err := net.SplitHostPort(target); !ok || err != nil {
				return nil, fmt.Errorf("forwards keys must be host:port, got %s", item[0])
			}
			fake, ok := item[1].(*httpFake)
			if !ok {
				return nil, fmt.Errorf("forwards values must come from test.http_fake, got %s", item[1].Type())
			}
			forwards[target] = fake.server.Listener.Addr().String()
		}
	}
	var loadOptions []moduleloader.ModuleLoadOption
	if grpcFakes != nil {
		for _, item := range grpcFakes.Items() {
			module, ok := starlark.AsString(item[0])
			if !ok {
				return nil, fmt.Errorf("grpc_fakes keys must be module names, got %s", item[0].Type())
			}
			load, ok := e.GRPCFakes[module]
			if !ok {
				return nil, fmt.Errorf("grpc_fakes: this build cannot point module %q at a fake", module)
			}
			fake, ok := item[1].(*grpcFake)
			if !ok {
				return nil, fmt.Errorf("grpc_fakes values must come from test.grpc_fake, got %s", item[1].Type())
			}
			if fake.clientTLS == nil {
				return nil, fmt.Errorf("grpc_fakes: the fake for module %q needs tls=True", module)
			}
			loadOptions = append(loadOptions, load(fake.listener.Addr().String(), fake.clientTLS)...)
		}
	}
	simulators := map[string]testenv.Simulator{}
	if jiraValue != nil {
		var err error
		if simulators, err = environmentJira(jiraValue); err != nil {
			return nil, err
		}
	}
	if templateConfig != nil && manifest == "" {
		return nil, errors.New("template_config needs a manifest")
	}
	source := map[string]string{}
	if manifest != "" {
		settings := map[string][]byte{}
		if templateConfig != nil {
			for _, item := range templateConfig.Items() {
				template, templateOK := starlark.AsString(item[0])
				content, contentOK := starlark.AsString(item[1])
				if !templateOK || !contentOK {
					return nil, errors.New("template_config must map template names to source strings")
				}
				settings[template] = []byte(content)
			}
		}
		// Load what scripts prepare would deploy, including generated template scripts.
		prepared := filepath.Join(e.Directory, "prepared-bundles")
		if err := scriptprepare.Prepare(e.ctx, e.Root, prepared, []string{manifest}, settings); err != nil {
			return nil, fmt.Errorf("prepare manifest bundle: %w", err)
		}
		if err := scriptbundle.CheckRepository(prepared); err != nil {
			return nil, err
		}
		bundle, err := scriptbundle.LoadFromManifest(e.ctx, prepared, filepath.Join(prepared, filepath.FromSlash(manifest)))
		if err != nil {
			return nil, err
		}
		for _, script := range bundle.Scripts {
			source[script.Name] = script.Content
		}
	}
	if scripts != nil {
		// A test script replaces the manifest script with the same name.
		for _, item := range scripts.Items() {
			name, nameOK := starlark.AsString(item[0])
			content, contentOK := starlark.AsString(item[1])
			if !nameOK || !contentOK {
				return nil, errors.New("scripts must map names to source strings")
			}
			// A repository path loads a script that no manifest selects.
			if strings.HasSuffix(content, ".star") && !strings.Contains(content, "\n") {
				file, err := resolveFile(e.Root, content)
				if err != nil {
					return nil, err
				}
				data, err := os.ReadFile(file)
				if err != nil {
					return nil, err
				}
				content = string(data)
			}
			source[name] = content
		}
	}
	if len(source) == 0 {
		return nil, errors.New("test.environment requires scripts or a manifest")
	}
	var template string
	if !mockDB && e.PostgreSQLTemplates != "" {
		var err error
		if template, err = e.migratedTemplate(); err != nil {
			return nil, err
		}
	} else if !mockDB && e.PreparePostgreSQL != nil {
		if err := e.PreparePostgreSQL(e.ctx, e.Log); err != nil {
			return nil, err
		}
	}
	timeout := defaultTimeout
	if deadline, ok := e.ctx.Deadline(); ok {
		timeout = time.Until(deadline)
	}
	// The test API has no authentication and must not be exposed to the network.
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("listen for script-test HTTP API: %w", err)
	}
	callbacks := &activityCallbacks{e: e, fns: map[string]activityCallback{}}
	envConfig := testenv.Config{
		TestName: "script-test", Scripts: source, MockDB: mockDB, RawTOMLConfig: config, RawTOMLOverrides: overrides,
		TempDir: e.Directory, Timeout: timeout, HTTPListener: listener, SkipSleep: skipSleep,
		PostgreSQL: postgres.Config{BinariesPath: e.PostgreSQLBinaries, TemplatePath: template, TempDir: e.Directory}, ActivityHook: callbacks.hook,
		ShortRetries:      true,
		TemporalServer:    e.TemporalServer,
		FastScheduling:    true,
		ModuleLoadOptions: loadOptions,
		Simulators:        simulators,
	}
	if cluster != nil || len(forwards) > 0 {
		bridge := &mcsenv.Bridge{Forwards: forwards, Logger: e.logger}
		if cluster != nil {
			bridge.Handler = cluster
		}
		envConfig.Simulators["ssh"] = bridge
	}
	if cluster != nil {
		simulator := &mcsenv.Cluster{State: cluster.cluster, SyncInterval: cluster.syncInterval}
		envConfig.Simulators["mcs"] = simulator
		envConfig.SetupEnvBeforeWorkerStartHook = simulator.SeedRegistry
		envConfig.ActivityHook = mcsenv.SyncOnWait(callbacks.hook)
	}
	env, err := testenv.New(e.ctx, e.logger, envConfig)
	if env != nil {
		e.environments = append(e.environments, env)
	}
	if err != nil {
		// A cancelled context can reject New before it takes listener ownership.
		if closeErr := listener.Close(); closeErr != nil && !errors.Is(closeErr, net.ErrClosed) {
			err = errors.Join(err, closeErr)
		}
		return nil, err
	}
	if cluster != nil {
		cluster.env = env
		if err := cluster.sync(thread); err != nil {
			return nil, err
		}
	}
	members := starlark.StringDict{}
	members["call"] = starlark.NewBuiltin("env.call", func(thread *starlark.Thread, _ *starlark.Builtin, args starlark.Tuple, kwargs []starlark.Tuple) (starlark.Value, error) {
		var script, function string
		var arguments *starlark.Dict
		if err := starlark.UnpackArgs("env.call", args, kwargs, "script", &script, "function", &function, "args?", &arguments); err != nil {
			return nil, err
		}
		values := map[string]any{}
		if arguments != nil {
			for _, pair := range arguments.Items() {
				key, ok := starlark.AsString(pair[0])
				if !ok {
					return nil, errors.New("function argument names must be strings")
				}
				value, err := scriptrt.FromStarValue(pair[1])
				if err != nil {
					return nil, err
				}
				values[key] = value
			}
		}
		var result scriptrt.DurableValue
		var run client.WorkflowRun
		err := e.waiting(thread, "env.call", func() (err error) {
			result, run, err = testenv.ExecuteStarlarkFunctionDurable(env, script, function, values)
			return err
		})
		if err != nil {
			return nil, err
		}
		value, err := scriptrt.MakeStarValue("", result.Value).ToStarValue(env.Runtime, "result")
		if err != nil {
			return nil, err
		}
		return &starlarkstruct.Module{Name: "call_result", Members: starlark.StringDict{
			"value": value, "workflow_id": starlark.String(run.GetID()), "run_id": starlark.String(run.GetRunID()),
			"replay": replayBuiltin(env, run),
		}}, nil
	})
	members["start"] = starlark.NewBuiltin("env.start", func(thread *starlark.Thread, _ *starlark.Builtin, args starlark.Tuple, kwargs []starlark.Tuple) (starlark.Value, error) {
		if err := checkRenderOperation(thread, "env.start"); err != nil {
			return nil, err
		}
		var script, function, actor string
		var arguments *starlark.Dict
		if err := starlark.UnpackArgs("env.start", args, kwargs, "script", &script, "workflow", &function, "args?", &arguments, "actor?", &actor); err != nil {
			return nil, err
		}
		var values any
		if arguments != nil {
			var err error
			if values, err = scriptrt.FromStarValue(arguments); err != nil {
				return nil, err
			}
		}
		header := http.Header{}
		if actor != "" {
			header.Set(testenv.TestActorHeader, actor)
		}
		run, err := env.StartWorkflow(script, function, values, header)
		if err != nil {
			return nil, fmt.Errorf("start %s %s: %w", script, function, err)
		}
		return e.workflowRun(env, run.GetID())
	})
	members["workflow"] = starlark.NewBuiltin("env.workflow", func(_ *starlark.Thread, _ *starlark.Builtin, args starlark.Tuple, kwargs []starlark.Tuple) (starlark.Value, error) {
		var workflowID string
		if err := starlark.UnpackArgs("env.workflow", args, kwargs, "workflow_id", &workflowID); err != nil {
			return nil, err
		}
		return e.workflowRun(env, workflowID)
	})
	members["trigger_schedule"] = starlark.NewBuiltin("env.trigger_schedule", func(thread *starlark.Thread, _ *starlark.Builtin, args starlark.Tuple, kwargs []starlark.Tuple) (starlark.Value, error) {
		var scheduleID string
		if err := starlark.UnpackArgs("env.trigger_schedule", args, kwargs, "schedule_id", &scheduleID); err != nil {
			return nil, err
		}
		if err := e.syncSchedules(thread, env); err != nil {
			return nil, err
		}
		var run client.WorkflowRun
		// The trigger waits for a run to start, which a running one may delay
		// until its env.on_activity callbacks run.
		if err := e.waiting(thread, "env.trigger_schedule", func() (err error) {
			run, err = temporaltest.TriggerScheduledWorkflow(env.Context(), env.TemporalService.GetClient(), scheduleID, client.ScheduleTriggerOptions{})
			return err
		}); err != nil {
			return nil, err
		}
		return e.workflowRun(env, run.GetID())
	})
	members["schedules"] = starlark.NewBuiltin("env.schedules", func(thread *starlark.Thread, _ *starlark.Builtin, args starlark.Tuple, kwargs []starlark.Tuple) (starlark.Value, error) {
		if err := starlark.UnpackArgs("env.schedules", args, kwargs); err != nil {
			return nil, err
		}
		if err := e.syncSchedules(thread, env); err != nil {
			return nil, err
		}
		return schedules(env)
	})
	members["on_activity"] = starlark.NewBuiltin("env.on_activity", callbacks.register)
	members["calls"] = starlark.NewBuiltin("env.calls", func(_ *starlark.Thread, _ *starlark.Builtin, args starlark.Tuple, kwargs []starlark.Tuple) (starlark.Value, error) {
		var name string
		if err := starlark.UnpackArgs("env.calls", args, kwargs, "name?", &name); err != nil {
			return nil, err
		}
		var calls []starlark.Value
		for _, call := range env.Calls() {
			if name != "" && call.Name != name {
				continue
			}
			// Lists and dicts are converted one value at a time: converting the
			// []any or map[string]any holding them gives every module type the
			// name "any".
			var convert func(field string, value any) (starlark.Value, error)
			convert = func(field string, value any) (starlark.Value, error) {
				switch value := value.(type) {
				case []any:
					items := make([]starlark.Value, len(value))
					for i, item := range value {
						var err error
						if items[i], err = convert(field, item); err != nil {
							return nil, err
						}
					}
					return starlark.NewList(items), nil
				case map[string]any:
					dict := starlark.NewDict(len(value))
					for _, key := range slices.Sorted(maps.Keys(value)) {
						item, err := convert(field, value[key])
						if err != nil {
							return nil, err
						}
						if err := dict.SetKey(starlark.String(key), item); err != nil {
							return nil, err
						}
					}
					return dict, nil
				}
				converted, err := scriptrt.MakeStarValue("", value).ToStarValue(env.Runtime, field)
				if err != nil {
					return nil, fmt.Errorf("convert %s of %s: %w", field, call.Name, err)
				}
				return plainStructs(converted)
			}
			args, err := convert("args", call.Args)
			if err != nil {
				return nil, err
			}
			kwargs, err := convert("kwargs", call.Kwargs)
			if err != nil {
				return nil, err
			}
			callTime, err := convert("time", call.Time)
			if err != nil {
				return nil, err
			}
			calls = append(calls, starlarkstruct.FromStringDict(starlarkstruct.Default, starlark.StringDict{
				"name": starlark.String(call.Name), "args": args, "kwargs": kwargs,
				"workflow_id": starlark.String(call.WorkflowID), "time": callTime,
			}))
		}
		return starlark.NewList(calls), nil
	})
	members["close"] = starlark.NewBuiltin("env.close", func(thread *starlark.Thread, _ *starlark.Builtin, args starlark.Tuple, kwargs []starlark.Tuple) (starlark.Value, error) {
		if err := checkRenderOperation(thread, "env.close"); err != nil {
			return nil, err
		}
		if err := starlark.UnpackArgs("env.close", args, kwargs); err != nil {
			return nil, err
		}
		return starlark.None, env.Close()
	})
	members["sql"] = &starlarkstruct.Module{Name: "sql", Members: starlark.StringDict{
		"query":   sqlBuiltin(env, true),
		"execute": sqlBuiltin(env, false),
	}}
	return &starlarkstruct.Module{Name: "environment", Members: members}, nil
}

// workflowRun wraps an execution's latest run. Script workflows return only
// an error, so wait returns None or raises the failure.
func (e *execution) workflowRun(env *testenv.Environment, workflowID string) (starlark.Value, error) {
	temporal := env.TemporalService.GetClient()
	description, err := temporal.DescribeWorkflowExecution(env.Context(), workflowID, "")
	if err != nil {
		return nil, fmt.Errorf("describe workflow %s: %w", workflowID, err)
	}
	runID := description.GetWorkflowExecutionInfo().GetExecution().GetRunId()
	run := temporal.GetWorkflow(env.Context(), workflowID, runID)
	return &starlarkstruct.Module{Name: "workflow_run", Members: starlark.StringDict{
		"workflow_id": starlark.String(workflowID), "run_id": starlark.String(runID),
		"wait": starlark.NewBuiltin("workflow_run.wait", func(thread *starlark.Thread, _ *starlark.Builtin, args starlark.Tuple, kwargs []starlark.Tuple) (starlark.Value, error) {
			if err := starlark.UnpackArgs("workflow_run.wait", args, kwargs); err != nil {
				return nil, err
			}
			return starlark.None, e.waiting(thread, "workflow_run.wait", func() error { return run.Get(env.Context(), nil) })
		}),
	}}, nil
}

// syncSchedules runs the module schedule reconciler, which creates script
// schedules; its first run was before the environment added the scripts.
func (e *execution) syncSchedules(thread *starlark.Thread, env *testenv.Environment) error {
	return e.waiting(thread, "synchronize workflow schedules", func() error {
		sync, err := temporaltest.TriggerScheduledWorkflow(env.Context(), env.TemporalService.GetClient(), moduleloader.SyncModuleSchedulesScheduleID, client.ScheduleTriggerOptions{})
		if err != nil {
			return err
		}
		var synced moduleloader.SyncModuleSchedulesResults
		if err = sync.Get(env.Context(), &synced); err != nil {
			return fmt.Errorf("sync schedules: %w", err)
		}
		if len(synced.Errors) > 0 {
			return fmt.Errorf("sync schedules: %s", strings.Join(synced.Errors, "; "))
		}
		return nil
	})
}

// schedules describes the Temporal schedule of every schedule the scripts
// declare. The IDs come from the store because listing schedules reads
// Temporal's eventually consistent visibility store.
func schedules(env *testenv.Environment) (starlark.Value, error) {
	entrypoints, err := env.Store.GetLatestEntrypoints(env.Context(), scriptrt.EntrypointTypeSchedule)
	if err != nil {
		return nil, fmt.Errorf("list schedules: %w", err)
	}
	slices.SortFunc(entrypoints, func(a, b *scriptrt.Entrypoint) int {
		return cmp.Or(strings.Compare(a.ScriptName(), b.ScriptName()), strings.Compare(a.Name(), b.Name()))
	})
	var schedules []starlark.Value
	for _, entrypoint := range entrypoints {
		id := fmt.Sprintf("%s_%s-%s", scriptrt.EntrypointTypeSchedule, strings.TrimSuffix(entrypoint.ScriptName(), ".star"), entrypoint.Name())
		description, err := env.TemporalService.GetClient().ScheduleClient().GetHandle(env.Context(), id).Describe(env.Context())
		if err != nil {
			return nil, fmt.Errorf("describe schedule %s: %w", id, err)
		}
		action, ok := description.Schedule.Action.(*client.ScheduleWorkflowAction)
		if !ok || len(action.Args) != 1 {
			return nil, fmt.Errorf("schedule %s does not start a script workflow", id)
		}
		payload, ok := action.Args[0].(*commonpb.Payload)
		if !ok {
			return nil, fmt.Errorf("schedule %s has argument %T", id, action.Args[0])
		}
		var scriptArgs core.ScriptWorkflowArgs
		if err = temporalcodec.FromPayload(payload, &scriptArgs); err != nil {
			return nil, fmt.Errorf("decode schedule %s arguments: %w", id, err)
		}
		positional, keyword, err := scriptArgs.FunctionArgs.ToStarlarkTuple(env.Runtime)
		if err != nil {
			return nil, fmt.Errorf("convert schedule %s arguments: %w", id, err)
		}
		workflowArgs := starlark.NewDict(len(positional) + len(keyword))
		for _, argType := range scriptArgs.FunctionArgs.Types.GetPositionalArgs() {
			if _, ok := scriptArgs.FunctionArgs.Positional[argType.Name]; !ok {
				continue
			}
			if err = workflowArgs.SetKey(starlark.String(argType.Name), positional[0]); err != nil {
				return nil, err
			}
			positional = positional[1:]
		}
		for _, kwarg := range keyword {
			if err = workflowArgs.SetKey(kwarg[0], kwarg[1]); err != nil {
				return nil, err
			}
		}
		// Temporal returns cron expressions as calendars, so the declared ones
		// are read from the store.
		declared, err := scriptrt.GetEntrypointOpt[[]string](entrypoint, "crons")
		if err != nil {
			return nil, fmt.Errorf("schedule %s crons: %w", id, err)
		}
		crons := make([]starlark.Value, len(*declared))
		for i, cron := range *declared {
			crons[i] = starlark.String(cron)
		}
		schedules = append(schedules, starlarkstruct.FromStringDict(starlarkstruct.Default, starlark.StringDict{
			"id": starlark.String(id), "script": starlark.String(scriptArgs.ScriptName),
			"workflow": starlark.String(scriptArgs.FunctionName), "cron": starlark.NewList(crons),
			"args": workflowArgs, "skip_indexing": starlark.Bool(scriptArgs.SkipIndexing),
		}))
	}
	return starlark.NewList(schedules), nil
}

func replayBuiltin(env *testenv.Environment, run client.WorkflowRun) *starlark.Builtin {
	return starlark.NewBuiltin("call_result.replay", func(_ *starlark.Thread, _ *starlark.Builtin, args starlark.Tuple, kwargs []starlark.Tuple) (starlark.Value, error) {
		if err := starlark.UnpackArgs("call_result.replay", args, kwargs); err != nil {
			return nil, err
		}
		return starlark.None, env.ReplayExecuteFunctionWorkflow(run)
	})
}

func sqlBuiltin(env *testenv.Environment, query bool) *starlark.Builtin {
	name := "sql.execute"
	if query {
		name = "sql.query"
	}
	return starlark.NewBuiltin(name, func(_ *starlark.Thread, _ *starlark.Builtin, args starlark.Tuple, kwargs []starlark.Tuple) (starlark.Value, error) {
		var statement string
		var values *starlark.Dict
		if err := starlark.UnpackArgs(name, args, kwargs, "statement", &statement, "args?", &values); err != nil {
			return nil, err
		}
		if env.Pool == nil {
			return nil, errors.New("SQL requires a PostgreSQL-backed environment")
		}
		params := pgx.NamedArgs{}
		if values != nil {
			for _, pair := range values.Items() {
				key, ok := starlark.AsString(pair[0])
				if !ok {
					return nil, errors.New("SQL argument names must be strings")
				}
				converted, err := scriptrt.FromStarValue(pair[1])
				if err != nil {
					return nil, err
				}
				params[key] = converted
			}
		}
		if !query {
			tag, err := env.Pool.Exec(env.Context(), statement, params)
			if err != nil {
				return nil, fmt.Errorf("execute statement: %w", err)
			}
			return starlark.MakeInt64(tag.RowsAffected()), nil
		}
		rows, err := env.Pool.Query(env.Context(), statement, params)
		if err != nil {
			return nil, fmt.Errorf("run query: %w", err)
		}
		// Build each dict from FieldDescriptions so its keys keep the query's column order.
		result, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (starlark.Value, error) {
			data, valuesErr := row.Values()
			if valuesErr != nil {
				return nil, valuesErr
			}
			dict := starlark.NewDict(len(data))
			for i, value := range data {
				converted, convertErr := scriptrt.MakeStarValue("", normalizeSQLValue(value)).ToStarValue(env.Runtime, "column")
				if convertErr != nil {
					return nil, convertErr
				}
				if setErr := dict.SetKey(starlark.String(row.FieldDescriptions()[i].Name), converted); setErr != nil {
					return nil, setErr
				}
			}
			return dict, nil
		})
		if err != nil {
			return nil, fmt.Errorf("read query results: %w", err)
		}
		return starlark.NewList(result), nil
	})
}

func normalizeSQLValue(value any) any {
	switch value := value.(type) {
	case [16]byte:
		return uuid.UUID(value).String()
	case []any:
		values := make([]any, len(value))
		for i, element := range value {
			values[i] = normalizeSQLValue(element)
		}
		return values
	default:
		return value
	}
}

// plainStructs copies Go-backed structs into plain structs, which print their
// fields, so a failed assert on a recorded argument shows them.
func plainStructs(value starlark.Value) (starlark.Value, error) {
	switch value := value.(type) {
	case *starlark.List:
		for i := range value.Len() {
			item, err := plainStructs(value.Index(i))
			if err != nil {
				return nil, err
			}
			if err := value.SetIndex(i, item); err != nil {
				return nil, err
			}
		}
		return value, nil
	case *starlark.Dict:
		for _, item := range value.Items() {
			copied, err := plainStructs(item[1])
			if err != nil {
				return nil, err
			}
			if err := value.SetKey(item[0], copied); err != nil {
				return nil, err
			}
		}
		return value, nil
	}
	fields, ok := scriptrt.StructFields(value)
	if !ok {
		return value, nil
	}
	for name, field := range fields {
		copied, err := plainStructs(field)
		if err != nil {
			return nil, err
		}
		fields[name] = copied
	}
	return starlarkstruct.FromStringDict(starlark.String(value.Type()), fields), nil
}
