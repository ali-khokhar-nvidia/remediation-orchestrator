// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nexus

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	nexusrpc "github.com/nexus-rpc/sdk-go/nexus"
	"github.com/stretchr/testify/mock"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/nexusdiscovery"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/nexuslifecycle"
)

func discoveryEnvironment(t *testing.T) *testsuite.TestWorkflowEnvironment {
	t.Helper()
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.RegisterActivityWithOptions(checkEndpoint, activity.RegisterOptions{Name: "nexus/check_endpoint"})
	env.OnActivity("nexus/check_endpoint", mock.Anything, mock.Anything).Return(&checkEndpointResult{}, nil)
	return env
}

func mockDiscovery(env *testsuite.TestWorkflowEnvironment, service, method string, delay time.Duration) {
	description := nexusdiscovery.Description{ProtocolVersion: 1, Service: service, Methods: []string{method}}
	env.OnNexusOperation(service, nexusrpc.NewOperationReference[nexusrpc.NoValue, nexusdiscovery.Description](nexusdiscovery.Operation), mock.Anything, workflow.NexusOperationOptions{CancellationType: workflow.NexusOperationCancellationTypeWaitCompleted, ScheduleToCloseTimeout: 10 * time.Second, ScheduleToStartTimeout: 10 * time.Second}).Return(&nexusrpc.HandlerStartOperationResultSync[nexusdiscovery.Description]{Value: description}, nil).After(delay).Once()
}

func readDiscovery(t *testing.T, env *testsuite.TestWorkflowEnvironment, in discoveryQuery) discoveryReply {
	t.Helper()
	value, err := env.QueryWorkflow(discoveryQueryName, in)
	if err != nil {
		t.Fatal(err)
	}
	var result discoveryReply
	if err = value.Get(&result); err != nil {
		t.Fatal(err)
	}
	return result
}

func TestDiscoverySharesRegistrationsAndFlushes(t *testing.T) {
	env := discoveryEnvironment(t)
	services := []nexuslifecycle.Service{{Endpoint: "satellite", Name: "inventory"}, {Endpoint: "satellite", Name: "hardware"}}
	for _, svc := range services {
		mockDiscovery(env, svc.Name, "old", 0)
		mockDiscovery(env, svc.Name, "new", 0)
		mockDiscovery(env, svc.Name, "newest", 0)
	}
	env.RegisterDelayedCallback(func() {
		env.SignalWorkflow(discoveryRegister, services)
		env.SignalWorkflow(discoveryRegister, services[1:])
	}, 0)
	env.RegisterDelayedCallback(func() {
		for _, svc := range services {
			if out := readDiscovery(t, env, discoveryQuery{Service: svc}); !out.Result.Ready || out.Result.Description.Methods[0] != "old" {
				t.Fatalf("initial discovery=%+v", out)
			}
		}
		env.SignalWorkflow(discoveryFlush, struct{}{})
	}, time.Second)
	env.RegisterDelayedCallback(func() {
		for _, svc := range services {
			if out := readDiscovery(t, env, discoveryQuery{Service: svc}); !out.Result.Ready || out.Result.Description.Methods[0] != "new" {
				t.Fatalf("refreshed discovery=%+v", out)
			}
		}
		env.SignalWorkflow(discoveryFlush, struct{}{})
	}, 2*time.Second)
	env.RegisterDelayedCallback(func() {
		for _, svc := range services {
			if out := readDiscovery(t, env, discoveryQuery{Service: svc}); !out.Result.Ready || out.Result.Description.Methods[0] != "newest" {
				t.Fatalf("second flush did not rediscover: %+v", out)
			}
		}
		env.CancelWorkflow()
	}, 3*time.Second)
	env.ExecuteWorkflow(testModule.discoveryWorkflow, discoveryState{})
	if err := env.GetWorkflowError(); !temporal.IsCanceledError(err) {
		t.Fatalf("workflow error=%v", err)
	}
	env.AssertExpectations(t)
}

func TestDiscoveryFlushFencesAnInFlightAttempt(t *testing.T) {
	env := discoveryEnvironment(t)
	var attempts atomic.Int32
	env.SetOnActivityStartedListener(func(*activity.Info, context.Context, converter.EncodedValues) { attempts.Add(1) })
	svc := nexuslifecycle.Service{Endpoint: "satellite", Name: "inventory"}
	mockDiscovery(env, svc.Name, "old", 3*time.Second)
	mockDiscovery(env, svc.Name, "new", 0)
	env.RegisterDelayedCallback(func() { env.SignalWorkflow(discoveryRegister, []nexuslifecycle.Service{svc}) }, 0)
	env.RegisterDelayedCallback(func() { env.SignalWorkflow(discoveryFlush, struct{}{}) }, time.Second)
	env.RegisterDelayedCallback(func() {
		if got := attempts.Load(); got != 1 {
			t.Fatalf("flush released an operation still running on the server: attempts=%d", got)
		}
		if out := readDiscovery(t, env, discoveryQuery{Service: svc}); out.Result.Ready {
			t.Fatal("flush returned the old interface")
		}
	}, 2*time.Second)
	env.RegisterDelayedCallback(func() {
		out := readDiscovery(t, env, discoveryQuery{Service: svc})
		if !out.Result.Ready || out.Result.Description.Methods[0] != "new" {
			t.Fatalf("stale attempt republished: %+v", out)
		}
		env.CancelWorkflow()
	}, 4*time.Second)
	env.ExecuteWorkflow(testModule.discoveryWorkflow, discoveryState{})
	if err := env.GetWorkflowError(); !temporal.IsCanceledError(err) {
		t.Fatal(err)
	}
	env.AssertExpectations(t)
}

func TestDiscoveryBudgetIncludesWaitingAndFlushRestartsIt(t *testing.T) {
	env := discoveryEnvironment(t)
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	env.SetStartTime(start)
	svc := nexuslifecycle.Service{Endpoint: "satellite", Name: "inventory"}
	mockDiscovery(env, svc.Name, "new", 0)
	// This registration cannot get an attempt slot before its deadline.
	state := discoveryState{Services: []discoveryService{{Service: svc, Deadline: start.Add(time.Second), Next: start.Add(2 * time.Second), Delay: time.Second}}}
	env.RegisterDelayedCallback(func() {
		if out := readDiscovery(t, env, discoveryQuery{Service: svc}); !out.Result.Exhausted {
			t.Fatalf("budget did not expire: %+v", out)
		}
		env.SignalWorkflow(discoveryFlush, struct{}{})
	}, 1500*time.Millisecond)
	env.RegisterDelayedCallback(func() {
		if out := readDiscovery(t, env, discoveryQuery{Service: svc}); !out.Result.Ready || out.Result.Exhausted {
			t.Fatalf("flush did not restart discovery: %+v", out)
		}
		env.CancelWorkflow()
	}, 3*time.Second)
	env.ExecuteWorkflow(testModule.discoveryWorkflow, state)
	if err := env.GetWorkflowError(); !temporal.IsCanceledError(err) {
		t.Fatal(err)
	}
	env.AssertExpectations(t)
}

func TestDiscoveryCarriesCacheAndDeadlinesAcrossContinueAsNew(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.SetContinueAsNewSuggested(true)
	state := discoveryState{Generation: 2, Services: []discoveryService{{Service: nexuslifecycle.Service{Endpoint: "satellite", Name: "inventory"}, Result: nexusdiscovery.LookupResult{Ready: true, Description: nexusdiscovery.Description{ProtocolVersion: 1, Service: "inventory", Methods: []string{"ping"}}}, Deadline: time.Date(2026, 1, 1, 4, 0, 0, 0, time.UTC)}}}
	env.ExecuteWorkflow(testModule.discoveryWorkflow, state)
	var continued *workflow.ContinueAsNewError
	if err := env.GetWorkflowError(); !errors.As(err, &continued) {
		t.Fatalf("continue-as-new error=%v", err)
	}
	var next discoveryState
	if err := converter.GetDefaultDataConverter().FromPayloads(continued.Input, &next); err != nil {
		t.Fatal(err)
	}
	if next.Generation != state.Generation || len(next.Services) != 1 || next.Services[0].Service != state.Services[0].Service || !reflect.DeepEqual(next.Services[0].Result, state.Services[0].Result) || !next.Services[0].Deadline.Equal(state.Services[0].Deadline) {
		t.Fatalf("lost discovery state: %+v", next)
	}
}

func TestDiscoveryExpiresAnInFlightAttempt(t *testing.T) {
	env := discoveryEnvironment(t)
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	env.SetStartTime(start)
	svc := nexuslifecycle.Service{Endpoint: "satellite", Name: "inventory"}
	mockDiscovery(env, svc.Name, "too-late", 5*time.Second)
	env.RegisterDelayedCallback(func() {
		if out := readDiscovery(t, env, discoveryQuery{Service: svc}); !out.Result.Exhausted || out.Result.Ready {
			t.Fatalf("attempt escaped its budget: %+v", out)
		}
		env.CancelWorkflow()
	}, 6*time.Second)
	env.ExecuteWorkflow(testModule.discoveryWorkflow, discoveryState{Services: []discoveryService{{Service: svc, Deadline: start.Add(time.Second), Delay: time.Second}}})
	if err := env.GetWorkflowError(); !temporal.IsCanceledError(err) {
		t.Fatal(err)
	}
	env.AssertExpectations(t)
}

func TestDiscoveryBoundsConcurrentAttemptsAcrossServices(t *testing.T) {
	env := discoveryEnvironment(t)
	var started atomic.Int32
	services := []nexuslifecycle.Service{}
	for i := range 6 {
		name := fmt.Sprintf("service-%d", i)
		services = append(services, nexuslifecycle.Service{Endpoint: "satellite", Name: name})
		description := nexusdiscovery.Description{ProtocolVersion: 1, Service: name, Methods: []string{"ping"}}
		env.OnNexusOperation(name, nexusrpc.NewOperationReference[nexusrpc.NoValue, nexusdiscovery.Description](nexusdiscovery.Operation), mock.Anything, workflow.NexusOperationOptions{CancellationType: workflow.NexusOperationCancellationTypeWaitCompleted, ScheduleToCloseTimeout: 10 * time.Second, ScheduleToStartTimeout: 10 * time.Second}).Return(&nexusrpc.HandlerStartOperationResultSync[nexusdiscovery.Description]{Value: description}, nil).AfterFn(func() time.Duration { started.Add(1); return 2 * time.Second }).Once()
	}
	env.RegisterDelayedCallback(func() { env.SignalWorkflow(discoveryRegister, services) }, 0)
	env.RegisterDelayedCallback(func() {
		if got := started.Load(); got != 4 {
			t.Fatalf("concurrent attempts=%d, want four", got)
		}
	}, time.Second)
	env.RegisterDelayedCallback(func() {
		for _, svc := range services {
			if out := readDiscovery(t, env, discoveryQuery{Service: svc}); !out.Result.Ready {
				t.Fatalf("queued service did not complete: %+v", out)
			}
		}
		env.CancelWorkflow()
	}, 5*time.Second)
	env.ExecuteWorkflow(testModule.discoveryWorkflow, discoveryState{})
	if err := env.GetWorkflowError(); !temporal.IsCanceledError(err) {
		t.Fatal(err)
	}
	env.AssertExpectations(t)
}

func TestDiscoveryDistinguishesDispatchFailuresFromAttemptFailures(t *testing.T) {
	for _, errorType := range []string{
		"DynamicActivityRouting",
		"DynamicActivityTenantFetch",
		"DynamicActivityTenantContext",
		"DynamicActivityConfigParse",
		"DynamicActivityLoading",
		"EndpointUnavailable",
	} {
		t.Run(errorType, func(t *testing.T) {
			var suite testsuite.WorkflowTestSuite
			env := suite.NewTestWorkflowEnvironment()
			env.RegisterActivityWithOptions(checkEndpoint, activity.RegisterOptions{Name: "nexus/check_endpoint"})
			dispatchFailure := errorType != "EndpointUnavailable"
			failure := temporal.NewNonRetryableApplicationError("endpoint check could not run", errorType, nil)
			attempt := env.OnActivity("nexus/check_endpoint", mock.Anything, mock.Anything).Return((*checkEndpointResult)(nil), failure)
			svc := nexuslifecycle.Service{Endpoint: "satellite", Name: "inventory"}
			if !dispatchFailure {
				attempt.Once()
				env.OnActivity("nexus/check_endpoint", mock.Anything, mock.Anything).Return(&checkEndpointResult{}, nil).Once()
				mockDiscovery(env, svc.Name, "ping", 0)
			}
			// Bound the test even if a dispatch failure is incorrectly retried.
			env.RegisterDelayedCallback(func() {
				if !dispatchFailure {
					if out := readDiscovery(t, env, discoveryQuery{Service: svc}); !out.Result.Ready {
						t.Fatalf("attempt failure prevented recovery: %+v", out)
					}
				}
				env.CancelWorkflow()
			}, 3*time.Second)
			env.RegisterDelayedCallback(func() { env.SignalWorkflow(discoveryRegister, []nexuslifecycle.Service{svc}) }, 0)
			env.ExecuteWorkflow(testModule.discoveryWorkflow, discoveryState{})
			err := env.GetWorkflowError()
			if dispatchFailure {
				var app *temporal.ApplicationError
				if !errors.As(err, &app) || app.Type() != errorType {
					t.Fatalf("workflow error=%v, want %s", err, errorType)
				}
				env.AssertActivityNumberOfCalls(t, "nexus/check_endpoint", 1)
			} else if !temporal.IsCanceledError(err) {
				t.Fatal(err)
			}
			env.AssertExpectations(t)
		})
	}
}

func TestDiscoveryRetriesDoNotStarveLaterServices(t *testing.T) {
	// Sixteen slow failures can monopolize four slots even after retry backoff
	// reaches its cap. Also exercise a larger backlog.
	for _, failing := range []int{16, 32} {
		t.Run(fmt.Sprintf("%d failing services", failing), func(t *testing.T) {
			env := discoveryEnvironment(t)
			start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
			env.SetStartTime(start)
			state := discoveryState{}
			var attempts atomic.Int32
			for i := range failing {
				name := fmt.Sprintf("unavailable-%d", i)
				svc := nexuslifecycle.Service{Endpoint: name, Name: name}
				state.Services = append(state.Services, discoveryService{Service: svc, Deadline: start.Add(3 * time.Minute), Delay: time.Second})
				env.OnNexusOperation(name, nexusrpc.NewOperationReference[nexusrpc.NoValue, nexusdiscovery.Description](nexusdiscovery.Operation), mock.Anything,
					workflow.NexusOperationOptions{CancellationType: workflow.NexusOperationCancellationTypeWaitCompleted, ScheduleToCloseTimeout: 10 * time.Second, ScheduleToStartTimeout: 10 * time.Second}).
					Return((*nexusrpc.HandlerStartOperationResultSync[nexusdiscovery.Description])(nil), errors.New("satellite timed out")).
					AfterFn(func() time.Duration { attempts.Add(1); return 10 * time.Second })
			}
			healthy := []nexuslifecycle.Service{
				{Endpoint: "healthy-a", Name: "healthy-a"},
				{Endpoint: "healthy-b", Name: "healthy-b"},
				{Endpoint: "registered-later", Name: "registered-later"},
			}
			for _, svc := range healthy {
				mockDiscovery(env, svc.Name, "ping", time.Second)
			}
			for _, svc := range healthy[:2] {
				state.Services = append(state.Services, discoveryService{Service: svc, Deadline: start.Add(3 * time.Minute), Delay: time.Second})
			}
			checkHealthy := func(services []nexuslifecycle.Service) {
				t.Helper()
				for _, svc := range services {
					if out := readDiscovery(t, env, discoveryQuery{Service: svc}); !out.Registered || !out.Result.Ready || out.Result.Exhausted {
						t.Fatalf("healthy service starved behind retries: service=%s discovery=%+v", svc.Name, out)
					}
				}
			}
			env.RegisterDelayedCallback(func() {
				checkHealthy(healthy[:2])
				// New registrations also get a turn while failures keep retrying.
				env.SignalWorkflow(discoveryRegister, healthy[2:])
			}, 2*time.Minute)
			env.RegisterDelayedCallback(func() {
				checkHealthy(healthy)
				if got := attempts.Load(); got <= int32(failing) {
					t.Fatalf("attempts=%d, want persistent failures to have retried", got)
				}
				for _, entry := range state.Services[:failing] {
					if out := readDiscovery(t, env, discoveryQuery{Service: entry.Service}); out.Result.Ready || out.Result.Exhausted {
						t.Fatalf("failing service stopped before its budget: %+v", out)
					}
				}
			}, 175*time.Second)
			var exhaustedAttempts int32
			env.RegisterDelayedCallback(func() {
				for _, entry := range state.Services[:failing] {
					if out := readDiscovery(t, env, discoveryQuery{Service: entry.Service}); !out.Result.Exhausted || out.Result.Ready {
						t.Fatalf("failing service did not exhaust its budget: %+v", out)
					}
				}
				exhaustedAttempts = attempts.Load()
			}, 191*time.Second)
			env.RegisterDelayedCallback(func() {
				checkHealthy(healthy)
				if got := attempts.Load(); got != exhaustedAttempts {
					t.Fatalf("discovery kept retrying after exhaustion: attempts=%d, previously=%d", got, exhaustedAttempts)
				}
				env.CancelWorkflow()
			}, 4*time.Minute)
			env.ExecuteWorkflow(testModule.discoveryWorkflow, state)
			if err := env.GetWorkflowError(); !temporal.IsCanceledError(err) {
				t.Fatal(err)
			}
			env.AssertExpectations(t)
		})
	}
}
