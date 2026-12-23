// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptrt

import (
	"errors"
	"fmt"
	"sync/atomic"

	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

// Declarer adds workflows and triggers to the script that is loading. A
// MakeStarFn function that lists a *Declarer gets a new one for each call, and
// scripts can only call that function while they load. If an imported helper makes
// the call, the script that is loading owns what it declares. A Declarer stops
// working when the call returns, and a call that fails declares nothing.
type Declarer struct {
	// call is shared by every copy of the Declarer, so they all stop together.
	call *declaringCall
}

type declaringCall struct {
	session     *Session
	workflows   []*Workflow
	entrypoints []*Entrypoint
}

var errDeclarerClosed = errors.New("a Declarer only works during the call it was supplied to")

// Workflow declares a workflow and the entrypoint that starts it over HTTP.
func (d *Declarer) Workflow(fn, idFn, onErrorFn, onCancelFn, queryFn *starlark.Function, maxConcurrency int) (*Workflow, error) {
	if d.closed() {
		return nil, errDeclarerClosed
	}
	if err := d.call.session.ValidateWorkflowDocstring(fn); err != nil {
		return nil, fmt.Errorf("invalid docstring for workflow function %s: %w", fn.Name(), err)
	}
	wf, err := d.call.session.RegisterWorkflow(fn, idFn, onErrorFn, onCancelFn, queryFn, maxConcurrency, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to register workflow: %w", err)
	}
	d.call.workflows = append(d.call.workflows, wf)
	if err := d.Trigger(wf, fn.Name(), EntrypointTypeHTTP, nil, nil); err != nil {
		return nil, err
	}
	return wf, nil
}

// Trigger declares what starts a workflow of the same script.
func (d *Declarer) Trigger(wf *Workflow, name string, et EntrypointType, args, opts map[string]any) error {
	if d.closed() {
		return errDeclarerClosed
	}
	if wf == nil {
		return fmt.Errorf("trigger %s needs a workflow", name)
	}
	if own, err := d.call.session.GetWorkflow(wf.Name); err != nil || own != wf {
		return fmt.Errorf("workflow %s was registered by %s, not by %s", wf.Name, wf.Script, d.call.session.script.Name)
	}
	e, err := d.call.session.RegisterEntrypoint(wf, name, et, args, opts)
	if err != nil {
		return fmt.Errorf("couldn't register entrypoint %s: %w", name, err)
	}
	d.call.entrypoints = append(d.call.entrypoints, e)
	return nil
}

// finish ends the call the Declarer was supplied to. A script can receive a
// failed call's error as a value and go on loading, so what the call declared is
// removed.
func (d *Declarer) finish(failed bool) {
	if failed {
		d.call.session.removeDeclarations(d.call.workflows, d.call.entrypoints)
	}
	*d.call = declaringCall{}
}

func (d *Declarer) closed() bool { return d.call == nil || d.call.session == nil }

// setLoadingSession marks s as loading on thread until the returned function is
// called. A cloned thread shares the mark and can outlive the load, so the mark is
// cleared instead of removed.
func setLoadingSession(thread *starlark.Thread, s *Session) (done func()) {
	var loading atomic.Pointer[Session]
	loading.Store(s)
	thread.SetLocal(loadingSessionKey, &loading)
	return func() { loading.Store(nil) }
}

// loadingSession returns the session of the script that is loading on thread, or
// nil if none is.
func loadingSession(thread *starlark.Thread) *Session {
	if loading, ok := thread.Local(loadingSessionKey).(*atomic.Pointer[Session]); ok {
		return loading.Load()
	}
	return nil
}
