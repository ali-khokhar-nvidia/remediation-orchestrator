// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptrt

import (
	"errors"
	"fmt"

	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

// Declarer adds workflows and entrypoints to the script that is loading. A
// MakeStarFn function that lists a *Declarer gets a new one for each call, and
// scripts can only call that function while they load. If an imported helper makes
// the call, the script that is loading owns what it declares. A Declarer stops
// working when the call returns.
type Declarer struct {
	// call is shared by every copy of the Declarer, so they all stop together.
	call *declaringCall
}

type declaringCall struct {
	session *Session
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
	if err := d.Entrypoint(wf, fn.Name(), EntrypointTypeHTTP, nil, nil); err != nil {
		return nil, err
	}
	return wf, nil
}

// Entrypoint declares what starts a workflow of the same script.
func (d *Declarer) Entrypoint(wf *Workflow, name string, et EntrypointType, args, opts map[string]any) error {
	if d.closed() {
		return errDeclarerClosed
	}
	if wf == nil {
		return fmt.Errorf("entrypoint %s needs a workflow", name)
	}
	if own, err := d.call.session.GetWorkflow(wf.Name); err != nil || own != wf {
		return fmt.Errorf("workflow %s was registered by %s, not by %s", wf.Name, wf.Script, d.call.session.script.Name)
	}
	if _, err := d.call.session.RegisterEntrypoint(wf, name, et, args, opts); err != nil {
		return fmt.Errorf("couldn't register entrypoint %s: %w", name, err)
	}
	return nil
}

// finish ends the call the Declarer was supplied to.
func (d *Declarer) finish() { d.call.session = nil }

func (d *Declarer) closed() bool { return d.call == nil || d.call.session == nil }

// loadingSession returns the session of the script that is loading on thread, or
// nil if none is.
func loadingSession(thread *starlark.Thread) *Session {
	if s, ok := thread.Local(loadingSessionKey).(*Session); ok && s.loading {
		return s
	}
	return nil
}
