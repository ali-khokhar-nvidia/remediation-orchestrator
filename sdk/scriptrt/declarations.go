// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptrt

import (
	"fmt"
	"sync"
)

// A workflow and its default HTTP entrypoint become visible together.
type declarations struct {
	mu          sync.RWMutex
	workflows   map[string]*Workflow
	entrypoints map[string]*Entrypoint
}

func newDeclarations() *declarations {
	return &declarations{workflows: make(map[string]*Workflow), entrypoints: make(map[string]*Entrypoint)}
}

func (s *Session) GetWorkflow(name string) (*Workflow, error) {
	s.declarations.mu.RLock()
	defer s.declarations.mu.RUnlock()
	wf, ok := s.declarations.workflows[name]
	if !ok {
		return nil, fmt.Errorf("workflow %s not found", name)
	}

	return wf, nil
}

func (s *Session) GetEntrypoints() ([]*Entrypoint, error) {
	s.declarations.mu.RLock()
	defer s.declarations.mu.RUnlock()

	entrypoints := make([]*Entrypoint, 0)
	for _, e := range s.declarations.entrypoints {
		entrypoints = append(entrypoints, e)
	}

	return entrypoints, nil
}

func (s *Session) GetEntrypoint(et EntrypointType, name string) (*Entrypoint, error) {
	s.declarations.mu.RLock()
	defer s.declarations.mu.RUnlock()

	id := fmt.Sprintf("%s_%s", et, name)
	e, ok := s.declarations.entrypoints[id]
	if !ok {
		return nil, fmt.Errorf("entrypoint %s not found", name)
	}

	return e, nil
}

func (s *Session) RegisterEntrypoint(wf *Workflow, name string, et EntrypointType, args map[string]any, opts map[string]any) (*Entrypoint, error) {
	argTypes, err := NewArgTypes(s.rt, wf.MainFn)
	if err != nil {
		return nil, fmt.Errorf("failed to create arg types: %w", err)
	}

	e := newEntrypoint(s.script, wf, name, et, &argTypes, args, opts)
	d := s.declarations
	d.mu.Lock()
	defer d.mu.Unlock()
	if err = d.addEntrypoint(e); err != nil {
		return nil, err
	}
	return e, nil
}

func newEntrypoint(script *Script, wf *Workflow, name string, et EntrypointType, argTypes *ArgTypes, args, opts map[string]any) *Entrypoint {
	if opts == nil {
		opts = make(map[string]any)
	}
	return &Entrypoint{
		name:         name,
		et:           et,
		workflowName: wf.MainFn.Name(),
		workflow:     wf,
		baseArgs:     args,
		argTypes:     argTypes,
		scriptID:     script.ID,
		scriptName:   script.Name,
		opts:         opts,
	}
}

// addEntrypoint requires the declarations write lock.
func (d *declarations) addEntrypoint(e *Entrypoint) error {
	id := fmt.Sprintf("%s_%s", e.et, e.name)
	if _, ok := d.entrypoints[id]; ok {
		return fmt.Errorf("entrypoint %s already registered", id)
	}
	d.entrypoints[id] = e
	return nil
}

func (d *declarations) addWorkflow(wf *Workflow, http *Entrypoint) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if _, ok := d.workflows[wf.Name]; ok {
		return fmt.Errorf("failed to register workflow: workflow %s already registered", wf.Name)
	}
	if err := d.addEntrypoint(http); err != nil {
		return fmt.Errorf("failed to register workflow entrypoint: %w", err)
	}
	d.workflows[wf.Name] = wf
	return nil
}
