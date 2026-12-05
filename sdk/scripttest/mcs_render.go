// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scripttest

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strings"

	"github.com/dsx-ai-factory/remediation-orchestrator/mcs"
	"github.com/dsx-ai-factory/remediation-orchestrator/mcs/simcore"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlarkstruct"
)

type commandRenderer struct {
	handler         starlark.Callable
	snapshotNodeIDs []string
	sequence        int
	// Commands must reach MCS in route-selection order so sequence and state agree.
	tail chan struct{}
}

type commandRenderRoute struct {
	renderer  *commandRenderer
	substring string
	sequence  int
	after     <-chan struct{}
}

type commandRenderInvocation struct {
	routes []commandRenderRoute
	done   chan struct{}
}

const renderCallbackLocal = "maestro_test.mcs.on_render"

// Renderers execute within an in-flight command. Waiting for another workflow
// can create a cycle through that command's route queue.
func checkRenderOperation(thread *starlark.Thread, operation string) error {
	if thread != nil && thread.Local(renderCallbackLocal) != nil {
		return fmt.Errorf("%s is not supported inside mcs.on_render; read call.node/call.nodes and publish responses without starting or waiting for workflows", operation)
	}
	return nil
}

func (c *mcsCluster) handleRenderCommand(target, command string, invocation *commandRenderInvocation) *simcore.CommandResult {
	defer close(invocation.done)
	for _, route := range invocation.routes {
		select {
		case <-route.after:
		case <-c.test.ctx.Done():
			return &simcore.CommandResult{Stderr: c.test.ctx.Err().Error() + "\n", ExitCode: 1}
		}
	}
	if err := c.test.ctx.Err(); err != nil {
		return &simcore.CommandResult{Stderr: err.Error() + "\n", ExitCode: 1}
	}
	return c.handler.HandleCommandWithRendererSelector(target, command, func(primitive string) (mcs.RendererFunc, []string) {
		return c.selectCommandRenderer(target, primitive, invocation.routes)
	})
}

// selectCommandRenderer bounds copying to adapters for this primitive. A later
// command's whole-cluster report must not enlarge a node-only probe's snapshot.
func (c *mcsCluster) selectCommandRenderer(target, command string, candidates []commandRenderRoute) (mcs.RendererFunc, []string) {
	var routes []commandRenderRoute
	nodeIDs := []string{}
	allNodes := false
	canonical := simcore.CanonicalCommand(command)
	for _, route := range candidates {
		if !routeMatches(command, canonical, route.substring) {
			continue
		}
		routes = append(routes, route)
		if route.renderer.snapshotNodeIDs == nil {
			allNodes = true
		} else {
			nodeIDs = append(nodeIDs, route.renderer.snapshotNodeIDs...)
		}
	}
	if len(routes) == 0 {
		return nil, nil
	}
	if allNodes {
		nodeIDs = nil
	} else {
		slices.Sort(nodeIDs)
		nodeIDs = slices.Compact(nodeIDs)
	}
	return func(ctx mcs.RenderContext) (mcs.CommandResponse, bool, error) {
		for _, route := range routes {
			response, handled, err := c.callCommandRenderer(route.renderer, route.sequence, target, ctx)
			if handled || err != nil {
				return response, handled, err
			}
		}
		return mcs.CommandResponse{}, false, nil
	}, nodeIDs
}

func (c *mcsCluster) commandRoute(node, command string) (simcore.CommandResult, *commandRenderInvocation, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	var matched string
	found := false
	canonical := simcore.CanonicalCommand(command)
	consider := func(substring string) {
		if !routeMatches(command, canonical, substring) {
			return
		}
		// Break length ties by substring so the choice does not follow map order.
		if !found || len(substring) > len(matched) || len(substring) == len(matched) && substring < matched {
			matched, found = substring, true
		}
	}
	for substring := range c.commands[node] {
		consider(substring)
	}
	for substring := range c.renderers[node] {
		consider(substring)
	}
	if !found {
		return simcore.CommandResult{}, nil, false
	}
	// Static responses win an exact-substring tie because they model failures
	// that must happen before MCS can apply the command.
	if responses := c.commands[node][matched]; responses != nil {
		result := responses.results[responses.next]
		if responses.next < len(responses.results)-1 {
			responses.next++
		}
		return result, nil, true
	}
	var substrings []string
	for substring := range c.renderers[node] {
		if routeMatches(command, canonical, substring) {
			substrings = append(substrings, substring)
		}
	}
	sort.Slice(substrings, func(i, j int) bool {
		if len(substrings[i]) != len(substrings[j]) {
			return len(substrings[i]) > len(substrings[j])
		}
		return substrings[i] < substrings[j]
	})
	invocation := &commandRenderInvocation{done: make(chan struct{})}
	// Reserve all candidate queues atomically, before applying any effects.
	// Overlapping scripts then share one order rather than waiting cyclically
	// on routes they acquired at different points in their execution.
	for _, substring := range substrings {
		renderer := c.renderers[node][substring]
		renderer.sequence++
		invocation.routes = append(invocation.routes, commandRenderRoute{
			renderer: renderer, substring: substring, sequence: renderer.sequence, after: renderer.tail,
		})
		renderer.tail = invocation.done
	}
	return simcore.CommandResult{}, invocation, true
}

func (c *mcsCluster) callCommandRenderer(renderer *commandRenderer, sequence int, target string, ctx mcs.RenderContext) (response mcs.CommandResponse, handled bool, resultErr error) {
	resultErr = c.test.runCallback(c.test.ctx, "mcs.on_render "+target, func(thread *starlark.Thread) error {
		response, handled, resultErr = c.renderCommand(thread, renderer, sequence, target, ctx)
		return resultErr
	}, func(err error) error {
		err = fmt.Errorf("mcs.on_render handler: %w", err)
		c.test.Error(err)
		return err
	})
	return
}

func (c *mcsCluster) renderCommand(thread *starlark.Thread, renderer *commandRenderer, sequence int, target string, ctx mcs.RenderContext) (mcs.CommandResponse, bool, error) {
	thread.SetLocal(renderCallbackLocal, true)
	nodeValue, err := commandNodeValue(ctx.Node)
	if err != nil {
		return mcs.CommandResponse{}, false, err
	}
	var nodes []mcs.NodeState
	if renderer.snapshotNodeIDs == nil {
		nodes = append(nodes, ctx.Nodes()...)
	} else if len(renderer.snapshotNodeIDs) > 0 {
		// The captured union serves every candidate, but each callback must see
		// only its own declared scope, including an explicitly empty selection.
		selected := make(map[string]bool, len(renderer.snapshotNodeIDs))
		for _, nodeID := range renderer.snapshotNodeIDs {
			selected[nodeID] = true
		}
		for _, node := range ctx.Nodes() {
			if selected[node.ID] {
				nodes = append(nodes, node)
			}
		}
	}
	sort.Slice(nodes, func(i, j int) bool { return nodes[i].ID < nodes[j].ID })
	nodesValue := starlark.NewDict(len(nodes))
	for _, node := range nodes {
		value := nodeValue
		if node.ID != ctx.Node.ID {
			value, err = commandNodeValue(node)
			if err != nil {
				return mcs.CommandResponse{}, false, err
			}
		}
		if setErr := nodesValue.SetKey(starlark.String(node.ID), value); setErr != nil {
			return mcs.CommandResponse{}, false, setErr
		}
	}
	call := starlarkstruct.FromStringDict(starlarkstruct.Default, starlark.StringDict{
		"target":   starlark.String(target),
		"command":  starlark.String(ctx.Event.Command),
		"sequence": starlark.MakeInt(sequence),
		"mode":     starlark.String(ctx.Mode),
		"node":     nodeValue,
		"nodes":    nodesValue,
		"action":   commandActionValue(ctx.Action),
	})
	value, err := starlark.Call(thread, renderer.handler, starlark.Tuple{call}, nil)
	if err != nil {
		return mcs.CommandResponse{}, false, err
	}
	if value == starlark.None {
		return mcs.CommandResponse{}, false, nil
	}
	if _, ok := value.(*starlark.Dict); !ok {
		return mcs.CommandResponse{}, false, fmt.Errorf("handler must return a dict or None, got %s", value.Type())
	}
	response, err := renderResponse(value)
	return response, err == nil, err
}

func commandActionValue(action mcs.ActionResult) starlark.Value {
	return starlarkstruct.FromStringDict(starlarkstruct.Default, starlark.StringDict{
		"matched":     starlark.Bool(action.Matched),
		"succeeded":   starlark.Bool(action.Succeeded),
		"outcome":     starlark.String(action.Outcome),
		"name":        starlark.String(action.Name),
		"kind":        starlark.String(action.Kind),
		"from_state":  starlark.String(action.From),
		"to_state":    starlark.String(action.To),
		"scenario_id": starlark.String(action.ScenarioID),
	})
}

func commandNodeValue(node mcs.NodeState) (starlark.Value, error) {
	faults := make([]starlark.Value, 0, len(node.Faults))
	for _, id := range slices.Sorted(maps.Keys(node.Faults)) {
		fault := node.Faults[id]
		metadata, err := stringMap(fault.Metadata)
		if err != nil {
			return nil, err
		}
		faults = append(faults, starlarkstruct.FromStringDict(starlarkstruct.Default, starlark.StringDict{
			"id": starlark.String(fault.ID), "kind": starlark.String(fault.Kind), "component": starlark.String(fault.Component), "metadata": metadata,
		}))
	}
	details := starlark.NewDict(len(node.FailedDetails))
	for _, name := range slices.Sorted(maps.Keys(node.FailedDetails)) {
		detail := node.FailedDetails[name]
		value := starlarkstruct.FromStringDict(starlarkstruct.Default, starlark.StringDict{
			"name": starlark.String(detail.Name), "error": starlark.String(detail.Error), "errors": stringList(detail.Errors), "action": starlark.String(detail.Action),
		})
		if err := details.SetKey(starlark.String(name), value); err != nil {
			return nil, err
		}
	}
	attempts := starlark.NewDict(len(node.Attempts))
	for _, name := range slices.Sorted(maps.Keys(node.Attempts)) {
		if err := attempts.SetKey(starlark.String(name), starlark.MakeInt(node.Attempts[name])); err != nil {
			return nil, err
		}
	}
	return starlarkstruct.FromStringDict(starlarkstruct.Default, starlark.StringDict{
		"id":     starlark.String(node.ID),
		"serial": starlark.String(node.Serial),
		"scenario": starlarkstruct.FromStringDict(starlarkstruct.Default, starlark.StringDict{
			"id": starlark.String(node.ScenarioID), "total_checks": starlark.MakeInt(node.ScenarioTotalChecks),
		}),
		"state":          starlark.String(node.State),
		"faults":         starlark.NewList(faults),
		"failing_checks": stringList(slices.Sorted(maps.Keys(node.FailingChecks))),
		"failed_details": details,
		"attempts":       attempts,
	}), nil
}

func stringMap(values map[string]string) (*starlark.Dict, error) {
	dict := starlark.NewDict(len(values))
	for _, key := range slices.Sorted(maps.Keys(values)) {
		if err := dict.SetKey(starlark.String(key), starlark.String(values[key])); err != nil {
			return nil, err
		}
	}
	return dict, nil
}

func renderResponse(value starlark.Value) (mcs.CommandResponse, error) {
	fields, ok := value.(*starlark.Dict)
	if !ok {
		return mcs.CommandResponse{}, fmt.Errorf("response must be a dict, got %s", value.Type())
	}
	var response mcs.CommandResponse
	for key, field := range fields.Entries() {
		ok := true
		var err error
		switch key {
		case starlark.String("stdout"):
			response.Stdout, ok = starlark.AsString(field)
		case starlark.String("stderr"):
			response.Stderr, ok = starlark.AsString(field)
		case starlark.String("exit_code"):
			response.ExitCode, err = starlark.AsInt32(field)
		default:
			err = fmt.Errorf("unknown response field %s", key)
		}
		if !ok {
			err = fmt.Errorf("response field %s has type %s", key, field.Type())
		}
		if err != nil {
			return mcs.CommandResponse{}, err
		}
	}
	return response, nil
}

// onRender lets tests supply custom responses without skipping the scenario's
// state changes, so each response can reflect the command's effects.
func (c *mcsCluster) onRender(_ *starlark.Thread, _ *starlark.Builtin, args starlark.Tuple, kwargs []starlark.Tuple) (starlark.Value, error) {
	var target, substring string
	var handler starlark.Callable
	var nodes starlark.Value = starlark.None
	if err := starlark.UnpackArgs("mcs.on_render", args, kwargs, "node", &target, "substring", &substring, "handler", &handler, "nodes?", &nodes); err != nil {
		return nil, err
	}
	node := target
	if target != simcore.ControlNode {
		nodeID, err := c.nodeID(target)
		if err != nil {
			return nil, err
		}
		node = nodeID
	}
	if substring == "" {
		return nil, errors.New("mcs.on_render needs a non-empty substring")
	}
	var snapshotNodeIDs []string
	if nodes != starlark.None {
		list, ok := nodes.(*starlark.List)
		if !ok {
			return nil, fmt.Errorf("mcs.on_render: nodes must be a list or None, got %s", nodes.Type())
		}
		// Preserve an explicit empty list and detach the selection from mutable
		// caller data so later commands use the registered snapshot scope.
		snapshotNodeIDs = make([]string, 0, list.Len())
		seen := make(map[string]bool, list.Len())
		for i := range list.Len() {
			target, ok := starlark.AsString(list.Index(i))
			if !ok {
				return nil, fmt.Errorf("mcs.on_render: nodes[%d] must be a string, got %s", i, list.Index(i).Type())
			}
			nodeID, err := c.nodeID(target)
			if err != nil {
				return nil, fmt.Errorf("mcs.on_render: nodes[%d]: %w", i, err)
			}
			if !seen[nodeID] {
				snapshotNodeIDs = append(snapshotNodeIDs, nodeID)
				seen[nodeID] = true
			}
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.renderers[node] == nil {
		c.renderers[node] = map[string]*commandRenderer{}
	}
	ready := make(chan struct{})
	close(ready)
	c.renderers[node][substring] = &commandRenderer{handler: handler, snapshotNodeIDs: snapshotNodeIDs, tail: ready}
	return starlark.None, nil
}

// routeMatches reports whether a route's substring is in the command as sent or
// in its canonical form, where args sent as quoted words read as plain words
func routeMatches(command, canonical, substring string) bool {
	return strings.Contains(command, substring) || strings.Contains(canonical, substring)
}
