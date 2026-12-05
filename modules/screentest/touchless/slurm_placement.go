// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// The Slurm placement wrapper: role-addressed placement over reservations.
// Everything above the PlacementCapability seam speaks roles; this file owns
// the reservation vocabulary and the move choreography. Contract strings
// other systems anchor on arrive from per-cluster config, never from here
package touchless

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/slurm"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/slurm/slurmutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/shellquote"
)

// transientDrainReasonPrefixDefault is the universal breakfix contract mark:
// other systems (and operators reading scontrol) key exclusion rules on it,
// so every cluster gets it unless a spec names its own
const transientDrainReasonPrefixDefault = "[M]"

// slurmPlacement implements PlacementCapability over Slurm reservations
type slurmPlacement struct {
	slurm                 SlurmAPI
	eligibleNodes         EligibleNodesCapability
	bindings              pipelineBindings
	removableReservations []string
	transientDrainPrefix  string

	// moveDrainReasonStem is the only drain reason the pipeline owns: a bare
	// prefix also marks operators' manual holds and other workflows' drains
	moveDrainReasonStem string
}

var _ PlacementCapability = (*slurmPlacement)(nil)

// newSlurmPlacement wires the wrapper from a spec's bindings and the slurm
// block parsed out of them; eligibility arrives already bound to the run's
// scope, so a simulator can bind its own
func newSlurmPlacement(api SlurmAPI, eligibleNodes EligibleNodesCapability, bindings pipelineBindings, slurmBound slurmBindings) *slurmPlacement {
	return &slurmPlacement{
		slurm:                 api,
		eligibleNodes:         eligibleNodes,
		bindings:              bindings,
		removableReservations: slurmBound.removableReservations,
		transientDrainPrefix:  slurmBound.transientDrainReasonPrefix,
		moveDrainReasonStem:   slurmBound.transientDrainReasonPrefix + " screen test pipeline: moving to",
	}
}

// missingFrom names the requested hostnames a readback's reported set never
// answered for: a platform read must say one thing about every requested
// node, so silence is its own case
func missingFrom(hostnames []string, reported map[string]bool) []string {
	var missing []string
	for _, hostname := range hostnames {
		if !reported[hostname] {
			missing = append(missing, hostname)
		}
	}
	return missing
}

// nodeFilters maps a narrowing eligibility scope onto the platform's node
// filters: a lone name matches as a substring, which is one short filter. A
// listed scope names its nodes exactly and returns them as a set instead,
// because the platform re-sends its filters with every page of a read, so a
// list in the filter would ride every page; the caller narrows what comes back
func nodeFilters(scope eligibleNodes) (slurm.NodeFilters, map[string]bool, error) {
	match, err := pipeline.EligibleQuery(scope.names, scope.exactNames)
	if err != nil {
		return slurm.NodeFilters{}, nil, err
	}
	if match.Exact == nil {
		return slurm.NodeFilters{NodeIDFilter: match.Substring}, nil, nil
	}
	listed := make(map[string]bool, len(match.Exact))
	for _, hostname := range match.Exact {
		listed[hostname] = true
	}
	return slurm.NodeFilters{}, listed, nil
}

// NodesInRoles is the interface's one synced read: the bound reservations'
// members, and the routed nodes it is told to look for that sit in none
func (p *slurmPlacement) NodesInRoles(ctx workflow.Context, roles []string, routed []string, freshness placementFreshness) (placementRead, error) {
	if len(roles) == 0 {
		// an empty reservation filter reads unfiltered — the whole cluster,
		// not an empty scope
		return placementRead{}, fmt.Errorf("no roles requested; refusing an empty scope")
	}
	rolesByReservation := make(map[string][]string, len(roles))
	reservations := make([]string, 0, len(roles))
	for _, role := range roles {
		reservation, _, err := p.bindings.delivery(role)
		if err != nil {
			return placementRead{}, err
		}
		// a release role no reservation binds has no occupants to read
		if reservation == "" {
			continue
		}
		rolesByReservation[reservation] = append(rolesByReservation[reservation], role)
		reservations = append(reservations, reservation)
	}
	read := placementRead{byRole: make(map[string][]string, len(roles))}
	scope, err := p.eligibleNodes.EligibleNodes(ctx)
	if err != nil {
		return placementRead{}, err
	}
	if scope.kind == eligibleNone {
		// a pipeline nobody scoped must not touch the whole cluster
		return read, nil
	}
	// a narrowing filter bounds both reads: the role members and the routed
	// nodes a name or substring matches
	var narrowing slurm.NodeFilters
	var listed map[string]bool
	if scope.kind == eligibleNamed {
		if narrowing, listed, err = nodeFilters(scope); err != nil {
			return placementRead{}, err
		}
		if listed != nil {
			routed = slices.DeleteFunc(slices.Clone(routed), func(hostname string) bool {
				return !listed[hostname]
			})
		}
	}
	read.unplaced.nodes = map[string]bool{}
	if len(reservations) > 0 {
		filters := narrowing
		filters.ExactReservationsFilter = reservations
		nodes, err := p.slurm.GetAllNodes(ctx, filters, freshness)
		if err != nil {
			return placementRead{}, fmt.Errorf("read nodes for roles %s: %w", strings.Join(roles, ", "), err)
		}
		// the read above already waited; the routed read below need not
		if freshness == placementFresh {
			freshness = placementRecent
		}
		for _, node := range nodes {
			if listed != nil && !listed[node.NodeID] {
				continue
			}
			named, err := p.named(node.NodeID)
			if err != nil {
				return placementRead{}, err
			}
			if !named {
				continue
			}
			for _, reservation := range node.ActiveReservations {
				for _, role := range rolesByReservation[reservation] {
					read.byRole[role] = append(read.byRole[role], node.NodeID)
				}
			}
		}
	}
	if len(routed) > 0 {
		// a node in no reservation is in no reservation read, so the nodes our
		// own routing record sent away are read by name
		filters := narrowing
		filters.ExactNodeIDsFilter = routed
		returned, err := p.slurm.GetAllNodes(ctx, filters, freshness)
		if err != nil {
			return placementRead{}, fmt.Errorf("read routed nodes for roles %s: %w", strings.Join(roles, ", "), err)
		}
		for _, node := range returned {
			named, err := p.named(node.NodeID)
			if err != nil {
				return placementRead{}, err
			}
			if named && len(node.ActiveReservations) == 0 && len(node.InactiveReservations) == 0 {
				read.unplaced.nodes[node.NodeID] = true
			}
		}
	}
	for _, role := range roles {
		slices.Sort(read.byRole[role])
	}
	return read, nil
}

// named says the hostname is in the population: one the cluster's naming
// pattern does not cover (cpu-*) is outside it by definition, and with no
// pattern a cpu node is indistinguishable from a testable one
func (p *slurmPlacement) named(hostname string) (bool, error) {
	matches, configured := p.slurm.MatchesRackNaming(hostname)
	if !configured {
		return false, fmt.Errorf("rack naming is not configured for this cluster; the pipeline refuses to run without it, since an unnamed node may be one it must never touch")
	}
	return matches, nil
}

// QuiesceNodes stops new work from landing while running work finishes: one
// platform call, all-or-nothing
func (p *slurmPlacement) QuiesceNodes(ctx workflow.Context, hostnames []string, reason string) (placementOutcome, error) {
	if err := p.slurm.BulkDrain(ctx, hostnames, reason); err != nil {
		return placementOutcome{}, fmt.Errorf("drain %d nodes: %w", len(hostnames), err)
	}
	return placementOutcome{Succeeded: slices.Clone(hostnames)}, nil
}

// ResumeNodes lifts the quiesce. Three readback shapes are told apart: a
// node whose state moved but missed the request was accepted and re-judged
// by the cluster — tolerated, reports Succeeded, next tick's classification
// reports it; a node whose state did not move at all is Rejected with the
// platform's cause; and a node the readback never mentions is Missing — the
// module answers one row per requested node, so silence is never a success
func (p *slurmPlacement) ResumeNodes(ctx workflow.Context, hostnames []string) (placementOutcome, error) {
	result, err := p.slurm.BulkSetSlurmState(ctx, hostnames, slurmStateResume)
	if err != nil {
		return placementOutcome{}, fmt.Errorf("resume %d nodes: %w", len(hostnames), err)
	}
	if result == nil {
		return placementOutcome{}, fmt.Errorf("resume readback returned no result; refusing a producer bug")
	}
	reported := make(map[string]bool, len(result.Results))
	outcome := placementOutcome{Reasons: map[string]string{}}
	for _, row := range result.Results {
		if row == nil {
			return placementOutcome{}, fmt.Errorf("resume readback returned a nil row; refusing a producer bug")
		}
		reported[row.NodeID] = true
		if row.Success || row.CurrentState != row.PreviousState {
			outcome.Succeeded = append(outcome.Succeeded, row.NodeID)
			continue
		}
		cause := fmt.Sprintf("state unchanged (%s)", row.CurrentState)
		if row.Reason != "" {
			cause = fmt.Sprintf("state unchanged (%s, reason %q)", row.CurrentState, row.Reason)
		}
		outcome.Rejected = append(outcome.Rejected, row.NodeID)
		outcome.Reasons[row.NodeID] = cause
	}
	outcome.Missing = missingFrom(hostnames, reported)
	slices.Sort(outcome.Succeeded)
	slices.Sort(outcome.Rejected)
	slices.Sort(outcome.Missing)
	return outcome, nil
}

// autoResumeStates is every state a node may carry for its move drain to
// lift: any other token (a fault, a job, a power, reboot or maintenance
// state) means more than the move's drain is going on, so the lift waits
var autoResumeStates = map[string]bool{
	slurmStateIdle:     true,
	slurmStateDrain:    true,
	slurmStateDraining: true,
	slurmStateReserved: true,
	// every node of a Slurm-on-Kubernetes cluster carries this for life, with
	// no health meaning; without it no move drain there would ever lift
	slurmStateDynamicNorm: true,
}

// roleNamed resolves the destination a move stem names: a declared role, or
// "" when the name is none
func (p *slurmPlacement) roleNamed(name string) string {
	if p.bindings.deliversTo(name) {
		return name
	}
	return ""
}

// EngineQuiescedNodes returns the nodes drained under this pipeline's own
// move stem whose every state is in the auto-resume allowlist, each with the
// role the stem names or "" when it names none; a bare "[M]" also marks an
// operator's manual hold, so only the exact stem lifts
func (p *slurmPlacement) EngineQuiescedNodes(ctx workflow.Context, hostnames []string) (map[string]string, error) {
	if len(hostnames) == 0 {
		return nil, nil
	}
	// the cache discovery synced this phase; a resync per lift would cost a
	// poller interval per call
	nodes, err := readNodesByIDs(ctx, p.slurm, hostnames)
	if err != nil {
		return nil, fmt.Errorf("read quiesce state for %d nodes: %w", len(hostnames), err)
	}
	owned := map[string]string{}
	for _, node := range nodes {
		if node == nil {
			return nil, fmt.Errorf("quiesce-state read returned a nil node; refusing a producer bug")
		}
		drained := slices.Contains(node.ScontrolState, slurmStateDrain) || slices.Contains(node.ScontrolState, slurmStateDraining)
		if !drained || !strings.HasPrefix(node.Reason, p.moveDrainReasonStem) {
			continue
		}
		if slices.ContainsFunc(node.ScontrolState, func(token string) bool { return !autoResumeStates[token] }) {
			continue
		}
		owned[node.NodeID] = p.roleNamed(strings.TrimSpace(strings.TrimPrefix(node.Reason, p.moveDrainReasonStem)))
	}
	return owned, nil
}

// moveRequest is one group's move; a MoveGroups call carries every group of a
// phase's pass so the platform can deliver them over one connection
type moveRequest struct {
	Hostnames []string
	ToRole    string
	Reason    string
}

// moveResult is one request's verdict: a failure of one group never stands in
// for another's
type moveResult struct {
	Outcome placementOutcome
	Err     error
}

// groupMove is one request ready for the script: its sorted hostlist, how its
// errors name it, and the steps that deliver it
type groupMove struct {
	index           int
	toRole          string
	release         bool
	sortedHostnames []string
	nodeList        string
	// reservation is the destination's, empty for a release
	reservation string
	final       []string
	rows        []*slurm.Node
	label       string
	steps       []moveStep
	script      string
	// args are the script's values, which it shifts off at its end
	args  []string
	lines int
	// inlinedSize is the length the script had with its values written into the
	// text, the measure executions from before argsSizedChunksChangeID chunk by
	inlinedSize int
}

// MoveGroups moves each request's nodes into its role's reservation: the requests
// share one node read and go out as chunked scripts with one group each. A move
// quiesces under the move stem, strips, adds, then resumes or hands off to the
// intake drain. A group stops at its first failing step and puts nothing back, so
// a node left in no reservation is for an operator to return; a failed resume or
// handoff leaves the stem, which the next tick's marker pass lifts. A release is
// only the strips, which land
// whole or not at all, so it takes no protection, veto or intake
func (p *slurmPlacement) MoveGroups(ctx workflow.Context, requests []moveRequest) []moveResult {
	results := make([]moveResult, len(requests))
	var moves []groupMove
	var all []string
	for i, request := range requests {
		move, err := p.resolveMove(i, request)
		switch {
		case err != nil:
			results[i].Err = err
		case len(move.sortedHostnames) == 0:
			results[i].Outcome = placementOutcome{Succeeded: move.sortedHostnames}
		default:
			moves = append(moves, move)
			all = append(all, move.sortedHostnames...)
		}
	}
	if len(moves) == 0 {
		return results
	}
	slices.Sort(all)

	// the cache is as of the tick's last fresh read (an effect or the tick's first
	// read forces one), so a drain landing since then is overwritten by the move;
	// accepted, since a resync per move costs a poller interval and only narrows
	// the window, with no conditional drain to close it
	nodes, err := readNodesByIDs(ctx, p.slurm, slices.Compact(all))
	if err != nil {
		for _, move := range moves {
			results[move.index].Err = fmt.Errorf("read drain state before moving to %s: %w", move.toRole, err)
		}
		return results
	}

	var scripted []groupMove
	for _, move := range moves {
		own := make(map[string]bool, len(move.sortedHostnames))
		for _, hostname := range move.sortedHostnames {
			own[hostname] = true
		}
		rows := make([]*slurm.Node, 0, len(move.sortedHostnames))
		for _, node := range nodes {
			// a nil row stays so the checks refuse it for every request
			if node == nil || own[node.NodeID] {
				rows = append(rows, node)
			}
		}
		// a move is refused over a drain this pipeline does not own, since the
		// protection drain would overwrite the reason, another owner's context (an
		// operator's note, another system's exclusion rule); it is refused visibly
		// and the next tick replans it once the drain clears. A release never drains,
		// so it only needs a row for every node: a node the read cannot see has no
		// membership verdict, and releasing on silence would leave it reserved
		drained, missing, reasons, checkErr := p.refuseForeignDrains(rows, move.sortedHostnames)
		switch {
		case checkErr != nil:
			results[move.index].Err = checkErr
			continue
		case move.release && len(missing) > 0:
			results[move.index].Err = fmt.Errorf("%s: no node row for %s", move.label, strings.Join(missing, ", "))
			continue
		case !move.release && (len(drained) > 0 || len(missing) > 0):
			results[move.index].Outcome = placementOutcome{Rejected: drained, Missing: missing, Reasons: reasons}
			continue
		}
		move.rows = rows
		// a strip built from a stale row is refused by scontrol, which stops the
		// group, and the next tick replans
		strips := slurm.ReservationStrips(rows, p.removableReservations)
		if move.release {
			move.steps = stripSteps(strips)
		} else {
			move.steps = moveSteps(p.moveDrainReasonStem+" "+move.toRole, strips, move.reservation, move.nodeList, move.final)
		}
		if len(move.steps) == 0 {
			results[move.index].Outcome = placementOutcome{Succeeded: move.sortedHostnames}
			continue
		}
		scripted = append(scripted, move)
	}
	if len(scripted) == 0 {
		return results
	}

	invocation, err := p.slurm.ScontrolInvocation(ctx)
	if err != nil {
		for _, move := range scripted {
			results[move.index].Err = fmt.Errorf("scontrol invocation to %s: %w", move.label, err)
		}
		return results
	}
	for i := range scripted {
		move := &scripted[i]
		var scriptErr error
		move.script, move.args, move.lines, scriptErr = moveScript(invocation, move.nodeList, move.steps)
		if scriptErr != nil {
			results[move.index].Err = scriptErr
		}
		move.inlinedSize = inlinedScriptSize(invocation, move.nodeList, move.steps)
	}

	runnable := slices.DeleteFunc(scripted, func(move groupMove) bool { return results[move.index].Err != nil })
	// the script ends before any group when no controller answers: groups run
	// independently, so with none up each would wait out the client timeout in turn,
	// and scontrol ping exits non-zero only when no controller answers
	gate := scontrolLine(invocation, "ping", nil) + fmt.Sprintf(" >/dev/null || { echo 'no slurm controller responding'; exit %d; }\n", noControllerExit)
	size := groupMove.size
	if changeVersion(ctx, argsSizedChunksChangeID) == workflow.DefaultVersion {
		size = func(move groupMove) int { return move.inlinedSize }
	}
	for _, chunk := range scriptChunks(runnable, gate, size) {
		var script strings.Builder
		script.WriteString(gate)
		var hostnames []string
		var args []string
		lines := 1
		for _, move := range chunk {
			script.WriteString(move.script)
			args = append(args, move.args...)
			hostnames = append(hostnames, move.sortedHostnames...)
			lines += move.lines
		}
		slices.Sort(hostnames)
		result, runErr := p.slurm.RunScontrolUpdates(ctx, hostnames, script.String(), args, time.Duration(lines)*scontrolLineTimeout+scriptMargin)
		for _, move := range chunk {
			switch {
			case runErr != nil:
				results[move.index].Err = scriptRunError(move.label, runErr)
			case result.ExitCode == noControllerExit:
				// the gate ended the script before any group, so nothing moved
				results[move.index].Err = fmt.Errorf("%w: %s: no slurm controller responding", errMoveNotStarted, move.label)
			default:
				results[move.index].Outcome, results[move.index].Err = move.outcome(result)
			}
		}
	}
	return results
}

// noControllerExit is the gate's exit status; groups run in subshells and each
// ends on its report echo and a shift, so no other path ends the script with it
const noControllerExit = 99

// stableMessage is the failure's own text without the metadata an activity adds
// (event ids, worker identity), which differs per attempt and would make one
// failure read as many different notice reasons
func stableMessage(err error) string {
	message := ""
	deepest := err
	for e := err; e != nil; e = errors.Unwrap(e) {
		deepest = e
		if applicationErr, ok := e.(*temporal.ApplicationError); ok {
			message = applicationErr.Message()
		}
	}
	if message == "" {
		return deepest.Error()
	}
	return message
}

// scriptChunks splits the moves so no script holds more than maxGroupsPerScript
// groups or maxScriptBytes by moveSize, the gate included; a group larger than
// the byte cap runs alone
func scriptChunks(moves []groupMove, gate string, moveSize func(groupMove) int) [][]groupMove {
	var chunks [][]groupMove
	size := 0
	for _, move := range moves {
		last := len(chunks) - 1
		if last < 0 || len(chunks[last]) == maxGroupsPerScript || size+moveSize(move) > maxScriptBytes {
			chunks = append(chunks, nil)
			last++
			size = len(gate)
		}
		chunks[last] = append(chunks[last], move)
		size += moveSize(move)
	}
	return chunks
}

// resolveMove runs the checks that veto a request before any read or effect: an
// unimplemented intake state or a contract-violating reason must not strand
// relocated nodes
func (p *slurmPlacement) resolveMove(index int, request moveRequest) (groupMove, error) {
	reservation, release, err := p.bindings.delivery(request.ToRole)
	if err != nil {
		return groupMove{}, err
	}
	sortedHostnames := slices.Clone(request.Hostnames)
	slices.Sort(sortedHostnames)
	nodeList := slurmutil.ConvertToNodeListSyntax(sortedHostnames)
	final, err := p.intakeFinal(request.ToRole, request.Reason, nodeList)
	if err != nil {
		return groupMove{}, err
	}
	move := groupMove{index: index, toRole: request.ToRole, release: release, sortedHostnames: sortedHostnames, nodeList: nodeList, reservation: reservation, final: final}
	if release {
		move.label = fmt.Sprintf("release %d nodes to %s", len(sortedHostnames), request.ToRole)
		return move, nil
	}
	move.label = fmt.Sprintf("move %d nodes to reservation %s", len(sortedHostnames), reservation)
	return move, nil
}

// scriptRunError fails a group whose chunk never produced a result; nothing ran
// when the transport never started, so that stays out of moveScriptError
func scriptRunError(label string, err error) error {
	if errors.Is(err, slurm.ErrScontrolNotStarted) {
		return fmt.Errorf("%w: %w", errMoveNotStarted, err)
	}
	return &moveScriptError{label: label, step: stableMessage(err), cause: err}
}

// outcome reads the group's result from its own exit line in the shared script
// output; the line carries the 1-based index of the step that failed. The quoted
// output leaves out the exit line and the failed step's own echo, which the error
// already states
func (move groupMove) outcome(result *command.ExecuteCommandResult) (placementOutcome, error) {
	code, found := 0, false
	var kept []string
	for _, line := range strings.Split(result.Stdout, "\n") {
		trimmed := strings.TrimSpace(line)
		if rest, ok := strings.CutPrefix(trimmed, "group "+move.nodeList+" exit="); ok {
			if parsed, err := strconv.Atoi(rest); err == nil && !found {
				code, found = parsed, true
				continue
			}
		}
		kept = append(kept, line)
	}
	failure := ""
	if code >= 1 && code <= len(move.steps) {
		failure = move.steps[code-1].failure
	}
	if failure != "" {
		kept = slices.DeleteFunc(kept, func(line string) bool { return strings.TrimSpace(line) == failure })
	}
	out := strings.TrimSpace(strings.Join(kept, "\n") + "\n" + result.Stderr)
	out = out[:min(len(out), outputCap)]
	switch {
	case !found:
		step := fmt.Sprintf("the script ended without a group result (exit %d)", result.ExitCode)
		return placementOutcome{}, &moveScriptError{label: move.label, step: step, output: out, shared: out}
	case code == 0:
		return placementOutcome{Succeeded: move.sortedHostnames}, nil
	case failure == "":
		return placementOutcome{}, &moveScriptError{label: move.label, step: fmt.Sprintf("group exited %d", code), output: out, shared: sharedOutput(result)}
	}
	return placementOutcome{}, &moveScriptError{label: move.label, step: failure, output: out, shared: sharedOutput(result)}
}

// sharedOutput is the chunk's own scontrol stderr: identical for every group of
// the chunk, unlike stdout, which carries the other groups' exit lines
func sharedOutput(result *command.ExecuteCommandResult) string {
	out := strings.TrimSpace(result.Stderr)
	return out[:min(len(out), outputCap)]
}

// moveScriptError is a failure of the move's script itself: it ran and stopped
// at a step, or its transport failed. Only such a move can leave a node
// half-moved, which is what lets the failure raise move_failed; a failure before
// the script never touched Slurm. The step and the chunk-shared output stay apart
// from the message so a phase's single notice can name each failing step once and
// quote the shared output once; a transport failure of the whole script carries
// its cause instead of a step
type moveScriptError struct {
	label string
	step  string
	// output is the capped output the message quotes, shared the part every group
	// of the chunk saw alike
	output string
	shared string
	cause  error
}

// Error carries the stable step, never the cause's text: it becomes the notice
// reason, so Unwrap is where the full error stays available
func (e *moveScriptError) Error() string {
	if e.cause != nil {
		return fmt.Sprintf("%s: %s", e.label, e.step)
	}
	return fmt.Sprintf("%s: %s: %s", e.label, e.step, e.output)
}

func (e *moveScriptError) Unwrap() error { return e.cause }

const (
	// above the backup controller's takeover time plus the client's own message timeout
	// (120s + 60s on some clusters), so a command sent during a failover finishes and
	// reports its true result itself; the bound only catches a hung process
	scontrolLineTimeout = 180 * time.Second
	// room for the connection and the shell around the scontrol calls
	scriptMargin = time.Minute
	outputCap    = 1024
	// bounds what one stalled script can hold: the timeout is the sum of its
	// groups' lines, and a failed transport fails every group in the chunk
	maxGroupsPerScript = 200
	// the script is the activity's input, so a chunk stays well under Temporal's
	// payload warning even when scattered nodes make a group's hostlists long
	maxScriptBytes = 256 << 10
)

// moveStep is one scontrol update, as alternating keys and values
type moveStep struct {
	update  []string
	failure string
}

func moveSteps(protection string, strips []slurm.ReservationStrip, destination, nodeList string, final []string) []moveStep {
	steps := []moveStep{{update: []string{"state", "DRAIN", "nodename", nodeList, "reason", protection}, failure: "drain failed"}}
	steps = append(steps, stripSteps(strips)...)
	return append(steps,
		moveStep{update: []string{"reservation", destination, "nodes+", nodeList}, failure: "add to " + destination + " failed"},
		// the steps before it landed, so the move did; the stem it leaves is what the next tick lifts
		moveStep{update: final, failure: "final state failed after the move landed"},
	)
}

func stripSteps(strips []slurm.ReservationStrip) []moveStep {
	steps := make([]moveStep, 0, len(strips))
	for _, strip := range strips {
		stripped := slurmutil.ConvertToNodeListSyntax(strip.NodeIDs)
		steps = append(steps, moveStep{
			update:  []string{"reservation", strip.Reservation, "nodes-", stripped},
			failure: "remove from " + strip.Reservation + " failed",
		})
	}
	return steps
}

var hostlistPattern = regexp.MustCompile(`^[A-Za-z0-9_.,\[\]-]+$`)

// moveScript is one group of the steps, each exiting with its 1-based index when it
// fails, so the first failure stops the group with nothing put back. The closing line
// reports the group's exit so the caller reads the outcome from stdout. The script
// reads its values from the returned args as positional parameters and shifts them
// off at its end, so scripts run back to back. It also returns how many scontrol
// lines the script can run
func moveScript(invocation, nodeList string, steps []moveStep) (string, []string, int, error) {
	// outcome finds the report line by the node list, so it must be one plain hostlist
	if !hostlistPattern.MatchString(nodeList) {
		return "", nil, 0, fmt.Errorf("node list %q is not a hostlist", nodeList)
	}
	var args []string
	ref := func(value string) string {
		args = append(args, value)
		return fmt.Sprintf("${%d}", len(args))
	}
	var b strings.Builder
	b.WriteString("(\n")
	for i, step := range steps {
		fmt.Fprintf(&b, "  %s || { echo \"%s\"; exit %d; }\n", scontrolLine(invocation, "update", ref, step.update...), ref(step.failure), i+1)
	}
	b.WriteString(")\n")
	fmt.Fprintf(&b, "echo \"group %s exit=$?\"\n", ref(nodeList))
	fmt.Fprintf(&b, "shift %d\n", len(args))
	return b.String(), args, len(steps), nil
}

// inlinedScriptSize is the length of the script moveScript built before the
// values moved into args, with each value written into the text. Executions from
// before argsSizedChunksChangeID chunk by it so they replay the same activities;
// delete it with that version's old branch once those executions have finished.
func inlinedScriptSize(invocation, nodeList string, steps []moveStep) int {
	var b strings.Builder
	b.WriteString("(\n")
	for i, step := range steps {
		words := []string{"timeout", strconv.Itoa(int(scontrolLineTimeout.Seconds())), invocation, "update"}
		for j := 0; j+1 < len(step.update); j += 2 {
			words = append(words, step.update[j]+"="+shellquote.Quote(step.update[j+1]))
		}
		fmt.Fprintf(&b, "  %s || { echo %s; exit %d; }\n", strings.Join(words, " "), shellquote.Quote(step.failure), i+1)
	}
	b.WriteString(")\n")
	fmt.Fprintf(&b, "echo \"group %s exit=$?\"\n", nodeList)
	return b.Len()
}

// size is what the move adds to its chunk's activity input
func (move groupMove) size() int {
	size := len(move.script)
	for _, arg := range move.args {
		size += len(shellquote.Quote(arg)) + 1
	}
	return size
}

// scontrolLine is one bounded scontrol call; ref turns each value into the
// positional parameter that holds it, and the keys are ours
func scontrolLine(invocation, verb string, ref func(string) string, keyValues ...string) string {
	words := []string{"timeout", strconv.Itoa(int(scontrolLineTimeout.Seconds())), invocation, verb}
	for i := 0; i+1 < len(keyValues); i += 2 {
		words = append(words, keyValues[i]+"=\""+ref(keyValues[i+1])+"\"")
	}
	return strings.Join(words, " ")
}

// refuseForeignDrains reports the cohort holding a drain this pipeline does
// not own (only its own move-drain stem marks one the pipeline set and may
// replace) plus the subset the drain-state read carries no verdict for at
// all; MoveGroups vetoes the whole move on either, and the next tick
// replans it once the drain clears
func (p *slurmPlacement) refuseForeignDrains(nodes []*slurm.Node, hostnames []string) (foreign []string, missing []string, reasons map[string]string, err error) {
	reasons = map[string]string{}
	reported := make(map[string]bool, len(nodes))
	for _, node := range nodes {
		if node == nil {
			return nil, nil, nil, fmt.Errorf("drain-state read returned a nil node; refusing a producer bug")
		}
		reported[node.NodeID] = true
		drained := slices.Contains(node.ScontrolState, slurmStateDrain) || slices.Contains(node.ScontrolState, slurmStateDraining)
		if !drained || strings.HasPrefix(node.Reason, p.moveDrainReasonStem) {
			continue
		}
		foreign = append(foreign, node.NodeID)
		reasons[node.NodeID] = node.Reason
	}
	// a node the read cannot see has no drain verdict at all; moving it on
	// silence would fail open on exactly the check this veto exists for
	missing = missingFrom(hostnames, reported)
	slices.Sort(foreign)
	slices.Sort(missing)
	return foreign, missing, reasons, nil
}

// intakeFinal runs before any effect and answers the update that ends a move under
// the destination's intake policy: the handoff drain for a quiesced intake, the
// resume otherwise. An unimplemented state or a contract-violating reason vetoes
// the move rather than stranding relocated nodes
func (p *slurmPlacement) intakeFinal(toRole, reason, nodeList string) ([]string, error) {
	resume := []string{"state", slurmStateResume, "nodename", nodeList}
	state, hasIntake := p.bindings.roleIntakePolicy[toRole]
	if !hasIntake {
		return resume, nil
	}
	switch state {
	case IntakeNone:
		return resume, nil
	case IntakeQuiesced:
		if reason == "" {
			return nil, fmt.Errorf("quiesced intake at role %s carries no reason; the node would arrive drained with no explanation", toRole)
		}
		// the transient prefix marks drains the pipeline owns and may lift
		// out from under the receiver — and delivering to a foreign intake
		// transfers ownership
		if strings.HasPrefix(reason, p.transientDrainPrefix) {
			return nil, fmt.Errorf("intake reason %q carries the transient prefix %q, marking a drain the pipeline owns and may lift; delivering to a foreign intake transfers ownership", reason, p.transientDrainPrefix)
		}
		return []string{"state", "DRAIN", "nodename", nodeList, "reason", reason}, nil
	default:
		return nil, fmt.Errorf("role %s requires intake state %q, which this platform wrapper does not implement", toRole, state)
	}
}

// VerifyRoleContract checks the cluster facts spec load cannot see: each bound
// reservation exists
func (p *slurmPlacement) VerifyRoleContract(ctx workflow.Context, roles []string) error {
	reservations, err := p.slurm.GetActiveReservations(ctx)
	if err != nil {
		return fmt.Errorf("read active reservations: %w", err)
	}
	active := make(map[string]bool, len(reservations))
	for _, reservation := range reservations {
		active[reservation.Name] = true
	}
	for _, role := range roles {
		reservation, _, err := p.bindings.delivery(role)
		if err != nil {
			return err
		}
		if reservation == "" {
			continue
		}
		if !active[reservation] {
			return fmt.Errorf("role %q is bound to reservation %q, which does not exist on the cluster", role, reservation)
		}
	}
	return nil
}
