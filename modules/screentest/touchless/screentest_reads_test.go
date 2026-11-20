// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Tests for the screentest read wrappers: vocabulary mapping, read pinning,
// story assembly, and lock reporting
package touchless

import (
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"go.temporal.io/sdk/workflow"

	nodehistory "github.com/dsx-ai-factory/remediation-orchestrator/modules/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
)

// fakeHistoryModule stands in for modules/history in this package's tests
type fakeHistoryModule struct {
	events map[string]map[string]*nodehistory.NodeHistory
	err    error
}

func (f fakeHistoryModule) LastEventsByTypeForWorkflow(_ workflow.Context, _ []string, _ []string) (map[string]map[string]*nodehistory.NodeHistory, error) {
	if f.err != nil {
		return nil, f.err
	}
	return f.events, nil
}

// an exit newer than the entry must not erase the entry: the repair wait
// anchors on ENTERED_BREAKFIX, the credit fold on EXITED_BREAKFIX, and both
// read from this one snapshot
func TestRemediationEventsKeepsEntryBesideNewerExit(t *testing.T) {
	entered := time.Unix(1000, 0)
	exited := time.Unix(2000, 0)
	history := fakeHistoryModule{events: map[string]map[string]*nodehistory.NodeHistory{
		"n1": {
			nodehistory.ENTERED_BREAKFIX: {Hostname: "n1", EventType: nodehistory.ENTERED_BREAKFIX, OccurredAt: entered},
			nodehistory.EXITED_BREAKFIX:  {Hostname: "n1", EventType: nodehistory.EXITED_BREAKFIX, OccurredAt: exited},
		},
		"n2": {
			nodehistory.ENTERED_BREAKFIX: {Hostname: "n2", EventType: nodehistory.ENTERED_BREAKFIX, OccurredAt: entered},
		},
	}}
	events, err := newPipelineEvidence(&fakeScreentest{}, history, locateByName).RemediationEvents(nil, []string{"n1", "n2", "n3"})
	if err != nil {
		t.Fatalf("RemediationEvents: %v", err)
	}
	if got := events["n1"]; !got.EnteredAt.Equal(entered) || !got.ExitedAt.Equal(exited) || !got.exited() {
		t.Errorf("n1 = %+v, want entry %v and exit %v, exited", got, entered, exited)
	}
	if got := events["n2"]; !got.EnteredAt.Equal(entered) || !got.ExitedAt.IsZero() || got.exited() {
		t.Errorf("n2 = %+v, want the entry alone, not exited", got)
	}
	if _, ok := events["n3"]; ok {
		t.Errorf("n3 present in %+v, want absent: no attestation on record", events)
	}
}

func TestReadTestStatusesMapsIntoVocabulary(t *testing.T) {
	occurredAt := time.Unix(500, 0)
	fake := &fakeScreentest{testStatuses: []pipeline.PipelineTestStatus{
		{DatacenterNodeID: "d1", EventType: "PASSED", NumberOfRuns: 1, OccurredAt: occurredAt},
		{DatacenterNodeID: "d2", EventType: "UNKNOWN", NumberOfRuns: 2, NumberOfRunsByEventType: map[string]int{"FAILED": 1}},
		{DatacenterNodeID: "d3", EventType: "UNKNOWN", NumberOfRuns: 0},
	}}
	reader := newPipelineEvidence(fake, fakeHistoryModule{}, locateByName)

	statuses, err := reader.ReadTestStatuses(nil, liveScope(t), suite{SuiteName: "mnst", ScriptName: "st", WorkflowName: "mnst"}, []NodeRef{{Hostname: "n1", DatacenterNodeID: "d1"}, {Hostname: "n2", DatacenterNodeID: "d2"}, {Hostname: "n3", DatacenterNodeID: "d3"}})
	if err != nil {
		t.Fatalf("ReadTestStatuses: %v", err)
	}
	if len(statuses) != 3 {
		t.Fatalf("statuses = %+v, want all three mapped", statuses)
	}
	if got := statuses["d1"]; got.LatestEvent != EventPassed || got.NumberOfRuns != 1 || !got.LastEventAt.Equal(occurredAt) {
		t.Errorf("d1 = %+v, want a pass with the row's occurred-at carried through", got)
	}
	// a vanished run stays blocking evidence
	if got := statuses["d2"]; got.LatestEvent != EventUnknown || got.NumberOfRuns != 2 || got.RunsByEvent[EventFailed] != 1 {
		t.Errorf("d2 = %+v, want UNKNOWN with its run counts", got)
	}
	// UNKNOWN with no runs is how the read spells never-ran
	if got := statuses["d3"]; got.LatestEvent != EventNone || got.NumberOfRuns != 0 {
		t.Errorf("d3 = %+v, want NONE: nothing was ever recorded", got)
	}

	if len(fake.statusCalls) != 1 {
		t.Fatalf("calls = %d, want one read per test", len(fake.statusCalls))
	}
	call := fake.statusCalls[0]
	if call.ScriptName != "st" || call.WorkflowName != "mnst" || call.Scope != liveScope(t).Scope() {
		t.Errorf("read args = %+v, want the test identity and scope relayed", call)
	}
	// reads select by the pipeline's one tag alone: any other tag would match
	// another pipeline's runs too
	if !reflect.DeepEqual(call.Tags, []string{liveScope(t).RunSelectionTag()}) {
		t.Errorf("read tags = %v, want only the pipeline's tag", call.Tags)
	}
	// the pipeline's read contract: no age bound, reset epochs applied
	if call.Lookback != 0 || !call.ApplyResets {
		t.Errorf("read args = %+v, want the pipeline pins stated at this seam", call)
	}
}

func TestDispatchEvidenceSelectsPhaseForStatusesAndParticipants(t *testing.T) {
	for _, suiteName := range []string{"smoke", "full"} {
		t.Run(suiteName, func(t *testing.T) {
			fake := &fakeScreentest{}
			reader := newPipelineEvidence(fake, fakeHistoryModule{}, locateByName)
			test := suite{
				SuiteName: suiteName, ScriptName: "dispatch.star", WorkflowName: "dispatch",
				Invocations: []specInvocation{{}}, Tags: []string{"diagnostic"},
			}
			if _, err := reader.ReadTestStatuses(nil, liveScope(t), test, []NodeRef{{Hostname: "n1", DatacenterNodeID: "d1"}}); err != nil {
				t.Fatalf("ReadTestStatuses: %v", err)
			}
			if _, err := reader.RunParticipants(nil, liveScope(t), test); err != nil {
				t.Fatalf("RunParticipants: %v", err)
			}
			want := suiteName
			if len(fake.statusCalls) != 1 || fake.statusCalls[0].PhaseName != want || !reflect.DeepEqual(fake.statusCalls[0].Tags, []string{liveScope(t).RunSelectionTag()}) {
				t.Errorf("status calls = %+v, want required %v alongside pipeline tags", fake.statusCalls, want)
			}
			if len(fake.participantCalls) != 1 || fake.participantCalls[0].PhaseName != want || !reflect.DeepEqual(fake.participantCalls[0].Tags, []string{liveScope(t).RunSelectionTag()}) {
				t.Errorf("participant calls = %+v, want required %v alongside pipeline tags", fake.participantCalls, want)
			}
		})
	}
}

func TestReadTestStatusesRefusesUnmappableEvents(t *testing.T) {
	// derived vocabulary and junk are equally unreadable: neither is ever
	// stored, so a read returning them is a producer bug
	for _, eventType := range []string{"ERRORED", "NONE", "WEIRD"} {
		fake := &fakeScreentest{testStatuses: []pipeline.PipelineTestStatus{
			{DatacenterNodeID: "d1", EventType: eventType, NumberOfRuns: 1},
		}}
		_, err := newPipelineEvidence(fake, fakeHistoryModule{}, locateByName).ReadTestStatuses(nil, liveScope(t), suite{ScriptName: "st", WorkflowName: "w"}, []NodeRef{{Hostname: "n1", DatacenterNodeID: "d1"}})
		if err == nil || !strings.Contains(err.Error(), "unmappable") {
			t.Errorf("event %q: err = %v, want an unmappable refusal", eventType, err)
		}
	}
}

func TestReadTestStatusesPropagatesReadErrors(t *testing.T) {
	fake := &fakeScreentest{statusErr: errBoom}
	if _, err := newPipelineEvidence(fake, fakeHistoryModule{}, locateByName).ReadTestStatuses(nil, liveScope(t), suite{ScriptName: "st", WorkflowName: "w"}, []NodeRef{{Hostname: "n1", DatacenterNodeID: "d1"}}); err == nil {
		t.Error("a status read failure was swallowed")
	}
}

func TestReadTestStatusesEmptyCohortReadsNothing(t *testing.T) {
	fake := &fakeScreentest{}
	statuses, err := newPipelineEvidence(fake, fakeHistoryModule{}, locateByName).ReadTestStatuses(nil, liveScope(t), suite{ScriptName: "st", WorkflowName: "w"}, nil)
	if err != nil || statuses != nil || len(fake.statusCalls) != 0 {
		t.Errorf("got %+v (err %v, calls %d), want no read for no nodes", statuses, err, len(fake.statusCalls))
	}
}

func TestRecordedStoriesPropagatesReadErrors(t *testing.T) {
	fake := &fakeScreentest{storyErr: errBoom}
	if _, err := newPipelineEvidence(fake, fakeHistoryModule{}, locateByName).RecordedStories(nil, liveScope(t), []string{"d1"}); err == nil {
		t.Error("a recorded-story read failure was swallowed")
	}
}

func TestRecordedStoriesMapsProjectionRows(t *testing.T) {
	reason := "failed MNST"
	createdAt := time.Unix(700, 0)
	fake := &fakeScreentest{lastTransitions: []pipeline.NodeLastTransition{
		{
			DatacenterNodeID:   "d1",
			CurrentPhase:       "MNST",
			CurrentPhaseStatus: pipeline.PhaseStatusFailed,
			TransitionType:     pipeline.NodeTransitionPhaseFailed,
			ReasonCode:         pipeline.ReasonCodeNone,
			Reason:             &reason,
			PassedPhases:       []pipeline.PhaseType{"SNST"},
			CreatedAt:          createdAt,
		},
		{
			DatacenterNodeID:   "d2",
			CurrentPhase:       "SNST",
			CurrentPhaseStatus: pipeline.PhaseStatusPassed,
			TransitionType:     pipeline.NodeTransitionPhasePassed,
			ReasonCode:         pipeline.ReasonCodeNone,
		},
	}}
	stories, err := newPipelineEvidence(fake, fakeHistoryModule{}, locateByName).RecordedStories(nil, liveScope(t), []string{"d1", "d2", "d3"})
	if err != nil {
		t.Fatalf("RecordedStories: %v", err)
	}
	want := RecordedStory{Transition: pipeline.NodeTransitionPhaseFailed, Phase: "MNST", Status: pipeline.PhaseStatusFailed, ReasonCode: pipeline.ReasonCodeNone, Reason: "failed MNST"}
	if !stories["d1"].storyContentEquals(want) {
		t.Errorf("d1 story = %+v, want %+v", stories["d1"], want)
	}
	if !stories["d1"].PassedPhases["SNST"] || stories["d1"].PassedPhases["MNST"] {
		t.Errorf("d1 verdict set = %+v, want exactly the row's passed phases", stories["d1"].PassedPhases)
	}
	if stories["d2"].Reason != "" {
		t.Errorf("d2 story = %+v, want an empty reason for a NULL column", stories["d2"])
	}
	if _, ok := stories["d3"]; ok {
		t.Errorf("d3 has a story; a node without a state row must be absent")
	}
}

// a projection row without identity or a node with two "current" stories is
// a store bug; consuming either would let the delta rule suppress a record
// it should write
func TestRecordedStoriesRefusesProducerBugs(t *testing.T) {
	row := func(id string) pipeline.NodeLastTransition {
		return pipeline.NodeLastTransition{
			DatacenterNodeID:   id,
			CurrentPhase:       "MNST",
			CurrentPhaseStatus: pipeline.PhaseStatusFailed,
			TransitionType:     pipeline.NodeTransitionPhaseFailed,
			ReasonCode:         pipeline.ReasonCodeNone,
		}
	}
	tests := []struct {
		name string
		rows []pipeline.NodeLastTransition
		want string
	}{
		{"no identity", []pipeline.NodeLastTransition{row("")}, "no datacenter node id"},
		{"duplicate node", []pipeline.NodeLastTransition{row("d1"), row("d1")}, "twice"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fake := &fakeScreentest{lastTransitions: tt.rows}
			_, err := newPipelineEvidence(fake, fakeHistoryModule{}, locateByName).RecordedStories(nil, liveScope(t), []string{"d1"})
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("err = %v, want it to say %q", err, tt.want)
			}
		})
	}
}

func TestRecordedStoriesChunksReads(t *testing.T) {
	ids := make([]string, readChunkSize+3)
	for i := range ids {
		ids[i] = fmt.Sprintf("d-%d", i)
	}
	fake := &fakeScreentest{}
	if _, err := newPipelineEvidence(fake, fakeHistoryModule{}, locateByName).RecordedStories(nil, liveScope(t), ids); err != nil {
		t.Fatalf("RecordedStories: %v", err)
	}
	if len(fake.storyCalls) != 2 {
		t.Errorf("calls = %d, want the read chunked", len(fake.storyCalls))
	}
	if fake.storyCalls[0].Scope != liveScope(t).Scope() {
		t.Errorf("scope = %+v, want the pipeline's", fake.storyCalls[0].Scope)
	}
	if !fake.storyCalls[0].ApplyResets {
		t.Error("ApplyResets = false, want the read to hide reset-disowned stories")
	}
}

func TestRoutedNodesAsksTheStoreForTheLatestHandoff(t *testing.T) {
	ids := make([]string, readChunkSize+3)
	for i := range ids {
		ids[i] = fmt.Sprintf("d-%d", i)
	}
	fake := &fakeScreentest{lastTransitions: []pipeline.NodeLastTransition{
		{DatacenterNodeID: "d-1", TransitionType: pipeline.NodeTransitionRoutedToBreakfix},
		{DatacenterNodeID: "d-2", TransitionType: pipeline.NodeTransitionMovedToNextPhaseReservation},
	}}
	routed, err := newPipelineEvidence(fake, fakeHistoryModule{}, locateByName).RoutedNodes(nil, liveScope(t), ids)
	if err != nil {
		t.Fatalf("RoutedNodes: %v", err)
	}
	if len(fake.storyCalls) != 2 {
		t.Fatalf("calls = %d, want the read chunked", len(fake.storyCalls))
	}
	call := fake.storyCalls[0]
	if fmt.Sprint(call.TransitionTypes) != "[ROUTED_TO_BREAKFIX ROUTED_TO_UNHEALTHY MOVED_TO_HEALTHY MOVED_TO_NEXT_PHASE_RESERVATION]" || !call.ApplyResets || call.IncludePassedPhases {
		t.Errorf("args = %+v, want the handoff set, reset-aware, with no pass-verdict join", call)
	}
	if fmt.Sprint(routed) != "map[d-1:true]" {
		t.Errorf("routed = %v, want only the node whose latest handoff is the routing", routed)
	}
}

func TestLockedNodes(t *testing.T) {
	fake := &fakeScreentest{lockedNodes: []pipeline.PipelineNodeLock{
		{Hostname: "n1", WorkflowID: "wf-1", RunID: "run-1"},
	}}
	locked, err := newScreentestLocks(fake).ReadLockHolders(nil, []string{"n1", "n2"})
	if err != nil {
		t.Fatalf("LockedNodes: %v", err)
	}
	if len(locked) != 1 || locked["n1"] != (lockHolder{WorkflowID: "wf-1", RunID: "run-1"}) {
		t.Errorf("locked = %+v, want n1's holder only; an unlocked node is absent", locked)
	}
}

func TestLockedNodesRefusesProducerBugs(t *testing.T) {
	fake := &fakeScreentest{lockedNodes: []pipeline.PipelineNodeLock{{WorkflowID: "wf-1"}}}
	if _, err := newScreentestLocks(fake).ReadLockHolders(nil, []string{"n1"}); err == nil {
		t.Error("a lock without a hostname was accepted")
	}
	fake = &fakeScreentest{lockErr: errBoom}
	if _, err := newScreentestLocks(fake).ReadLockHolders(nil, []string{"n1"}); err == nil {
		t.Error("a lock read error was swallowed")
	}
}

func TestLockedNodesEmptyCohortReadsNothing(t *testing.T) {
	locked, err := newScreentestLocks(&fakeScreentest{}).ReadLockHolders(nil, nil)
	if err != nil || locked != nil {
		t.Errorf("got %+v (err %v), want no read for no nodes", locked, err)
	}
}

func TestReadsRefuseNilResults(t *testing.T) {
	fake := &fakeScreentest{nilResults: true}
	reader := newPipelineEvidence(fake, fakeHistoryModule{}, locateByName)
	if _, err := reader.ReadTestStatuses(nil, liveScope(t), suite{ScriptName: "st", WorkflowName: "w"}, []NodeRef{{Hostname: "n1", DatacenterNodeID: "d1"}}); err == nil {
		t.Error("a nil status result was accepted; dereferencing it would kill the workflow")
	}
	if _, err := reader.RecordedStories(nil, liveScope(t), []string{"d1"}); err == nil {
		t.Error("a nil story result was accepted")
	}
}

// locateByName stands in for the platform's naming rule
func locateByName(hostname string) (NodeRef, error) {
	return NodeRef{Hostname: hostname, Domain: "dom-" + hostname, Rack: "rack-" + hostname}, nil
}

// the participation read is nomination evidence: identity holes are skipped
// (lossy by license), but shape violations are producer bugs. A row's place
// comes from the naming rule
func TestRunParticipantsGuards(t *testing.T) {
	fake := &fakeScreentest{runParticipants: []history.RunParticipant{
		{Hostname: "n1", DatacenterNodeID: "d1", LastEventAt: time.Unix(10, 0)},
		{Hostname: "n2", DatacenterNodeID: ""},
	}}
	participants, err := newPipelineEvidence(fake, fakeHistoryModule{}, locateByName).RunParticipants(nil, liveScope(t), suite{ScriptName: "st", WorkflowName: "snst"})
	if err != nil {
		t.Fatalf("RunParticipants: %v", err)
	}
	want := NodeRef{Hostname: "n1", DatacenterNodeID: "d1", Domain: "dom-n1", Rack: "rack-n1"}
	if len(participants) != 1 || participants[0].NodeRef != want {
		t.Errorf("participants = %+v, want n1 placed by naming and the identityless row skipped", participants)
	}
	for _, rows := range [][]history.RunParticipant{
		{{Hostname: "", DatacenterNodeID: "d1"}},
		{{Hostname: "n1", DatacenterNodeID: "d1"}, {Hostname: "n1", DatacenterNodeID: "d1b"}},
	} {
		fake.runParticipants = rows
		if _, err := newPipelineEvidence(fake, fakeHistoryModule{}, locateByName).RunParticipants(nil, liveScope(t), suite{ScriptName: "st", WorkflowName: "snst"}); err == nil {
			t.Errorf("rows %+v accepted; want a producer-bug refusal", rows)
		}
	}
}

// chunkedScreentest answers only the requested nodes, so a chunked read is
// judged on what each call actually carried
type chunkedScreentest struct {
	*fakeScreentest
	lockCalls [][]string
}

func (f *chunkedScreentest) GetPipelineTestStatuses(ctx workflow.Context, args pipeline.GetPipelineTestStatusesArgs) (*pipeline.GetPipelineTestStatusesResult, error) {
	result, err := f.fakeScreentest.GetPipelineTestStatuses(ctx, args)
	if err != nil || result == nil {
		return result, err
	}
	var answered []pipeline.PipelineTestStatus
	for _, status := range result.Statuses {
		if slices.Contains(args.DatacenterNodeIDs, status.DatacenterNodeID) {
			answered = append(answered, status)
		}
	}
	return &pipeline.GetPipelineTestStatusesResult{Statuses: answered}, nil
}

func (f *chunkedScreentest) GetLockedNodes(_ workflow.Context, hostnames []string) ([]pipeline.PipelineNodeLock, error) {
	f.lockCalls = append(f.lockCalls, hostnames)
	var answered []pipeline.PipelineNodeLock
	for _, lock := range f.lockedNodes {
		if slices.Contains(hostnames, lock.Hostname) {
			answered = append(answered, lock)
		}
	}
	return answered, nil
}

// chunkedHistory answers only the requested hostnames and counts calls
type chunkedHistory struct {
	events map[string]map[string]*nodehistory.NodeHistory
	calls  [][]string
}

func (f *chunkedHistory) LastEventsByTypeForWorkflow(_ workflow.Context, hostnames []string, _ []string) (map[string]map[string]*nodehistory.NodeHistory, error) {
	f.calls = append(f.calls, hostnames)
	out := map[string]map[string]*nodehistory.NodeHistory{}
	for _, hostname := range hostnames {
		if byType, ok := f.events[hostname]; ok {
			out[hostname] = byType
		}
	}
	return out, nil
}

func wantChunkedCalls(t *testing.T, read string, sizes []int, total int) {
	t.Helper()
	want := (total + readChunkSize - 1) / readChunkSize
	if len(sizes) != want {
		t.Fatalf("%s calls = %d, want %d for %d inputs", read, len(sizes), want, total)
	}
	sum := 0
	for _, size := range sizes {
		if size > readChunkSize {
			t.Errorf("%s call carried %d inputs, over the chunk of %d", read, size, readChunkSize)
		}
		sum += size
	}
	if sum != total {
		t.Errorf("%s calls carried %d inputs, want each of the %d once", read, sum, total)
	}
}

// the status read splits into chunks and merges to what one call answers; a
// repeated id is read once, so no chunk boundary can double its answer
func TestReadTestStatusesChunksReads(t *testing.T) {
	count := readChunkSize*2 + 1
	nodes := make([]NodeRef, 0, count+1)
	var rows []pipeline.PipelineTestStatus
	want := map[string]nodeTestStatus{}
	for i := range count {
		id := fmt.Sprintf("d-%04d", i)
		nodes = append(nodes, NodeRef{Hostname: fmt.Sprintf("n-%04d", i), DatacenterNodeID: id})
		if i%2 == 0 {
			rows = append(rows, pipeline.PipelineTestStatus{DatacenterNodeID: id, EventType: "PASSED", NumberOfRuns: 1})
			want[id] = nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1, RunsByEvent: map[history.EventType]int{}}
		}
	}
	nodes = append(nodes, nodes[0])
	fake := &chunkedScreentest{fakeScreentest: &fakeScreentest{testStatuses: rows}}
	got, err := newPipelineEvidence(fake, fakeHistoryModule{}, locateByName).ReadTestStatuses(nil, liveScope(t), suite{ScriptName: "st", WorkflowName: "w"}, nodes)
	if err != nil {
		t.Fatalf("ReadTestStatuses: %v", err)
	}
	sizes := make([]int, 0, len(fake.statusCalls))
	for _, call := range fake.statusCalls {
		sizes = append(sizes, len(call.DatacenterNodeIDs))
	}
	wantChunkedCalls(t, "status", sizes, count)
	if !reflect.DeepEqual(got, want) {
		t.Errorf("statuses = %d entries, want the %d one call answers", len(got), len(want))
	}
}

func TestRemediationEventsChunksReads(t *testing.T) {
	count := readChunkSize*2 + 1
	hostnames := make([]string, 0, count)
	events := map[string]map[string]*nodehistory.NodeHistory{}
	want := map[string]remediationEvents{}
	for i := range count {
		hostname := fmt.Sprintf("n-%04d", i)
		hostnames = append(hostnames, hostname)
		if i%3 == 0 {
			at := time.Unix(int64(i), 0)
			events[hostname] = map[string]*nodehistory.NodeHistory{nodehistory.ENTERED_BREAKFIX: {Hostname: hostname, OccurredAt: at}}
			want[hostname] = remediationEvents{EnteredAt: at}
		}
	}
	fake := &chunkedHistory{events: events}
	got, err := newPipelineEvidence(&fakeScreentest{}, fake, locateByName).RemediationEvents(nil, hostnames)
	if err != nil {
		t.Fatalf("RemediationEvents: %v", err)
	}
	sizes := make([]int, 0, len(fake.calls))
	for _, call := range fake.calls {
		sizes = append(sizes, len(call))
	}
	wantChunkedCalls(t, "remediation", sizes, count)
	if !reflect.DeepEqual(got, want) {
		t.Errorf("events = %d entries, want the %d one call answers", len(got), len(want))
	}
}

func TestReadLockHoldersChunksReads(t *testing.T) {
	count := readChunkSize*2 + 1
	hostnames := make([]string, 0, count)
	var locks []pipeline.PipelineNodeLock
	want := map[string]lockHolder{}
	for i := range count {
		hostname := fmt.Sprintf("n-%04d", i)
		hostnames = append(hostnames, hostname)
		if i%5 == 0 {
			holder := lockHolder{WorkflowID: "wf-" + hostname, RunID: "run-" + hostname}
			locks = append(locks, pipeline.PipelineNodeLock{Hostname: hostname, WorkflowID: holder.WorkflowID, RunID: holder.RunID})
			want[hostname] = holder
		}
	}
	fake := &chunkedScreentest{fakeScreentest: &fakeScreentest{lockedNodes: locks}}
	got, err := newScreentestLocks(fake).ReadLockHolders(nil, hostnames)
	if err != nil {
		t.Fatalf("ReadLockHolders: %v", err)
	}
	sizes := make([]int, 0, len(fake.lockCalls))
	for _, call := range fake.lockCalls {
		sizes = append(sizes, len(call))
	}
	wantChunkedCalls(t, "lock", sizes, count)
	if !reflect.DeepEqual(got, want) {
		t.Errorf("locks = %d entries, want the %d one call answers", len(got), len(want))
	}
}

// the marks read maps each row by node id, with its routing when it has one
func TestPipelineEvidenceMapsRetestMarkRows(t *testing.T) {
	at, routed := time.Unix(5000, 0), time.Unix(4000, 0)
	fake := &fakeScreentest{storeRetestMarks: []pipeline.PipelineRetestMarks{{DatacenterNodeID: "d-n1", ResetAt: at, RoutedAt: &routed}}}
	evidence := newPipelineEvidence(fake, fakeHistoryModule{}, locateByName)
	marks, err := evidence.RetestMarks(nil, liveScope(t), pipeline.PhaseSNST, []string{"d-n1", "d-n2"})
	if err != nil {
		t.Fatalf("RetestMarks: %v", err)
	}
	if got := marks["d-n1"]; !got.ResetAt.Equal(at) || !got.RoutedAt.Equal(routed) || len(marks) != 1 {
		t.Errorf("marks = %v, want d-n1 alone with its reset and routing", marks)
	}
}

// a seam answering nothing, or a row without an id, is a producer bug
func TestPipelineEvidenceRefusesBrokenRetestMarkReads(t *testing.T) {
	cases := map[string]*fakeScreentest{
		"no result":     {nilResults: true},
		"a keyless row": {storeRetestMarks: []pipeline.PipelineRetestMarks{{ResetAt: time.Unix(1, 0)}}},
		"a read error":  {storeRetestMarksErr: errBoom},
	}
	for name, fake := range cases {
		t.Run(name, func(t *testing.T) {
			evidence := newPipelineEvidence(fake, fakeHistoryModule{}, locateByName)
			if _, err := evidence.RetestMarks(nil, liveScope(t), pipeline.PhaseSNST, []string{"d-n1"}); err == nil {
				t.Error("a broken retest marks read was accepted")
			}
		})
	}
}
