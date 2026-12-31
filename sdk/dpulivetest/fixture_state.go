// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package dpulivetest

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"reflect"
	"slices"
	"sync"
	"time"

	nicopb "github.com/NVIDIA/infra-controller/rest-api/proto/core/gen/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/nico"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dpurecovery"
)

type fixture struct {
	cfg                                             Config
	core                                            nicopb.ForgeClient
	http                                            *http.Client
	mu                                              sync.Mutex
	opMu                                            sync.Mutex
	active                                          *Case
	powers, sets, attempts                          int
	actionStarted, accepted, failReads, quarantined bool
	submittedAt                                     time.Time
	relay                                           *mqttRelay
	kube                                            kubeFixture
	originalConfig                                  string
	replicas                                        int
	applied                                         []string
	beforeID                                        string
}

func newFixture(cfg Config, core nicopb.ForgeClient) *fixture {
	return &fixture{cfg: cfg, core: core, http: &http.Client{Timeout: 20 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}, relay: newRelay(cfg), kube: kubeFixture{cfg: cfg.Fixture}}
}

func dialFixtureCore(cfg Config) (nicopb.ForgeClient, func(), error) {
	t, err := loadTLS(cfg.Fixture.GRPCTLS)
	if err != nil {
		return nil, nil, err
	}
	conn, err := grpc.NewClient(cfg.Fixture.GRPCUpstream, grpc.WithTransportCredentials(credentials.NewTLS(t)), grpc.WithDisableRetry())
	if err != nil {
		return nil, nil, err
	}
	return nicopb.NewForgeClient(conn), func() { _ = conn.Close() }, nil
}

func (f *fixture) target() (Case, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.active == nil {
		return Case{}, false
	}
	return *f.active, true
}

func (f *fixture) read(ctx context.Context, path string, out any) error {
	ref, err := url.Parse(path)
	if err != nil {
		return err
	}
	code, raw, err := f.upstream(ctx, http.MethodGet, ref.Path, ref.RawQuery, nil, "")
	if err != nil {
		return err
	}
	if code != http.StatusOK {
		return errors.New("authoritative NICo read rejected")
	}
	return json.Unmarshal(raw, out)
}

func (f *fixture) physicalSnapshot(ctx context.Context, tc Case) (Snapshot, error) {
	var host nico.Machine
	if err := f.read(ctx, "machine/"+url.PathEscape(tc.HostID), &host); err != nil {
		return Snapshot{}, err
	}
	if host.ID != tc.HostID || host.SiteID != tc.SiteID {
		return Snapshot{}, errors.New("authoritative host/site mismatch")
	}
	ids := []*nicopb.MachineId{{Id: tc.HostID}}
	for _, id := range tc.DpuIDs {
		ids = append(ids, &nicopb.MachineId{Id: id})
	}
	machines, err := f.core.FindMachinesByIds(ctx, &nicopb.MachinesByIdsRequest{MachineIds: ids})
	if err != nil {
		return Snapshot{}, errors.New("authoritative Core inventory read failed")
	}
	byID := map[string]*nicopb.Machine{}
	for _, m := range machines.GetMachines() {
		if byID[m.GetId().GetId()] != nil {
			return Snapshot{}, errors.New("duplicate authoritative machine")
		}
		byID[m.GetId().GetId()] = m
	}
	coreHost := byID[tc.HostID]
	if coreHost == nil || coreHost.GetMachineType() != nicopb.MachineType_HOST {
		return Snapshot{}, errors.New("authoritative host type mismatch")
	}
	scope := []string{}
	for _, id := range coreHost.GetStatus().GetAssociatedDpuMachineIds() {
		scope = append(scope, id.GetId())
	}
	if tc.Action == "firmware" {
		expected := slices.Clone(tc.DpuIDs)
		slices.Sort(expected)
		slices.Sort(scope)
		if !slices.Equal(expected, scope) {
			return Snapshot{}, errors.New("firmware target is not the full authoritative DPU set")
		}
	}
	instances, err := f.core.FindInstanceByMachineID(ctx, &nicopb.MachineId{Id: tc.HostID})
	if err != nil || instances == nil {
		return Snapshot{}, errors.New("authoritative instance lookup failed")
	}
	pending, err := f.core.ListDpuWaitingForReprovisioning(ctx, &nicopb.DpuReprovisioningListRequest{})
	if err != nil || pending == nil {
		return Snapshot{}, errors.New("authoritative pending-work lookup failed")
	}
	s := Snapshot{DataHall: tc.DataHall, SiteID: tc.SiteID, HostID: tc.HostID, DpuIDs: tc.DpuIDs, Enabled: true, Assigned: host.InstanceID != "" || host.TenantID != "" || host.Instance != nil || len(instances.GetInstances()) > 0, Ready: slices.Contains(tc.HostReadyStates, coreHost.GetState())}
	for _, item := range pending.GetDpus() {
		if slices.Contains(scope, item.GetId().GetId()) {
			s.Ready = false
		}
	}
	if host.Health != nil {
		for _, alert := range host.Health.Alerts {
			if alert != nil && alert.ID == "HostUpdateInProgress" && slices.Contains(alert.Classifications, "PreventAllocations") && !host.IsUsableByTenant {
				s.Protected = true
			}
		}
	}
	for _, id := range tc.DpuIDs {
		m := byID[id]
		if m == nil || m.GetMachineType() != nicopb.MachineType_DPU || !slices.Contains(scope, id) {
			return s, errors.New("authoritative DPU identity mismatch")
		}
		a, b := m.GetAssociatedHostMachineId().GetId(), m.GetStatus().GetAssociatedHostMachineId().GetId() //nolint:SA1019 // The check covers the old and the new field.
		if (a == "" && b == "") || (a != "" && a != tc.HostID) || (b != "" && b != tc.HostID) {
			return s, errors.New("authoritative DPU/host relationship mismatch")
		}
		if !slices.Contains(tc.ReadyStates, m.GetState()) {
			s.Ready = false
		}
		var inventory nico.DpuMachine
		if err = f.read(ctx, "dpu/"+url.PathEscape(id)+"?siteId="+url.QueryEscape(tc.SiteID), &inventory); err != nil {
			return s, err
		}
		if inventory.ID != id || inventory.HostMachineID != tc.HostID || inventory.SiteID != tc.SiteID {
			return s, errors.New("authoritative REST DPU scope mismatch")
		}
		if !slices.Contains(tc.ReadyStates, inventory.State) {
			s.Ready = false
		}
		if tc.Action == "firmware" {
			for component, version := range tc.ExpectedVersions {
				if !slices.ContainsFunc(inventory.SoftwareComponents, func(c nico.DpuMachineSoftwareComponent) bool { return c.Name == component && c.Version == version }) {
					s.Ready = false
				}
			}
		}
		var reports []*nico.MachineHealthReport
		if err = f.read(ctx, "machine/"+url.PathEscape(id)+"/health-report", &reports); err != nil {
			return s, err
		}
		age, parseErr := time.ParseDuration(tc.MaxHealthAge)
		if parseErr != nil || age <= 0 {
			return s, fmt.Errorf("invalid health age %q", tc.MaxHealthAge)
		}
		now := time.Now().UTC()
		d := nico.DpuRecoveryDpu{ObservedAt: m.GetStatus().GetLastObservationTime().AsTime(), HealthReports: reports}
		if verifyHealth(tc, d, &dpurecovery.Result{StartedAt: now.Add(-age), VerifiedAt: now}) != nil {
			s.Ready = false
		}
	}
	s.Revision, err = f.kube.revision(ctx)
	if err != nil {
		return s, err
	}
	s.ObservedAt = time.Now().UTC()
	f.mu.Lock()
	s.PowerSubmissions = f.powers
	s.FirmwareSubmissions = f.sets
	s.DispatchAttempts = f.attempts
	s.UpstreamAccepted = f.accepted
	s.Enabled = f.originalConfig == ""
	s.FixtureFaults = slices.Clone(f.applied)
	f.mu.Unlock()
	return s, nil
}

func (f *fixture) recordFault(name string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !slices.Contains(f.applied, name) {
		f.applied = append(f.applied, name)
	}
}

func (f *fixture) operation(ctx context.Context, r AdapterRequest) (Snapshot, error) {
	if r.Operation != "cleanup" {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, f.cfg.ApprovedUntil)
		defer cancel()
	}
	f.opMu.Lock()
	defer f.opMu.Unlock()
	approved := false
	for _, tc := range f.cfg.Cases {
		if reflect.DeepEqual(tc, r.Case) {
			approved = true
		}
	}
	if !approved || r.Case.DataHall != f.cfg.Fixture.DataHall {
		return Snapshot{}, errors.New("fixture request is outside the approved target plan")
	}
	if r.Operation != "cleanup" && !f.cfg.ApprovedUntil.After(time.Now()) {
		return Snapshot{}, errors.New("fixture approval expired")
	}
	tc := r.Case
	if r.Operation == "prepare" {
		return f.prepare(ctx, tc)
	}
	active, ok := f.target()
	if !ok {
		if r.Operation == "cleanup" {
			return f.physicalSnapshot(ctx, tc)
		}
		return Snapshot{}, errors.New("no active fixture case")
	}
	if !reflect.DeepEqual(active, tc) {
		return Snapshot{}, errors.New("fixture operation does not own the active case")
	}
	if f.quarantined && r.Operation != "cleanup" {
		return Snapshot{}, errors.New("restored fixture journal permits cleanup only; operator review required")
	}
	switch r.Operation {
	case "inject":
		f.mu.Lock()
		accepted := f.accepted
		f.mu.Unlock()
		if !accepted {
			return Snapshot{}, errors.New("injection requires upstream acceptance")
		}
		switch tc.Scenario {
		case "nico_failure":
			f.mu.Lock()
			f.failReads = true
			f.applied = append(f.applied, "nico-read-failure-armed")
			f.mu.Unlock()
		case "mqtt_reconnect":
			id, err := f.relay.block()
			if err != nil {
				return Snapshot{}, err
			}
			f.beforeID = id
			f.recordFault("mqtt-disconnect")
		case "worker_failover":
			id, err := f.kube.failover(ctx, r.WorkerIdentity)
			if err != nil {
				return Snapshot{}, err
			}
			f.beforeID = id
			f.recordFault("worker-failover")
		case "deployment_restart":
			d, err := f.kube.deployment(ctx)
			if err != nil {
				return Snapshot{}, err
			}
			id, err := f.kube.instanceIDs(ctx)
			if err != nil {
				return Snapshot{}, err
			}
			if d.Spec.Replicas < 1 {
				return Snapshot{}, errors.New("deployment already stopped")
			}
			f.mu.Lock()
			f.replicas = d.Spec.Replicas
			f.mu.Unlock()
			f.beforeID = id
			if err = f.checkpoint(); err != nil {
				return Snapshot{}, err
			}
			if err = f.kube.scale(ctx, 0); err != nil {
				return Snapshot{}, err
			}
			if err = f.kube.waitStopped(ctx); err != nil {
				return Snapshot{}, err
			}
			f.recordFault("deployment-stop")
		default:
			return Snapshot{}, errors.New("unsupported infrastructure injection")
		}
	case "resume":
		switch tc.Scenario {
		case "mqtt_reconnect":
			f.relay.unblock()
		case "deployment_restart":
			if err := f.kube.resume(ctx, f.replicas); err != nil {
				return Snapshot{}, err
			}
		}
		if tc.Scenario == "worker_failover" || tc.Scenario == "deployment_restart" {
			if err := f.kube.ready(ctx); err != nil {
				return Snapshot{}, err
			}
		}
	case "cleanup":
		return f.cleanup(ctx, tc)
	case "observe":
	default:
		return Snapshot{}, errors.New("unknown fixture operation")
	}
	snapshot, err := f.physicalSnapshot(ctx, tc)
	if err != nil {
		return snapshot, err
	}
	snapshot.BeforeID = f.beforeID
	if r.Operation == "resume" {
		if tc.Scenario == "mqtt_reconnect" {
			snapshot.AfterID, err = f.relay.waitConnected(ctx, f.beforeID)
		} else {
			snapshot.AfterID, err = f.kube.instanceIDs(ctx)
		}
	}
	return snapshot, err
}

func (f *fixture) configureHTTP() error {
	t, err := loadTLS(f.cfg.Fixture.RESTTLS)
	if err != nil {
		return err
	}
	if t == nil {
		t = &tls.Config{MinVersion: tls.VersionTLS12}
	}
	f.http.Transport = &http.Transport{TLSClientConfig: t}
	return nil
}
