// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package ocicomputesim

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/oracle/oci-go-sdk/v65/common"
	"github.com/oracle/oci-go-sdk/v65/core"

	ocisim "github.com/dsx-ai-factory/remediation-orchestrator/integration/sim/oci"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/oci/ocicompute"
)

var (
	TenancyID          = "some-tenancy-id"
	compartmentId      = "ocid1.compartment.oc1..aaaaaaaa3zmtgebmggc3wfz7lmhtuorqnu5dcnvs2d3tko3qv3amkg2e5dbq"
	availabilityDomain = "rWUM:AP-SYDNEY-1-AD-1"
	gpuMemoryFabricId  = "ocid1.computegpumemoryfabric.oc1.ap-sydney-1.amaaaaaa77777777777777777777777777777777"

	numInstances = 5
)

type OCIComputeSimulator struct {
	mux *http.ServeMux

	compartmentOCIDs []string

	instances         map[string]*core.Instance
	computeHosts      map[string]*core.ComputeHost
	gmcs              map[string]*core.ComputeGpuMemoryCluster
	gmfs              map[string]*core.ComputeGpuMemoryFabric
	maintenanceEvents map[string]*core.InstanceMaintenanceEvent

	terminateRequests []TerminateInstanceRequest

	privateKeyPath string

	NumInstances int
}

func fakeCompartmentOCIDs() []string {
	return []string{compartmentId}
}

func fakeInstances() map[string]*core.Instance {
	instances := make(map[string]*core.Instance)

	for i := range numInstances {
		instanceId := fmt.Sprintf("instance-%d", i)

		instances[instanceId] = &core.Instance{
			AvailabilityDomain: &availabilityDomain,
			CompartmentId:      &compartmentId,
			DisplayName:        &instanceId,
			DefinedTags:        make(map[string]map[string]interface{}),
			Id:                 &instanceId,
			LifecycleState:     core.InstanceLifecycleStateRunning,
		}
	}

	return instances
}

func fakeComputeHosts() map[string]*core.ComputeHost {
	hosts := make(map[string]*core.ComputeHost)

	for i := range numInstances {
		hostId := fmt.Sprintf("host-%d", i)
		instanceId := fmt.Sprintf("instance-%d", i)

		hosts[hostId] = &core.ComputeHost{
			Id:                 &hostId,
			InstanceId:         &instanceId,
			AvailabilityDomain: &availabilityDomain,
			CompartmentId:      &compartmentId,
			DisplayName:        &hostId,
			GpuMemoryFabricId:  &gpuMemoryFabricId,
			Health:             core.ComputeHostHealthHealthy,
			LifecycleState:     core.ComputeHostLifecycleStateOccupied,
		}
	}

	return hosts
}

func fakeGmfs() map[string]*core.ComputeGpuMemoryFabric {
	return map[string]*core.ComputeGpuMemoryFabric{
		gpuMemoryFabricId: {
			Id:             &gpuMemoryFabricId,
			CompartmentId:  &compartmentId,
			DisplayName:    &gpuMemoryFabricId,
			FabricHealth:   core.ComputeGpuMemoryFabricFabricHealthHealthy,
			LifecycleState: core.ComputeGpuMemoryFabricLifecycleStateOccupied,
		},
	}
}

func fakeGmcs() map[string]*core.ComputeGpuMemoryCluster {
	return map[string]*core.ComputeGpuMemoryCluster{
		"gmc-0": {
			Id:            common.String("gmc-0"),
			CompartmentId: common.String(compartmentId),
			DisplayName:   common.String("gmc-0"),
			DefinedTags:   map[string]map[string]interface{}{},
		},
	}
}

func fakeMaintenanceEvents() map[string]*core.InstanceMaintenanceEvent {
	timeWindowStart := time.Now().Add(time.Hour * 24)

	return map[string]*core.InstanceMaintenanceEvent{
		"maintenance-event-0": {
			Id:                  common.String("maintenance-event-0"),
			InstanceId:          common.String("instance-0"),
			CompartmentId:       &compartmentId,
			MaintenanceCategory: core.InstanceMaintenanceEventMaintenanceCategoryMandatory,
			MaintenanceReason:   core.InstanceMaintenanceEventMaintenanceReasonEnvironmentalFactors,
			InstanceAction:      core.InstanceMaintenanceEventInstanceActionTerminate,
			TimeWindowStart:     &common.SDKTime{Time: timeWindowStart},
			CanReschedule:       common.Bool(false),
			Description:         common.String("This is a test maintenance event."),
			LifecycleState:      core.InstanceMaintenanceEventLifecycleStateScheduled,
			CreatedBy:           core.InstanceMaintenanceEventCreatedBySystem,
			CorrelationToken:    nil,
			DisplayName:         nil,
		},
		"maintenance-event-1": {
			Id:                  common.String("maintenance-event-1"),
			InstanceId:          common.String("instance-1"),
			CompartmentId:       &compartmentId,
			MaintenanceCategory: core.InstanceMaintenanceEventMaintenanceCategoryOptional,
			MaintenanceReason:   core.InstanceMaintenanceEventMaintenanceReasonEnvironmentalFactors,
			InstanceAction:      core.InstanceMaintenanceEventInstanceActionTerminate,
			TimeWindowStart:     &common.SDKTime{Time: timeWindowStart},
			CanReschedule:       common.Bool(true),
			Description:         nil,
			LifecycleState:      core.InstanceMaintenanceEventLifecycleStateScheduled,
			CreatedBy:           core.InstanceMaintenanceEventCreatedBySystem,
			DisplayName:         common.String("TERMINATE"),
			CorrelationToken:    common.String("correlation-token-1"),
		},
	}
}

func NewOCIComputeSimulator(t *testing.T) (*OCIComputeSimulator, error) {
	sim := &OCIComputeSimulator{
		compartmentOCIDs:  fakeCompartmentOCIDs(),
		instances:         fakeInstances(),
		computeHosts:      fakeComputeHosts(),
		gmcs:              fakeGmcs(),
		gmfs:              fakeGmfs(),
		maintenanceEvents: fakeMaintenanceEvents(),
		NumInstances:      numInstances,
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /20160918/instances/{instanceId}", sim.getInstance)
	mux.HandleFunc("PUT /20160918/instances/{instanceId}", sim.updateInstance)
	mux.HandleFunc("DELETE /20160918/instances/{instanceId}", sim.terminateInstance)
	mux.HandleFunc("GET /20160918/computeHosts", sim.listComputeHosts)
	mux.HandleFunc("GET /20160918/computeGpuMemoryClusters/{computeGpuMemoryClusterId}", sim.getComputeGpuMemoryCluster)
	mux.HandleFunc("PUT /20160918/computeGpuMemoryClusters/{computeGpuMemoryClusterId}", sim.updateComputeGpuMemoryCluster)
	mux.HandleFunc("GET /20160918/computeGpuMemoryFabrics/{computeGpuMemoryFabricId}", sim.getComputeGpuMemoryFabric)
	mux.HandleFunc("GET /20160918/computeGpuMemoryFabrics", sim.listComputeGpuMemoryFabrics)
	mux.HandleFunc("GET /20160918/instanceMaintenanceEvents", sim.listInstanceMaintenanceEvents)
	mux.HandleFunc("GET /20160918/instanceMaintenanceEvents/{instanceMaintenanceEventId}", sim.getInstanceMaintenanceEvent)

	privateKeyPath, err := ocisim.WriteFakePrivateKey(t)
	if err != nil {
		return nil, fmt.Errorf("failed to write fake private key: %v", err)
	}

	sim.mux = mux
	sim.privateKeyPath = privateKeyPath
	return sim, nil
}

func (s *OCIComputeSimulator) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mux.ServeHTTP(w, r)
}

func formatTOMLStringArray(values []string) string {
	quoted := make([]string, len(values))
	for i, v := range values {
		quoted[i] = fmt.Sprintf("%q", v)
	}
	return "[" + strings.Join(quoted, ", ") + "]"
}

func (s *OCIComputeSimulator) AdditionalModuleConfig(handlerAddress string) (string, string) {
	return "ocicompute", fmt.Sprintf(`
tenancy_ocid = "%s"
instance_compartment_ocids = %s
region = "ap-sydney-1"
user_ocid = "user_ocid"
fingerprint = "fingerprint"
private_key_file_path = "%s"
compute_api_endpoint_override = "http://%s"
activity_initial_sleep_duration_override = "1ms"
poll_interval = "5m"
`, TenancyID, formatTOMLStringArray(s.compartmentOCIDs), s.privateKeyPath, handlerAddress)
}

func decodeRequest(r *http.Request, v interface{}) error {
	if err := r.ParseForm(); err != nil {
		return fmt.Errorf("failed to parse request form: %v", err)
	}
	m := map[string]any{}
	for k, v := range r.Form {
		if k == "limit" {
			limit, err := strconv.Atoi(v[0])
			if err != nil {
				return fmt.Errorf("failed to parse limit: %v", err)
			}
			m[k] = limit
			continue
		}
		m[k] = v[0]
	}
	b, err := json.Marshal(m)
	if err != nil {
		return fmt.Errorf("failed to marshal request form: %v", err)
	}
	return json.Unmarshal(b, v)
}

func (s *OCIComputeSimulator) getInstance(w http.ResponseWriter, r *http.Request) {
	instanceID := r.PathValue("instanceId")

	instance, ok := s.instances[instanceID]
	if !ok {
		http.Error(w, fmt.Sprintf("instance %s not found", instanceID), http.StatusNotFound)
		return
	}

	b, err := json.Marshal(instance)
	if err != nil {
		http.Error(w, fmt.Sprintf("failed to marshal instance %s: %v", instanceID, err), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.Write(b)
}

func (s *OCIComputeSimulator) updateInstance(w http.ResponseWriter, r *http.Request) {
	instanceID := r.PathValue("instanceId")

	instance, ok := s.instances[instanceID]
	if !ok {
		http.Error(w, fmt.Sprintf("instance %s not found", instanceID), http.StatusNotFound)
		return
	}

	var update core.UpdateInstanceDetails
	if err := json.NewDecoder(r.Body).Decode(&update); err != nil {
		http.Error(w, fmt.Sprintf("failed to decode instance update details for instance %s: %v", instanceID, err), http.StatusBadRequest)
		return
	}

	if update.CapacityReservationId != nil {
		instance.CapacityReservationId = update.CapacityReservationId
	}
	if update.DefinedTags != nil {
		instance.DefinedTags = update.DefinedTags
	}
	if update.SecurityAttributes != nil {
		instance.SecurityAttributes = update.SecurityAttributes
	}
	if update.DisplayName != nil {
		instance.DisplayName = update.DisplayName
	}
	if update.FreeformTags != nil {
		instance.FreeformTags = update.FreeformTags
	}
	if update.AgentConfig != nil {
		if update.AgentConfig.IsMonitoringDisabled != nil {
			instance.AgentConfig.IsMonitoringDisabled = update.AgentConfig.IsMonitoringDisabled
		}
		if update.AgentConfig.IsManagementDisabled != nil {
			instance.AgentConfig.IsManagementDisabled = update.AgentConfig.IsManagementDisabled
		}
		if update.AgentConfig.AreAllPluginsDisabled != nil {
			instance.AgentConfig.AreAllPluginsDisabled = update.AgentConfig.AreAllPluginsDisabled
		}
		if update.AgentConfig.PluginsConfig != nil {
			instance.AgentConfig.PluginsConfig = update.AgentConfig.PluginsConfig
		}
	}
	if update.Metadata != nil {
		instance.Metadata = update.Metadata
	}
	if update.ExtendedMetadata != nil {
		instance.ExtendedMetadata = update.ExtendedMetadata
	}
	if update.Shape != nil {
		instance.Shape = update.Shape
	}
	if update.ShapeConfig != nil {
		if update.ShapeConfig.Ocpus != nil {
			instance.ShapeConfig.Ocpus = update.ShapeConfig.Ocpus
		}
		if update.ShapeConfig.Vcpus != nil {
			instance.ShapeConfig.Vcpus = update.ShapeConfig.Vcpus
		}
		if update.ShapeConfig.MemoryInGBs != nil {
			instance.ShapeConfig.MemoryInGBs = update.ShapeConfig.MemoryInGBs
		}
		if update.ShapeConfig.BaselineOcpuUtilization != "" {
			instance.ShapeConfig.BaselineOcpuUtilization = core.InstanceShapeConfigBaselineOcpuUtilizationEnum(update.ShapeConfig.BaselineOcpuUtilization)
		}
		if update.ShapeConfig.Nvmes != nil {
			instance.ShapeConfig.LocalDisks = update.ShapeConfig.Nvmes
			sizeGB := float32(*update.ShapeConfig.Nvmes) * 6.8 * 1000
			instance.ShapeConfig.LocalDisksTotalSizeInGBs = &sizeGB
		}
	}
	instance.SourceDetails = update.SourceDetails
	if update.InstanceOptions != nil {
		if update.InstanceOptions.AreLegacyImdsEndpointsDisabled != nil {
			instance.InstanceOptions.AreLegacyImdsEndpointsDisabled = update.InstanceOptions.AreLegacyImdsEndpointsDisabled
		}
	}
	if update.FaultDomain != nil {
		instance.FaultDomain = update.FaultDomain
	}
	if update.LaunchOptions != nil {
		if update.LaunchOptions.BootVolumeType != "" {
			instance.LaunchOptions.BootVolumeType = core.LaunchOptionsBootVolumeTypeEnum(update.LaunchOptions.BootVolumeType)
		}
		if update.LaunchOptions.NetworkType != "" {
			instance.LaunchOptions.NetworkType = core.LaunchOptionsNetworkTypeEnum(update.LaunchOptions.NetworkType)
		}
		if update.LaunchOptions.IsPvEncryptionInTransitEnabled != nil {
			instance.LaunchOptions.IsPvEncryptionInTransitEnabled = update.LaunchOptions.IsPvEncryptionInTransitEnabled
		}
	}
	if update.AvailabilityConfig != nil {
		if update.AvailabilityConfig.IsLiveMigrationPreferred != nil {
			instance.AvailabilityConfig.IsLiveMigrationPreferred = update.AvailabilityConfig.IsLiveMigrationPreferred
		}
		if update.AvailabilityConfig.RecoveryAction != "" {
			instance.AvailabilityConfig.RecoveryAction = core.InstanceAvailabilityConfigRecoveryActionEnum(update.AvailabilityConfig.RecoveryAction)
		}
	}
	if update.TimeMaintenanceRebootDue != nil {
		instance.TimeMaintenanceRebootDue = update.TimeMaintenanceRebootDue
	}
	if update.DedicatedVmHostId != nil {
		instance.DedicatedVmHostId = update.DedicatedVmHostId
	}

	if tags, ok := update.DefinedTags[ocicompute.InstanceTagComputeInstanceHostActionsKey]; ok {
		if status, ok := tags[ocicompute.InstanceTagCustomerReportedHostStatusKey]; ok {
			if status == ocicompute.InstanceTagCustomerReportedStatusUnhealthyValue {
				computeHost, err := s.GetComputeHostForInstance(instanceID)
				if err != nil {
					http.Error(w, fmt.Sprintf("failed to get compute host for instance %s: %v", instanceID, err), http.StatusInternalServerError)
					return
				}
				computeHost.LifecycleState = core.ComputeHostLifecycleStateUnavailable
				computeHost.Health = core.ComputeHostHealthUnhealthy
				computeHost.InstanceId = nil
				delete(s.instances, instanceID)
			}
		}
	}

	b, err := json.Marshal(instance)
	if err != nil {
		http.Error(w, fmt.Sprintf("failed to marshal instance %s: %v", instanceID, err), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.Write(b)
}

// TerminateInstanceRequest captures what Remediation Orchestrator asked OCI to do with an instance and
// its volumes. Volume disposition is decided entirely by these query parameters, so
// recording them is the only way a test can observe it.
type TerminateInstanceRequest struct {
	InstanceOCID                       string
	PreserveBootVolume                 *bool
	PreserveDataVolumesCreatedAtLaunch *bool
}

func (s *OCIComputeSimulator) terminateInstance(w http.ResponseWriter, r *http.Request) {
	instanceID := r.PathValue("instanceId")

	instance, ok := s.instances[instanceID]
	if !ok {
		http.Error(w, fmt.Sprintf("instance %s not found", instanceID), http.StatusNotFound)
		return
	}

	req := TerminateInstanceRequest{InstanceOCID: instanceID}
	for name, target := range map[string]**bool{
		"preserveBootVolume":                 &req.PreserveBootVolume,
		"preserveDataVolumesCreatedAtLaunch": &req.PreserveDataVolumesCreatedAtLaunch,
	} {
		raw := r.URL.Query().Get(name)
		if raw == "" {
			continue
		}
		v, err := strconv.ParseBool(raw)
		if err != nil {
			http.Error(w, fmt.Sprintf("failed to parse %s for instance %s: %v", name, instanceID, err), http.StatusBadRequest)
			return
		}
		*target = &v
	}
	s.terminateRequests = append(s.terminateRequests, req)

	// Real termination passes through TERMINATING first. Settling immediately keeps the
	// fake simple; nothing polls for the intermediate state.
	instance.LifecycleState = core.InstanceLifecycleStateTerminated

	w.WriteHeader(http.StatusNoContent)
}

// TerminateRequests returns the terminate calls the simulator received, in order.
func (s *OCIComputeSimulator) TerminateRequests() []TerminateInstanceRequest {
	return s.terminateRequests
}

func (s *OCIComputeSimulator) listComputeHosts(w http.ResponseWriter, r *http.Request) {
	var req core.ListComputeHostsRequest
	if err := decodeRequest(r, &req); err != nil {
		http.Error(w, fmt.Sprintf("failed to decode list compute hosts request: %v", err), http.StatusBadRequest)
		return
	}

	computeHosts := make([]core.ComputeHostSummary, 0)
	for _, computeHost := range s.computeHosts {
		if req.CompartmentId == nil {
			http.Error(w, "compartment id is required", http.StatusBadRequest)
			return
		}
		if *req.CompartmentId != *computeHost.CompartmentId {
			continue
		}
		if req.AvailabilityDomain != nil && *req.AvailabilityDomain != *computeHost.AvailabilityDomain {
			continue
		}
		if req.DisplayName != nil && *req.DisplayName != *computeHost.DisplayName {
			continue
		}
		if req.NetworkResourceId != nil && *req.NetworkResourceId != *computeHost.GpuMemoryFabricId {
			continue
		}
		if req.ComputeHostLifecycleState != nil && core.ComputeHostLifecycleStateEnum(*req.ComputeHostLifecycleState) !=
			computeHost.LifecycleState {
			continue
		}
		if req.ComputeHostHealth != nil && core.ComputeHostHealthEnum(*req.ComputeHostHealth) !=
			computeHost.Health {
			continue
		}

		hasImpactedComponents := len(computeHost.ImpactedComponentDetails) > 0
		computeHosts = append(computeHosts, core.ComputeHostSummary{
			AvailabilityDomain:    computeHost.AvailabilityDomain,
			CompartmentId:         computeHost.CompartmentId,
			Id:                    computeHost.Id,
			FaultDomain:           computeHost.FaultDomain,
			Shape:                 computeHost.Shape,
			Health:                computeHost.Health,
			LifecycleState:        computeHost.LifecycleState,
			HasImpactedComponents: &hasImpactedComponents,
			TimeCreated:           computeHost.TimeCreated,
			TimeUpdated:           computeHost.TimeUpdated,
			HpcIslandId:           computeHost.HpcIslandId,
			NetworkBlockId:        computeHost.NetworkBlockId,
			LocalBlockId:          computeHost.LocalBlockId,
			GpuMemoryFabricId:     computeHost.GpuMemoryFabricId,
			InstanceId:            computeHost.InstanceId,
			CapacityReservationId: computeHost.CapacityReservationId,
			DefinedTags:           computeHost.DefinedTags,
			DisplayName:           computeHost.DisplayName,
			FreeformTags:          computeHost.FreeformTags,
		})
	}

	collection := core.ComputeHostCollection{
		Items: computeHosts,
	}

	b, err := json.Marshal(collection)
	if err != nil {
		http.Error(w, fmt.Sprintf("failed to marshal compute hosts collection: %v", err), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.Write(b)
}

func (s *OCIComputeSimulator) getComputeGpuMemoryCluster(w http.ResponseWriter, r *http.Request) {
	computeGpuMemoryClusterID := r.PathValue("computeGpuMemoryClusterId")

	gmc, ok := s.gmcs[computeGpuMemoryClusterID]
	if !ok {
		http.Error(w, fmt.Sprintf("compute gpu memory cluster %s not found", computeGpuMemoryClusterID), http.StatusNotFound)
		return
	}

	b, err := json.Marshal(gmc)
	if err != nil {
		http.Error(w, fmt.Sprintf("failed to marshal compute gpu memory cluster %s: %v", computeGpuMemoryClusterID, err), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.Write(b)
}

func (s *OCIComputeSimulator) updateComputeGpuMemoryCluster(w http.ResponseWriter, r *http.Request) {
	computeGpuMemoryClusterID := r.PathValue("computeGpuMemoryClusterId")

	gmc, ok := s.gmcs[computeGpuMemoryClusterID]
	if !ok {
		http.Error(w, fmt.Sprintf("compute gpu memory cluster %s not found", computeGpuMemoryClusterID), http.StatusNotFound)
		return
	}

	var update core.UpdateComputeGpuMemoryClusterDetails
	if err := json.NewDecoder(r.Body).Decode(&update); err != nil {
		http.Error(w, fmt.Sprintf("failed to decode compute gpu memory cluster update details for compute gpu memory cluster %s: %v", computeGpuMemoryClusterID, err), http.StatusBadRequest)
		return
	}

	if update.DefinedTags != nil {
		gmc.DefinedTags = update.DefinedTags
	}

	b, err := json.Marshal(gmc)
	if err != nil {
		http.Error(w, fmt.Sprintf("failed to marshal compute gpu memory cluster %s: %v", computeGpuMemoryClusterID, err), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.Write(b)
}

func (s *OCIComputeSimulator) getComputeGpuMemoryFabric(w http.ResponseWriter, r *http.Request) {
	computeGpuMemoryFabricID := r.PathValue("computeGpuMemoryFabricId")

	gmfs, ok := s.gmfs[computeGpuMemoryFabricID]
	if !ok {
		http.Error(w, fmt.Sprintf("compute gpu memory fabric %s not found", computeGpuMemoryFabricID), http.StatusNotFound)
		return
	}

	b, err := json.Marshal(gmfs)
	if err != nil {
		http.Error(w, fmt.Sprintf("failed to marshal compute gpu memory fabric %s: %v", computeGpuMemoryFabricID, err), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.Write(b)
}

func (s *OCIComputeSimulator) listComputeGpuMemoryFabrics(w http.ResponseWriter, r *http.Request) {
	compartmentID := r.URL.Query().Get("compartmentId")
	if compartmentID == "" {
		http.Error(w, "compartment id is required", http.StatusBadRequest)
		return
	}

	items := make([]core.ComputeGpuMemoryFabricSummary, 0)
	for _, gmf := range s.gmfs {
		if gmf.CompartmentId != nil && *gmf.CompartmentId != compartmentID {
			continue
		}
		items = append(items, core.ComputeGpuMemoryFabricSummary{
			Id:             gmf.Id,
			CompartmentId:  gmf.CompartmentId,
			LifecycleState: gmf.LifecycleState,
			FabricHealth:   gmf.FabricHealth,
			DisplayName:    gmf.DisplayName,
			DefinedTags:    gmf.DefinedTags,
			FreeformTags:   gmf.FreeformTags,
			TotalHostCount: gmf.TotalHostCount,
			TimeCreated:    gmf.TimeCreated,
		})
	}

	collection := core.ComputeGpuMemoryFabricCollection{
		Items: items,
	}

	b, err := json.Marshal(collection)
	if err != nil {
		http.Error(w, fmt.Sprintf("failed to marshal compute gpu memory fabrics collection: %v", err), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.Write(b)
}

func (s *OCIComputeSimulator) listInstanceMaintenanceEvents(w http.ResponseWriter, r *http.Request) {
	var req core.ListInstanceMaintenanceEventsRequest
	if err := decodeRequest(r, &req); err != nil {
		http.Error(w, fmt.Sprintf("failed to decode list instance maintenance events request: %v", err), http.StatusBadRequest)
		return
	}

	events := make([]core.InstanceMaintenanceEventSummary, 0)

	for _, event := range s.maintenanceEvents {
		if req.CompartmentId == nil {
			http.Error(w, "compartment id is required", http.StatusBadRequest)
			return
		}
		if *req.CompartmentId != *event.CompartmentId {
			continue
		}
		if req.InstanceId != nil && *req.InstanceId != *event.InstanceId {
			continue
		}
		if req.LifecycleState != "" && core.InstanceMaintenanceEventLifecycleStateEnum(req.LifecycleState) !=
			event.LifecycleState {
			continue
		}
		if req.CorrelationToken != nil && *req.CorrelationToken != *event.CorrelationToken {
			continue
		}
		if req.InstanceAction != nil && core.InstanceMaintenanceEventInstanceActionEnum(*req.InstanceAction) !=
			event.InstanceAction {
			continue
		}
		if req.TimeWindowStartGreaterThanOrEqualTo != nil && event.TimeWindowStart.Before(req.TimeWindowStartGreaterThanOrEqualTo.Time) {
			continue
		}
		if req.TimeWindowStartLessThanOrEqualTo != nil && event.TimeWindowStart.After(req.TimeWindowStartLessThanOrEqualTo.Time) {
			continue
		}

		events = append(events, core.InstanceMaintenanceEventSummary{
			Id:                           event.Id,
			InstanceId:                   event.InstanceId,
			CompartmentId:                event.CompartmentId,
			MaintenanceCategory:          event.MaintenanceCategory,
			MaintenanceReason:            event.MaintenanceReason,
			InstanceAction:               event.InstanceAction,
			AlternativeResolutionActions: event.AlternativeResolutionActions,
			TimeWindowStart:              event.TimeWindowStart,
			CanReschedule:                event.CanReschedule,
			TimeCreated:                  event.TimeCreated,
			LifecycleState:               event.LifecycleState,
			CreatedBy:                    event.CreatedBy,
			DefinedTags:                  event.DefinedTags,
			DisplayName:                  event.DisplayName,
			FreeformTags:                 event.FreeformTags,
			TimeStarted:                  event.TimeStarted,
			TimeFinished:                 event.TimeFinished,
			StartWindowDuration:          event.StartWindowDuration,
			EstimatedDuration:            event.EstimatedDuration,
			TimeHardDueDate:              event.TimeHardDueDate,
			Description:                  event.Description,
			CorrelationToken:             event.CorrelationToken,
		})
	}

	b, err := json.Marshal(events)
	if err != nil {
		http.Error(w, fmt.Sprintf("failed to marshal instance maintenance events: %v", err), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.Write(b)
}

func (s *OCIComputeSimulator) getInstanceMaintenanceEvent(w http.ResponseWriter, r *http.Request) {
	instanceMaintenanceEventID := r.PathValue("instanceMaintenanceEventId")

	instanceMaintenanceEvent, ok := s.maintenanceEvents[instanceMaintenanceEventID]
	if !ok {
		http.Error(w, fmt.Sprintf("instance maintenance event %s not found", instanceMaintenanceEventID), http.StatusNotFound)
		return
	}

	b, err := json.Marshal(instanceMaintenanceEvent)
	if err != nil {
		http.Error(w, fmt.Sprintf("failed to marshal instance maintenance event %s: %v", instanceMaintenanceEventID, err), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.Write(b)
}

func (s *OCIComputeSimulator) GetComputeHostForInstance(instanceOCID string) (*core.ComputeHost, error) {
	for _, host := range s.computeHosts {
		if host.InstanceId != nil && *host.InstanceId == instanceOCID {
			return host, nil
		}
	}

	return nil, fmt.Errorf("compute host for instance %s not found", instanceOCID)
}

func (s *OCIComputeSimulator) MarkComputeHostAsAvailable(computeHostOCID string) error {
	computeHost, ok := s.computeHosts[computeHostOCID]
	if !ok {
		return fmt.Errorf("compute host %s not found", computeHostOCID)
	}

	computeHost.LifecycleState = core.ComputeHostLifecycleStateAvailable
	computeHost.Health = core.ComputeHostHealthHealthy
	return nil
}

func (s *OCIComputeSimulator) TakeDownGMF(gmfOCID string) error {
	gmf, ok := s.gmfs[gmfOCID]
	if !ok {
		return fmt.Errorf("gpu memory fabric %s not found", gmfOCID)
	}

	gmf.LifecycleState = core.ComputeGpuMemoryFabricLifecycleStateUnavailable
	gmf.FabricHealth = core.ComputeGpuMemoryFabricFabricHealthUnhealthy

	for _, host := range s.computeHosts {
		if *host.GpuMemoryFabricId == gmfOCID {
			host.LifecycleState = core.ComputeHostLifecycleStateUnavailable
			host.Health = core.ComputeHostHealthUnhealthy
			delete(s.instances, *host.InstanceId)
			host.InstanceId = nil
		}
	}

	return nil
}

func (s *OCIComputeSimulator) MarkGMFAsAvailable(gmfOCID string) error {
	gmf, ok := s.gmfs[gmfOCID]
	if !ok {
		return fmt.Errorf("gpu memory fabric %s not found", gmfOCID)
	}

	gmf.LifecycleState = core.ComputeGpuMemoryFabricLifecycleStateAvailable
	gmf.FabricHealth = core.ComputeGpuMemoryFabricFabricHealthHealthy
	return nil
}

func (s *OCIComputeSimulator) UpdateComputeHost(c *core.ComputeHost) error {
	_, ok := s.computeHosts[*c.Id]
	if !ok {
		return fmt.Errorf("compute host %s not found", *c.Id)
	}

	s.computeHosts[*c.Id] = c
	return nil
}

func (s *OCIComputeSimulator) AddGpuMemoryFabric(gmf *core.ComputeGpuMemoryFabric) {
	s.gmfs[*gmf.Id] = gmf
}

func (s *OCIComputeSimulator) SetCompartmentOCIDs(compartmentOCIDs []string) {
	s.compartmentOCIDs = compartmentOCIDs
}

// GetInstance returns the simulator's view of an instance so a test can assert the state
// an action left it in.
func (s *OCIComputeSimulator) GetInstance(instanceID string) (*core.Instance, error) {
	instance, ok := s.instances[instanceID]
	if !ok {
		return nil, fmt.Errorf("instance %s not found", instanceID)
	}

	return instance, nil
}

func (s *OCIComputeSimulator) GetComputeGpuMemoryCluster(computeGpuMemoryClusterID string) (*core.ComputeGpuMemoryCluster, error) {
	gmc, ok := s.gmcs[computeGpuMemoryClusterID]
	if !ok {
		return nil, fmt.Errorf("compute gpu memory cluster %s not found", computeGpuMemoryClusterID)
	}

	return gmc, nil
}
