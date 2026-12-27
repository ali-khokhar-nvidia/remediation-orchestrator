// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package ocicompute

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/oracle/oci-go-sdk/v65/common"
	"github.com/oracle/oci-go-sdk/v65/core"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/oci"
	signalstoremod "github.com/dsx-ai-factory/remediation-orchestrator/modules/signalstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker/workertest"
)

type mockComputeClient struct {
	listGpuMemoryFabricsResponses  []core.ListComputeGpuMemoryFabricsResponse
	listGpuMemoryFabricsErrors     []error
	listGpuMemoryFabricsCalls      int
	instanceActionRequests         []core.InstanceActionRequest
	instanceActionError            error
	terminateInstanceRequests      []core.TerminateInstanceRequest
	terminateInstanceError         error
	getInstanceResponse            *core.Instance
	getInstanceError               error
	getInstanceRequests            []core.GetInstanceRequest
	updateInstanceResponse         core.UpdateInstanceResponse
	updateInstanceError            error
	updateInstanceRequests         []core.UpdateInstanceRequest
	getGpuMemoryClusterResponse    core.GetComputeGpuMemoryClusterResponse
	getGpuMemoryClusterError       error
	getGpuMemoryClusterRequests    []core.GetComputeGpuMemoryClusterRequest
	updateGpuMemoryClusterResponse core.UpdateComputeGpuMemoryClusterResponse
	updateGpuMemoryClusterError    error
	updateGpuMemoryClusterRequests []core.UpdateComputeGpuMemoryClusterRequest
	listFirmwareBundlesResponses   []core.ListFirmwareBundlesResponse
	listFirmwareBundlesErrors      []error
	listFirmwareBundlesRequests    []core.ListFirmwareBundlesRequest
	getFirmwareBundleResponse      core.GetFirmwareBundleResponse
	getFirmwareBundleError         error
	getFirmwareBundleRequests      []core.GetFirmwareBundleRequest
	updateGpuMemoryFabricError     error
	updateGpuMemoryFabricRequests  []core.UpdateComputeGpuMemoryFabricRequest
}

func (m *mockComputeClient) ListComputeGpuMemoryFabrics(_ context.Context, _ core.ListComputeGpuMemoryFabricsRequest) (core.ListComputeGpuMemoryFabricsResponse, error) {
	i := m.listGpuMemoryFabricsCalls
	m.listGpuMemoryFabricsCalls++
	if i < len(m.listGpuMemoryFabricsErrors) && m.listGpuMemoryFabricsErrors[i] != nil {
		return core.ListComputeGpuMemoryFabricsResponse{}, m.listGpuMemoryFabricsErrors[i]
	}
	if i < len(m.listGpuMemoryFabricsResponses) {
		return m.listGpuMemoryFabricsResponses[i], nil
	}
	return core.ListComputeGpuMemoryFabricsResponse{}, fmt.Errorf("unexpected call %d", i)
}

func (m *mockComputeClient) GetInstance(_ context.Context, req core.GetInstanceRequest) (core.GetInstanceResponse, error) {
	m.getInstanceRequests = append(m.getInstanceRequests, req)
	if m.getInstanceError != nil {
		return core.GetInstanceResponse{}, m.getInstanceError
	}
	if m.getInstanceResponse != nil {
		return core.GetInstanceResponse{Instance: *m.getInstanceResponse}, nil
	}
	return core.GetInstanceResponse{}, nil
}

func (m *mockComputeClient) InstanceAction(_ context.Context, req core.InstanceActionRequest) (core.InstanceActionResponse, error) {
	m.instanceActionRequests = append(m.instanceActionRequests, req)
	return core.InstanceActionResponse{}, m.instanceActionError
}

func (m *mockComputeClient) UpdateInstance(_ context.Context, req core.UpdateInstanceRequest) (core.UpdateInstanceResponse, error) {
	m.updateInstanceRequests = append(m.updateInstanceRequests, req)
	return m.updateInstanceResponse, m.updateInstanceError
}

func (m *mockComputeClient) TerminateInstance(_ context.Context, req core.TerminateInstanceRequest) (core.TerminateInstanceResponse, error) {
	m.terminateInstanceRequests = append(m.terminateInstanceRequests, req)
	return core.TerminateInstanceResponse{}, m.terminateInstanceError
}

func (m *mockComputeClient) ListComputeHosts(context.Context, core.ListComputeHostsRequest) (core.ListComputeHostsResponse, error) {
	return core.ListComputeHostsResponse{}, nil
}

func (m *mockComputeClient) GetComputeGpuMemoryFabric(context.Context, core.GetComputeGpuMemoryFabricRequest) (core.GetComputeGpuMemoryFabricResponse, error) {
	return core.GetComputeGpuMemoryFabricResponse{}, nil
}

func (m *mockComputeClient) UpdateComputeGpuMemoryFabric(_ context.Context, req core.UpdateComputeGpuMemoryFabricRequest) (core.UpdateComputeGpuMemoryFabricResponse, error) {
	m.updateGpuMemoryFabricRequests = append(m.updateGpuMemoryFabricRequests, req)
	return core.UpdateComputeGpuMemoryFabricResponse{}, m.updateGpuMemoryFabricError
}

func (m *mockComputeClient) GetComputeGpuMemoryCluster(_ context.Context, req core.GetComputeGpuMemoryClusterRequest) (core.GetComputeGpuMemoryClusterResponse, error) {
	m.getGpuMemoryClusterRequests = append(m.getGpuMemoryClusterRequests, req)
	return m.getGpuMemoryClusterResponse, m.getGpuMemoryClusterError
}

func (m *mockComputeClient) UpdateComputeGpuMemoryCluster(_ context.Context, req core.UpdateComputeGpuMemoryClusterRequest) (core.UpdateComputeGpuMemoryClusterResponse, error) {
	m.updateGpuMemoryClusterRequests = append(m.updateGpuMemoryClusterRequests, req)
	return m.updateGpuMemoryClusterResponse, m.updateGpuMemoryClusterError
}

func (m *mockComputeClient) ListInstanceMaintenanceEvents(context.Context, core.ListInstanceMaintenanceEventsRequest) (core.ListInstanceMaintenanceEventsResponse, error) {
	return core.ListInstanceMaintenanceEventsResponse{}, nil
}

func (m *mockComputeClient) GetInstanceMaintenanceEvent(context.Context, core.GetInstanceMaintenanceEventRequest) (core.GetInstanceMaintenanceEventResponse, error) {
	return core.GetInstanceMaintenanceEventResponse{}, nil
}

func (m *mockComputeClient) ListFirmwareBundles(_ context.Context, req core.ListFirmwareBundlesRequest) (core.ListFirmwareBundlesResponse, error) {
	i := len(m.listFirmwareBundlesRequests)
	m.listFirmwareBundlesRequests = append(m.listFirmwareBundlesRequests, req)
	if i < len(m.listFirmwareBundlesErrors) && m.listFirmwareBundlesErrors[i] != nil {
		return core.ListFirmwareBundlesResponse{}, m.listFirmwareBundlesErrors[i]
	}
	if i < len(m.listFirmwareBundlesResponses) {
		return m.listFirmwareBundlesResponses[i], nil
	}
	return core.ListFirmwareBundlesResponse{}, fmt.Errorf("unexpected ListFirmwareBundles call %d", i)
}

func (m *mockComputeClient) GetFirmwareBundle(_ context.Context, req core.GetFirmwareBundleRequest) (core.GetFirmwareBundleResponse, error) {
	m.getFirmwareBundleRequests = append(m.getFirmwareBundleRequests, req)
	return m.getFirmwareBundleResponse, m.getFirmwareBundleError
}

func (m *mockComputeClient) UpdateInstanceMaintenanceEvent(context.Context, core.UpdateInstanceMaintenanceEventRequest) (core.UpdateInstanceMaintenanceEventResponse, error) {
	return core.UpdateInstanceMaintenanceEventResponse{}, nil
}

func ptr(s string) *string { return &s }

func TestGetOnMaintenanceWorkflowID(t *testing.T) {
	want := "on_oci_maintenance_event_test_on_maintenance-on_maintenance_event_test-maintenance-event-0"
	got := GetOnMaintenanceWorkflowID("test_on_maintenance.star", "on_maintenance_event_test", "maintenance-event-0")
	if got != want {
		t.Fatalf("GetOnMaintenanceWorkflowID() = %q, want %q", got, want)
	}
}

func TestNewModuleDoesNotInitializeComputeClient(t *testing.T) {
	w := worker.NewMockWorker()
	module, err := NewModule(&ModuleConfig{
		BaseModuleConfig: oci.BaseModuleConfig{
			UserOCID:    "user",
			TenancyOCID: "tenancy",
			Region:      "us-ashburn-1",
			Fingerprint: "fingerprint",
		},
		InstanceCompartmentOCIDs: []string{"compartment"},
		PollInterval:             time.Minute.String(),
	}, w, newTestSignalstore(w), nil, nil, LegacyTemporalModuleName)
	if err != nil {
		t.Fatalf("NewModule returned error: %v", err)
	}
	if module == nil {
		t.Fatal("expected module")
	}
}

func TestSignalstorePollerSchedule(t *testing.T) {
	tests := []struct {
		name             string
		pollerModuleName string
		wantScheduleID   string
		wantWorkflow     string
	}{
		{
			name:             "legacy",
			pollerModuleName: LegacyTemporalModuleName,
			wantScheduleID:   "schedule_oci/ocicompute.compute_host_poller",
			wantWorkflow:     "oci/ocicompute.compute_host_poller",
		},
		{
			name:             "canonical",
			pollerModuleName: ModuleName,
			wantScheduleID:   "schedule_ocicompute/ocicompute.compute_host_poller",
			wantWorkflow:     "ocicompute/ocicompute.compute_host_poller",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			w := worker.NewMockWorker()
			module, err := NewModule(&ModuleConfig{
				BaseModuleConfig: oci.BaseModuleConfig{
					UserOCID:    "user",
					TenancyOCID: "tenancy",
					Region:      "us-ashburn-1",
					Fingerprint: "fingerprint",
				},
				InstanceCompartmentOCIDs: []string{"compartment"},
				PollInterval:             (2 * time.Minute).String(),
			}, w, newTestSignalstore(w), nil, nil, tt.pollerModuleName)
			if err != nil {
				t.Fatalf("NewModule returned error: %v", err)
			}

			schedules := module.ScheduleSpecs("task-queue")
			if len(schedules) != 1 {
				t.Fatalf("got %d schedule specs, want 1", len(schedules))
			}
			if schedules[0].ID != tt.wantScheduleID {
				t.Fatalf("schedule ID = %q", schedules[0].ID)
			}
			action, ok := schedules[0].Action.(*client.ScheduleWorkflowAction)
			if !ok {
				t.Fatalf("schedule action has type %T", schedules[0].Action)
			}
			if action.Workflow != tt.wantWorkflow {
				t.Fatalf("schedule workflow = %q", action.Workflow)
			}
		})
	}
}

func newTestSignalstore(w worker.Worker) *signalstoremod.Module {
	return signalstoremod.New(&signalstoremod.ModuleConfig{}, w, nil, nil, "")
}

func TestRuntimeComputeClientReturnsRuntimeInitError(t *testing.T) {
	client := newRuntimeComputeClient(oci.BaseModuleConfig{}, "")

	_, err := client.GetInstance(context.Background(), core.GetInstanceRequest{})
	if err == nil {
		t.Fatal("expected runtime compute client initialization error")
	}
	if !strings.Contains(err.Error(), "initialize OCI compute client") {
		t.Fatalf("error %q does not contain runtime client context", err.Error())
	}
	if !strings.Contains(err.Error(), "private_key_file_path is required") {
		t.Fatalf("error %q does not contain missing key context", err.Error())
	}
}

func TestRuntimeComputeClientCachesSuccessfulClient(t *testing.T) {
	config := validOCIBaseModuleConfig(t)
	getClient := newComputeClientGetter(config, "")

	first, err := getClient()
	if err != nil {
		t.Fatalf("first client returned error: %v", err)
	}
	removeErr := os.Remove(config.PrivateKeyFilePath)
	if removeErr != nil {
		t.Fatalf("failed to remove OCI private key: %v", removeErr)
	}
	second, err := getClient()
	if err != nil {
		t.Fatalf("second client returned error: %v", err)
	}
	if first == nil || second == nil {
		t.Fatal("runtime client returned nil client")
	}
}

func TestRuntimeComputeClientAppliesEndpointOverrideAndUsesSDKSigner(t *testing.T) {
	endpoint := "https://compute.override.example" // oss-allow: private-surface (grandfathered)
	config := validOCIBaseModuleConfig(t)
	provider, err := config.RequiredOCIConfig()
	if err != nil {
		t.Fatalf("create OCI configuration provider: %v", err)
	}
	expectedClient, err := core.NewComputeClientWithConfigurationProvider(provider)
	if err != nil {
		t.Fatalf("create expected OCI compute client: %v", err)
	}
	getClient := newComputeClientGetter(config, endpoint)

	got, err := getClient()
	if err != nil {
		t.Fatalf("client returned error: %v", err)
	}
	computeClient, ok := got.(core.ComputeClient)
	if !ok {
		t.Fatalf("client returned %T, want core.ComputeClient", got)
	}
	if computeClient.Host != endpoint {
		t.Fatalf("client host = %q, want %q", computeClient.Host, endpoint)
	}
	if got, want := reflect.TypeOf(computeClient.Signer), reflect.TypeOf(expectedClient.Signer); got != want {
		t.Fatalf("client signer type = %v, want SDK signer type %v", got, want)
	}
}

func TestRuntimeComputeClientDoesNotCacheFailedInitialization(t *testing.T) {
	privateKeyPath := filepath.Join(t.TempDir(), "oci_private_key.pem")
	config := oci.BaseModuleConfig{
		UserOCID:           "user",
		TenancyOCID:        "tenancy",
		Region:             "us-ashburn-1",
		Fingerprint:        "fingerprint",
		PrivateKeyFilePath: privateKeyPath,
	}
	getClient := newComputeClientGetter(config, "")

	if _, err := getClient(); err == nil || !strings.Contains(err.Error(), "read OCI private key file") {
		t.Fatalf("first client error = %v, want missing private key file", err)
	}
	writeOCIPrivateKey(t, privateKeyPath)
	got, err := getClient()
	if err != nil {
		t.Fatalf("second client returned error: %v", err)
	}
	if got == nil {
		t.Fatal("runtime client returned nil client")
	}
}

func validOCIBaseModuleConfig(t *testing.T) oci.BaseModuleConfig {
	t.Helper()

	privateKeyPath := filepath.Join(t.TempDir(), "oci_private_key.pem")
	writeOCIPrivateKey(t, privateKeyPath)

	return oci.BaseModuleConfig{
		UserOCID:           "user",
		TenancyOCID:        "tenancy",
		Region:             "us-ashburn-1",
		Fingerprint:        "fingerprint",
		PrivateKeyFilePath: privateKeyPath,
	}
}

func writeOCIPrivateKey(t *testing.T, path string) {
	t.Helper()

	key, err := rsa.GenerateKey(rand.Reader, 1024)
	if err != nil {
		t.Fatalf("failed to generate RSA key: %v", err)
	}
	privateKey := pem.EncodeToMemory(&pem.Block{
		Type:  "RSA PRIVATE KEY",
		Bytes: x509.MarshalPKCS1PrivateKey(key),
	})
	if err := os.WriteFile(path, privateKey, 0o600); err != nil {
		t.Fatalf("failed to write OCI private key: %v", err)
	}
}

const testInstanceOCID = "test-instance-ocid"

func TestHardResetRetryToken(t *testing.T) {
	got := hardResetRetryToken("workflow", "activity", testInstanceOCID)
	if len(got) != 64 {
		t.Fatalf("retry token length = %d, want 64", len(got))
	}
	if got != hardResetRetryToken("workflow", "activity", testInstanceOCID) {
		t.Fatal("retry token changed for identical activity identity")
	}
	if got == hardResetRetryToken("workflow", "other-activity", testInstanceOCID) {
		t.Fatal("retry token did not change for a different activity")
	}
}

func TestHardResetInstanceActivity(t *testing.T) {
	t.Run("uses OCI RESET action", func(t *testing.T) {
		var suite testsuite.WorkflowTestSuite
		activityEnv := suite.NewTestActivityEnvironment()
		mock := &mockComputeClient{}
		a := newActivity(mock)
		activityEnv.RegisterActivity(a.hardResetInstance)

		encoded, err := activityEnv.ExecuteActivity(a.hardResetInstance, hardResetInstanceArgs{
			InstanceOCID: testInstanceOCID,
		})
		if err != nil {
			t.Fatalf("hardResetInstance() error = %v", err)
		}

		var result hardResetInstanceResult
		if err := encoded.Get(&result); err != nil {
			t.Fatalf("decode hardResetInstance() result: %v", err)
		}
		if result.InstanceOCID != testInstanceOCID {
			t.Fatalf("result InstanceOCID = %q, want %q", result.InstanceOCID, testInstanceOCID)
		}
		if len(mock.instanceActionRequests) != 1 {
			t.Fatalf("InstanceAction() calls = %d, want 1", len(mock.instanceActionRequests))
		}

		req := mock.instanceActionRequests[0]
		if req.InstanceId == nil || *req.InstanceId != testInstanceOCID {
			t.Fatalf("InstanceActionRequest.InstanceId = %v, want %q", req.InstanceId, testInstanceOCID)
		}
		if req.Action != core.InstanceActionActionReset {
			t.Fatalf("InstanceActionRequest.Action = %q, want %q", req.Action, core.InstanceActionActionReset)
		}
		if req.OpcRetryToken == nil || len(*req.OpcRetryToken) != 64 {
			t.Fatalf("InstanceActionRequest.OpcRetryToken = %v, want 64-character token", req.OpcRetryToken)
		}
		if req.OpcRequestId == nil || *req.OpcRequestId == "" {
			t.Fatal("InstanceActionRequest.OpcRequestId is empty")
		}
	})

	t.Run("rejects empty instance OCID", func(t *testing.T) {
		var suite testsuite.WorkflowTestSuite
		activityEnv := suite.NewTestActivityEnvironment()
		mock := &mockComputeClient{}
		a := newActivity(mock)
		activityEnv.RegisterActivity(a.hardResetInstance)

		_, err := activityEnv.ExecuteActivity(a.hardResetInstance, hardResetInstanceArgs{})
		if err == nil {
			t.Fatal("hardResetInstance() error = nil, want error")
		}
		if !strings.Contains(err.Error(), "instance OCID is required") {
			t.Fatalf("hardResetInstance() error = %q, want missing OCID error", err)
		}
		if len(mock.instanceActionRequests) != 0 {
			t.Fatalf("InstanceAction() calls = %d, want 0", len(mock.instanceActionRequests))
		}
	})

	t.Run("propagates OCI errors", func(t *testing.T) {
		var suite testsuite.WorkflowTestSuite
		activityEnv := suite.NewTestActivityEnvironment()
		mock := &mockComputeClient{instanceActionError: fmt.Errorf("instance action failed")}
		a := newActivity(mock)
		activityEnv.RegisterActivity(a.hardResetInstance)

		_, err := activityEnv.ExecuteActivity(a.hardResetInstance, hardResetInstanceArgs{
			InstanceOCID: testInstanceOCID,
		})
		if err == nil {
			t.Fatal("hardResetInstance() error = nil, want error")
		}
		if !strings.Contains(err.Error(), "instance action failed") {
			t.Fatalf("hardResetInstance() error = %q, want OCI error", err)
		}
		if len(mock.instanceActionRequests) != 1 {
			t.Fatalf("InstanceAction() calls = %d, want 1", len(mock.instanceActionRequests))
		}
	})
}

func TestTerminateInstanceActivity(t *testing.T) {
	t.Run("terminates the instance", func(t *testing.T) {
		var suite testsuite.WorkflowTestSuite
		activityEnv := suite.NewTestActivityEnvironment()
		mock := &mockComputeClient{}
		a := newActivity(mock)
		activityEnv.RegisterActivity(a.terminateInstance)

		encoded, err := activityEnv.ExecuteActivity(a.terminateInstance, terminateInstanceArgs{
			InstanceOCID: testInstanceOCID,
		})
		if err != nil {
			t.Fatalf("terminateInstance() error = %v", err)
		}

		var result terminateInstanceResult
		if err := encoded.Get(&result); err != nil {
			t.Fatalf("decode terminateInstance() result: %v", err)
		}
		if result.InstanceOCID != testInstanceOCID {
			t.Fatalf("result InstanceOCID = %q, want %q", result.InstanceOCID, testInstanceOCID)
		}
		if len(mock.terminateInstanceRequests) != 1 {
			t.Fatalf("TerminateInstance() calls = %d, want 1", len(mock.terminateInstanceRequests))
		}

		req := mock.terminateInstanceRequests[0]
		if req.InstanceId == nil || *req.InstanceId != testInstanceOCID {
			t.Fatalf("TerminateInstanceRequest.InstanceId = %v, want %q", req.InstanceId, testInstanceOCID)
		}
		if req.PreserveBootVolume == nil || *req.PreserveBootVolume {
			t.Fatalf("TerminateInstanceRequest.PreserveBootVolume = %v, want false", req.PreserveBootVolume)
		}
		if req.PreserveDataVolumesCreatedAtLaunch == nil || *req.PreserveDataVolumesCreatedAtLaunch {
			t.Fatalf("TerminateInstanceRequest.PreserveDataVolumesCreatedAtLaunch = %v, want false", req.PreserveDataVolumesCreatedAtLaunch)
		}
		if req.OpcRequestId == nil || *req.OpcRequestId == "" {
			t.Fatal("TerminateInstanceRequest.OpcRequestId is empty")
		}
	})

	t.Run("rejects empty instance OCID", func(t *testing.T) {
		var suite testsuite.WorkflowTestSuite
		activityEnv := suite.NewTestActivityEnvironment()
		mock := &mockComputeClient{}
		a := newActivity(mock)
		activityEnv.RegisterActivity(a.terminateInstance)

		_, err := activityEnv.ExecuteActivity(a.terminateInstance, terminateInstanceArgs{})
		if err == nil {
			t.Fatal("terminateInstance() error = nil, want error")
		}
		if !strings.Contains(err.Error(), "instance OCID is required") {
			t.Fatalf("terminateInstance() error = %q, want missing OCID error", err)
		}
		if len(mock.terminateInstanceRequests) != 0 {
			t.Fatalf("TerminateInstance() calls = %d, want 0", len(mock.terminateInstanceRequests))
		}
	})

	t.Run("propagates OCI errors", func(t *testing.T) {
		var suite testsuite.WorkflowTestSuite
		activityEnv := suite.NewTestActivityEnvironment()
		mock := &mockComputeClient{terminateInstanceError: fmt.Errorf("terminate failed")}
		a := newActivity(mock)
		activityEnv.RegisterActivity(a.terminateInstance)

		_, err := activityEnv.ExecuteActivity(a.terminateInstance, terminateInstanceArgs{
			InstanceOCID: testInstanceOCID,
		})
		if err == nil {
			t.Fatal("terminateInstance() error = nil, want error")
		}
		if !strings.Contains(err.Error(), "terminate failed") {
			t.Fatalf("terminateInstance() error = %q, want OCI error", err)
		}
		if len(mock.terminateInstanceRequests) != 1 {
			t.Fatalf("TerminateInstance() calls = %d, want 1", len(mock.terminateInstanceRequests))
		}
	})
}

func TestWaitForInstanceTerminatedActivity(t *testing.T) {
	runWait := func(t *testing.T, mock *mockComputeClient) error {
		t.Helper()
		var suite testsuite.WorkflowTestSuite
		activityEnv := suite.NewTestActivityEnvironment()
		a := newActivity(mock)
		activityEnv.RegisterActivity(a.waitForInstanceTerminated)

		_, err := activityEnv.ExecuteActivity(a.waitForInstanceTerminated, waitForInstanceTerminatedArgs{
			InstanceOCID: testInstanceOCID,
		})
		return err
	}

	t.Run("succeeds once the instance is terminated", func(t *testing.T) {
		ocid := testInstanceOCID
		mock := &mockComputeClient{getInstanceResponse: &core.Instance{
			Id:             &ocid,
			LifecycleState: core.InstanceLifecycleStateTerminated,
		}}

		if err := runWait(t, mock); err != nil {
			t.Fatalf("waitForInstanceTerminated() error = %v", err)
		}
	})

	t.Run("does not treat an unreadable instance as terminated", func(t *testing.T) {
		mock := &mockComputeClient{getInstanceError: mockServiceError(http.StatusNotFound, errorCodeNotFoundOrNotAuthorized)}

		err := runWait(t, mock)
		if err == nil {
			t.Fatal("waitForInstanceTerminated() error = nil, want error")
		}
		// OCI cannot distinguish gone from unreadable, so this is never confirmation of
		// termination, and retrying it will not help.
		var appErr *temporal.ApplicationError
		if !errors.As(err, &appErr) || !appErr.NonRetryable() {
			t.Fatalf("waitForInstanceTerminated() error = %v, want a non-retryable error", err)
		}
	})

	t.Run("errors so the activity retries while the instance is still around", func(t *testing.T) {
		ocid := testInstanceOCID
		mock := &mockComputeClient{getInstanceResponse: &core.Instance{
			Id:             &ocid,
			LifecycleState: core.InstanceLifecycleStateTerminating,
		}}

		err := runWait(t, mock)
		if err == nil {
			t.Fatal("waitForInstanceTerminated() error = nil, want error")
		}
		if !strings.Contains(err.Error(), "TERMINATING") {
			t.Fatalf("waitForInstanceTerminated() error = %q, want the current state reported", err)
		}
		// A retryable error is what makes the activity poll; a non-retryable one would
		// abandon the wait on the first check.
		var appErr *temporal.ApplicationError
		if errors.As(err, &appErr) && appErr.NonRetryable() {
			t.Fatal("waiting for termination must stay retryable")
		}
	})

	t.Run("rejects empty instance OCID", func(t *testing.T) {
		var suite testsuite.WorkflowTestSuite
		activityEnv := suite.NewTestActivityEnvironment()
		a := newActivity(&mockComputeClient{})
		activityEnv.RegisterActivity(a.waitForInstanceTerminated)

		_, err := activityEnv.ExecuteActivity(a.waitForInstanceTerminated, waitForInstanceTerminatedArgs{})
		if err == nil || !strings.Contains(err.Error(), "instance OCID is required") {
			t.Fatalf("expected missing OCID error, got %v", err)
		}
	})
}

func TestListGpuMemoryFabricsActivity(t *testing.T) {
	tests := []struct {
		name         string
		args         listGpuMemoryFabricsArgs
		responses    []core.ListComputeGpuMemoryFabricsResponse
		errors       []error
		wantFabrics  int
		wantErr      bool
		wantCalls    int
		errSubstring string
	}{
		{
			name: "single page of results",
			args: listGpuMemoryFabricsArgs{CompartmentOCID: "ocid1.compartment.test"}, // oss-allow: private-surface (grandfathered)
			responses: []core.ListComputeGpuMemoryFabricsResponse{
				{
					ComputeGpuMemoryFabricCollection: core.ComputeGpuMemoryFabricCollection{
						Items: []core.ComputeGpuMemoryFabricSummary{
							{
								Id:             ptr("fabric-1"),
								CompartmentId:  ptr("ocid1.compartment.test"), // oss-allow: private-surface (grandfathered)
								LifecycleState: core.ComputeGpuMemoryFabricLifecycleStateAvailable,
								FabricHealth:   core.ComputeGpuMemoryFabricFabricHealthHealthy,
							},
							{
								Id:             ptr("fabric-2"),
								CompartmentId:  ptr("ocid1.compartment.test"), // oss-allow: private-surface (grandfathered)
								LifecycleState: core.ComputeGpuMemoryFabricLifecycleStateDegraded,
								FabricHealth:   core.ComputeGpuMemoryFabricFabricHealthUnhealthy,
							},
						},
					},
				},
			},
			wantFabrics: 2,
			wantCalls:   1,
		},
		{
			name: "pagination across two pages",
			args: listGpuMemoryFabricsArgs{CompartmentOCID: "ocid1.compartment.test"}, // oss-allow: private-surface (grandfathered)
			responses: []core.ListComputeGpuMemoryFabricsResponse{
				{
					ComputeGpuMemoryFabricCollection: core.ComputeGpuMemoryFabricCollection{
						Items: []core.ComputeGpuMemoryFabricSummary{
							{
								Id:             ptr("fabric-1"),
								CompartmentId:  ptr("ocid1.compartment.test"), // oss-allow: private-surface (grandfathered)
								LifecycleState: core.ComputeGpuMemoryFabricLifecycleStateAvailable,
								FabricHealth:   core.ComputeGpuMemoryFabricFabricHealthHealthy,
							},
						},
					},
					OpcNextPage: ptr("page2"),
				},
				{
					ComputeGpuMemoryFabricCollection: core.ComputeGpuMemoryFabricCollection{
						Items: []core.ComputeGpuMemoryFabricSummary{
							{
								Id:             ptr("fabric-2"),
								CompartmentId:  ptr("ocid1.compartment.test"), // oss-allow: private-surface (grandfathered)
								LifecycleState: core.ComputeGpuMemoryFabricLifecycleStateOccupied,
								FabricHealth:   core.ComputeGpuMemoryFabricFabricHealthHealthy,
							},
						},
					},
				},
			},
			wantFabrics: 2,
			wantCalls:   2,
		},
		{
			name: "empty results",
			args: listGpuMemoryFabricsArgs{CompartmentOCID: "ocid1.compartment.test"}, // oss-allow: private-surface (grandfathered)
			responses: []core.ListComputeGpuMemoryFabricsResponse{
				{
					ComputeGpuMemoryFabricCollection: core.ComputeGpuMemoryFabricCollection{
						Items: []core.ComputeGpuMemoryFabricSummary{},
					},
				},
			},
			wantFabrics: 0,
			wantCalls:   1,
		},
		{
			name:         "empty compartment OCID",
			args:         listGpuMemoryFabricsArgs{CompartmentOCID: ""},
			wantErr:      true,
			wantCalls:    0,
			errSubstring: "compartment OCID is required",
		},
		{
			name: "not found error",
			args: listGpuMemoryFabricsArgs{CompartmentOCID: "ocid1.compartment.test"}, // oss-allow: private-surface (grandfathered)
			errors: []error{
				mockServiceError(http.StatusNotFound, errorCodeNotFoundOrNotAuthorized),
			},
			wantErr:      true,
			wantCalls:    1,
			errSubstring: "failed to list compute GPU memory fabrics",
		},
		{
			name: "transient error",
			args: listGpuMemoryFabricsArgs{CompartmentOCID: "ocid1.compartment.test"}, // oss-allow: private-surface (grandfathered)
			errors: []error{
				fmt.Errorf("connection reset"),
			},
			wantErr:      true,
			wantCalls:    1,
			errSubstring: "connection reset",
		},
		{
			name: "error on second page",
			args: listGpuMemoryFabricsArgs{CompartmentOCID: "ocid1.compartment.test"}, // oss-allow: private-surface (grandfathered)
			responses: []core.ListComputeGpuMemoryFabricsResponse{
				{
					ComputeGpuMemoryFabricCollection: core.ComputeGpuMemoryFabricCollection{
						Items: []core.ComputeGpuMemoryFabricSummary{
							{
								Id:             ptr("fabric-1"),
								CompartmentId:  ptr("ocid1.compartment.test"), // oss-allow: private-surface (grandfathered)
								LifecycleState: core.ComputeGpuMemoryFabricLifecycleStateAvailable,
								FabricHealth:   core.ComputeGpuMemoryFabricFabricHealthHealthy,
							},
						},
					},
					OpcNextPage: ptr("page2"),
				},
			},
			errors: []error{
				nil,
				fmt.Errorf("connection timeout"),
			},
			wantErr:      true,
			wantCalls:    2,
			errSubstring: "connection timeout",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var env testsuite.WorkflowTestSuite
			activityEnv := env.NewTestActivityEnvironment()

			mock := &mockComputeClient{
				listGpuMemoryFabricsResponses: tt.responses,
				listGpuMemoryFabricsErrors:    tt.errors,
			}
			a := &ociActivities{computeClient: mock}
			activityEnv.RegisterActivity(a.listGpuMemoryFabricsActivity)

			result, err := activityEnv.ExecuteActivity(a.listGpuMemoryFabricsActivity, tt.args)

			if tt.wantErr {
				if err == nil {
					t.Fatal("expected error, got nil")
				}
				if tt.errSubstring != "" {
					if got := err.Error(); !strings.Contains(got, tt.errSubstring) {
						t.Errorf("error %q does not contain %q", got, tt.errSubstring)
					}
				}
			} else {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				var res listGpuMemoryFabricsResult
				if err := result.Get(&res); err != nil {
					t.Fatalf("failed to decode result: %v", err)
				}
				if got := len(res.Fabrics); got != tt.wantFabrics {
					t.Errorf("got %d fabrics, want %d", got, tt.wantFabrics)
				}
			}

			if mock.listGpuMemoryFabricsCalls != tt.wantCalls {
				t.Errorf("got %d API calls, want %d", mock.listGpuMemoryFabricsCalls, tt.wantCalls)
			}
		})
	}
}

type mockServiceErr struct {
	statusCode int
	code       string
}

func (e *mockServiceErr) Error() string {
	return fmt.Sprintf("Service error: %s (status %d)", e.code, e.statusCode)
}
func (e *mockServiceErr) GetHTTPStatusCode() int     { return e.statusCode }
func (e *mockServiceErr) GetCode() string            { return e.code }
func (e *mockServiceErr) GetMessage() string         { return e.code }
func (e *mockServiceErr) GetOpcRequestID() string    { return "" }
func (e *mockServiceErr) GetOriginalMessage() string { return e.code }

var _ common.ServiceError = (*mockServiceErr)(nil)

func mockServiceError(statusCode int, code string) error {
	return &mockServiceErr{statusCode: statusCode, code: code}
}

func TestNewModuleRegistersCanonicalAndLegacyActivities(t *testing.T) {
	w := workertest.NewRecordingWorker()
	_, err := NewModule(&ModuleConfig{
		BaseModuleConfig: oci.BaseModuleConfig{
			UserOCID:    "user",
			TenancyOCID: "tenancy",
			Region:      "us-ashburn-1",
			Fingerprint: "fingerprint",
		},
		InstanceCompartmentOCIDs: []string{"compartment"},
		PollInterval:             (2 * time.Minute).String(),
	}, w, signalstoremod.New(&signalstoremod.ModuleConfig{}, w, nil, nil, ""), nil, nil, LegacyTemporalModuleName)
	if err != nil {
		t.Fatalf("NewModule returned error: %v", err)
	}

	for _, activityName := range []string{
		activityHardResetInstance,
		activityMarkClusterAsUnhealthy,
		activityMarkInstanceAsUnhealthy,
		activityWaitForAvailableComputeHost,
		activityGetMaintenanceEvent,
	} {
		if _, ok := w.Activities["ocicompute/"+activityName]; !ok {
			t.Errorf("missing canonical activity registration: ocicompute/%s", activityName)
		}
		if _, ok := w.Activities["oci/"+activityName]; !ok {
			t.Errorf("missing legacy activity registration: oci/%s", activityName)
		}
	}
}

func TestMarkInstanceAsUnhealthyActivity(t *testing.T) {
	tests := []struct {
		name             string
		nilDefinedTags   bool
		initialStatus    string
		updatedStatus    string
		getErr           error
		updateErr        error
		wantUpdates      int
		wantErr          string
		wantNonRetryable bool
	}{
		{
			name:          "already unhealthy skips update",
			initialStatus: InstanceTagCustomerReportedStatusUnhealthyValue,
		},
		{
			name:          "marks healthy instance unhealthy",
			initialStatus: "healthy",
			updatedStatus: InstanceTagCustomerReportedStatusUnhealthyValue,
			wantUpdates:   1,
		},
		{
			name:           "marks instance with nil defined tags unhealthy",
			nilDefinedTags: true,
			updatedStatus:  InstanceTagCustomerReportedStatusUnhealthyValue,
			wantUpdates:    1,
		},
		{
			name:             "fetch not found is nonretryable",
			getErr:           mockServiceError(http.StatusNotFound, errorCodeNotFoundOrNotAuthorized),
			wantErr:          errorCodeNotFoundOrNotAuthorized,
			wantNonRetryable: true,
		},
		{
			name:    "fetch server error stays retryable",
			getErr:  mockServiceError(http.StatusServiceUnavailable, "ServiceUnavailable"),
			wantErr: "ServiceUnavailable",
		},
		{
			name:             "update not found is nonretryable",
			initialStatus:    "healthy",
			updateErr:        mockServiceError(http.StatusNotFound, errorCodeNotFoundOrNotAuthorized),
			wantUpdates:      1,
			wantErr:          errorCodeNotFoundOrNotAuthorized,
			wantNonRetryable: true,
		},
		{
			name:          "update server error stays retryable",
			initialStatus: "healthy",
			updateErr:     mockServiceError(http.StatusServiceUnavailable, "ServiceUnavailable"),
			wantUpdates:   1,
			wantErr:       "ServiceUnavailable",
		},
		{
			name:          "update response still healthy stays retryable",
			initialStatus: "healthy",
			updatedStatus: "healthy",
			wantUpdates:   1,
			wantErr:       "failed to mark instance",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var suite testsuite.WorkflowTestSuite
			activityEnv := suite.NewTestActivityEnvironment()
			mock := &mockComputeClient{
				getInstanceResponse: &core.Instance{
					Id: ptr(testInstanceOCID),
					DefinedTags: map[string]map[string]interface{}{
						InstanceTagComputeInstanceHostActionsKey: {
							InstanceTagCustomerReportedHostStatusKey: tt.initialStatus,
						},
					},
				},
				getInstanceError: tt.getErr,
				updateInstanceResponse: core.UpdateInstanceResponse{
					Instance: core.Instance{
						Id: ptr(testInstanceOCID),
						DefinedTags: map[string]map[string]interface{}{
							InstanceTagComputeInstanceHostActionsKey: {
								InstanceTagCustomerReportedHostStatusKey: tt.updatedStatus,
							},
						},
					},
				},
				updateInstanceError: tt.updateErr,
			}
			if tt.nilDefinedTags {
				mock.getInstanceResponse.DefinedTags = nil
			}
			a := newActivity(mock)
			activityEnv.RegisterActivity(a.markInstanceAsUnhealthy)

			encoded, err := activityEnv.ExecuteActivity(a.markInstanceAsUnhealthy, markInstanceAsUnhealthyArgs{
				InstanceOCID: testInstanceOCID,
			})

			if len(mock.getInstanceRequests) != 1 {
				t.Fatalf("GetInstance() calls = %d, want 1", len(mock.getInstanceRequests))
			}
			getReq := mock.getInstanceRequests[0]
			if getReq.InstanceId == nil || *getReq.InstanceId != testInstanceOCID {
				t.Fatalf("GetInstanceRequest.InstanceId = %v, want %q", getReq.InstanceId, testInstanceOCID)
			}
			if getReq.OpcRequestId == nil || *getReq.OpcRequestId == "" {
				t.Fatal("GetInstanceRequest.OpcRequestId is empty")
			}
			if len(mock.updateInstanceRequests) != tt.wantUpdates {
				t.Fatalf("UpdateInstance() calls = %d, want %d", len(mock.updateInstanceRequests), tt.wantUpdates)
			}
			if tt.wantUpdates > 0 {
				req := mock.updateInstanceRequests[0]
				if req.InstanceId == nil || *req.InstanceId != testInstanceOCID {
					t.Fatalf("UpdateInstanceRequest.InstanceId = %v, want %q", req.InstanceId, testInstanceOCID)
				}
				wantTags := map[string]map[string]interface{}{
					InstanceTagComputeInstanceHostActionsKey: {
						InstanceTagCustomerReportedHostStatusKey: InstanceTagCustomerReportedStatusUnhealthyValue,
					},
				}
				if !reflect.DeepEqual(req.DefinedTags, wantTags) {
					t.Errorf("UpdateInstanceRequest.DefinedTags = %v, want %v", req.DefinedTags, wantTags)
				}
				if req.OpcRequestId == nil || *req.OpcRequestId == "" {
					t.Fatal("UpdateInstanceRequest.OpcRequestId is empty")
				}
			}

			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("markInstanceAsUnhealthy() error = %v, want %q", err, tt.wantErr)
				}
				var appErr *temporal.ApplicationError
				if !errors.As(err, &appErr) {
					t.Fatalf("markInstanceAsUnhealthy() error = %v, want application error", err)
				}
				if appErr.NonRetryable() != tt.wantNonRetryable {
					t.Errorf("NonRetryable() = %v, want %v", appErr.NonRetryable(), tt.wantNonRetryable)
				}
				if tt.wantNonRetryable && appErr.Type() != errorCodeNotFoundOrNotAuthorized {
					t.Errorf("application error type = %q, want %q", appErr.Type(), errorCodeNotFoundOrNotAuthorized)
				}
				return
			}
			if err != nil {
				t.Fatalf("markInstanceAsUnhealthy() error = %v", err)
			}
			var result markInstanceAsUnhealthyResult
			if err := encoded.Get(&result); err != nil {
				t.Fatalf("decode markInstanceAsUnhealthy() result: %v", err)
			}
			want := markInstanceAsUnhealthyResult{InstanceOCID: testInstanceOCID, Success: true}
			if result != want {
				t.Errorf("markInstanceAsUnhealthy() result = %+v, want %+v", result, want)
			}
		})
	}
}

func TestMarkClusterAsUnhealthyActivity(t *testing.T) {
	const testClusterOCID = "test-cluster-ocid"
	tests := []struct {
		name             string
		initialStatus    string
		updatedStatus    string
		getErr           error
		updateErr        error
		wantUpdates      int
		wantErr          string
		wantNonRetryable bool
	}{
		{
			name:          "already unhealthy skips update",
			initialStatus: InstanceTagCustomerReportedStatusUnhealthyValue,
		},
		{
			name:          "marks healthy cluster unhealthy",
			initialStatus: "healthy",
			updatedStatus: InstanceTagCustomerReportedStatusUnhealthyValue,
			wantUpdates:   1,
		},
		{
			name:             "fetch not found stays retryable",
			getErr:           mockServiceError(http.StatusNotFound, errorCodeNotFoundOrNotAuthorized),
			wantErr:          errorCodeNotFoundOrNotAuthorized,
			wantNonRetryable: false,
		},
		{
			name:    "fetch server error stays retryable",
			getErr:  mockServiceError(http.StatusServiceUnavailable, "ServiceUnavailable"),
			wantErr: "ServiceUnavailable",
		},
		{
			name:             "update not found is nonretryable",
			initialStatus:    "healthy",
			updateErr:        mockServiceError(http.StatusNotFound, errorCodeNotFoundOrNotAuthorized),
			wantUpdates:      1,
			wantErr:          errorCodeNotFoundOrNotAuthorized,
			wantNonRetryable: true,
		},
		{
			name:          "update server error stays retryable",
			initialStatus: "healthy",
			updateErr:     mockServiceError(http.StatusServiceUnavailable, "ServiceUnavailable"),
			wantUpdates:   1,
			wantErr:       "ServiceUnavailable",
		},
		{
			name:          "update response still healthy stays retryable",
			initialStatus: "healthy",
			updatedStatus: "healthy",
			wantUpdates:   1,
			wantErr:       "failed to mark compute GPU memory cluster",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var suite testsuite.WorkflowTestSuite
			activityEnv := suite.NewTestActivityEnvironment()
			mock := &mockComputeClient{
				getGpuMemoryClusterResponse: core.GetComputeGpuMemoryClusterResponse{ComputeGpuMemoryCluster: core.ComputeGpuMemoryCluster{
					Id: ptr(testClusterOCID),
					DefinedTags: map[string]map[string]interface{}{
						InstanceTagComputeInstanceHostActionsKey: {
							InstanceTagCustomerReportedGmcStatusKey: tt.initialStatus,
						},
					},
				}},
				getGpuMemoryClusterError: tt.getErr,
				updateGpuMemoryClusterResponse: core.UpdateComputeGpuMemoryClusterResponse{
					ComputeGpuMemoryCluster: core.ComputeGpuMemoryCluster{
						Id: ptr(testClusterOCID),
						DefinedTags: map[string]map[string]interface{}{
							InstanceTagComputeInstanceHostActionsKey: {
								InstanceTagCustomerReportedGmcStatusKey: tt.updatedStatus,
							},
						},
					},
				},
				updateGpuMemoryClusterError: tt.updateErr,
			}
			a := newActivity(mock)
			activityEnv.RegisterActivity(a.markClusterAsUnhealthy)

			encoded, err := activityEnv.ExecuteActivity(a.markClusterAsUnhealthy, markClusterAsUnhealthyArgs{
				ComputeGpuMemoryClusterOCID: testClusterOCID,
			})

			if len(mock.getGpuMemoryClusterRequests) != 1 {
				t.Fatalf("GetComputeGpuMemoryCluster() calls = %d, want 1", len(mock.getGpuMemoryClusterRequests))
			}
			getReq := mock.getGpuMemoryClusterRequests[0]
			if getReq.ComputeGpuMemoryClusterId == nil || *getReq.ComputeGpuMemoryClusterId != testClusterOCID {
				t.Fatalf("GetComputeGpuMemoryClusterRequest.ComputeGpuMemoryClusterId = %v, want %q", getReq.ComputeGpuMemoryClusterId, testClusterOCID)
			}
			if getReq.OpcRequestId == nil || *getReq.OpcRequestId == "" {
				t.Fatal("GetComputeGpuMemoryClusterRequest.OpcRequestId is empty")
			}
			if len(mock.updateGpuMemoryClusterRequests) != tt.wantUpdates {
				t.Fatalf("UpdateComputeGpuMemoryCluster() calls = %d, want %d", len(mock.updateGpuMemoryClusterRequests), tt.wantUpdates)
			}
			if tt.wantUpdates > 0 {
				req := mock.updateGpuMemoryClusterRequests[0]
				if req.ComputeGpuMemoryClusterId == nil || *req.ComputeGpuMemoryClusterId != testClusterOCID {
					t.Fatalf("UpdateComputeGpuMemoryClusterRequest.ComputeGpuMemoryClusterId = %v, want %q", req.ComputeGpuMemoryClusterId, testClusterOCID)
				}
				wantTags := map[string]map[string]interface{}{
					InstanceTagComputeInstanceHostActionsKey: {
						InstanceTagCustomerReportedGmcStatusKey: InstanceTagCustomerReportedStatusUnhealthyValue,
					},
				}
				if !reflect.DeepEqual(req.DefinedTags, wantTags) {
					t.Errorf("UpdateComputeGpuMemoryClusterRequest.DefinedTags = %v, want %v", req.DefinedTags, wantTags)
				}
				if req.OpcRequestId == nil || *req.OpcRequestId == "" {
					t.Fatal("UpdateComputeGpuMemoryClusterRequest.OpcRequestId is empty")
				}
			}

			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("markClusterAsUnhealthy() error = %v, want %q", err, tt.wantErr)
				}
				var appErr *temporal.ApplicationError
				if !errors.As(err, &appErr) {
					t.Fatalf("markClusterAsUnhealthy() error = %v, want application error", err)
				}
				if appErr.NonRetryable() != tt.wantNonRetryable {
					t.Errorf("NonRetryable() = %v, want %v", appErr.NonRetryable(), tt.wantNonRetryable)
				}
				if tt.wantNonRetryable && appErr.Type() != errorCodeNotFoundOrNotAuthorized {
					t.Errorf("application error type = %q, want %q", appErr.Type(), errorCodeNotFoundOrNotAuthorized)
				}
				return
			}
			if err != nil {
				t.Fatalf("markClusterAsUnhealthy() error = %v", err)
			}
			var result markClusterAsUnhealthyResult
			if err := encoded.Get(&result); err != nil {
				t.Fatalf("decode markClusterAsUnhealthy() result: %v", err)
			}
			want := markClusterAsUnhealthyResult{ComputeGpuMemoryClusterOCID: testClusterOCID, Success: true}
			if result != want {
				t.Errorf("markClusterAsUnhealthy() result = %+v, want %+v", result, want)
			}
		})
	}
}

func TestOciInstanceCustomerReportedHostStatusTag(t *testing.T) {
	withTag := func(value any) *core.Instance {
		return &core.Instance{
			DefinedTags: map[string]map[string]any{
				InstanceTagComputeInstanceHostActionsKey: {
					InstanceTagCustomerReportedHostStatusKey: value,
				},
			},
		}
	}
	tests := []struct {
		name     string
		instance *core.Instance
		want     string
	}{
		{name: "missing instance", want: `{"present": None, "value": None}`},
		{name: "missing namespace", instance: &core.Instance{}, want: `{"present": False, "value": None}`},
		{
			name: "missing key",
			instance: &core.Instance{DefinedTags: map[string]map[string]any{
				InstanceTagComputeInstanceHostActionsKey: {"OtherTag": "unhealthy"},
			}},
			want: `{"present": False, "value": None}`,
		},
		{name: "unhealthy", instance: withTag("unhealthy"), want: `{"present": True, "value": "unhealthy"}`},
		{name: "case variant", instance: withTag("UNHEALTHY"), want: `{"present": True, "value": "UNHEALTHY"}`},
		{
			name: "case variants in namespace and key",
			instance: &core.Instance{DefinedTags: map[string]map[string]any{
				"computeinstancehostactions": {"customerreportedhoststatus": "UNHEALTHY"},
			}},
			want: `{"present": True, "value": "UNHEALTHY"}`,
		},
		{name: "empty string", instance: withTag(""), want: `{"present": True, "value": ""}`},
		{name: "non-string", instance: withTag(true), want: `{"present": True, "value": None}`},
		{name: "null", instance: withTag(nil), want: `{"present": True, "value": None}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			const attrName = "customer_reported_host_status_tag"
			instance := &OciInstance{Instance: tt.instance}
			attr, ok := instance.Attrs()[attrName]
			if !ok {
				t.Fatalf("missing %s attribute", attrName)
			}
			value, err := scriptrt.ToStarValue(nil, attr, attrName)
			if err != nil {
				t.Fatal(err)
			}
			if got := value.String(); got != tt.want {
				t.Errorf("%s = %s, want %s", attrName, got, tt.want)
			}
		})
	}
}

func TestValidateStrictInstanceRejectsEveryNonExactRead(t *testing.T) {
	id := "instance-a"
	other := "instance-b"
	complete := func() *getInstanceResult {
		return &getInstanceResult{Instance: &OciInstance{Instance: &core.Instance{Id: &id, LifecycleState: core.InstanceLifecycleStateTerminating}}}
	}
	cases := map[string]*getInstanceResult{
		"nil result":      nil,
		"nil wrapper":     {},
		"nil instance":    {Instance: &OciInstance{}},
		"nil id":          {Instance: &OciInstance{Instance: &core.Instance{LifecycleState: core.InstanceLifecycleStateRunning}}},
		"mismatched id":   {Instance: &OciInstance{Instance: &core.Instance{Id: &other, LifecycleState: core.InstanceLifecycleStateRunning}}},
		"empty lifecycle": {Instance: &OciInstance{Instance: &core.Instance{Id: &id}}},
	}
	for name, res := range cases {
		if got, err := validateStrictInstance(id, res); err == nil || got != nil {
			t.Errorf("%s: got %v err=%v", name, got, err)
		}
	}
	got, err := validateStrictInstance(id, complete())
	if err != nil || got == nil || got.Instance.LifecycleState != core.InstanceLifecycleStateTerminating {
		t.Fatalf("complete read rejected: %v %v", got, err)
	}
}
