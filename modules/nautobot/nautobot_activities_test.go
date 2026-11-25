// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nautobot

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/neilotoole/slogt"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/testsuite"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/workflows"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store/mockstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

func setupTestActivities(t *testing.T) (*nautobotActivities, func()) {
	mockServer := NewNautobotMockServer(t)
	server := mockServer.Start()
	activities := &nautobotActivities{
		url: server.URL,
		client: &http.Client{
			Transport: authRoundTripper{
				rt:    http.DefaultTransport,
				token: "testtoken0123456789012345678901234567890",
			},
			Timeout: 5 * time.Second,
		},
		pollInterval: time.Second,
	}
	return activities, mockServer.Close
}

func TestDcimGet(t *testing.T) {
	activities, cleanup := setupTestActivities(t)
	defer cleanup()
	ctx := context.Background()
	result, err := activities.dcimGet(ctx, dcimGetArgs{Id: "device-1"})
	if err != nil {
		t.Fatalf("get failed: %v", err)
	}
	if result.Data.Device.Name != "test-device-1" {
		t.Errorf("unexpected device result: %+v", result)
	}
	if result.Data.Device.ObjectType != "DeviceType" {
		t.Errorf("unexpected object type: %q", result.Data.Device.ObjectType)
	}
	if result.Data.Device.CustomFields.ResourceInfo.Id != "instance-1" {
		t.Errorf("unexpected instance id: %q", result.Data.Device.CustomFields.ResourceInfo.Id)
	}
}

func TestDcimSearch(t *testing.T) {
	activities, cleanup := setupTestActivities(t)
	defer cleanup()
	ctx := context.Background()
	result, err := activities.dcimSearch(ctx, dcimSearchArgs{Search: "test-device"})
	if err != nil {
		t.Fatalf("dcimSearch failed: %v", err)
	}
	if len(result.Devices) != 1 || result.Devices[0].Name != "test-device-1" {
		t.Errorf("unexpected device result: %+v", result.Devices)
	}
	if result.Devices[0].ObjectType != "DeviceType" {
		t.Errorf("unexpected object type: %q", result.Devices[0].ObjectType)
	}
	if result.Devices[0].CustomFields.ResourceInfo.Id != "instance-1" {
		t.Errorf("unexpected instance id: %q", result.Devices[0].CustomFields.ResourceInfo.Id)
	}
}

func TestGetStatuses(t *testing.T) {
	activities, cleanup := setupTestActivities(t)
	defer cleanup()
	ctx := context.Background()
	result, err := activities.getStatuses(ctx, getStatusesArgs{})
	if err != nil {
		t.Fatalf("getStatuses failed: %v", err)
	}
	if len(result.Data.Statuses) != 2 {
		t.Errorf("expected 2 statuses, got %d", len(result.Data.Statuses))
	}
	for _, status := range result.Data.Statuses {
		if status.Name != "Active" && status.Name != "Offline" {
			t.Errorf("unexpected status name: %s", status.Name)
		}
	}
}

func TestGetTags(t *testing.T) {
	activities, cleanup := setupTestActivities(t)
	defer cleanup()
	ctx := context.Background()
	result, err := activities.getTags(ctx, getTagsArgs{})
	if err != nil {
		t.Fatalf("getTags failed: %v", err)
	}
	if len(result.Data.Tags) != 2 {
		t.Errorf("expected 2 tags, got %d", len(result.Data.Tags))
	}
}

func TestGetNvlinkDomains(t *testing.T) {
	activities, cleanup := setupTestActivities(t)
	defer cleanup()
	ctx := context.Background()
	result, err := activities.getNvlinkDomains(ctx, GetNvlinkDomainsArgs{})
	if err != nil {
		t.Fatalf("getNvlinkDomains failed: %v", err)
	}
	if len(result.Data.NvlinkDomains) != 1 || result.Data.NvlinkDomains[0].Name != "test-domain" || len(result.Data.NvlinkDomains[0].Members) != 1 {
		t.Errorf("unexpected domain result: %+v", result.Data.NvlinkDomains)
	}
	if result.Data.NvlinkDomains[0].ObjectType != "NVLinkDomainType" {
		t.Errorf("unexpected object type: %q", result.Data.NvlinkDomains[0].ObjectType)
	}
	if result.Data.NvlinkDomains[0].Members[0].ObjectType != "DeviceType" {
		t.Errorf("unexpected member object type: %q", result.Data.NvlinkDomains[0].Members[0].ObjectType)
	}
	if result.Data.NvlinkDomains[0].Members[0].CustomFields.ResourceInfo.Id != "instance-1" {
		t.Errorf("unexpected member instance id: %q", result.Data.NvlinkDomains[0].Members[0].CustomFields.ResourceInfo.Id)
	}
	if result.Data.NvlinkDomains[0].Members[0].Name != "test-device-1" {
		t.Errorf("unexpected member result: %+v", result.Data.NvlinkDomains[0].Members)
	}
	if result.Data.NvlinkDomains[0].Members[0].Status.Name != "Active" {
		t.Errorf("unexpected device status: %+v", result.Data.NvlinkDomains[0].Members[0].Status)
	}
}

// The callback poll reads Nautobot only when a script registered an on_target callback.
func TestProcessCallbacksReadsNautobotOnlyWithCallbacks(t *testing.T) {
	tests := []struct {
		name         string
		withCallback bool
	}{
		{"no callbacks", false},
		{"callback registered", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mock := NewNautobotMockServer(t)
			var requests atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests.Add(1)
				mock.GetHandler().ServeHTTP(w, r)
			}))
			defer server.Close()

			scripts := mockstore.NewMockStore(mockstore.MockStoreData{})
			if tt.withCallback {
				script, err := scripts.AddNewScript(t.Context(), "callbacks.star", "", store.DefaultUser)
				if err != nil {
					t.Fatalf("AddNewScript() error = %v", err)
				}
				// The callback has no filter, so this case checks only that Nautobot is read.
				callback := scriptrt.NewTestEntrypoint("on_device", targetCallbackEntrypointType, script.ID, script.Name)
				if err := scripts.AddOrUpdateEntrypoint(t.Context(), callback); err != nil {
					t.Fatalf("AddOrUpdateEntrypoint() error = %v", err)
				}
			}

			activities := &nautobotActivities{
				url: server.URL,
				client: &http.Client{
					Transport: authRoundTripper{rt: http.DefaultTransport, token: testToken},
					Timeout:   5 * time.Second,
				},
				store: scripts,
			}
			result, err := activities.processCallbacks(t.Context(), processCallbacksArgs{})
			if err != nil {
				t.Fatalf("processCallbacks() error = %v", err)
			}
			if read := requests.Load() > 0; read != tt.withCallback {
				t.Fatalf("Nautobot read = %v, want %v", read, tt.withCallback)
			}
			if !tt.withCallback && (result.NumWorkflowsLaunched != 0 || len(result.Errors) != 0) {
				t.Fatalf("processCallbacks() = %+v, want an empty result", result)
			}
		})
	}
}

// startRecordingClient records the options of the one workflow start it sees.
type startRecordingClient struct {
	client.Client
	starts []client.StartWorkflowOptions
}

func (c *startRecordingClient) DescribeWorkflowExecution(context.Context, string, string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
	return nil, serviceerror.NewNotFound("workflow not found")
}

func (c *startRecordingClient) ExecuteWorkflow(_ context.Context, opts client.StartWorkflowOptions, _ interface{}, _ ...interface{}) (client.WorkflowRun, error) {
	c.starts = append(c.starts, opts)
	return nil, nil
}

// A tenant runtime builds nautobot against a worker with no queue, so a
// callback launched from the poll activity starts on that activity's queue.
func TestLaunchWorkflowStartsOnTheActivityQueue(t *testing.T) {
	temporalClient := &startRecordingClient{}
	ctx := temporalutil.WithTemporalRuntimeContext(t.Context(), temporalutil.TemporalRuntimeContext{Client: temporalClient})
	scripts := mockstore.NewMockStore(mockstore.MockStoreData{})
	const script = `def on_device(target):
    """Handle a device.

    Args:
        target: string, the device ID.
    """
    pass

register_workflow(on_device)
`
	if _, err := scripts.AddNewScript(ctx, "callbacks.star", script, store.DefaultUser); err != nil {
		t.Fatalf("AddNewScript() error = %v", err)
	}
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithBuiltin(workflows.NewModule(nil))))
	m := core.NewMinimal(ctx, scripts, rt, worker.NewMockWorker(), workflowexec.NewTenantExecutor(workflowexec.ModeSingle))
	a := &nautobotActivities{executeWorkflow: m.ExecuteWorkflow}
	callback := scriptrt.NewTestEntrypoint("on_device", targetCallbackEntrypointType, uuid.Nil, "callbacks.star")

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestActivityEnvironment()
	env.RegisterActivityWithOptions(func(ctx context.Context) error {
		return a.launchWorkflow(ctx, callback, "device-1", "on_target_callbacks.star_on_device-device-1")
	}, activity.RegisterOptions{Name: "launch_callback"})

	if _, err := env.ExecuteActivity("launch_callback"); err != nil {
		t.Fatalf("ExecuteActivity() error = %v", err)
	}
	if len(temporalClient.starts) != 1 {
		t.Fatalf("starts = %d, want 1", len(temporalClient.starts))
	}
	if got := temporalClient.starts[0].TaskQueue; got != "default-test-taskqueue" {
		t.Fatalf("start TaskQueue = %q, want the activity queue %q", got, "default-test-taskqueue")
	}
}

func TestCallNautobotErrors(t *testing.T) {
	tests := []struct {
		name string
		fn   func(*nautobotActivities) error
	}{
		{"NonOK", func(a *nautobotActivities) error {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(500)
				if _, err := w.Write([]byte("error")); err != nil {
					t.Fatalf("failed to write error: %v", err)
				}
			}))
			defer server.Close()
			a.url = server.URL
			_, err := a.callNautobot(context.Background(), "/bad", "GET", nil)
			return err
		}},
		{"BodyReadError", func(a *nautobotActivities) error {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Length", "1")
				conn, _, _ := w.(http.Hijacker).Hijack()
				err := conn.Close()
				if err != nil {
					t.Fatalf("failed to close connection: %v", err)
				}
			}))
			defer server.Close()
			a.url = server.URL
			_, err := a.callNautobot(context.Background(), "/bad", "GET", nil)
			return err
		}},
		{"InvalidEndpointPath", func(a *nautobotActivities) error {
			_, err := a.callNautobot(context.Background(), "badpath", "GET", nil)
			return err
		}},
		{"Redirect", func(a *nautobotActivities) error {
			_, err := a.callNautobot(context.Background(), "/redirect", "GET", nil)
			return err
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			activities, cleanup := setupTestActivities(t)
			defer cleanup()
			err := tt.fn(activities)
			if err == nil {
				t.Errorf("expected error in %s", tt.name)
			}
		})
	}
}

// Helper for add/remove tag and update status tests
func runTagAndStatusTests(t *testing.T, name string, endpoint string, getObj func(context.Context) *Filterable, addTag func(context.Context, string) error, removeTag func(context.Context, string) error, updateStatus func(context.Context, string) error) {
	t.Run(name+"_AddRemoveTag", func(t *testing.T) {
		tests := []struct {
			testName string
			tag      string
			action   string // "add" or "remove"
			wantErr  string
		}{
			{"add new tag", "another-tag", "add", "tag another-tag not found"},
			{"add existing tag", "test-tag", "add", ""},
			{"add new-tag", "new-tag", "add", ""},
			{"remove existing tag", "test-tag", "remove", ""},
			{"remove non-existent tag", "missing-tag", "remove", "tag missing-tag not found"},
		}
		ctx := context.Background()
		for _, tt := range tests {
			t.Run(tt.testName, func(t *testing.T) {
				var err error
				if tt.action == "add" {
					err = addTag(ctx, tt.tag)
				} else {
					err = removeTag(ctx, tt.tag)
				}
				if tt.wantErr == "" && err != nil {
					t.Errorf("unexpected error: %v", err)
				}
				if tt.wantErr != "" && (err == nil || err.Error() != tt.wantErr) {
					t.Errorf("expected error %q, got %v", tt.wantErr, err)
				}
				// Check tags after update
				filterable := getObj(ctx)
				tagNames := make(map[string]struct{})
				for _, tag := range filterable.Tags {
					tagNames[tag.Name] = struct{}{}
				}
				if tt.action == "add" && tt.wantErr == "" && tt.tag != "another-tag" {
					if _, ok := tagNames[tt.tag]; !ok {
						t.Errorf("tag %q not found after add", tt.tag)
					}
				}
				if tt.action == "remove" && tt.wantErr == "" {
					if _, ok := tagNames[tt.tag]; ok {
						t.Errorf("tag %q still present after remove", tt.tag)
					}
				}
			})
		}
	})

	t.Run(name+"_UpdateStatus", func(t *testing.T) {
		statuses := []string{"Offline", "Active"}
		ctx := context.Background()
		for _, status := range statuses {
			t.Run("update status to "+status, func(t *testing.T) {
				err := updateStatus(ctx, status)
				if err != nil {
					t.Fatalf("updateStatus to %s failed: %v", status, err)
				}
				filterable := getObj(ctx)
				if filterable.Status.Name != status {
					t.Errorf("expected status %q, got %q", status, filterable.Status.Name)
				}
			})
		}
	})
}

func TestDeviceTagAndStatus(t *testing.T) {
	activities, cleanup := setupTestActivities(t)
	defer cleanup()
	endpoint := dcimDevicesPath + "device-1"
	runTagAndStatusTests(
		t,
		"Device",
		endpoint,
		func(ctx context.Context) *Filterable {
			result, err := activities.dcimGet(ctx, dcimGetArgs{Id: "device-1"})
			if err != nil {
				t.Fatalf("dcimGet failed: %v", err)
			}
			return &Filterable{
				Id:         result.Data.Device.Id,
				Tags:       result.Data.Device.Tags,
				Status:     result.Data.Device.Status,
				ObjectType: result.Data.Device.ObjectType,
				Name:       result.Data.Device.Name,
			}
		},
		func(ctx context.Context, tag string) error {
			_, err := activities.addTag(ctx, tagArgs{Endpoint: endpoint, Tag: tag})
			return err
		},
		func(ctx context.Context, tag string) error {
			_, err := activities.removeTag(ctx, tagArgs{Endpoint: endpoint, Tag: tag})
			return err
		},
		func(ctx context.Context, status string) error {
			_, err := activities.updateStatus(ctx, updateStatusArgs{Endpoint: endpoint, Status: status})
			return err
		},
	)
}

func TestDomainTagAndStatus(t *testing.T) {
	activities, cleanup := setupTestActivities(t)
	defer cleanup()
	endpoint := nvlinkDomainsPath + "domain-1"
	runTagAndStatusTests(
		t,
		"Domain",
		endpoint,
		func(ctx context.Context) *Filterable {
			result, err := activities.getNvlinkDomains(ctx, GetNvlinkDomainsArgs{})
			if err != nil {
				t.Fatalf("getNvlinkDomains failed: %v", err)
			}
			var domain *NvlinkDomain
			for i := range result.Data.NvlinkDomains {
				if result.Data.NvlinkDomains[i].Id == "domain-1" {
					domain = &result.Data.NvlinkDomains[i]
					break
				}
			}
			if domain == nil {
				t.Fatalf("domain %s not found", "domain-1")
			}
			return &Filterable{
				Id:         domain.Id,
				Tags:       domain.Tags,
				Status:     domain.Status,
				ObjectType: domain.ObjectType,
				Name:       domain.Name,
			}
		},
		func(ctx context.Context, tag string) error {
			_, err := activities.addTag(ctx, tagArgs{Endpoint: endpoint, Tag: tag})
			return err
		},
		func(ctx context.Context, tag string) error {
			_, err := activities.removeTag(ctx, tagArgs{Endpoint: endpoint, Tag: tag})
			return err
		},
		func(ctx context.Context, status string) error {
			_, err := activities.updateStatus(ctx, updateStatusArgs{Endpoint: endpoint, Status: status})
			return err
		},
	)
}
