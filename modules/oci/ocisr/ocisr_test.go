// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package ocisr

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/oracle/oci-go-sdk/v65/cims"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/oci"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

type fakeIncidentClient struct {
	createRequest cims.CreateIncidentRequest
	createResult  cims.CreateIncidentResponse
	createErr     error
	createCalls   int
	updateResult  cims.UpdateIncidentResponse
}

func (c *fakeIncidentClient) CreateIncident(ctx context.Context, request cims.CreateIncidentRequest) (cims.CreateIncidentResponse, error) {
	c.createCalls++
	c.createRequest = request
	return c.createResult, c.createErr
}

func (c *fakeIncidentClient) UpdateIncident(ctx context.Context, request cims.UpdateIncidentRequest) (cims.UpdateIncidentResponse, error) {
	return c.updateResult, nil
}

func TestNewModuleDoesNotInitializeIncidentClient(t *testing.T) {
	w := worker.NewMockWorker()
	module := NewModule(&ModuleConfig{
		BaseModuleConfig: oci.BaseModuleConfig{
			UserOCID:    "user",
			TenancyOCID: "tenancy",
			Region:      "us-ashburn-1",
			Fingerprint: "fingerprint",
		},
		CustomerSupportID: "support-id",
	}, w, nil)
	if module == nil {
		t.Fatal("expected module")
	}
}

func TestCreateIncidentUsesRuntimeClient(t *testing.T) {
	key := "INC-1"
	title := "test incident"
	client := &fakeIncidentClient{
		createResult: cims.CreateIncidentResponse{
			Incident: cims.Incident{
				Key: &key,
			},
		},
	}
	activity := &ocisrActivities{
		getIncidentClient: func() (ociIncidentClient, error) {
			return client, nil
		},
		tenancyID:         "tenancy",
		userID:            "user",
		region:            "us-ashburn-1",
		customerSupportID: "support-id",
	}

	result, err := executeCreateIncidentActivity(t, activity, createIncidentArgs{
		Title:       title,
		Description: "description",
		Severity:    cims.CreateTicketDetailsSeverityHigh,
	})
	if err != nil {
		t.Fatalf("createIncident returned error: %v", err)
	}
	if result.Incident.Key == nil || *result.Incident.Key != key {
		t.Fatalf("incident key = %v, want %q", result.Incident.Key, key)
	}
	if client.createCalls != 1 {
		t.Fatalf("client create calls = %d, want 1", client.createCalls)
	}
	if client.createRequest.CreateIncidentDetails.Csi == nil || *client.createRequest.CreateIncidentDetails.Csi != "support-id" {
		t.Fatalf("customer support ID = %v, want support-id", client.createRequest.CreateIncidentDetails.Csi)
	}
}

func TestCreateIncidentWithoutKeyIsNotRetried(t *testing.T) {
	empty := ""
	for name, key := range map[string]*string{"missing": nil, "empty": &empty} {
		t.Run(name, func(t *testing.T) {
			client := &fakeIncidentClient{createResult: cims.CreateIncidentResponse{Incident: cims.Incident{Key: key}}}
			activity := &ocisrActivities{getIncidentClient: func() (ociIncidentClient, error) { return client, nil }}

			_, err := executeCreateIncidentActivity(t, activity, createIncidentArgs{
				Title:       "title",
				Description: "description",
				Severity:    cims.CreateTicketDetailsSeverityHigh,
			})

			// A second attempt would open a second request at OCI.
			var appErr *temporal.ApplicationError
			if !errors.As(err, &appErr) || !appErr.NonRetryable() {
				t.Fatalf("createIncident error = %v, want one that is not retried", err)
			}
			if !strings.Contains(err.Error(), "OCI returned no key") {
				t.Fatalf("createIncident error = %v, want it to name the missing key", err)
			}
		})
	}
}

// During a rolling update, a worker of the previous release can read the result.
func TestCloseIncidentReturnsTheIncident(t *testing.T) {
	key := "INC-1"
	client := &fakeIncidentClient{updateResult: cims.UpdateIncidentResponse{Incident: cims.Incident{Key: &key}}}
	activity := &ocisrActivities{getIncidentClient: func() (ociIncidentClient, error) { return client, nil }}

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestActivityEnvironment()
	env.RegisterActivity(activity.closeIncident)
	value, err := env.ExecuteActivity(activity.closeIncident, closeIncidentArgs{IncidentKey: key, Comment: "done"})
	if err != nil {
		t.Fatal(err)
	}

	var result struct{ Incident cims.Incident }
	if err := value.Get(&result); err != nil {
		t.Fatal(err)
	}
	if result.Incident.Key == nil || *result.Incident.Key != key {
		t.Fatalf("incident key = %v, want %q", result.Incident.Key, key)
	}
}

func TestCreateIncidentReturnsRuntimeInitError(t *testing.T) {
	activity := &ocisrActivities{
		getIncidentClient: newOCIIncidentClientGetter(oci.BaseModuleConfig{}, ""),
	}

	_, err := executeCreateIncidentActivity(t, activity, createIncidentArgs{
		Title:       "title",
		Description: "description",
		Severity:    cims.CreateTicketDetailsSeverityHigh,
	})

	if err == nil {
		t.Fatal("expected runtime init error")
	}
	if !strings.Contains(err.Error(), "initialize OCI incident client") {
		t.Fatalf("error %q does not contain runtime client context", err.Error())
	}
	if !strings.Contains(err.Error(), "private_key_file_path is required") {
		t.Fatalf("error %q does not contain missing key context", err.Error())
	}
}

func TestOCIIncidentClientGetterCachesSuccessfulClient(t *testing.T) {
	config := validOCIBaseModuleConfig(t)
	getIncidentClient := newOCIIncidentClientGetter(config, "")

	first, err := getIncidentClient()
	if err != nil {
		t.Fatalf("first getIncidentClient returned error: %v", err)
	}
	if removeErr := os.Remove(config.PrivateKeyFilePath); removeErr != nil {
		t.Fatalf("failed to remove OCI private key: %v", removeErr)
	}
	second, err := getIncidentClient()
	if err != nil {
		t.Fatalf("second getIncidentClient returned error: %v", err)
	}

	if first == nil || second == nil {
		t.Fatal("cached activity returned nil client")
	}
}

func TestOCIIncidentClientGetterAppliesEndpointOverride(t *testing.T) {
	endpoint := "https://cims.override.example" // oss-allow: private-surface (grandfathered)
	getIncidentClient := newOCIIncidentClientGetter(validOCIBaseModuleConfig(t), endpoint)

	got, err := getIncidentClient()
	if err != nil {
		t.Fatalf("getIncidentClient returned error: %v", err)
	}
	client, ok := got.(cims.IncidentClient)
	if !ok {
		t.Fatalf("getIncidentClient returned %T, want cims.IncidentClient", got)
	}
	if client.Host != endpoint {
		t.Fatalf("client host = %q, want %q", client.Host, endpoint)
	}
}

func TestOCIIncidentClientGetterDoesNotCacheFailedInitialization(t *testing.T) {
	privateKeyPath := filepath.Join(t.TempDir(), "oci_private_key.pem")
	config := oci.BaseModuleConfig{
		UserOCID:           "user",
		TenancyOCID:        "tenancy",
		Region:             "us-ashburn-1",
		Fingerprint:        "fingerprint",
		PrivateKeyFilePath: privateKeyPath,
	}
	getIncidentClient := newOCIIncidentClientGetter(config, "")

	_, err := getIncidentClient()
	if err == nil || !strings.Contains(err.Error(), "read OCI private key file") {
		t.Fatalf("first getIncidentClient error = %v, want missing private key file", err)
	}
	writeOCIPrivateKey(t, privateKeyPath)
	got, err := getIncidentClient()
	if err != nil {
		t.Fatalf("second getIncidentClient returned error: %v", err)
	}

	if got == nil {
		t.Fatal("activity returned nil client")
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

func writeOCIPrivateKey(t *testing.T, privateKeyPath string) {
	t.Helper()

	key, err := rsa.GenerateKey(rand.Reader, 1024)
	if err != nil {
		t.Fatalf("failed to generate RSA key: %v", err)
	}
	privateKey := pem.EncodeToMemory(&pem.Block{
		Type:  "RSA PRIVATE KEY",
		Bytes: x509.MarshalPKCS1PrivateKey(key),
	})
	if err := os.WriteFile(privateKeyPath, privateKey, 0o600); err != nil {
		t.Fatalf("failed to write OCI private key: %v", err)
	}
}

func executeCreateIncidentActivity(t *testing.T, activity *ocisrActivities, args createIncidentArgs) (*createIncidentResult, error) {
	t.Helper()

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestActivityEnvironment()
	env.RegisterActivity(activity.createIncident)

	value, err := env.ExecuteActivity(activity.createIncident, args)
	if err != nil {
		return nil, err
	}

	var result createIncidentResult
	if err := value.Get(&result); err != nil {
		t.Fatalf("failed to decode result: %v", err)
	}
	return &result, nil
}
