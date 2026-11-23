// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nexus

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/client"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/authz"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/token"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/router"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
)

func nexusAdminHandler(t *testing.T, a *discoveryAdmin) http.Handler {
	t.Helper()
	mux := http.NewServeMux()
	a.RegisterRoutes(authz.NewAuthorizedMux(router.WithRouteTags(mux), authz.NewRBACAuthorizer("site-admins")))
	return mux
}

func TestNexusAdministrativeAPIRequiresSiteAdmin(t *testing.T) {
	handler := nexusAdminHandler(t, &discoveryAdmin{logger: slogt.New(t)})
	for _, path := range []struct{ method, path string }{
		{http.MethodPost, "/api/v1/nexus/discovery/flush"},
	} {
		for _, authenticated := range []bool{false, true} {
			ctx := t.Context()
			want := http.StatusUnauthorized
			if authenticated {
				ctx = token.ContextWithClaims(ctx, &token.Claims{Email: "tenant@example.com", Groups: []string{"tenant-admins"}})
				want = http.StatusForbidden
			}
			request := httptest.NewRequestWithContext(ctx, path.method, path.path, strings.NewReader("{}"))
			request.Header.Set("Content-Type", "application/json")
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, request)
			if rec.Code != want {
				t.Fatalf("%s authenticated=%t code=%d body=%s", path.path, authenticated, rec.Code, rec.Body.String())
			}
		}
	}
}

type flushSignalClient struct {
	client.Client
	t     *testing.T
	err   error
	calls int
}

func (c *flushSignalClient) SignalWorkflow(_ context.Context, workflowID, runID, signal string, arg any) error {
	if workflowID != DiscoveryWorkflowID || runID != "" || signal != discoveryFlush || arg != (struct{}{}) {
		c.t.Fatalf("unexpected flush signal: %q %q %q %#v", workflowID, runID, signal, arg)
	}
	c.calls++
	return c.err
}

func TestNexusFlushAcknowledgesSignalWithoutQueryingDiscovery(t *testing.T) {
	for _, failure := range []bool{false, true} {
		tc := &flushSignalClient{t: t}
		want := http.StatusAccepted
		if failure {
			tc.err = errors.New("Temporal unavailable")
			want = http.StatusInternalServerError
		}
		handler := nexusAdminHandler(t, &discoveryAdmin{logger: slogt.New(t)})
		for range 2 {
			ctx := token.ContextWithClaims(t.Context(), &token.Claims{Email: "admin@example.com", Groups: []string{"site-admins"}})
			ctx = temporalutil.WithClient(ctx, tc)
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, httptest.NewRequestWithContext(ctx, http.MethodPost, "/api/v1/nexus/discovery/flush", nil))
			if rec.Code != want {
				t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
			}
		}
		if tc.calls != 2 {
			t.Fatalf("flush signals=%d; each request must send a signal", tc.calls)
		}
	}
}
