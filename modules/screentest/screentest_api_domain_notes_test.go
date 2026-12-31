// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package screentest

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/domainnotes"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
)

func TestHandleDomainNoteLifecycle(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	m := &Module{pool: pool}

	post := func(t *testing.T, body string) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(http.MethodPost, "/api/v1/screen-test/domain-notes", strings.NewReader(body))
		w := httptest.NewRecorder()
		m.handleUpsertDomainNote(w, req)
		return w
	}
	getNote := func(t *testing.T, domain string) domainnotes.DomainNote {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, "/api/v1/screen-test/domain-notes?domain="+domain, nil)
		w := httptest.NewRecorder()
		m.handleGetDomainNote(w, req)
		if w.Code != http.StatusOK {
			t.Fatalf("GET %s: status %d body %s", domain, w.Code, w.Body.String())
		}
		var got domainnotes.DomainNote
		if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
			t.Fatalf("decode GET body: %v", err)
		}
		return got
	}

	if w := post(t, `{"domain":"domain-x","note":"hello"}`); w.Code != http.StatusNoContent {
		t.Fatalf("create: status %d body %s", w.Code, w.Body.String())
	}
	got := getNote(t, "domain-x")
	if got.Note != "hello" {
		t.Fatalf("expected note hello, got %+v", got)
	}
	if got.UpdatedBy != store.DefaultUser {
		t.Fatalf("expected author %q fallback, got %q", store.DefaultUser, got.UpdatedBy)
	}

	if w := post(t, `{"domain":"domain-x","note":"updated"}`); w.Code != http.StatusNoContent {
		t.Fatalf("overwrite: status %d", w.Code)
	}
	if got := getNote(t, "domain-x"); got.Note != "updated" {
		t.Fatalf("expected updated note, got %+v", got)
	}

	// A blank note clears the domain rather than storing empty text.
	if w := post(t, `{"domain":"domain-x","note":"   "}`); w.Code != http.StatusNoContent {
		t.Fatalf("clear: status %d", w.Code)
	}
	if got := getNote(t, "domain-x"); got.Note != "" {
		t.Fatalf("expected cleared note, got %+v", got)
	}
}

func TestHandleDomainNoteValidation(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	m := &Module{pool: pool}

	call := func(t *testing.T, body string) int {
		t.Helper()
		req := httptest.NewRequest(http.MethodPost, "/api/v1/screen-test/domain-notes", strings.NewReader(body))
		w := httptest.NewRecorder()
		m.handleUpsertDomainNote(w, req)
		return w.Code
	}

	if code := call(t, `{"note":"orphan"}`); code != http.StatusBadRequest {
		t.Fatalf("missing domain: expected 400, got %d", code)
	}
	if code := call(t, `not json`); code != http.StatusBadRequest {
		t.Fatalf("bad json: expected 400, got %d", code)
	}
	if code := call(t, `{"domain":"d","note":"`+strings.Repeat("x", maxDomainNoteLength+1)+`"}`); code != http.StatusBadRequest {
		t.Fatalf("note too long: expected 400, got %d", code)
	}
	if code := call(t, `{"domain":"`+strings.Repeat("d", maxDomainNameLength+1)+`","note":"x"}`); code != http.StatusBadRequest {
		t.Fatalf("domain too long: expected 400, got %d", code)
	}

	req := httptest.NewRequest(http.MethodGet, "/api/v1/screen-test/domain-notes", nil)
	w := httptest.NewRecorder()
	m.handleGetDomainNote(w, req)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("GET without domain: expected 400, got %d", w.Code)
	}
}
