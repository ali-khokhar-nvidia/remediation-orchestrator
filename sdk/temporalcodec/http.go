// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package temporalcodec

import (
	"fmt"
	"net/http"

	"go.temporal.io/sdk/converter"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/authz"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/rbac"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/token"
)

// EndpointPath is the codec endpoint to configure in the same-origin Temporal UI.
const EndpointPath = "/api/v1/temporal-codec"

const (
	operationEncode   = "encode"
	operationDecode   = "decode"
	operationDownload = "download"
)

const (
	// maxRequestBytes fits one event's payload list, which is what Temporal UI
	// sends per request: Temporal limits the list to 2 MiB by default, and base64
	// in the JSON body adds a third.
	maxRequestBytes = 4 << 20
	// maxDecodedBytes caps what one request's payloads may inflate to, including
	// payloads read back from external storage.
	maxDecodedBytes = 32 << 20
)

// RegisterRoutes exposes payload transformations under application authorization.
// External references have no verifiable tenant identity, so enabling storage
// requires deployment-wide site-admin access to the codec endpoint.
func RegisterRoutes(mux *authz.AuthorizedMux, compress bool, storage *converter.ExternalStorage) error {
	codec := newCodec(compress, sourceHTTP)
	codec.maxDecodedBytes = maxDecodedBytes
	options := converter.PayloadHTTPHandlerOptions{PreStorageCodecs: []converter.PayloadCodec{codec}}
	scope := rbac.ScopeWorkflowView
	if storage != nil {
		options.ExternalStorage = *storage
		scope = rbac.ScopeSiteAdmin
	}
	handler, err := converter.NewPayloadHTTPHandler(options)
	if err != nil {
		return fmt.Errorf("create payload handler: %w", err)
	}
	guarded := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if storage != nil {
			if token.ClaimsFromContext(r.Context()) == nil {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			if !authz.Enforced(mux.Authorizer()) {
				w.WriteHeader(http.StatusForbidden)
				return
			}
		}
		r.Body = http.MaxBytesReader(w, r.Body, maxRequestBytes)
		handler.ServeHTTP(w, r)
	})
	for _, operation := range []string{operationEncode, operationDecode, operationDownload} {
		mux.HandleScoped("POST "+EndpointPath+"/"+operation, scope, guarded)
	}
	return nil
}
