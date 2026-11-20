// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package sharedresultstore

import (
	"bytes"
	"context"
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"fmt"
	"io"
	"net/http"
	"time"
	"unicode/utf8"

	"go.temporal.io/sdk/temporal"

	httpmodule "github.com/dsx-ai-factory/remediation-orchestrator/modules/http"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

// Bound worker allocations while allowing a single document to carry multi-node results.
const maxPublicationEnvelopeBytes = 16_000_000

type envelopePublicationAdapter struct{}

func (envelopePublicationAdapter) Prepare(ctx context.Context, document *scriptrt.File, metadata publicationMetadata) (context.Context, *scriptrt.File) {
	registry := scriptrt.NewFileSourceRegistry()
	registry.Register("publication-envelope", publicationEnvelopeFileSource{registry: scriptrt.FileSourceRegistryFromContext(ctx), document: document, metadata: metadata, publishedAt: time.Now().UnixMilli()})
	return scriptrt.WithFileSourceRegistry(ctx, registry), scriptrt.NewFile("document.json", "publication-envelope", "document")
}

func (envelopePublicationAdapter) Accepted(response *httpmodule.Response) bool {
	return response.StatusCode == http.StatusCreated && confirmedEnvelopeReceipt(response.Body)
}

type publicationEnvelope struct {
	Kind          string `json:"s_document_kind"`
	DocumentID    string `json:"s_document_id"`
	CorrelationID string `json:"s_correlation_id"`
	SchemaVersion string `json:"s_schema_version"`
	ContentHash   string `json:"s_content_hash,omitempty"`
	PublishedAt   int64  `json:"ts_published"`
	Payload       string `json:"ni_payload"`
}

type publicationEnvelopeFileSource struct {
	registry    *scriptrt.FileSourceRegistry
	document    *scriptrt.File
	metadata    publicationMetadata
	publishedAt int64
}

func (s publicationEnvelopeFileSource) OpenFile(ctx context.Context, _, _ string) (io.ReadCloser, error) {
	// Resolve the original file in its own registry while retaining this read's cancellation and values.
	reader, err := s.document.Open(scriptrt.WithFileSourceRegistry(ctx, s.registry))
	if err != nil {
		return nil, err
	}
	// The encoded envelope cannot be smaller than its original document.
	body, readErr := io.ReadAll(io.LimitReader(reader, maxPublicationEnvelopeBytes+1))
	closeErr := reader.Close()
	if readErr != nil {
		return nil, readErr
	}
	if closeErr != nil {
		return nil, closeErr
	}
	documentID, err := s.metadata.documentID(body)
	if err != nil {
		return nil, temporal.NewNonRetryableApplicationError("HTTP export document: "+err.Error(), "InvalidExportDocument", nil)
	}
	envelope, err := encodePublicationEnvelope(body, s.metadata.Kind, documentID, s.publishedAt)
	if err != nil {
		return nil, temporal.NewNonRetryableApplicationError("HTTP export document: "+err.Error(), "InvalidExportDocument", nil)
	}
	return io.NopCloser(bytes.NewReader(envelope)), nil
}

func encodePublicationEnvelope(body []byte, kind, documentID string, publishedAt int64) ([]byte, error) {
	if len(body) > maxPublicationEnvelopeBytes {
		return nil, fmt.Errorf("envelope exceeds the %d-byte limit", maxPublicationEnvelopeBytes)
	}
	// encoding/json replaces invalid UTF-8, which would violate lossless delivery.
	if !utf8.Valid(body) {
		return nil, fmt.Errorf("document must be valid UTF-8")
	}
	var identity struct {
		CorrelationID string `json:"correlation_id"`
		SchemaVersion string `json:"schema_version"`
		ContentHash   string `json:"content_hash"`
	}
	if err := jsonv2.Unmarshal(body, &identity); err != nil {
		return nil, fmt.Errorf("read document identity: %w", err)
	}
	envelope := publicationEnvelope{
		Kind:          kind,
		DocumentID:    documentID,
		CorrelationID: identity.CorrelationID,
		SchemaVersion: identity.SchemaVersion,
		ContentHash:   identity.ContentHash,
		PublishedAt:   publishedAt,
		Payload:       string(body),
	}
	if envelope.Kind == "" || envelope.DocumentID == "" || envelope.CorrelationID == "" || envelope.SchemaVersion == "" {
		return nil, fmt.Errorf("document kind, identity, correlation_id, and schema_version are required")
	}
	encoded, err := json.Marshal(envelope)
	if err != nil {
		return nil, err
	}
	// JSON string escaping can push an otherwise small document over the limit.
	if len(encoded) > maxPublicationEnvelopeBytes {
		return nil, fmt.Errorf("envelope exceeds the %d-byte limit", maxPublicationEnvelopeBytes)
	}
	return encoded, nil
}

func confirmedEnvelopeReceipt(body string) bool {
	var fields map[string]json.RawMessage
	if json.Unmarshal([]byte(body), &fields) != nil {
		return false
	}
	var status string
	return json.Unmarshal(fields["status"], &status) == nil && status == "Created"
}
