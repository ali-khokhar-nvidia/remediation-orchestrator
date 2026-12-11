// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package temporalcodec provides Maestro's Temporal payload compression and
// backward-compatible decoding. Decoding remains enabled when writes are disabled.
package temporalcodec

import (
	"bytes"
	"compress/zlib"
	"fmt"
	"io"
	"sync"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/sdk/converter"
	"google.golang.org/protobuf/proto"
)

type payloadCodec struct {
	compress bool
	// maxDecodedBytes caps the bytes one Decode call may inflate; zero means no cap.
	maxDecodedBytes int64
	source          string
	metrics         func() (*codecMetrics, error)
	activityType    string
	workflowType    string
}

func newCodec(compress bool, source string) *payloadCodec {
	return &payloadCodec{
		compress: compress,
		source:   source,
		metrics:  loadMetrics,
	}
}

// WithSerializationContext is invoked by Temporal's SDK via its optional
// PayloadCodecWithSerializationContext interface before encoding or decoding.
func (c *payloadCodec) WithSerializationContext(ctx converter.SerializationContext) converter.PayloadCodec {
	activityType, workflowType := "", ""
	if activityCtx, ok := ctx.(converter.ActivitySerializationContext); ok {
		activityType = activityCtx.ActivityType
		workflowType = activityCtx.WorkflowType
	}
	if activityType == c.activityType && workflowType == c.workflowType {
		return c
	}
	// The SDK shares codecs between activities; keep context on a copy so names
	// cannot leak between concurrent encodes or into workflow-level payloads.
	contextual := *c
	contextual.activityType = activityType
	contextual.workflowType = workflowType
	return &contextual
}

func (c *payloadCodec) Encode(payloads []*commonpb.Payload) (encoded []*commonpb.Payload, err error) {
	m, err := c.metrics()
	if err != nil {
		return nil, err
	}
	start := time.Now()
	defer func() { m.recordOperation(c.source, "encode", start, err) }()

	if !c.compress {
		for _, p := range payloads {
			size := proto.Size(p)
			m.recordPayload(c.source, "disabled", c.activityType, c.workflowType, size, size)
		}
		return payloads, nil
	}
	encoded, sizes, err := zlibEncode(payloads)
	if err != nil {
		return nil, err
	}
	for i, payload := range encoded {
		outcome := "compressed"
		if payload == payloads[i] {
			outcome = "not_smaller"
		}
		m.recordPayload(c.source, outcome, c.activityType, c.workflowType, sizes[i].before, sizes[i].after)
	}
	return encoded, nil
}

type payloadSize struct{ before, after int }

// zlibWriters reuses compressors because the SDK zlib codec builds one per
// payload, and workflow replays re-encode every activity input and side effect.
var zlibWriters = sync.Pool{New: func() any { return zlib.NewWriter(nil) }}

// zlibEncode writes the SDK zlib codec's format. It keeps each original payload
// that compression does not make smaller, and returns each payload's size
// before and after encoding so Encode does not size them again.
func zlibEncode(payloads []*commonpb.Payload) ([]*commonpb.Payload, []payloadSize, error) {
	w := zlibWriters.Get().(*zlib.Writer)
	defer func() {
		// Detach the last output so an idle pooled writer does not keep it alive.
		w.Reset(io.Discard)
		zlibWriters.Put(w)
	}()
	result := make([]*commonpb.Payload, len(payloads))
	sizes := make([]payloadSize, len(payloads))
	for i, p := range payloads {
		b, err := proto.Marshal(p)
		if err != nil {
			return nil, nil, err
		}
		var buf bytes.Buffer
		w.Reset(&buf)
		if _, err := w.Write(b); err != nil {
			return nil, nil, err
		}
		if err := w.Close(); err != nil {
			return nil, nil, err
		}
		compressed := &commonpb.Payload{
			Metadata: map[string][]byte{converter.MetadataEncoding: []byte("binary/zlib")},
			Data:     buf.Bytes(),
		}
		// Include the encoding metadata in the size comparison: tiny payloads
		// can otherwise grow even when their compressed data is smaller.
		result[i], sizes[i] = p, payloadSize{len(b), len(b)}
		if size := proto.Size(compressed); size < len(b) {
			result[i], sizes[i] = compressed, payloadSize{len(b), size}
		}
	}
	return result, sizes, nil
}

func (c *payloadCodec) Decode(payloads []*commonpb.Payload) (decoded []*commonpb.Payload, err error) {
	m, err := c.metrics()
	if err != nil {
		return nil, err
	}
	start := time.Now()
	defer func() { m.recordOperation(c.source, "decode", start, err) }()
	return zlibDecode(payloads, c.maxDecodedBytes)
}

// zlibDecode reads the SDK zlib codec's format and passes other payloads
// through. A positive limit caps the bytes inflated across all payloads, because
// a few kilobytes of compressed input can otherwise expand to gigabytes.
func zlibDecode(payloads []*commonpb.Payload, limit int64) ([]*commonpb.Payload, error) {
	result := make([]*commonpb.Payload, len(payloads))
	remaining := limit
	for i, p := range payloads {
		if string(p.GetMetadata()[converter.MetadataEncoding]) != "binary/zlib" {
			result[i] = p
			continue
		}
		r, err := zlib.NewReader(bytes.NewReader(p.GetData()))
		if err != nil {
			return nil, err
		}
		var src io.Reader = r
		if limit > 0 {
			src = io.LimitReader(r, remaining+1)
		}
		b, err := io.ReadAll(src)
		if closeErr := r.Close(); err == nil {
			err = closeErr
		}
		if err != nil {
			return nil, err
		}
		if limit > 0 {
			if int64(len(b)) > remaining {
				return nil, fmt.Errorf("decoded payloads exceed %d bytes", limit)
			}
			remaining -= int64(len(b))
		}
		result[i] = &commonpb.Payload{}
		if err := proto.Unmarshal(b, result[i]); err != nil {
			return nil, err
		}
	}
	return result, nil
}

// NewDataConverter returns a converter that reads both plain and zlib payloads.
// compress controls only new writes, allowing compression to be disabled without
// losing access to histories already written by this version.
func NewDataConverter(compress bool) converter.DataConverter {
	return converter.NewCodecDataConverter(converter.GetDefaultDataConverter(), newCodec(compress, sourceSDK))
}

// NewHistoryDataConverter keeps replay and history metrics separate from SDK
// traffic. It decodes compressed payloads but leaves new writes uncompressed.
func NewHistoryDataConverter() converter.DataConverter {
	return converter.NewCodecDataConverter(converter.GetDefaultDataConverter(), historyCodec)
}

var (
	historyCodec     = newCodec(false, sourceHistory)
	historyConverter = NewHistoryDataConverter()
)

// FromPayload decodes a value read directly from Temporal history.
func FromPayload(payload *commonpb.Payload, value any) error {
	if payload == nil {
		return fmt.Errorf("missing Temporal payload")
	}
	return historyConverter.FromPayload(payload, value)
}

// DecodePayload removes compression while preserving the original serialization
// and metadata, for history views that display the serialized value directly.
func DecodePayload(payload *commonpb.Payload) (*commonpb.Payload, error) {
	if payload == nil {
		return nil, fmt.Errorf("missing Temporal payload")
	}
	decoded, err := historyCodec.Decode([]*commonpb.Payload{payload})
	if err != nil {
		return nil, err
	}
	return decoded[0], nil
}
