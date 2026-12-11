// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package temporalcodec

import (
	"strings"
	"testing"

	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/sdk/converter"
	"google.golang.org/protobuf/proto"
)

// Staged rollouts need disabled compression to preserve the default payload format.
func TestCompressionDisabledWritesPlainPayloads(t *testing.T) {
	want := strings.Repeat("node-registry-data", 1000)
	plain, err := converter.GetDefaultDataConverter().ToPayload(want)
	if err != nil {
		t.Fatal(err)
	}
	payload, err := NewDataConverter(false).ToPayload(want)
	if err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(payload, plain) {
		t.Fatal("disabling compression changed the plain payload")
	}
}

// Compression must not grow payloads when metadata costs more than the saved bytes.
func TestCompressionIncludesMetadataOverhead(t *testing.T) {
	// The SDK compresses this value, but encoding metadata cancels out the savings.
	value := "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ" +
		"0123456789abcdefghijklmnopqrstuvwxyzAB"
	plain, err := converter.GetDefaultDataConverter().ToPayload(value)
	if err != nil {
		t.Fatal(err)
	}
	sdkEncoded, err := converter.NewZlibCodec(converter.ZlibCodecOptions{}).Encode([]*commonpb.Payload{plain})
	if err != nil {
		t.Fatal(err)
	}
	if string(sdkEncoded[0].Metadata[converter.MetadataEncoding]) != "binary/zlib" || len(sdkEncoded[0].Data) >= proto.Size(plain) {
		t.Fatal("fixture must save space before counting encoding metadata")
	}
	if proto.Size(sdkEncoded[0]) < proto.Size(plain) {
		t.Fatal("fixture must not save space after counting encoding metadata")
	}
	encoded, err := newCodec(true, sourceSDK).Encode([]*commonpb.Payload{plain})
	if err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(encoded[0], plain) {
		t.Fatal("compression kept a payload that did not save space including metadata")
	}
}

// Reused compressors must write the SDK zlib codec's format, so versions that
// decode with the SDK codec can still read the payloads.
func TestSDKCodecDecodesCompression(t *testing.T) {
	var payloads []*commonpb.Payload
	for _, value := range []string{strings.Repeat("node-registry-data", 1000), strings.Repeat("ssh", 100)} {
		payload, err := converter.GetDefaultDataConverter().ToPayload(value)
		if err != nil {
			t.Fatal(err)
		}
		payloads = append(payloads, payload)
	}
	encoded, err := newCodec(true, sourceSDK).Encode(payloads)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := converter.NewZlibCodec(converter.ZlibCodecOptions{}).Decode(encoded)
	if err != nil {
		t.Fatal(err)
	}
	for i, payload := range payloads {
		if string(encoded[i].Metadata[converter.MetadataEncoding]) != "binary/zlib" {
			t.Fatalf("payload %d was not compressed", i)
		}
		if !proto.Equal(decoded[i], payload) {
			t.Fatalf("payload %d did not decode back through the SDK zlib codec", i)
		}
	}
}

// Histories written by the SDK zlib codec must still decode.
func TestCodecDecodesSDKCompression(t *testing.T) {
	payload, err := converter.GetDefaultDataConverter().ToPayload(strings.Repeat("node-registry-data", 1000))
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := converter.NewZlibCodec(converter.ZlibCodecOptions{}).Encode([]*commonpb.Payload{payload})
	if err != nil {
		t.Fatal(err)
	}
	if string(encoded[0].Metadata[converter.MetadataEncoding]) != "binary/zlib" {
		t.Fatal("fixture was not compressed")
	}
	decoded, err := newCodec(false, sourceHistory).Decode(encoded)
	if err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(decoded[0], payload) {
		t.Fatal("SDK-compressed payload did not decode back to the original")
	}
}

// Workers and history views read payloads that Temporal already accepted, so
// only the codec HTTP endpoint limits how far a payload may inflate.
func TestDataConvertersDecodePayloadsOverHTTPLimit(t *testing.T) {
	want := strings.Repeat("x", 33<<20)
	payload, err := NewDataConverter(true).ToPayload(want)
	if err != nil {
		t.Fatal(err)
	}
	if string(payload.Metadata[converter.MetadataEncoding]) != "binary/zlib" {
		t.Fatal("fixture was not compressed")
	}
	var got string
	if err := NewDataConverter(true).FromPayload(payload, &got); err != nil {
		t.Fatal(err)
	}
	if got != want {
		t.Fatal("worker data converter returned a different value")
	}
	got = ""
	if err := FromPayload(payload, &got); err != nil {
		t.Fatal(err)
	}
	if got != want {
		t.Fatal("history decoding returned a different value")
	}
}

func BenchmarkEncode(b *testing.B) {
	for name, value := range map[string]any{"side_effect_id": int64(7), "text": strings.Repeat("node-registry-data", 1000)} {
		b.Run(name, func(b *testing.B) {
			payload, err := converter.GetDefaultDataConverter().ToPayload(value)
			if err != nil {
				b.Fatal(err)
			}
			codec := newCodec(true, sourceSDK)
			b.ReportAllocs()
			for b.Loop() {
				if _, err := codec.Encode([]*commonpb.Payload{payload}); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
