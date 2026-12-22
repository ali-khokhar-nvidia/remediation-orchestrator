// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package messaging

import (
	"testing"

	"github.com/neilotoole/slogt"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

// TestRevisionHeaderUntypedNil pins that an untyped nil header value is
// reported as absent rather than panicking the workflow. This trips when a
// caller writes messaging.comment(headers={"key": None}) — Starlark None
// becomes Go nil, lands in the headers map, and previously crashed
// reflect.Value.Type. See repl_session panic on jira.comment_visibility.
func TestRevisionHeaderUntypedNil(t *testing.T) {
	rev := Comment(SetHeader("any.key", nil))
	var dst *struct{}
	if ok := rev.Header("any.key", &dst); ok {
		t.Fatalf("Header should report untyped-nil value as absent, got ok=true")
	}
	if dst != nil {
		t.Fatalf("dst should be untouched, got %v", dst)
	}
}

func TestRevisionHeaderFileMapStarlarkRoundTrip(t *testing.T) {
	rt, err := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(
		scriptrt.WithModule("messaging", New()),
	))
	if err != nil {
		t.Fatal(err)
	}
	session, err := rt.LoadScript(&scriptrt.Script{
		Name: "copy-comment.star",
		Contents: `
def copy_comment(rev):
    """Copy a comment with its file mapping.

    Args:
      rev: messaging.Revision, source comment
    """
    mapping = rev.headers.get("file_mapping")
    if mapping["missing"] != None:
        fail("unresolved file must become None")
    base_headers = {"attribution": "source"}
    headers = dict(base_headers)
    headers["file_mapping"] = mapping
    if "file_mapping" in base_headers:
        fail("copy mutated base headers")
    return messaging.comment(rev.content, headers=headers)
`,
	})
	if err != nil {
		t.Fatal(err)
	}
	fn, err := session.GetGlobal("copy_comment")
	if err != nil {
		t.Fatal(err)
	}
	copyComment, ok := fn.(*starlark.Function)
	if !ok {
		t.Fatalf("copy_comment type = %T, want *starlark.Function", fn)
	}
	file := scriptrt.NewFileWithSize("image.png", "test", "source-image", 42)
	rev := Comment(SetContent(FormatText, "comment"), SetHeader("file_mapping", map[string]*scriptrt.File{
		"present": file,
		"missing": nil,
	}))
	args, err := scriptrt.NewArgsFromMap(rt, copyComment, map[string]any{"rev": rev})
	if err != nil {
		t.Fatal(err)
	}
	handle, err := session.Execute(copyComment, args)
	if err != nil {
		t.Fatal(err)
	}
	value := handle.Value()
	copied, ok := value.(*Revision)
	if !ok {
		t.Fatalf("result type = %T, want *Revision", value)
	}
	var mapping map[string]*scriptrt.File
	if !copied.Header("file_mapping", &mapping) {
		t.Fatal("typed file mapping was lost through Starlark")
	}
	if len(mapping) != 2 {
		t.Fatalf("file mapping = %v, want resolved and unresolved entries", mapping)
	}
	// Runtime arguments are rehydrated from JSON, so compare file references
	// by value rather than pointer identity.
	if resolved := mapping["present"]; resolved == nil || *resolved != *file {
		t.Fatalf("resolved file = %+v, want %+v", resolved, file)
	}
	if missing, ok := mapping["missing"]; !ok || missing != nil {
		t.Fatalf("unresolved entry = %v, present = %v; want a present typed nil", missing, ok)
	}
	var attribution string
	if !copied.Header("attribution", &attribution) || attribution != "source" {
		t.Fatalf("attribution = %q, want source", attribution)
	}
	if content, ok := copied.Content(FormatText); !ok || content != "comment" {
		t.Fatalf("content = %v, present = %v; want comment", content, ok)
	}
}

// TestRevisionHeaderTypedNilPointer pins that a typed nil pointer is
// assignable through Header. Callers use this shape to express "claim is
// present, value is null" — for instance jira.comment_visibility(None)
// stores a (*CommentVisibility)(nil) to ask Jira to clear visibility.
func TestRevisionHeaderTypedNilPointer(t *testing.T) {
	type marker struct{}
	var typedNil *marker
	rev := Comment(SetHeader("typed.key", typedNil))
	dst := &marker{}
	if ok := rev.Header("typed.key", &dst); !ok {
		t.Fatalf("Header should accept a typed nil pointer as present")
	}
	if dst != nil {
		t.Fatalf("dst should be assigned the typed nil, got %v", dst)
	}
}

// Pins that With doesn't mutate the source — callers can hold the
// original safely while a downstream enricher runs.
func TestRevisionWithDoesNotMutateOriginal(t *testing.T) {
	rev := Comment(
		SetContent(FormatText, "hello"),
		SetHeader("a", "1"),
	)
	enriched, err := rev.With(SetHeader("b", "2"))
	if err != nil {
		t.Fatalf("With returned error: %v", err)
	}

	var bOnEnriched string
	if !enriched.Header("b", &bOnEnriched) || bOnEnriched != "2" {
		t.Fatalf("enriched should carry b=2, got ok=%v val=%q", enriched.Header("b", &bOnEnriched), bOnEnriched)
	}
	var bOnOriginal string
	if rev.Header("b", &bOnOriginal) {
		t.Fatalf("original should not have b set, got %q", bOnOriginal)
	}

	if v, ok := enriched.Content(FormatText); !ok || v.(string) != "hello" {
		t.Fatalf("content should be carried over, got %v ok=%v", v, ok)
	}
}

// Pins that Clone breaks aliasing on map values — without this, callers
// would risk silent corruption from in-place mutations.
func TestRevisionCloneDeepCopiesMapValues(t *testing.T) {
	hdrMap := map[string]any{"k": "v"}
	rev := Comment(
		SetContent(FormatText, "body"),
		SetHeader("dict", hdrMap),
	)

	clone, err := rev.Clone()
	if err != nil {
		t.Fatalf("Clone returned error: %v", err)
	}

	hdrMap["k"] = "mutated"

	var got map[string]any
	if !clone.Header("dict", &got) {
		t.Fatalf("clone missing dict header")
	}
	if got["k"] != "v" {
		t.Fatalf("header dict aliased: got k=%v, want \"v\"", got["k"])
	}
}

// TestRevisionHeaderDecodesFlattenedMap pins that a typed map header
// (map[string]*T) survives being round-tripped through a Starlark dict, which
// the bridge always flattens to map[string]interface{} even though each
// element keeps its concrete Go type. A .star.partial that reads
// rev.headers.get(k) and re-inserts it into a new headers={} dict before
// calling messaging.comment(...) hits exactly this shape. Without decoding,
// Header would silently report the header as absent (see
// jira.media_id_mapping / AttachmentMediaIDs, which broke this way).
func TestRevisionHeaderDecodesFlattenedMap(t *testing.T) {
	type marker struct{ ID string }
	original := &marker{ID: "a"}

	// Simulate the Starlark round-trip: the concrete map[string]*marker
	// becomes map[string]interface{} on the way back into Go, but the
	// *marker element itself is still the same concrete pointer.
	flattened := map[string]interface{}{
		"present": interface{}(original),
		"missing": nil,
	}
	rev := Comment(SetHeader("typed.map", flattened))

	var dst map[string]*marker
	if ok := rev.Header("typed.map", &dst); !ok {
		t.Fatalf("Header should decode a flattened map into the concrete map type")
	}
	if dst["present"] != original {
		t.Fatalf("decoded map should preserve the concrete element pointer, got %v want %v", dst["present"], original)
	}
	if dst["missing"] != nil {
		t.Fatalf("nil element should decode to a typed nil, got %v", dst["missing"])
	}

	var wrongType map[string]*struct{ Other int }
	if ok := rev.Header("typed.map", &wrongType); ok {
		t.Fatalf("Header should reject a flattened map whose elements don't match the target element type")
	}
}
