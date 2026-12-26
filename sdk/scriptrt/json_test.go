// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptrt

import "testing"

func TestDecodeJSON(t *testing.T) {
	got, err := DecodeJSON(`{"b": 9007199254740993, "a": [1.5, null, true]}`)
	if err != nil {
		t.Fatal(err)
	}
	if want := `{"b": 9007199254740993, "a": [1.5, None, True]}`; got.String() != want {
		t.Errorf("got %s, want %s", got, want)
	}
	if got, err := DecodeJSON("not JSON"); err == nil {
		t.Errorf("got %v, want an error", got)
	}
}
