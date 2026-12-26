// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptrt

import (
	starlarkjson "github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/lib/json"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

// DecodeJSON returns the value that a script gets from json.decode. Unlike Go maps and float64,
// it keeps the order of the keys and every digit of an integer.
func DecodeJSON(text string) (starlark.Value, error) {
	return starlark.Call(&starlark.Thread{Name: "json.decode"}, starlarkjson.Module.Members["decode"], starlark.Tuple{starlark.String(text)}, nil)
}
