// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package starvalue has the Starlark values that a module reads and returns. A module cannot import the
// starlark package itself, because that has the thread and everything else that runs a script.
package starvalue

import (
	"math/big"

	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

type (
	Bool      = starlark.Bool
	Builtin   = starlark.Builtin
	Bytes     = starlark.Bytes
	Dict      = starlark.Dict
	Float     = starlark.Float
	Function  = starlark.Function
	HasAttrs  = starlark.HasAttrs
	Indexable = starlark.Indexable
	Int       = starlark.Int
	Iterable  = starlark.Iterable
	List      = starlark.List
	NoneType  = starlark.NoneType
	String    = starlark.String
	Tuple     = starlark.Tuple
	Value     = starlark.Value
)

const (
	None  = starlark.None
	True  = starlark.True
	False = starlark.False
)

func AsString(x Value) (string, bool) { return starlark.AsString(x) }

func MakeBigInt(x *big.Int) Int { return starlark.MakeBigInt(x) }

func MakeInt(x int) Int { return starlark.MakeInt(x) }

func MakeUint64(x uint64) Int { return starlark.MakeUint64(x) }

func NewDict(size int) *Dict { return starlark.NewDict(size) }

func NewList(elems []Value) *List { return starlark.NewList(elems) }

func UnpackArgs(name string, args Tuple, kwargs []Tuple, pairs ...any) error {
	return starlark.UnpackArgs(name, args, kwargs, pairs...)
}
