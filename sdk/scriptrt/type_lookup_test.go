// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptrt

import (
	"fmt"
	"testing"

	"github.com/neilotoole/slogt"
)

func TestGetStarTypeAliasPrecedence(t *testing.T) {
	first := MakeStarTypeWithName("First.", &someStructType{}, "shared.Record")
	last := MakeStarTypeWithName("Last.", &someStructType{}, "shared.Record")
	exact := MakeStarTypeWithName("Exact.", &someNestedStructType{}, "example.Record")
	registrations := []struct {
		module string
		star   StarType
	}{
		{"a", first},
		{"z", last},
		{"shared", exact},
	}
	for _, order := range [][]int{{0, 1, 2}, {2, 1, 0}, {1, 0, 2}} {
		rt := NewRuntime(slogt.New(t))
		for _, index := range order {
			registration := registrations[index]
			rt.registerStarType(registration.module, registration.star)
		}
		rt.indexStarTypes()
		for name, want := range map[string]StarType{
			"a.Record":                      first,
			"z.Record":                      last,
			"shared.Record":                 first,
			"example.Record":                exact,
			"scriptrt.SomeStructType":       first,
			"scriptrt.SomeNestedStructType": exact,
		} {
			got, err := rt.GetStarType(name)
			if err != nil || got != want {
				t.Errorf("order %v, GetStarType(%q) = %v, %v; want %v", order, name, got, err, want)
			}
		}
	}
}

func BenchmarkGetStarType(b *testing.B) {
	for _, count := range []int{4, 100, 1000} {
		b.Run(fmt.Sprintf("registered_%d", count), func(b *testing.B) {
			rt := NewRuntime(slogt.New(b))
			for i := range count {
				rt.registerStarType("module", MakeStarTypeWithName("A record.", &someStructType{}, fmt.Sprintf("example.Record%04d", i)))
			}
			rt.indexStarTypes()
			name := fmt.Sprintf("module.Record%04d", count-1)
			if _, err := rt.GetStarType(name); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			for b.Loop() {
				if _, err := rt.GetStarType(name); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
