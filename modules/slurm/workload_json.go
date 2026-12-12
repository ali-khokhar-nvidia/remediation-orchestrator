// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package slurm

import (
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"io"
)

// Decode a Slurm response one row at a time. jsontext rejects duplicate
// names, including a second list or an overwritten identity in a node row.
// Keep parsing after finding the target: a later alias or error matters.
func readWorkloadList[T any](r io.Reader, field string, observe func(T)) error {
	dec := jsontext.NewDecoder(r)
	invalid := errors.New("incomplete Slurm response")
	if tok, err := dec.ReadToken(); err != nil || tok.Kind() != '{' {
		return invalid
	}
	var list, checkedErrors, checkedWarnings, emptyWarning bool
	count := 0
	for dec.PeekKind() != '}' {
		key, err := dec.ReadToken()
		if err != nil {
			return invalid
		}
		switch key.String() {
		case field:
			if tok, err := dec.ReadToken(); err != nil || tok.Kind() != '[' {
				return invalid
			}
			for dec.PeekKind() != ']' {
				var row T
				if err := jsonv2.UnmarshalDecode(dec, &row); err != nil {
					return invalid
				}
				observe(row)
				count++
			}
			if _, err := dec.ReadToken(); err != nil {
				return invalid
			}
			list = true
		case "errors", "warnings":
			warnings := key.String() == "warnings"
			if tok, err := dec.ReadToken(); err != nil || tok.Kind() != '[' {
				return invalid
			}
			if warnings && field == "jobs" && dec.PeekKind() != ']' {
				// Slurm's JSON dumper warns even on a successful empty queue.
				var warning struct {
					Description string `json:"description"`
				}
				if err := jsonv2.UnmarshalDecode(dec, &warning); err != nil || warning.Description != "Zero jobs to dump" {
					return invalid
				}
				emptyWarning = true
			}
			if tok, err := dec.ReadToken(); err != nil || tok.Kind() != ']' {
				return invalid
			}
			if warnings {
				checkedWarnings = true
			} else {
				checkedErrors = true
			}
		default:
			if err := dec.SkipValue(); err != nil {
				return invalid
			}
		}
	}
	if _, err := dec.ReadToken(); err != nil || !list || !checkedErrors || !checkedWarnings || emptyWarning && count != 0 {
		return invalid
	}
	if _, err := dec.ReadToken(); !errors.Is(err, io.EOF) {
		return invalid
	}
	return nil
}
