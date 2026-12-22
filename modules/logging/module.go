// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package logging

import (
	"log/slog"
	"maps"
	"slices"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

// Module exposes structured logging without adding workflow history events.
type Module struct{}

// NewModule creates a logging module.
func NewModule() *Module { return &Module{} }

// Doc describes the logging behavior for the Starlark reference.
func (*Module) Doc() string {
	return "Emit structured logs for the calling script. Custom fields are emitted as top-level slog attributes. Workflow logs use Temporal's replay-aware logger without scheduling activities."
}

// ToStarDict exposes the logging levels. ScriptRT supplies the logger on each call.
func (*Module) ToStarDict(_ *scriptrt.Session, _ *slog.Logger) scriptrt.StarDict {
	bindings := scriptrt.StarDict{}
	for _, level := range []struct {
		name string
		log  func(*slog.Logger, string, ...any)
	}{
		{"debug", (*slog.Logger).Debug},
		{"info", (*slog.Logger).Info},
		{"warn", (*slog.Logger).Warn},
		{"error", (*slog.Logger).Error},
	} {
		bindings[level.name] = scriptrt.MakeStarFn(
			"Log a message at "+level.name+" level. "+
				"Examples: logging."+level.name+`("message") or logging.`+level.name+`("message", fields={"items": 42}).`,
			[]scriptrt.Param{
				{Name: "message", Doc: "The message to log."},
				{Name: "fields", Doc: "Structured log fields.", Optional: true, Default: map[string]any{}},
			},
			nil,
			func(logger *slog.Logger, message string, fields map[string]any) error {
				attrs := []any{"component", "script"}
				for _, key := range slices.Sorted(maps.Keys(fields)) {
					attrs = append(attrs, key, fields[key])
				}
				level.log(logger, message, attrs...)
				return nil
			},
			scriptrt.AllowDuringValidation(),
		)
	}
	return bindings
}
