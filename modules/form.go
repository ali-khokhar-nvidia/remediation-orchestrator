// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package modules

// FormField describes a single form input field for module onboarding.
type FormField struct {
	ID string // HTML element ID
	// JSONPath is the dot-separated path of TOML keys to the field in the
	// module's table (e.g., "user", "teleport.identity_path"). Each key is a
	// toml tag, or the Go name of a field without one. The wizard submits
	// the form as TOML and restores it from the stored TOML by this path.
	// TODO: rename to TOMLPath once the template reads the new name.
	JSONPath string
	Label    string
	// Type is one of:
	//   - "text":      single-line text input, submitted as a TOML string.
	//   - "duration":  single-line text input intended for a Go duration string
	//                  (e.g. "5m", "1h30m"). Renders and submits as a TOML
	//                  string; the `duration` tag is exposed via
	//                  `data-field-type` so future client-side validation or
	//                  styling can target it. Backend modules still parse the
	//                  string with `time.ParseDuration`.
	//   - "number":    numeric input, submitted as a TOML integer or float.
	//                  Empty or non-finite input is omitted so TOML defaults apply.
	//   - "checkbox":  boolean toggle, submitted as a TOML boolean (omitted when unchecked).
	//   - "tristate":  select with Unset, Enabled and Disabled choices, submitted
	//                  as a TOML true or false. Unset omits the key so the
	//                  module's fallback applies (use for `*bool` config fields).
	//   - "text_list": single-line text input whose value is split on commas and
	//                  submitted as a TOML array of trimmed, non-empty strings
	//                  (suitable for `[]string` config fields). Empty input is
	//                  omitted entirely so TOML defaults apply.
	//   - "key_value_map": multi-line textarea, one `key = value` pair per line,
	//                  split on the first `=` only (so regex values containing
	//                  `=` survive). Submitted as a TOML table of trimmed
	//                  string keys to string values (suitable for
	//                  `map[string]string` config fields). Blank lines and
	//                  entries with an empty key are dropped; empty input is
	//                  omitted entirely so TOML defaults apply.
	Type string
	// Placeholder is the grey hint shown in an empty input, such as a format
	// hint ("e.g. 0 2 * * *"), a secret reference, or the module's default,
	// which a blank field keeps.
	Placeholder string
	HelpText    string
	// Required identifies fields that must be configured before the module can
	// be saved or checked. Fields with defaults and conditionally used fields
	// remain optional.
	Required bool
}

// FormRow groups fields that should be displayed side-by-side in a single row.
type FormRow struct {
	Fields []FormField
}

// FormFieldGroup groups related rows, optionally with a section label.
type FormFieldGroup struct {
	Label string
	Rows  []FormRow
}

// ConfigDescriber is an optional interface a ModuleConfig implements to carry
// its onboarding form beside its settings. Implement it on the value
// receiver, since a parser may return T or *T.
type ConfigDescriber interface {
	ConfigDescriptor() ModuleConfigDescriptor
}

// ModuleConfigDescriptor describes a module's onboarding form step.
// The registry fills ModuleName from the registration key, each empty field ID
// as "<module>-<path>" with dots and underscores turned into dashes, and
// Dependencies from the module's ModuleConfig if it implements
// DependencyDeclarer.
type ModuleConfigDescriptor struct {
	ModuleName   string
	DisplayName  string
	Description  string
	FieldGroups  []FormFieldGroup
	Dependencies []string
}
