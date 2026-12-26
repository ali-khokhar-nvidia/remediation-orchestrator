// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package slurm

import (
	"regexp"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

// DrainReasonTagMap represents the parsed drain reason tags as a map where keys are tag names
// and values indicate whether the tag is present (always true for present tags)
type DrainReasonTagMap map[string]bool

// ParsedDrainReason contains the structured representation of a drain reason
type ParsedDrainReason struct {
	// Tags contains all the tags found in the drain reason
	Tags DrainReasonTagMap `json:"tags"`
}

// tagRegex matches tags in the format [TAG] where TAG can contain letters, numbers, and underscores
var tagRegex = regexp.MustCompile(`\[([A-Z0-9_]+)\]`)

// ParseDrainReason parses a drain reason string and extracts all tags in the format [TAG]
// Returns a ParsedDrainReason struct containing the tags map
func ParseDrainReason(reason string) *ParsedDrainReason {
	if reason == "" {
		return &ParsedDrainReason{
			Tags: make(DrainReasonTagMap),
		}
	}

	tags := make(DrainReasonTagMap)

	// Find all matches of the tag pattern
	matches := tagRegex.FindAllStringSubmatch(reason, -1)
	for _, match := range matches {
		if len(match) > 1 {
			tagName := match[1]
			tags[tagName] = true
		}
	}

	return &ParsedDrainReason{
		Tags: tags,
	}
}

// HasTag returns true if the specified tag is present in the drain reason
func (p *ParsedDrainReason) HasTag(tag string) bool {
	return p.Tags[tag]
}

// HasAnyTag returns true if any of the specified tags are present in the drain reason
func (p *ParsedDrainReason) HasAnyTag(tags ...string) bool {
	for _, tag := range tags {
		if p.HasTag(tag) {
			return true
		}
	}
	return false
}

// HasAllTags returns true if all of the specified tags are present in the drain reason
func (p *ParsedDrainReason) HasAllTags(tags ...string) bool {
	for _, tag := range tags {
		if !p.HasTag(tag) {
			return false
		}
	}
	return true
}

// GetTags returns a slice of all tag names present in the drain reason
func (p *ParsedDrainReason) GetTags() []string {
	tags := make([]string, 0, len(p.Tags))
	for tag := range p.Tags {
		tags = append(tags, tag)
	}
	return tags
}

// HasOnlyTagsFrom returns true if all tags present in the drain reason are in the allowed list.
// Returns true if there are no tags at all (empty is considered valid).
// Returns false if any tag is NOT in the allowed list.
func (p *ParsedDrainReason) HasOnlyTagsFrom(allowedTags []string) bool {
	// Create a set of allowed tags for O(1) lookup
	allowedSet := make(map[string]bool, len(allowedTags))
	for _, tag := range allowedTags {
		allowedSet[tag] = true
	}

	// Check if all present tags are in the allowed set
	for tag := range p.Tags {
		if !allowedSet[tag] {
			return false
		}
	}

	return true
}

// Attrs implements the scriptrt.StarStruct interface for Starlark compatibility
func (p *ParsedDrainReason) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"has_tag": scriptrt.MakeStarFn(
			"Check if a specific tag is present in the drain reason",
			[]scriptrt.Param{
				{Name: "tag", Doc: "The tag name to check for"},
			},
			[]scriptrt.Return{
				{Name: "present", Doc: "True if the tag is present, false otherwise"},
			},
			func(tag string) (bool, error) {
				return p.HasTag(tag), nil
			},
		),
		"has_any_tag": scriptrt.MakeStarFn(
			"Check if any of the specified tags are present in the drain reason",
			[]scriptrt.Param{
				{Name: "tags", Doc: "List of tag names to check for"},
			},
			[]scriptrt.Return{
				{Name: "present", Doc: "True if any of the tags are present, false otherwise"},
			},
			func(tags []string) (bool, error) {
				return p.HasAnyTag(tags...), nil
			},
		),
		"has_all_tags": scriptrt.MakeStarFn(
			"Check if all of the specified tags are present in the drain reason",
			[]scriptrt.Param{
				{Name: "tags", Doc: "List of tag names to check for"},
			},
			[]scriptrt.Return{
				{Name: "present", Doc: "True if all of the tags are present, false otherwise"},
			},
			func(tags []string) (bool, error) {
				return p.HasAllTags(tags...), nil
			},
		),
		"get_tags": scriptrt.MakeStarFn(
			"Get a list of all tag names present in the drain reason",
			[]scriptrt.Param{},
			[]scriptrt.Return{
				{Name: "tags", Doc: "List of all tag names"},
			},
			func() ([]string, error) {
				return p.GetTags(), nil
			},
		),
		"has_only_tags_from": scriptrt.MakeStarFn(
			"Check if all tags present in the drain reason are in the allowed list. Returns true if there are no tags.",
			[]scriptrt.Param{
				{Name: "allowed_tags", Doc: "List of allowed tag names"},
			},
			[]scriptrt.Return{
				{Name: "valid", Doc: "True if all present tags are in the allowed list, false otherwise"},
			},
			func(allowedTags []string) (bool, error) {
				return p.HasOnlyTagsFrom(allowedTags), nil
			},
		),
	}
}
