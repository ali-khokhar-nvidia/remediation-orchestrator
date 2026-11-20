// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package enroot

import (
	"fmt"
	"time"
)

const (
	defaultImageImportTimeout        = 10 * time.Minute
	defaultImageImportRetryAllowance = 10 * time.Minute
)

// ModuleConfig controls node-side image preparation without embedding caller policy.
//
//moduleforms:title Enroot
//moduleforms:summary Runs container images on nodes with enroot
type ModuleConfig struct {
	// ImageImportTimeout is how long one image import on a node may run, as a
	// positive duration such as 10m. The default is 10m.
	ImageImportTimeout string `toml:"image_import_timeout" json:"image_import_timeout,omitempty" form:"duration"`
	// ImageImportRetryAllowance is the extra time image preparation may take
	// beyond image_import_timeout, so a failed import can be retried, as a
	// positive duration. The default is 10m.
	ImageImportRetryAllowance string `toml:"image_import_retry_allowance" json:"image_import_retry_allowance,omitempty" form:"duration"`
}

// Dependencies lets onboarding reject an enroot table without command, which
// runs the image import and the container on the node, or without ssh, which
// command cannot load without.
func (ModuleConfig) Dependencies() []string {
	return []string{"command", "ssh"}
}

// Validate checks configured durations before the module is exposed to workflows.
func (c ModuleConfig) Validate() error {
	if _, err := parsePositiveDuration(c.ImageImportTimeout, defaultImageImportTimeout, "image_import_timeout"); err != nil {
		return err
	}
	if _, err := parsePositiveDuration(c.ImageImportRetryAllowance, defaultImageImportRetryAllowance, "image_import_retry_allowance"); err != nil {
		return err
	}
	return nil
}

func (c ModuleConfig) durations() (time.Duration, time.Duration, error) {
	importTimeout, err := parsePositiveDuration(c.ImageImportTimeout, defaultImageImportTimeout, "image_import_timeout")
	if err != nil {
		return 0, 0, err
	}
	retryAllowance, err := parsePositiveDuration(c.ImageImportRetryAllowance, defaultImageImportRetryAllowance, "image_import_retry_allowance")
	if err != nil {
		return 0, 0, err
	}
	return importTimeout, retryAllowance, nil
}

func parsePositiveDuration(value string, fallback time.Duration, name string) (time.Duration, error) {
	if value == "" {
		return fallback, nil
	}
	duration, err := time.ParseDuration(value)
	if err != nil {
		return 0, fmt.Errorf("%s is invalid: %w", name, err)
	}
	if duration <= 0 {
		return 0, fmt.Errorf("%s must be positive", name)
	}
	return duration, nil
}
