// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nexusdiscovery

import (
	"fmt"
	"slices"
	"strings"
)

// Service identifies one endpoint/service boundary.
type Service struct {
	Endpoint string `toml:"endpoint" json:"endpoint"`
	Name     string `toml:"name" json:"name"`
}

func (s Service) String() string { return s.Endpoint + "/" + s.Name }

// Config is the ordinary tenant module configuration passed to Nexus at load time.
type Config struct {
	Services []Service `toml:"services" json:"services"`
}

func (c Config) Validate() error {
	seen := map[Service]bool{}
	for _, s := range c.Services {
		if strings.TrimSpace(s.Endpoint) == "" || strings.TrimSpace(s.Name) == "" || len(s.Name) > 1000 {
			return fmt.Errorf("invalid Nexus service %q", s.String())
		}
		if strings.HasPrefix(s.Endpoint, "__temporal_") || strings.HasPrefix(s.Name, "__temporal_") {
			return fmt.Errorf("Nexus service %q uses the reserved __temporal_ prefix", s.String())
		}
		if seen[s] {
			return fmt.Errorf("duplicate Nexus service %q", s.String())
		}
		seen[s] = true
	}
	return nil
}

func (c Config) Allows(s Service) bool { return slices.Contains(c.Services, s) }
