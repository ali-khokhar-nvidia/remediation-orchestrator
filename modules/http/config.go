// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package http

import (
	"fmt"
	"time"
)

// ModuleConfig configures the http module.
//
//moduleforms:title HTTP
//moduleforms:summary Sends HTTP requests from workflows. Add OAuth2 client-credentials profiles as [http.auth.<name>] tables in Advanced Config.
type ModuleConfig struct {
	// Timeout is the maximum time one HTTP request activity may take, as a
	// duration such as 30s or 2m. It must be at least 5s. The default is 2m.
	Timeout string `toml:"timeout,omitempty" json:"timeout,omitempty" form:"duration"`
	// ForceIPv4 dials over tcp4 only. Some corporate networks advertise IPv6
	// routes that black-hole; forcing IPv4 avoids the resulting hangs.
	ForceIPv4 bool `toml:"force_ipv4,omitempty" json:"force_ipv4,omitempty" form:"label=Force IPv4"`
	// DisableHTTP2 pins requests to HTTP/1.1 and sends a Connection: close header.
	// Some upstreams leave HTTP/2 streams half-open, which manifests as request
	// timeouts; disabling HTTP/2 sidesteps that.
	DisableHTTP2 bool `toml:"disable_http2,omitempty" json:"disable_http2,omitempty"`
	// Auth holds named OAuth2 client-credentials profiles selected by name; the
	// token is minted inside the activity, so it never enters workflow history.
	// TODO: put the profiles on the form once a control can edit a map of
	// tables; until then the summary sends operators to Advanced Config.
	Auth map[string]OAuthClientCredentials `toml:"auth,omitempty" json:"auth,omitempty" form:"-"`
}

// OAuthClientCredentials configures a single OAuth2 client-credentials grant.
type OAuthClientCredentials struct {
	TokenURL     string `toml:"token_url" json:"token_url"`
	ClientID     string `toml:"client_id" json:"client_id"`
	ClientSecret string `toml:"client_secret" json:"client_secret"`
	Scope        string `toml:"scope,omitempty" json:"scope,omitempty"`
	// AllowedURLPrefixes restricts where this profile's token may be sent (empty =
	// unrestricted), so an upstream-influenced URL can't leak it to another host.
	AllowedURLPrefixes []string `toml:"allowed_url_prefixes,omitempty" json:"allowed_url_prefixes,omitempty"`
	// AuthStyle is configurable because token endpoints differ: some accept the
	// client credentials only in the form body ("params", the default) and others
	// only as HTTP basic auth ("header").
	AuthStyle string `toml:"auth_style,omitempty" json:"auth_style,omitempty"`
}

const (
	AuthStyleParams = "params"
	AuthStyleHeader = "header"
)

// Validate implements modules.ModuleConfig.
func (c ModuleConfig) Validate() error {
	if _, err := c.requestTimeout(); err != nil {
		return err
	}
	for name, profile := range c.Auth {
		if profile.TokenURL == "" {
			return fmt.Errorf("http: auth profile %q: token_url is required", name)
		}
		if profile.ClientID == "" {
			return fmt.Errorf("http: auth profile %q: client_id is required", name)
		}
		if profile.ClientSecret == "" {
			return fmt.Errorf("http: auth profile %q: client_secret is required", name)
		}
		switch profile.AuthStyle {
		case "", AuthStyleParams, AuthStyleHeader:
		default:
			return fmt.Errorf("http: auth profile %q: auth_style %q must be %q or %q", name, profile.AuthStyle, AuthStyleParams, AuthStyleHeader)
		}
	}
	return nil
}

func (c ModuleConfig) requestTimeout() (time.Duration, error) {
	if c.Timeout == "" {
		return 2 * time.Minute, nil
	}
	d, err := time.ParseDuration(c.Timeout)
	if err != nil {
		return 0, fmt.Errorf("http: invalid timeout: %w", err)
	}
	if d < 5*time.Second {
		return 0, fmt.Errorf("http: timeout must be at least 5s")
	}
	return d, nil
}
