// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package launchlayer

import (
	"errors"
	"fmt"
	"net/url"
	"strings"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/ssaauth"
)

// ModuleConfig binds the Compute endpoint and SSA credentials to one tenant runtime.
//
//moduleforms:title LaunchLayer
//moduleforms:summary Inspect instances and manage lifecycle operations in one LaunchLayer organization
type ModuleConfig struct {
	// BaseURL includes the Compute gateway path before /v1.
	BaseURL string `toml:"base_url" form:"required,label=Compute API base URL"`
	// OrgID scopes inventory lookups and lifecycle operations.
	OrgID string `toml:"org_id" form:"required,label=Organization ID"`
	// SSATokenURL must be trusted to receive the client credentials.
	SSATokenURL string `toml:"ssa_token_url" form:"required,label=SSA token URL"`
	// ClientID identifies the SSA client authorized for this organization.
	ClientID string `toml:"client_id" form:"required,label=SSA client ID"`
	// ClientSecret accepts a secret reference. Leave blank when using a secret file.
	ClientSecret string `toml:"client_secret" form:"secret"`
	// ClientSecretPath points to a plain secret file read at each token refresh. Leave blank when using a secret reference.
	ClientSecretPath string `toml:"client_secret_path"`
	// Scope must match the grant assigned to the SSA client.
	Scope string `toml:"scope" form:"required,label=SSA scope"`
}

func (config ModuleConfig) Validate() error {
	// Recorded workflows must rebuild the original empty table before replay
	// can consume their activity results. It grants no access to Compute.
	if config == (ModuleConfig{}) {
		return nil
	}
	if err := validateEndpoint("base_url", config.BaseURL); err != nil {
		return err
	}
	if err := validateEndpoint("ssa_token_url", config.SSATokenURL); err != nil {
		return err
	}
	if strings.TrimSpace(config.OrgID) == "" {
		return errors.New("org_id is required")
	}
	if strings.TrimSpace(config.ClientID) == "" {
		return errors.New("client_id is required")
	}
	if strings.TrimSpace(config.Scope) == "" {
		return errors.New("scope is required")
	}
	return config.ssaConfig().Validate()
}

func validateEndpoint(name, raw string) error {
	endpoint, err := url.Parse(raw)
	if err != nil || endpoint.Hostname() == "" || endpoint.User != nil ||
		strings.ContainsAny(raw, "?#") {
		return fmt.Errorf("%s must be an absolute URL without credentials, a query, or a fragment", name)
	}
	if endpoint.Scheme != "https" && (endpoint.Scheme != "http" || !isLoopback(endpoint.Hostname())) {
		return fmt.Errorf("%s must use HTTPS except for loopback HTTP tests", name)
	}
	return nil
}

func (config ModuleConfig) ssaConfig() ssaauth.Config {
	return ssaauth.Config{
		TokenURL: config.SSATokenURL, ClientID: config.ClientID, ClientSecretPath: config.ClientSecretPath,
		ClientSecret: config.ClientSecret, Scope: config.Scope, RequestTimeout: httpRequestTimeout, RejectRedirects: true,
	}
}

// Each runtime owns its token cache so a new config cannot reuse a previous
// tenant or configuration version's bearer token.
func newConfiguredClient(config ModuleConfig) (*client, error) {
	if err := config.Validate(); err != nil {
		return nil, err
	}
	if config == (ModuleConfig{}) {
		return &client{}, nil
	}
	tokens, err := ssaauth.NewTokenSource(config.ssaConfig())
	if err != nil {
		return nil, fmt.Errorf("configure LaunchLayer SSA: %w", err)
	}
	return newClient(config, tokens), nil
}
