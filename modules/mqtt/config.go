// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/google/uuid"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
)

const (
	authMethodNone   = "none"
	authMethodOAuth2 = "oauth2"
)

// ModuleConfig holds TOML configuration for the MQTT module. Transport security
// and broker authentication are configured separately because in-cluster
// Event-Bus endpoints can use plaintext TCP with OAuth2.
//
//moduleforms:title MQTT
//moduleforms:summary Starts workflows from messages on an MQTT broker
type ModuleConfig struct {
	// BrokerURL is the broker address, such as tcp://broker:1883 or
	// ssl://broker:8883. An ssl:// or tls:// address connects over TLS.
	BrokerURL string `toml:"broker_url" json:"broker_url" form:"required"`

	// MQTTClientID identifies the broker session. When empty, the connection uses
	// maestro-mqtt for the default tenant or maestro-mqtt-<UUID> for other tenants.
	MQTTClientID string `toml:"mqtt_client_id" json:"mqtt_client_id"`

	// AuthMethod controls broker authentication. Supported values are "none"
	// and "oauth2". When unset, TLS broker URLs default to OAuth2 and plaintext
	// broker URLs default to none.
	AuthMethod string `toml:"auth_method" json:"auth_method"`

	// SSATokenURL is the token endpoint that mints OAuth2 access tokens.
	// Required for OAuth2.
	SSATokenURL string `toml:"ssa_token_url" json:"ssa_token_url" form:"label=OAuth2 Token URL"`
	// ClientID is the OAuth2 client the token is minted for. Required for
	// OAuth2.
	ClientID string `toml:"client_id" json:"client_id" form:"label=OAuth2 Client ID"`
	// Scope is the OAuth2 scope to request. The default is mqtt.
	Scope string `toml:"scope" json:"scope"`

	// ClientSecretPath is the path to a file holding the OAuth2 client secret.
	// Required for OAuth2. The file is read on each token mint, so a rotated
	// secret needs no restart.
	ClientSecretPath string `toml:"client_secret_path" json:"client_secret_path"`

	// RootCAPath is the path to the CA bundle that signs the broker's
	// certificate. Required for TLS brokers. The file is read when the client
	// is built, and automatic reconnects reuse it, so a rotated CA needs a
	// restart.
	RootCAPath string `toml:"root_ca_path" json:"root_ca_path"`
}

// Dependencies prevents creating a tenant without the durable signal storage
// MQTT needs to remember which workflows are waiting for messages.
func (ModuleConfig) Dependencies() []string {
	return []string{"signalstore"}
}

// connectionConfig derives a stable broker session name from the activity's
// tenant identity. It returns a copy so the saved configuration stays unchanged.
func (c ModuleConfig) connectionConfig(ctx context.Context) (ModuleConfig, error) {
	tenantIdentity := tenantcontext.ExecutionTenantIdentityFromContext(ctx)
	tenantUUID := tenant.DefaultTenantUUID
	if tenantIdentity.TenantUUID != "" {
		parsed, err := uuid.Parse(tenantIdentity.TenantUUID)
		if err != nil || parsed == uuid.Nil {
			return ModuleConfig{}, fmt.Errorf("mqtt: invalid tenant UUID %q", tenantIdentity.TenantUUID)
		}
		tenantUUID = parsed
	} else if tenantIdentity.TenantID != "" && tenantIdentity.TenantID != tenant.DefaultTenantID {
		return ModuleConfig{}, errors.New("mqtt: tenant UUID is required for a non-default tenant")
	}
	if c.MQTTClientID == "" {
		c.MQTTClientID = "maestro-mqtt"
		if tenantUUID != tenant.DefaultTenantUUID {
			c.MQTTClientID += "-" + tenantUUID.String()
		}
	}
	return c, nil
}

func (c ModuleConfig) usesTLS() bool {
	return strings.HasPrefix(c.BrokerURL, "ssl://") || strings.HasPrefix(c.BrokerURL, "tls://")
}

func (c ModuleConfig) authMethod() string {
	if c.AuthMethod != "" {
		return strings.ToLower(c.AuthMethod)
	}
	if c.usesTLS() {
		return authMethodOAuth2
	}
	return authMethodNone
}

func (c ModuleConfig) usesOAuth2() bool {
	return c.authMethod() == authMethodOAuth2
}

func (c ModuleConfig) scope() string {
	if c.Scope == "" {
		return "mqtt"
	}
	return c.Scope
}

func (c ModuleConfig) Validate() error {
	if c.BrokerURL == "" {
		return errors.New("broker_url is required")
	}
	switch c.authMethod() {
	case authMethodNone, authMethodOAuth2:
	default:
		return errors.New("auth_method must be one of: none, oauth2")
	}
	if c.usesTLS() {
		if c.RootCAPath == "" {
			return errors.New("root_ca_path is required for TLS brokers")
		}
	}
	if c.usesOAuth2() {
		if c.SSATokenURL == "" {
			return errors.New("ssa_token_url is required for OAuth2 auth")
		}
		if c.ClientID == "" {
			return errors.New("client_id is required for OAuth2 auth")
		}
		if c.ClientSecretPath == "" {
			return errors.New("client_secret_path is required for OAuth2 auth")
		}
	}
	return nil
}
