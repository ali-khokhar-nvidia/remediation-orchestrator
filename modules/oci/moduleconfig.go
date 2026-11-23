// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package oci

import (
	"errors"
	"fmt"
	"os"

	"github.com/oracle/oci-go-sdk/v65/common"
)

// BaseModuleConfig holds the OCI API signing key settings every OCI module
// embeds. Its form tags serve each of those modules' forms.
type BaseModuleConfig struct {
	// UserOCID is the OCID of the OCI user whose API signing key the module
	// uses.
	UserOCID string `toml:"user_ocid" form:"required,label=User OCID"`
	// TenancyOCID is the OCID of the tenancy that user belongs to.
	TenancyOCID string `toml:"tenancy_ocid" form:"required,label=Tenancy OCID"`
	// Region is the OCI region the module calls, such as us-ashburn-1.
	Region string `toml:"region" form:"required"`

	// Fingerprint is the fingerprint of the API signing key. Every request is
	// signed with a key ID that includes it, so OCI rejects requests without it.
	Fingerprint string `toml:"fingerprint" form:"required"`
	// PrivateKeyFilePath is the path, on the Remediation Orchestrator host, of
	// the PEM file that holds the API signing key. A client cannot start
	// without it.
	PrivateKeyFilePath string `toml:"private_key_file_path" form:"required"`
	// PrivateKeyPassphrase is the passphrase of the private key, if it has one.
	PrivateKeyPassphrase string `toml:"private_key_passphrase" form:"secret"`
}

func (mc BaseModuleConfig) Validate() error {
	if mc.UserOCID == "" {
		return errors.New("user_ocid is required")
	}
	if mc.TenancyOCID == "" {
		return errors.New("tenancy_ocid is required")
	}
	if mc.Region == "" {
		return errors.New("region is required")
	}
	if mc.Fingerprint == "" {
		return errors.New("fingerprint is required")
	}
	if mc.PrivateKeyFilePath == "" {
		return errors.New("private_key_file_path is required")
	}

	return nil
}

func (mc BaseModuleConfig) RequiredOCIConfig() (common.ConfigurationProvider, error) {
	if mc.PrivateKeyFilePath == "" {
		return nil, errors.New("private_key_file_path is required to initialize OCI client")
	}

	privateKey, err := os.ReadFile(mc.PrivateKeyFilePath)
	if err != nil {
		return nil, fmt.Errorf("read OCI private key file %q: %w", mc.PrivateKeyFilePath, err)
	}

	var privateKeyPassphrase *string
	if mc.PrivateKeyPassphrase != "" {
		privateKeyPassphrase = &mc.PrivateKeyPassphrase
	}

	ociCfg := common.NewRawConfigurationProvider(mc.TenancyOCID, mc.UserOCID, mc.Region, mc.Fingerprint, string(privateKey), privateKeyPassphrase)
	valid, err := common.IsConfigurationProviderValid(ociCfg)
	if !valid {
		return nil, fmt.Errorf("invalid OCI config: %w", err)
	}
	return ociCfg, nil
}
