// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package oci

import "testing"

func TestBaseModuleConfigValidateRequiresTheSigningKey(t *testing.T) {
	valid := BaseModuleConfig{
		UserOCID:           "ocid1.user.oc1..example",
		TenancyOCID:        "ocid1.tenancy.oc1..example",
		Region:             "us-ashburn-1",
		Fingerprint:        "aa:bb:cc",
		PrivateKeyFilePath: "testdata/api-key.pem",
	}
	if err := valid.Validate(); err != nil {
		t.Fatalf("Validate() = %v on a complete config, want nil", err)
	}

	tests := map[string]struct {
		clear   func(*BaseModuleConfig)
		wantErr string
	}{
		"fingerprint":           {clear: func(c *BaseModuleConfig) { c.Fingerprint = "" }, wantErr: "fingerprint is required"},
		"private_key_file_path": {clear: func(c *BaseModuleConfig) { c.PrivateKeyFilePath = "" }, wantErr: "private_key_file_path is required"},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			cfg := valid
			tc.clear(&cfg)
			if err := cfg.Validate(); err == nil || err.Error() != tc.wantErr {
				t.Fatalf("Validate() = %v, want %q", err, tc.wantErr)
			}
		})
	}
}
