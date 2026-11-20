// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package oci

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func WriteFakePrivateKey(t *testing.T) (string, error) {
	tmpDir := t.TempDir()
	tmpFile, err := os.Create(filepath.Join(tmpDir, "private_key"))
	if err != nil {
		return "", fmt.Errorf("failed to create private key temp file: %v", err)
	}
	t.Cleanup(func() {
		os.RemoveAll(tmpDir)
	})

	key, err := rsa.GenerateKey(rand.Reader, 4096)
	if err != nil {
		return "", fmt.Errorf("failed to generate fake private key: %v", err)
	}
	keyPEM := pem.EncodeToMemory(
		&pem.Block{
			Type:  "RSA PRIVATE KEY",
			Bytes: x509.MarshalPKCS1PrivateKey(key),
		},
	)

	if _, err := tmpFile.Write(keyPEM); err != nil {
		return "", fmt.Errorf("failed to write fake private key to temp file: %v", err)
	}
	defer tmpFile.Close()

	return tmpFile.Name(), nil
}
