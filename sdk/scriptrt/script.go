// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptrt

import (
	"crypto/sha256"
	"encoding/hex"
	"time"
	"unique"

	"github.com/google/uuid"
)

// Script represents a single script in the system.
type Script struct {
	ID             uuid.UUID  `json:"id"`                    // Unique identifier of the script
	CreatedAt      time.Time  `json:"created_at"`            // Creation timestamp
	Name           string     `json:"name"`                  // Name of the script
	Contents       string     `json:"contents"`              // Script content
	ContentsSHA256 string     `json:"contents_sha256"`       // SHA256 hash of the script content
	Tags           []string   `json:"tags"`                  // Tags for the script
	ArchivedAt     *time.Time `json:"archived_at,omitempty"` // Archived timestamp
	CreatedBy      string     `json:"created_by,omitempty"`  // User who created the script (empty if unknown)
	ArchivedBy     string     `json:"archived_by,omitempty"` // User who archived/deleted the script (empty if unknown)
	TenantUUID     uuid.UUID  `json:"tenant_uuid"`           // Tenant that owns this script

	// text keeps Contents shared while this Script lives. Only the copies
	// that shareScript makes set it.
	text unique.Handle[string]
} //@name Script

// shareScript returns a copy of script whose Contents is the one copy of that
// text in the process, and that keeps the text shared while the copy lives.
// The key is the text alone, so scripts of any tenant with an equal text share
// one copy, and a script only ever gets back a text equal to its own.
func shareScript(script *Script) *Script {
	shared := *script
	shared.text = unique.Make(script.Contents)
	shared.Contents = shared.text.Value()
	return &shared
}

func ContentsToHash(contents string) string {
	hasher := sha256.New()
	hasher.Write([]byte(contents))
	contentsHash := hex.EncodeToString(hasher.Sum(nil))
	return contentsHash
}
