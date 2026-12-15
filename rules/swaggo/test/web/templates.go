// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package web

import "embed"

// Templates makes the package embed files, as the API packages that
// //sdk/docserver:swagger_docs scans do.
//
//go:embed templates/*
var Templates embed.FS
