// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"flag"
	"fmt"
	"os"

	"github.com/dsx-ai-factory/remediation-orchestrator/docs/internal/docsync"
)

func main() {
	reference := flag.String("reference", "", "public Starlark reference JSON")
	helm := flag.String("helm", "", "generated Helm pages")
	api := flag.String("openapi", "", "public OpenAPI specification")
	flag.Parse()
	root, err := docsync.ModuleRoot(os.Getenv("BUILD_WORKSPACE_DIRECTORY"))
	if err == nil {
		err = docsync.Sync(root, *reference, *helm, *api)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "docsync:", err)
		os.Exit(1)
	}
}
