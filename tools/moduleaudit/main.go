// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Command moduleaudit finds every module package in this workspace that
// registers itself, writes modules/all, the list that links them into a binary,
// and fails on a module package that does not register.
package main

import (
	"os"

	"github.com/dsx-ai-factory/remediation-orchestrator/tools/moduleaudit/app"
)

var tree = app.Tree{
	Root:         ".",
	ImportPrefix: "github.com/dsx-ai-factory/remediation-orchestrator",
	List:         "modules/all/modules_generated.go",
	Doc:          "Package all links every public module that registers itself. A binary imports it so the loader can build those modules.",
	Header: `// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
`,
	Regenerate:    "Run `bazel run //tools/moduleaudit`, then `bazel run //tools/gazelle`, in the remediation-orchestrator workspace.",
	LinkLibraries: []string{"integration"},
	NotModules:    notModules,
	LinkPoints:    linkPoints,
}

func main() {
	os.Exit(app.Run(tree, os.Args[1:], os.Stdout, os.Stderr))
}
