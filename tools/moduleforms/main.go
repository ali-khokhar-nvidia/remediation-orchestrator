// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Command moduleforms writes the onboarding form of every module config in
// this workspace that carries a //moduleforms:title directive. With --check it
// writes nothing and fails on a stale form or a broken rule.
package main

import (
	"os"

	"github.com/dsx-ai-factory/remediation-orchestrator/tools/moduleforms/app"
)

var tree = app.Tree{
	Dir:        "modules",
	ImportPath: "github.com/dsx-ai-factory/remediation-orchestrator/modules",
	Header: `// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
`,
	Regenerate: "Run `bazel run //tools/moduleforms`, then `bazel run //tools/gazelle`, in the remediation-orchestrator workspace.",
}

func main() {
	os.Exit(app.Run(tree, os.Args[1:], os.Stdout, os.Stderr))
}
