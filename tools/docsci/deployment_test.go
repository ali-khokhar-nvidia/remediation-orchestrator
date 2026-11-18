// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package docsci

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

func TestDefaultBranchDiscoveryRetriesPreviouslyFailedTenants(t *testing.T) {
	guide := string(publicFile(t, "docs/docs/guides/deploying-scripts.md"))
	_, pipeline, ok := strings.Cut(guide, "```yaml\nstages:\n")
	if !ok {
		t.Fatal("missing example pipeline")
	}
	pipeline, _, ok = strings.Cut(pipeline, "\n```")
	if !ok {
		t.Fatal("unterminated example pipeline")
	}
	var config struct {
		Discover struct {
			Script []string `yaml:"script"`
		} `yaml:"discover"`
	}
	if err := yaml.Unmarshal([]byte("stages:\n"+pipeline), &config); err != nil {
		t.Fatal(err)
	}
	if len(config.Discover.Script) == 0 {
		t.Fatal("missing discovery script")
	}
	for _, mergeRequest := range []bool{false, true} {
		t.Run(map[bool]string{false: "default branch retries all tenants", true: "merge request selects changed tenant"}[mergeRequest], func(t *testing.T) {
			root := t.TempDir()
			git := func(args ...string) string {
				t.Helper()
				cmd := exec.Command("git", append([]string{"-c", "user.name=Docs Test", "-c", "user.email=docs@example.com", "-c", "commit.gpgsign=false"}, args...)...)
				cmd.Dir = root
				out, err := cmd.CombinedOutput()
				if err != nil {
					t.Fatalf("git %v: %v: %s", args, err, out)
				}
				return strings.TrimSpace(string(out))
			}
			write := func(name, content string, mode os.FileMode) {
				t.Helper()
				file := filepath.Join(root, name)
				if err := os.MkdirAll(filepath.Dir(file), 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(file, []byte(content), mode); err != nil {
					t.Fatal(err)
				}
			}
			first := "deployments/site/tenants/first/maestro.yaml"
			second := "deployments/site/tenants/second/maestro.yaml"
			write(first, "initial\n", 0o644)
			write(second, "initial\n", 0o644)
			git("init", "-q", "-b", "main")
			git("add", ".")
			git("commit", "-qm", "initial tenants")
			write(first, "undeployed change\n", 0o644)
			git("commit", "-qam", "tenant whose deployment fails")
			previous := git("rev-parse", "HEAD")
			write(second, "later change\n", 0o644)
			git("commit", "-qam", "change another tenant")
			write(".ci-bin/maestroctl", `#!/bin/bash
set -euo pipefail
case "$1 $2" in
  "scripts discover")
    if [[ " $* " == *" -changed-files "* ]]; then
      while IFS= read -r -d '' file; do
        printf '%s\n' "$file"
      done
    else
      find deployments -name maestro.yaml | sort
    fi
    ;;
  "scripts prepare") ;;
  *) exit 1 ;;
esac
`, 0o755)
			base, want := "", first+"\n"+second+"\n"
			if mergeRequest {
				base, want = previous, second+"\n"
			}
			cmd := exec.Command("bash", "-euc", strings.Join(config.Discover.Script, "\n"))
			cmd.Dir = root
			cmd.Env = append(os.Environ(), "CI_MERGE_REQUEST_DIFF_BASE_SHA="+base, "CI_COMMIT_BEFORE_SHA="+previous, "DEPLOYMENTS=deployments/*/deployment.yaml")
			if output, err := cmd.CombinedOutput(); err != nil {
				t.Fatalf("discovery: %v: %s", err, output)
			}
			selected, err := os.ReadFile(filepath.Join(root, "selected-tenants"))
			if err != nil || string(selected) != want {
				t.Fatalf("selected tenants = %q, want %q: %v", selected, want, err)
			}
		})
	}
}
