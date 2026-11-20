// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package docsci

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/bazelbuild/rules_go/go/runfiles"
	"gopkg.in/yaml.v3"
)

type docsStep struct {
	Name string            `yaml:"name"`
	If   string            `yaml:"if"`
	Uses string            `yaml:"uses"`
	Run  string            `yaml:"run"`
	With map[string]any    `yaml:"with"`
	Env  map[string]string `yaml:"env"`
}

func TestFernPublishingIsolatesHistoricalCodeAndCredentials(t *testing.T) {
	var workflow struct {
		On   map[string]any `yaml:"on"`
		Jobs map[string]struct {
			If          string            `yaml:"if"`
			Needs       string            `yaml:"needs"`
			Environment any               `yaml:"environment"`
			Permissions map[string]string `yaml:"permissions"`
			Env         map[string]string `yaml:"env"`
			Steps       []docsStep        `yaml:"steps"`
		} `yaml:"jobs"`
	}
	if err := yaml.Unmarshal(publicFile(t, ".github/workflows/fern.yml"), &workflow); err != nil {
		t.Fatal(err)
	}
	for _, event := range []string{"pull_request", "pull_request_target", "merge_group"} {
		if _, ok := workflow.On[event]; ok {
			t.Errorf("publishing must not run on %s", event)
		}
	}
	generate, validate, publish := workflow.Jobs["generate"], workflow.Jobs["validate"], workflow.Jobs["publish"]
	for _, guard := range []string{
		"github.repository == 'dsx-ai-factory/remediation-orchestrator'",
		"github.event.repository.default_branch",
		"vars.DOCS_FERN_PRODUCTION_ENABLED == 'true'",
		"github.event_name == 'workflow_dispatch' && inputs.target == 'production'",
	} {
		if !strings.Contains(generate.If, guard) {
			t.Errorf("missing publishing guard %q", guard)
		}
	}
	if generate.Environment != nil || validate.Environment != "guardwords" || publish.Environment == nil {
		t.Fatal("historical code, disclosure credentials and publishing credentials must use separate jobs")
	}
	if validate.Needs != "generate" || publish.Needs != "validate" {
		t.Fatal("publish must depend on successful disclosure validation")
	}
	for name, job := range workflow.Jobs {
		if len(job.Permissions) != 1 || job.Permissions["contents"] != "read" {
			t.Errorf("%s must not have OIDC or write permission", name)
		}
		foundDownload, foundCurrentPolicy, foundScan, foundVerify := false, false, false, false
		for i, step := range job.Steps {
			if step.Uses != "" {
				_, revision, _ := strings.Cut(step.Uses, "@")
				if len(revision) != 40 {
					t.Errorf("unpinned action: %s", step.Uses)
				}
			}
			if strings.HasPrefix(step.Uses, "actions/download-artifact@") {
				foundDownload = true
				if step.With["artifact-ids"] == nil || step.With["name"] != nil {
					t.Fatal("consume immutable artifact IDs")
				}
			}
			if strings.HasPrefix(step.Uses, "actions/upload-artifact@") && step.With["include-hidden-files"] != true {
				t.Fatal("artifact transfer must preserve hidden inputs")
			}
			if name != "generate" && strings.Contains(step.Run, "bazelisk") {
				t.Fatal("historical Bazel code crossed the generation boundary")
			}
			if name == "generate" && strings.Contains(step.Run, "//docs:sync") && !strings.Contains(step.Run, "--remote_cache=") {
				t.Fatal("historical builds must not use the OIDC cache")
			}
			if strings.Contains(step.Run, "load-publish-policy") {
				foundCurrentPolicy = true
			}
			if strings.Contains(step.Run, "--tree site --public-tree") {
				foundScan = true
			}
			if strings.Contains(step.Run, "fern_release.py verify") {
				foundVerify = true
			}
			if step.Name == "Publish" {
				if name != "publish" || i != len(job.Steps)-1 || step.Env["FERN_TOKEN"] == "" || !foundVerify {
					t.Fatal("Fern token must only reach the final verified publishing step")
				}
			} else {
				for key, value := range step.Env {
					if strings.Contains(key, "FERN_TOKEN") || strings.Contains(value, "secrets.FERN_TOKEN") {
						t.Errorf("%s receives a publishing credential", step.Name)
					}
				}
			}
			if name != "validate" && (strings.Contains(step.Run, "private-policy") || strings.Contains(step.Uses, "create-github-app-token")) {
				t.Fatal("private catalog must only exist beside trusted disclosure checkers")
			}
		}
		if name != "generate" && !foundDownload {
			t.Errorf("%s must consume an artifact", name)
		}
		if name == "validate" && (!foundCurrentPolicy || !foundScan) {
			t.Fatal("publication requires the current disclosure policy and a scan of actual publication bytes")
		}
	}
	if publish.Env["FERN_NO_VERSION_REDIRECTION"] != "true" {
		t.Fatal("publishing must use the installed CLI")
	}
}

func TestFernHistoricalGenerationAndArtifactValidation(t *testing.T) {
	var workflow struct {
		Jobs map[string]struct {
			Steps []docsStep `yaml:"steps"`
		} `yaml:"jobs"`
	}
	if err := yaml.Unmarshal(publicFile(t, ".github/workflows/fern.yml"), &workflow); err != nil {
		t.Fatal(err)
	}
	var generate, prepare string
	for _, step := range workflow.Jobs["generate"].Steps {
		if step.Name == "Verify generated documentation" {
			generate = step.Run
		}
	}
	for _, step := range workflow.Jobs["validate"].Steps {
		if step.Name == "Independently verify and prepare publication" {
			prepare = step.Run
		}
	}
	if generate == "" || prepare == "" {
		t.Fatal("missing generation or artifact validation step")
	}
	repo := runfiles.CurrentRepository()
	if repo == "" {
		repo = "_main"
	}
	script, err := runfiles.Rlocation(repo + "/.github/scripts/fern_release_test.py")
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("python3", "-I", script)
	cmd.Env = append(os.Environ(), "FERN_GENERATE_SCRIPT="+generate, "FERN_PREPARE_SCRIPT="+prepare)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("artifact regression tests: %v: %s", err, output)
	}
}

func TestDocsWorkflowDeploymentBoundary(t *testing.T) {
	data := publicFile(t, ".github/workflows/docs.yml")
	var workflow struct {
		On          map[string]any    `yaml:"on"`
		Permissions map[string]string `yaml:"permissions"`
		Concurrency struct {
			CancelInProgress string `yaml:"cancel-in-progress"`
		} `yaml:"concurrency"`
		Jobs map[string]struct {
			Needs       string            `yaml:"needs"`
			If          string            `yaml:"if"`
			Permissions map[string]string `yaml:"permissions"`
			Outputs     map[string]string `yaml:"outputs"`
			Env         map[string]string `yaml:"env"`
			Environment struct {
				Name string `yaml:"name"`
			} `yaml:"environment"`
			Steps []docsStep `yaml:"steps"`
		} `yaml:"jobs"`
	}
	if err := yaml.Unmarshal(data, &workflow); err != nil {
		t.Fatal(err)
	}
	if len(workflow.Permissions) != 1 || workflow.Permissions["contents"] != "read" {
		t.Fatalf("unexpected workflow permissions: %v", workflow.Permissions)
	}
	if _, ok := workflow.On["pull_request_target"]; ok {
		t.Fatal("docs must not execute candidate code in a privileged PR context")
	}
	if workflow.Concurrency.CancelInProgress != "${{ github.ref != format('refs/heads/{0}', github.event.repository.default_branch) }}" {
		t.Fatal("default-branch documentation deployments must not be cancelled by a newer workflow run")
	}
	build, deploy := workflow.Jobs["build"], workflow.Jobs["deploy"]
	if build.Permissions["pages"] != "read" || build.Permissions["contents"] != "read" || build.Permissions["id-token"] != "write" || len(build.Permissions) != 3 {
		t.Errorf("build must have only read permissions and the remote cache's token: %v", build.Permissions)
	}
	if deploy.Permissions["pages"] != "write" || deploy.Permissions["id-token"] != "write" || len(deploy.Permissions) != 2 {
		t.Errorf("unexpected deployment permissions: %v", deploy.Permissions)
	}
	if deploy.Needs != "build" || deploy.If != "needs.build.outputs.deploy == 'true'" || deploy.Environment.Name != "github-pages" {
		t.Fatal("deployment must depend on an eligible successful build and the protected Pages environment")
	}
	if build.Outputs["deploy"] != "${{ steps.pages.outcome == 'success' }}" {
		t.Fatal("deployment must require successful Pages configuration")
	}
	if _, ok := workflow.Jobs["fern"]; !ok {
		t.Fatal("Fern validation must run independently of the Pages build")
	}
	if workflow.Jobs["fern"].Env["FERN_NO_VERSION_REDIRECTION"] != "true" {
		t.Fatal("Fern installation and validation must use the pinned CLI")
	}
	for _, step := range build.Steps {
		if strings.Contains(strings.ToLower(step.Name), "fern") {
			t.Fatal("Pages publication must not depend on Fern validation")
		}
	}
	foundConfiguration := false
	for _, step := range build.Steps {
		if step.Name != "Read Pages configuration" {
			continue
		}
		foundConfiguration = true
		for _, guard := range []string{
			"github.repository == 'dsx-ai-factory/remediation-orchestrator'",
			"github.ref == format('refs/heads/{0}', github.event.repository.default_branch)",
			"vars.DOCS_PAGES_ENABLED == 'true'",
			"(github.event_name == 'push' || github.event_name == 'workflow_dispatch')",
		} {
			if !strings.Contains(step.If, guard) {
				t.Errorf("Pages configuration is missing eligibility guard %q", guard)
			}
		}
		if step.With["enablement"] != false {
			t.Error("workflow must not enable Pages or select its access policy")
		}
	}
	if !foundConfiguration {
		t.Fatal("missing Pages configuration step")
	}
	for _, job := range workflow.Jobs {
		for _, step := range job.Steps {
			if step.Uses != "" {
				_, revision, _ := strings.Cut(step.Uses, "@")
				if len(revision) != 40 {
					t.Errorf("action must be pinned by commit: %q", step.Uses)
				}
			}
		}
	}
	if len(deploy.Steps) != 1 || !strings.HasPrefix(deploy.Steps[0].Uses, "actions/deploy-pages@") || deploy.Steps[0].Run != "" {
		t.Error("the write-enabled job must only deploy the built artifact")
	}
}

func TestDocsBuildFailureCannotProduceDeployableArtifact(t *testing.T) {
	data := publicFile(t, ".github/workflows/docs.yml")
	var workflow struct {
		Jobs map[string]struct {
			Steps []docsStep `yaml:"steps"`
		} `yaml:"jobs"`
	}
	if err := yaml.Unmarshal(data, &workflow); err != nil {
		t.Fatal(err)
	}
	var script string
	for _, step := range workflow.Jobs["build"].Steps {
		if step.Name == "Build site and generated references" {
			script = step.Run
		}
	}
	if script == "" {
		t.Fatal("missing build step")
	}
	for _, tt := range []struct {
		name     string
		bazel    string
		basePath string
		wantErr  bool
	}{
		{name: "complete site", bazel: "mkdir -p out/bin/docs/pages/docs\necho '<a href=\"/preview/docs/\">Guide</a><a href=\"/preview/docker-compose.yml\">Compose</a>' > out/bin/docs/pages/index.html\necho guide > out/bin/docs/pages/docs/index.html\necho services > out/bin/docs/pages/docker-compose.yml"},
		{name: "site root", bazel: "mkdir -p out/bin/docs/pages\necho '<a href=\"/docker-compose.yml\">Compose</a>' > out/bin/docs/pages/index.html\necho services > out/bin/docs/pages/docker-compose.yml", basePath: "/"},
		{name: "broken rendered download", bazel: "mkdir -p out/bin/docs/pages\necho '<a href=\"undefined/\">Compose</a>' > out/bin/docs/pages/index.html", wantErr: true},
		{name: "asset outside base path", bazel: "mkdir -p out/bin/docs/pages\necho '<a href=\"/docker-compose.yml\">Compose</a>' > out/bin/docs/pages/index.html\necho services > out/bin/docs/pages/docker-compose.yml", wantErr: true},
		{name: "unreviewed reference module", bazel: "mkdir -p out/bin/docs/pages\necho home > out/bin/docs/pages/index.html\necho '{\"maestroModules\":[{\"name\":\"unreviewed\"}]}' > out/bin/docs/pages/data/starlark-reference.json", wantErr: true},
		{name: "internal URL in prose", bazel: "mkdir -p out/bin/docs/pages\necho 'https://internal.corp.invalid/config' > out/bin/docs/pages/index.html", wantErr: true},
		{name: "internal URL in generated JSON", bazel: "mkdir -p out/bin/docs/pages\necho home > out/bin/docs/pages/index.html\necho '{\"maestroModules\":[{\"name\":\"http\",\"doc\":\"https://internal.corp.invalid/api\"}]}' > out/bin/docs/pages/data/starlark-reference.json", wantErr: true},
		{name: "failed build", bazel: "exit 17", wantErr: true},
		{name: "missing index", bazel: "exit 0", wantErr: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			root := t.TempDir()
			writeDocsAuditInputs(t, root)
			if err := os.WriteFile(filepath.Join(root, "bazelisk"), []byte("#!/bin/bash\nset -e\n"+tt.bazel+"\n"), 0o755); err != nil {
				t.Fatal(err)
			}
			cmd := exec.Command("bash", "-c", script)
			cmd.Dir = root
			basePath := tt.basePath
			if basePath == "" {
				basePath = "/preview/"
			}
			cmd.Env = append(os.Environ(), "RUNNER_TEMP="+root,
				"DOCS_SITE_URL=https://docs.example.com", "DOCS_BASE_URL="+basePath)
			output, err := cmd.CombinedOutput()
			if (err != nil) != tt.wantErr {
				t.Fatalf("build step error = %v, want failure %t: %s", err, tt.wantErr, output)
			}
		})
	}
}

func writeDocsAuditInputs(t *testing.T, root string) {
	t.Helper()
	validator := publicFile(t, ".github/scripts/check_docs_links.py")
	for name, content := range map[string]string{
		".github/scripts/check_docs_links.py":             string(validator),
		"docs/public-scope.json":                          `{"modules":{"http":"http"},"external_hosts":[]}`,
		"out/bin/docs/pages/data/starlark-reference.json": `{"maestroModules":[{"name":"http"}]}`,
		"out/bin/docs/pages/swagger.json":                 `{}`,
		"out/bin/docs/pages/docker-compose.yml":           "services: {}\n",
	} {
		file := filepath.Join(root, name)
		if err := os.MkdirAll(filepath.Dir(file), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(file, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

func publicFile(t *testing.T, rel string) []byte {
	t.Helper()
	repo := runfiles.CurrentRepository()
	if repo == "" {
		repo = "_main"
	}
	file, err := runfiles.Rlocation(repo + "/" + rel)
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func TestLicenseHeadersRunsForApprovedMirrorsAndMergeQueue(t *testing.T) {
	var workflow struct {
		On struct {
			Push struct {
				Branches []string `yaml:"branches"`
			} `yaml:"push"`
			MergeGroup  *struct{} `yaml:"merge_group"`
			PullRequest *struct{} `yaml:"pull_request"`
		} `yaml:"on"`
	}
	if err := yaml.Unmarshal(publicFile(t, ".github/workflows/license-headers.yml"), &workflow); err != nil {
		t.Fatal(err)
	}
	if workflow.On.PullRequest != nil || workflow.On.MergeGroup == nil {
		t.Fatal("license headers must use approved mirror pushes and merge groups")
	}
	for _, ref := range []string{"main", "pull-request/44"} {
		matched := false
		for _, pattern := range workflow.On.Push.Branches {
			ok, err := filepath.Match(pattern, ref)
			if err != nil {
				t.Fatal(err)
			}
			matched = matched || ok
		}
		if !matched {
			t.Errorf("license headers do not run for %s", ref)
		}
	}
}

func TestReleaseCatalogPromotion(t *testing.T) {
	repo := runfiles.CurrentRepository()
	if repo == "" {
		repo = "_main"
	}
	script, err := runfiles.Rlocation(repo + "/.github/scripts/release_test.py")
	if err != nil {
		t.Fatal(err)
	}
	if output, err := exec.Command("python3", "-I", script).CombinedOutput(); err != nil {
		t.Fatalf("release catalog regression tests: %v: %s", err, output)
	}
}
