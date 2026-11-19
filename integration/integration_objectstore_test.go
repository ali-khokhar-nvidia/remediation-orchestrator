// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"maps"
	"mime/multipart"
	"net/http"
	"strings"
	"testing"
	"time"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/integration/sim/s3rustfssim"
	"github.com/dsx-ai-factory/remediation-orchestrator/moduleloader"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

func TestObjectstore(t *testing.T) {
	t.Parallel()

	scriptName := "test_objectstore.star"
	script := `
def test_objectstore():
	"""This tests uploading files to object storage, and fetching them."""

	file1 = testing.create_file("test1.txt", "This is a test file.")
	file2 = testing.create_file("test2.txt", "This is another test file.")
	file3 = testing.create_file("test3.txt", "This is yet another test file.")

	objectstore.upload_file(file1, "test_dir")
	objectstore.upload_file(file2, "test_dir")
	objectstore.upload_file(file3, "other_dir")

	got_list_1 = objectstore.list("test_dir")
	testing.assert(2, len(got_list_1))

	got_list_2 = objectstore.list("")
	testing.assert(3, len(got_list_2))

	got_file_1 = objectstore.get_file("test_dir/test1.txt")
	testing.assert("This is a test file.", testing.read_file_content(got_file_1))
	testing.assert(file1.size, got_file_1.size)

	got_file_3 = objectstore.get_file("other_dir/test3.txt")
	testing.assert("This is yet another test file.", testing.read_file_content(got_file_3))
	testing.assert(file3.size, got_file_3.size)

	# tests with specified buckets
	objectstore.upload_file(file1, "s3://another-bucket-1/test_dir")
	objectstore.upload_file(file2, "s3://another-bucket-1/other_dir")
	objectstore.upload_file(file3, "s3://another-bucket-2/test_dir")

	got_list_3 = objectstore.list("s3://another-bucket-1/")
	testing.assert(2, len(got_list_3))

	got_list_4 = objectstore.list("s3://another-bucket-1/test_dir")
	testing.assert(1, len(got_list_4))

	got_list_5 = objectstore.list("s3://another-bucket-2/")
	testing.assert(1, len(got_list_5))

	got_file_from_bucket_1 = objectstore.get_file("s3://another-bucket-1/test_dir/test1.txt")
	testing.assert("This is a test file.", testing.read_file_content(got_file_from_bucket_1))
	testing.assert(file1.size, got_file_from_bucket_1.size)

	# checking no files exist in another object store bucket
	got_list_6 = objectstore_ext.list("s3://another-bucket-3/")
	testing.assert(0, len(got_list_6))

	# copying files from one object store bucket to a different object store bucket
	objectstore_ext.upload_file(got_file_1, "s3://another-bucket-3/test_dir")

	# checking files were successfully copied
	got_list_7 = objectstore_ext.list("s3://another-bucket-3/")
	testing.assert(1, len(got_list_7))

	# checking file content is what we expect
	got_file_4 = objectstore_ext.get_file("s3://another-bucket-3/test_dir/test1.txt")
	testing.assert("This is a test file.", testing.read_file_content(got_file_4))
	testing.assert(got_file_1.size, got_file_4.size)

	# writing a string straight to an object
	text_path = objectstore.upload_text('{"node": "node-1"}', "text_dir/meta.json")
	testing.assert("text_dir/meta.json", text_path)
	testing.assert('{"node": "node-1"}', testing.read_file_content(objectstore.get_file(text_path)))

register_workflow(test_objectstore)
`
	sim, err := s3rustfssim.NewS3RustFSSimulator(t, "objectstore", "default-bucket", []string{"another-bucket-1", "another-bucket-2"})
	if err != nil {
		t.Fatalf("failed to create objectstore simulator: %v", err)
	}
	sim2, err := s3rustfssim.NewS3RustFSSimulator(t, "objectstore_ext", "default-bucket", []string{"another-bucket-3", "another-bucket-4"})
	if err != nil {
		t.Fatalf("failed to create objectstore_ext simulator: %v", err)
	}
	env := NewTestEnvironment(t,
		WithSimulator("s3", sim),
		WithSimulator("s3-2", sim2),
		WithModuleConfig("testing", "register_memory_file_source = true"),
		WithScript(scriptName, script),
	)

	wfRun := env.RunWorkflow(scriptName, "test_objectstore", nil)
	if err := wfRun.Get(t.Context(), nil); err != nil {
		t.Fatalf("failed to get workflow result: %v", err)
	}
}

func TestObjectstorePresignedPost(t *testing.T) {
	const scriptName = "test_objectstore_post.star"
	const script = `
def sign():
    """Run the workflow.

    Returns:
        dict: workflow result.
    """
    post = objectstore.create_write_presigned_post("uploads/", duration="1h")
    return {"url": post.url, "fields": post.fields}

def verify():
    objects = objectstore.list("")
    testing.assert(1, len(objects))
    uploaded = objectstore.get_file("uploads/valid.txt")
    testing.assert("presigned POST contents", testing.read_file_content(uploaded))

register_workflow(sign)
register_workflow(verify)
`
	sim, err := s3rustfssim.NewS3RustFSSimulator(t, "objectstore", "post-bucket", nil)
	if err != nil {
		t.Fatal(err)
	}
	env := NewTestEnvironment(t,
		WithSimulator("s3", sim),
		WithModuleConfig("testing", "register_memory_file_source = true"),
		WithScript(scriptName, script),
	)
	client := &http.Client{Timeout: 10 * time.Second}
	for _, name := range []string{"valid", "prefix_escape", "bad_signature"} {
		t.Run(name, func(t *testing.T) {
			var post struct {
				URL    string            `json:"url"`
				Fields map[string]string `json:"fields"`
			}
			run := env.RunWorkflow(scriptName, "sign", nil)
			if err := run.Get(t.Context(), nil); err != nil {
				t.Fatal(err)
			}
			result, err := env.TemporalService.GetClient().QueryWorkflow(t.Context(), run.GetID(), run.GetRunID(), "sign:"+scriptrt.WorkFlowQueryName)
			if err != nil {
				t.Fatal(err)
			}
			if err = result.Get(&post); err != nil {
				t.Fatal(err)
			}
			if post.URL == "" || post.Fields["key"] != "uploads/" {
				t.Fatalf("unexpected upload form: %+v", post)
			}
			// RustFS does not fully support POST checksum fields. Keep the actual
			// SDK-generated form under test so an SDK behavior change fails CI.
			for field := range post.Fields {
				if strings.Contains(strings.ToLower(field), "checksum") || strings.EqualFold(field, "Content-MD5") {
					t.Fatalf("upload form now requires unsupported checksum field %q", field)
				}
			}
			fields := maps.Clone(post.Fields)
			fields["key"] += name + ".txt"
			if name == "prefix_escape" {
				fields["key"] = strings.TrimSuffix(post.Fields["key"], "uploads/") + "outside.txt"
			}
			if name == "bad_signature" {
				found := false
				for field := range fields {
					if strings.EqualFold(field, "x-amz-signature") {
						fields[field] = strings.Repeat("0", 64)
						found = true
					}
				}
				if !found {
					t.Fatal("upload form has no signature to tamper with")
				}
			}
			var body bytes.Buffer
			form := multipart.NewWriter(&body)
			for field, value := range fields {
				if err = form.WriteField(field, value); err != nil {
					t.Fatal(err)
				}
			}
			file, err := form.CreateFormFile("file", "result.txt")
			if err != nil {
				t.Fatal(err)
			}
			if _, err = io.WriteString(file, "presigned POST contents"); err != nil {
				t.Fatal(err)
			}
			if err = form.Close(); err != nil {
				t.Fatal(err)
			}
			req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, post.URL, &body)
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Content-Type", form.FormDataContentType())
			response, err := client.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer response.Body.Close()
			responseBody, err := io.ReadAll(response.Body)
			if err != nil {
				t.Fatal(err)
			}
			if name == "valid" {
				if response.StatusCode < 200 || response.StatusCode >= 300 {
					t.Fatalf("upload failed: HTTP %d: %s", response.StatusCode, responseBody)
				}
			} else {
				// RustFS reports policy-prefix violations as 400, while signature
				// violations use 403.
				prefixRejected := name == "prefix_escape" && response.StatusCode == http.StatusBadRequest &&
					bytes.Contains(responseBody, []byte("<Code>InvalidPolicyDocument</Code>"))
				if response.StatusCode != http.StatusForbidden && !prefixRejected {
					t.Fatalf("expected rejection: HTTP %d: %s", response.StatusCode, responseBody)
				}
			}
		})
	}
	// Read through Remediation Orchestrator as well, and detect any objects written by rejected forms.
	if err := env.RunWorkflow(scriptName, "verify", nil).Get(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
}

func TestObjectstoreTenantIsolation(t *testing.T) {
	t.Parallel()

	const scriptName = "test_objectstore_tenant_isolation.star"
	script := `
def _verify(content):
	relative_objects = objectstore.list("shared")
	testing.assert(1, len(relative_objects))
	relative_file = objectstore.get_file(relative_objects[0])
	testing.assert(len(content), relative_file.size)
	testing.assert(content, filereader.read(relative_file))

	explicit_objects = objectstore.list("s3://shared-bucket/shared")
	testing.assert(1, len(explicit_objects))
	explicit_file = objectstore.get_file("s3://shared-bucket/" + explicit_objects[0])
	testing.assert(len(content), explicit_file.size)
	testing.assert(content, filereader.read(explicit_file))

def seed(content):
	"""Seeds the tenant's isolated namespace with relative and explicit-bucket objects.

	Args:
		content: string, contents written to both objects
	"""
	testing.assert(0, len(objectstore.list("")))
	testing.assert(0, len(objectstore.list("s3://shared-bucket/")))

	file = testing.create_file("same.txt", content)
	relative_path = objectstore.upload_file(file, "shared")
	explicit_path = objectstore.upload_file(file, "s3://shared-bucket/shared")
	testing.assert("shared/same.txt", relative_path)
	testing.assert("shared/same.txt", explicit_path)
	_verify(content)

def verify(content):
	"""Verifies that the tenant still reads its own objects at shared logical paths.

	Args:
		content: string, expected contents of both objects
	"""
	_verify(content)

register_workflow(seed)
register_workflow(verify)
`

	sim, err := s3rustfssim.NewS3RustFSSimulator(t, "objectstore", "default-bucket", []string{"shared-bucket"})
	if err != nil {
		t.Fatalf("failed to create objectstore simulator: %v", err)
	}
	env := NewTestEnvironment(t,
		WithDynamicModuleLoading(),
		WithAdditionalDynamicModuleSpec(fileReaderModuleSpec()),
		WithSimulator("s3", sim),
		WithModuleConfig("testing", "register_memory_file_source = true"),
		WithModuleConfig("filereader", ""),
	)

	tenants := []struct {
		id      string
		uuid    string
		content string
	}{
		{id: "objectstore-tenant-a", uuid: env.CreateTestTenant("objectstore-tenant-a").String(), content: "tenant A"},
		{id: "objectstore-tenant-b", uuid: env.CreateTestTenant("objectstore-tenant-b").String(), content: "tenant B has different contents"},
	}
	for _, tenant := range tenants {
		if err := env.AddScriptWithTenant(scriptName, script, tenant.uuid); err != nil {
			t.Fatalf("failed to add script for %s: %v", tenant.id, err)
		}
	}

	for _, tenant := range tenants {
		run := env.RunWorkflow(
			scriptName,
			"seed",
			map[string]any{"content": tenant.content},
			WithTenantUUID(tenant.uuid),
		)
		if run == nil {
			t.Fatalf("seed workflow for %s was rejected", tenant.id)
		}
		if err := run.Get(t.Context(), nil); err != nil {
			t.Fatalf("seed workflow for %s failed: %v", tenant.id, err)
		}
	}

	for _, tenant := range tenants {
		run := env.RunWorkflow(
			scriptName,
			"verify",
			map[string]any{"content": tenant.content},
			WithTenantUUID(tenant.uuid),
		)
		if run == nil {
			t.Fatalf("verify workflow for %s was rejected", tenant.id)
		}
		if err := run.Get(t.Context(), nil); err != nil {
			t.Fatalf("verify workflow for %s failed: %v", tenant.id, err)
		}
	}
}

// fileReaderModule reads a file in an activity, so the read goes through the
// file sources of the tenant's dynamic activity build.
type fileReaderModule struct {
	readFn temporalutil.ExecuteActivityFunc[fileReaderArgs, fileReaderResult]
}

type fileReaderArgs struct {
	File *scriptrt.File
}

type fileReaderResult struct {
	Content string
}

func (m *fileReaderModule) Doc() string { return "file reader test module" }
func (m *fileReaderModule) ToStarDict(_ *scriptrt.Session, _ *slog.Logger) scriptrt.StarDict {
	return scriptrt.StarDict{
		"read": scriptrt.MakeStarFn(
			"Read a file's contents.",
			[]scriptrt.Param{{Name: "file", Doc: "The file object."}},
			[]scriptrt.Return{{Name: "content", Doc: "The file contents."}},
			func(ctx workflow.Context, file *scriptrt.File) (string, error) {
				result, err := m.readFn(ctx, fileReaderArgs{File: file}).Get(ctx)
				if err != nil {
					return "", err
				}
				return result.Content, nil
			},
		),
	}
}

func fileReaderModuleSpec() moduleloader.ModuleSpecConstructor {
	return moduleloader.NewModuleSpecNoConfig("filereader", func(parsed *moduleloader.ParsedTOMLConfig, infra moduleloader.ModuleInfra, l *modules.Loader, w worker.Worker) (scriptrt.Module, error) {
		readActivity := func(ctx context.Context, args fileReaderArgs) (*fileReaderResult, error) {
			rc, err := args.File.Open(ctx)
			if err != nil {
				return nil, err
			}
			defer rc.Close()

			data, err := io.ReadAll(rc)
			if err != nil {
				return nil, err
			}
			return &fileReaderResult{Content: string(data)}, nil
		}
		return &fileReaderModule{
			readFn: temporalutil.RegisterActivity(w, "filereader", "read", readActivity, temporalutil.DefaultFastTimeout),
		}, nil
	})
}
