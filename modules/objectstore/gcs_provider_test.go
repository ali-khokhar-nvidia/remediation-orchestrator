// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package objectstore

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"cloud.google.com/go/iam/credentials/apiv1/credentialspb"
	"cloud.google.com/go/storage"
	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/testsuite"
	"google.golang.org/api/iterator"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
)

// --- Mock implementations ---

type mockGCSClient struct {
	buckets map[string]*mockGCSBucket
}

func newMockGCSClient() *mockGCSClient {
	return &mockGCSClient{buckets: make(map[string]*mockGCSBucket)}
}

func (c *mockGCSClient) Bucket(name string) GCSBucketHandle {
	b, ok := c.buckets[name]
	if !ok {
		b = &mockGCSBucket{
			objects:   make(map[string]*mockGCSObject),
			signedURL: "https://storage.googleapis.com/signed",
		}
		c.buckets[name] = b
	}
	return b
}

type mockGCSBucket struct {
	objects                      map[string]*mockGCSObject
	signedURL                    string
	signedURLErr                 error
	signedURLObject              string
	signedURLOpts                *storage.SignedURLOptions
	invokeSignedURLSignBytes     bool
	postPolicyURL                string
	postPolicyErr                error
	postPolicyObject             string
	postPolicyV4Opts             *storage.PostPolicyV4Options
	invokePostPolicySignRawBytes bool
}

func (b *mockGCSBucket) Object(name string) GCSObjectHandle {
	obj, ok := b.objects[name]
	if !ok {
		obj = &mockGCSObject{key: name, exists: false}
		b.objects[name] = obj
	}
	return obj
}

func (b *mockGCSBucket) Objects(ctx context.Context, q *storage.Query) GCSObjectIterator {
	var attrs []*storage.ObjectAttrs
	prefix := ""
	if q != nil {
		prefix = q.Prefix
	}
	for key, obj := range b.objects {
		if obj.exists && strings.HasPrefix(key, prefix) {
			attrs = append(attrs, &storage.ObjectAttrs{Name: key, Size: int64(len(obj.data))})
		}
	}
	return &mockGCSIterator{items: attrs}
}

func (b *mockGCSBucket) SignedURL(name string, opts *storage.SignedURLOptions) (string, error) {
	b.signedURLObject = name
	b.signedURLOpts = opts
	if b.signedURLErr != nil {
		return "", b.signedURLErr
	}
	if b.invokeSignedURLSignBytes && opts.SignBytes != nil {
		if _, err := opts.SignBytes([]byte("payload")); err != nil {
			return "", err
		}
	}
	return b.signedURL, nil
}

func (b *mockGCSBucket) GenerateSignedPostPolicyV4(object string, opts *storage.PostPolicyV4Options) (*storage.PostPolicyV4, error) {
	b.postPolicyObject = object
	b.postPolicyV4Opts = opts
	if b.postPolicyErr != nil {
		return nil, b.postPolicyErr
	}
	if b.invokePostPolicySignRawBytes && opts.SignRawBytes != nil {
		if _, err := opts.SignRawBytes([]byte("payload")); err != nil {
			return nil, err
		}
	}
	url := b.postPolicyURL
	if url == "" {
		url = "https://storage.googleapis.com/test-bucket"
	}
	return &storage.PostPolicyV4{
		URL: url,
		Fields: map[string]string{
			"key":    object,
			"policy": "test-policy",
		},
	}, nil
}

type mockGCSObject struct {
	key            string
	exists         bool
	data           []byte
	generation     int64
	writerCloseErr error
	writer         *mockGCSWriter
}

func (o *mockGCSObject) Attrs(ctx context.Context) (*storage.ObjectAttrs, error) {
	if !o.exists {
		return nil, storage.ErrObjectNotExist
	}
	return &storage.ObjectAttrs{Name: o.key, Size: int64(len(o.data)), Generation: o.generation}, nil
}

func (o *mockGCSObject) Generation(generation int64) GCSObjectHandle {
	if o.generation != 0 && generation != o.generation {
		return &mockGCSObject{key: o.key}
	}
	return o
}

func (o *mockGCSObject) NewRangeReader(ctx context.Context, offset, length int64) (io.ReadCloser, error) {
	if !o.exists {
		return nil, storage.ErrObjectNotExist
	}
	data := o.data
	if offset > 0 {
		if int(offset) >= len(data) {
			return io.NopCloser(strings.NewReader("")), nil
		}
		data = data[offset:]
	}
	if length >= 0 && int(length) < len(data) {
		data = data[:length]
	}
	return io.NopCloser(strings.NewReader(string(data))), nil
}

func (o *mockGCSObject) NewWriter(ctx context.Context) io.WriteCloser {
	o.writer = &mockGCSWriter{obj: o, ctx: ctx}
	return o.writer
}

type mockGCSWriter struct {
	obj    *mockGCSObject
	ctx    context.Context
	data   []byte
	closed bool
}

func (w *mockGCSWriter) Write(p []byte) (int, error) {
	w.data = append(w.data, p...)
	return len(p), nil
}

func (w *mockGCSWriter) Close() error {
	w.closed = true
	if err := w.ctx.Err(); err != nil {
		return err
	}
	if w.obj.writerCloseErr != nil {
		return w.obj.writerCloseErr
	}
	w.obj.data = w.data
	w.obj.exists = true
	if w.obj.generation == 0 {
		w.obj.generation = 1
	}
	return nil
}

type mockGCSIterator struct {
	items []*storage.ObjectAttrs
	idx   int
}

func (it *mockGCSIterator) Next() (*storage.ObjectAttrs, error) {
	if it.idx >= len(it.items) {
		return nil, iterator.Done
	}
	item := it.items[it.idx]
	it.idx++
	return item, nil
}

// --- Tests ---

func TestGCSObjectExists(t *testing.T) {
	t.Parallel()
	client := newMockGCSClient()
	bucket := client.Bucket("test-bucket").(*mockGCSBucket)
	bucket.objects["exists.txt"] = &mockGCSObject{key: "exists.txt", exists: true, data: []byte("hello")}

	provider := newGCSObjectStoreProvider(client)

	t.Run("object exists", func(t *testing.T) {
		exists, size, err := provider.ObjectExists(context.Background(), "test-bucket", "exists.txt")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !exists {
			t.Error("expected object to exist")
		}
		if size != 5 {
			t.Errorf("expected size 5, got %d", size)
		}
	})

	t.Run("object does not exist", func(t *testing.T) {
		exists, size, err := provider.ObjectExists(context.Background(), "test-bucket", "missing.txt")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if exists {
			t.Error("expected object to not exist")
		}
		if size != 0 {
			t.Errorf("expected size 0, got %d", size)
		}
	})

	t.Run("empty bucket name", func(t *testing.T) {
		_, _, err := provider.ObjectExists(context.Background(), "", "key")
		if err == nil {
			t.Error("expected error for empty bucket name")
		}
	})

	t.Run("empty object key", func(t *testing.T) {
		_, _, err := provider.ObjectExists(context.Background(), "bucket", "")
		if err == nil {
			t.Error("expected error for empty object key")
		}
	})
}

func TestGCSGetObject(t *testing.T) {
	t.Parallel()
	client := newMockGCSClient()
	bucket := client.Bucket("test-bucket").(*mockGCSBucket)
	bucket.objects["file.txt"] = &mockGCSObject{key: "file.txt", exists: true, data: []byte("hello world")}

	provider := newGCSObjectStoreProvider(client)

	t.Run("read full object", func(t *testing.T) {
		buf := make([]byte, 20)
		n, err := provider.GetObject(context.Background(), "test-bucket", "file.txt", buf, nil)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if string(buf[:n]) != "hello world" {
			t.Errorf("expected 'hello world', got %q", string(buf[:n]))
		}
	})

	t.Run("read with offset", func(t *testing.T) {
		buf := make([]byte, 5)
		offset := uint(6)
		n, err := provider.GetObject(context.Background(), "test-bucket", "file.txt", buf, &offset)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if string(buf[:n]) != "world" {
			t.Errorf("expected 'world', got %q", string(buf[:n]))
		}
	})

	t.Run("empty buffer", func(t *testing.T) {
		_, err := provider.GetObject(context.Background(), "test-bucket", "file.txt", nil, nil)
		if err == nil {
			t.Error("expected error for nil buffer")
		}
	})
}

func TestGCSList(t *testing.T) {
	t.Parallel()
	client := newMockGCSClient()
	bucket := client.Bucket("test-bucket").(*mockGCSBucket)
	bucket.objects["logs/a.txt"] = &mockGCSObject{key: "logs/a.txt", exists: true, data: []byte("a")}
	bucket.objects["logs/b.txt"] = &mockGCSObject{key: "logs/b.txt", exists: true, data: []byte("b")}
	bucket.objects["other/c.txt"] = &mockGCSObject{key: "other/c.txt", exists: true, data: []byte("c")}

	provider := newGCSObjectStoreProvider(client)

	keys, err := provider.List(context.Background(), "test-bucket", "logs/")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(keys) != 2 {
		t.Errorf("expected 2 keys, got %d", len(keys))
	}
}

func TestGCSUpload(t *testing.T) {
	t.Parallel()
	client := newMockGCSClient()
	provider := newGCSObjectStoreProvider(client)

	err := provider.Upload(context.Background(), "test-bucket", "upload.txt", io.NopCloser(strings.NewReader("uploaded content")))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	bucket := client.Bucket("test-bucket").(*mockGCSBucket)
	obj := bucket.objects["upload.txt"]
	if !obj.exists {
		t.Error("expected object to exist after upload")
	}
	if string(obj.data) != "uploaded content" {
		t.Errorf("expected 'uploaded content', got %q", string(obj.data))
	}
	if !obj.writer.closed {
		t.Error("successful upload did not finalize the writer")
	}
}

func TestGCSUploadAbortsOnSourceError(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		existing bool
		partial  string
	}{
		{name: "before any bytes"},
		{name: "after partial copy", partial: "incomplete diagnostic"},
		{name: "preserve existing object", existing: true, partial: "incomplete replacement"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := newMockGCSClient()
			provider := newGCSObjectStoreProvider(client)
			obj := client.Bucket("test-bucket").Object("diagnostic.txt").(*mockGCSObject)
			obj.exists = tc.existing
			if tc.existing {
				obj.data = []byte("previous complete diagnostic")
				obj.generation = 7
			}
			original := string(obj.data)
			generation := obj.generation
			sourceErr := errors.New("diagnostic stream interrupted")
			reader := io.NopCloser(io.MultiReader(strings.NewReader(tc.partial), iotest.ErrReader(sourceErr)))
			parent, cancel := context.WithCancel(context.Background())
			defer cancel()

			err := provider.Upload(parent, "test-bucket", "diagnostic.txt", reader)
			if !errors.Is(err, sourceErr) {
				t.Errorf("Upload error = %v, want original source error", err)
			}
			if obj.writer == nil {
				t.Fatal("upload did not open a writer")
			}
			if string(obj.writer.data) != tc.partial {
				t.Errorf("copied bytes = %q, want %q", obj.writer.data, tc.partial)
			}
			if !errors.Is(obj.writer.ctx.Err(), context.Canceled) {
				t.Error("failed upload did not cancel the writer context")
			}
			if obj.writer.closed {
				t.Error("failed source copy finalized the writer")
			}
			if err := parent.Err(); err != nil {
				t.Errorf("upload canceled its caller's context: %v", err)
			}
			if obj.exists != tc.existing || string(obj.data) != original || obj.generation != generation {
				t.Errorf("failed upload changed stored object: exists=%v data=%q generation=%d", obj.exists, obj.data, obj.generation)
			}
		})
	}
}

func TestGCSUploadValidation(t *testing.T) {
	t.Parallel()
	provider := newGCSObjectStoreProvider(newMockGCSClient())

	t.Run("empty bucket", func(t *testing.T) {
		err := provider.Upload(context.Background(), "", "key", io.NopCloser(strings.NewReader("")))
		if err == nil {
			t.Error("expected error for empty bucket name")
		}
	})

	t.Run("empty key", func(t *testing.T) {
		err := provider.Upload(context.Background(), "bucket", "", io.NopCloser(strings.NewReader("")))
		if err == nil {
			t.Error("expected error for empty object key")
		}
	})
}

func TestGCSValidationConfiguredOutputLifecycle(t *testing.T) {
	t.Parallel()

	const (
		configuredBucket = "configured-results"
		legacyBucket     = "maestro"
		logicalKey       = "validation/results/example/00000000-0000-4000-8000-000000000001/1700000000/combined_results.json"
		legacyKey        = "validation/results/legacy/combined_results.json"
		tenantUUID       = "33333333-3333-4333-8333-333333333333"
	)

	client := newMockGCSClient()
	provider := newTenantScopedObjectStoreProvider(newGCSObjectStoreProvider(client))
	module := &Module{
		activity:       newActivity(provider, configuredBucket, "ObjectStoreFileSource"),
		fileSourceName: "ObjectStoreFileSource",
		fileSource:     newFileSource(provider),
	}
	ctx := tenantcontext.WithTenantUUIDInContext(t.Context(), tenantUUID)
	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestActivityEnvironment()
	createFileActivity := func(activityCtx context.Context, path, body string) (*scriptrt.File, error) {
		activityCtx = tenantcontext.WithTenantUUIDInContext(activityCtx, tenantUUID)
		return module.CreateFile(activityCtx, path, io.NopCloser(strings.NewReader(body)))
	}
	env.RegisterActivity(createFileActivity)
	createFile := func(path, body string) (*scriptrt.File, error) {
		value, err := env.ExecuteActivity(createFileActivity, path, body)
		if err != nil {
			return nil, err
		}
		var file *scriptrt.File
		if err := value.Get(&file); err != nil {
			return nil, err
		}
		return file, nil
	}

	var fileBody string
	for attempt, body := range []string{"first body", "retry body"} {
		file, err := createFile(logicalKey, body)
		if err != nil {
			t.Fatalf("CreateFile() attempt %d: %v", attempt+1, err)
		}
		if file.Name != logicalKey {
			t.Errorf("CreateFile() name = %q, want %q", file.Name, logicalKey)
		}
		if file.FileSource != "ObjectStoreFileSource" {
			t.Errorf("CreateFile() source = %q, want ObjectStoreFileSource", file.FileSource)
		}
		wantInternalID := "s3://" + configuredBucket + "/" + logicalKey
		if file.FileSourceInternalID != wantInternalID {
			t.Errorf("CreateFile() internal ID = %q, want %q", file.FileSourceInternalID, wantInternalID)
		}
		if file.Size != int64(len(body)) {
			t.Errorf("CreateFile() size = %d, want %d", file.Size, len(body))
		}

		reader, err := module.fileSource.OpenFile(ctx, file.Name, file.FileSourceInternalID)
		if err != nil {
			t.Fatalf("OpenFile() attempt %d: %v", attempt+1, err)
		}
		contents, err := io.ReadAll(reader)
		if err != nil {
			t.Fatalf("read configured object attempt %d: %v", attempt+1, err)
		}
		if err := reader.Close(); err != nil {
			t.Fatalf("close configured object attempt %d: %v", attempt+1, err)
		}
		fileBody = string(contents)
	}
	if fileBody != "retry body" {
		t.Fatalf("configured object body = %q, want retry body", fileBody)
	}

	configuredRequest, err := module.CreateReadOnlyPresignedURLDirect(ctx, logicalKey, time.Hour, slogt.New(t))
	if err != nil {
		t.Fatalf("CreateReadOnlyPresignedURLDirect() configured object: %v", err)
	}
	if configuredRequest.Method != "GET" {
		t.Errorf("configured presigned method = %q, want GET", configuredRequest.Method)
	}
	configuredPhysicalKey := tenantUUID + "/" + logicalKey
	configuredGCSBucket := client.Bucket(configuredBucket).(*mockGCSBucket)
	if configuredGCSBucket.signedURLObject != configuredPhysicalKey {
		t.Errorf("configured presigned key = %q, want tenant-scoped %q", configuredGCSBucket.signedURLObject, configuredPhysicalKey)
	}
	if obj := configuredGCSBucket.objects[configuredPhysicalKey]; obj == nil || !obj.exists || string(obj.data) != "retry body" {
		t.Fatalf("configured physical object = %#v, want retry body at tenant-scoped key", obj)
	}

	legacyPath := "s3://" + legacyBucket + "/" + legacyKey
	legacyFile, err := createFile(legacyPath, "legacy body")
	if err != nil {
		t.Fatalf("CreateFile() legacy object: %v", err)
	}
	if legacyFile.FileSourceInternalID != legacyPath {
		t.Errorf("legacy internal ID = %q, want %q", legacyFile.FileSourceInternalID, legacyPath)
	}
	legacyReader, err := module.fileSource.OpenFile(ctx, legacyFile.Name, legacyFile.FileSourceInternalID)
	if err != nil {
		t.Fatalf("OpenFile() legacy object: %v", err)
	}
	legacyContents, err := io.ReadAll(legacyReader)
	if err != nil {
		t.Fatalf("read legacy object: %v", err)
	}
	if err := legacyReader.Close(); err != nil {
		t.Fatalf("close legacy object: %v", err)
	}
	if string(legacyContents) != "legacy body" {
		t.Errorf("legacy object body = %q, want legacy body", legacyContents)
	}
	if _, err := module.CreateReadOnlyPresignedURLDirect(ctx, legacyPath, time.Hour, slogt.New(t)); err != nil {
		t.Fatalf("CreateReadOnlyPresignedURLDirect() legacy object: %v", err)
	}
	legacyPhysicalKey := tenantUUID + "/" + legacyKey
	legacyGCSBucket := client.Bucket(legacyBucket).(*mockGCSBucket)
	if legacyGCSBucket.signedURLObject != legacyPhysicalKey {
		t.Errorf("legacy presigned key = %q, want tenant-scoped %q", legacyGCSBucket.signedURLObject, legacyPhysicalKey)
	}

	failureKey := "validation/results/failure/combined_results.json"
	failureObject := configuredGCSBucket.Object(tenantUUID + "/" + failureKey).(*mockGCSObject)
	failureObject.writerCloseErr = errors.New("simulated GCS finalize failure")
	if _, err := createFile(failureKey, "body"); err == nil {
		t.Fatal("CreateFile() accepted provider finalization failure")
	} else if !strings.Contains(err.Error(), "failed to create file") || !strings.Contains(err.Error(), "simulated GCS finalize failure") {
		t.Fatalf("CreateFile() failure = %v, want provider finalization context", err)
	}
}

func TestGCSCreateReadOnlyPresignedURL(t *testing.T) {
	t.Parallel()
	client := newMockGCSClient()
	provider := newGCSObjectStoreProvider(client)

	result, err := provider.CreateReadOnlyPresignedURL(context.Background(), "test-bucket", "file.txt", 1*time.Hour, slogt.New(t))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result.URL != "https://storage.googleapis.com/signed" {
		t.Errorf("unexpected URL: %s", result.URL)
	}
	if result.Method != "GET" {
		t.Errorf("expected GET method, got %s", result.Method)
	}

	bucket := client.Bucket("test-bucket").(*mockGCSBucket)
	if bucket.signedURLOpts == nil {
		t.Fatal("expected signed URL options to be passed")
	}
	if bucket.signedURLOpts.GoogleAccessID != "" {
		t.Errorf("unexpected GoogleAccessID without configured signer: %s", bucket.signedURLOpts.GoogleAccessID)
	}
}

func TestGCSCreateReadOnlyPresignedURLWithSigner(t *testing.T) {
	t.Parallel()
	client := newMockGCSClient()
	provider := &gcsObjectStoreProvider{
		client:                    client,
		signerServiceAccountEmail: "maestro-gcs-signer@example.iam.gserviceaccount.com",
		signBytes: func(ctx context.Context, payload []byte) ([]byte, error) {
			return append([]byte("signed:"), payload...), nil
		},
	}

	_, err := provider.CreateReadOnlyPresignedURL(context.Background(), "test-bucket", "file.txt", 1*time.Hour, slogt.New(t))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	bucket := client.Bucket("test-bucket").(*mockGCSBucket)
	if bucket.signedURLOpts == nil {
		t.Fatal("expected signed URL options to be passed")
	}
	if bucket.signedURLOpts.GoogleAccessID != "maestro-gcs-signer@example.iam.gserviceaccount.com" {
		t.Errorf("unexpected GoogleAccessID: %s", bucket.signedURLOpts.GoogleAccessID)
	}
	if bucket.signedURLOpts.Scheme != storage.SigningSchemeV4 {
		t.Errorf("expected V4 signing scheme, got %v", bucket.signedURLOpts.Scheme)
	}
	if bucket.signedURLOpts.SignBytes == nil {
		t.Fatal("expected SignBytes to be set")
	}
	signature, err := bucket.signedURLOpts.SignBytes([]byte("payload"))
	if err != nil {
		t.Fatalf("unexpected signing error: %v", err)
	}
	if string(signature) != "signed:payload" {
		t.Errorf("unexpected signature: %q", string(signature))
	}
}

func TestGCSCreatePresignedRequestsWithLazySignerDelaysClientCreationUntilSigning(t *testing.T) {
	t.Parallel()

	const signerEmail = "maestro-gcs-signer@example.iam.gserviceaccount.com"
	const signerName = "projects/-/serviceAccounts/maestro-gcs-signer@example.iam.gserviceaccount.com"

	client := newMockGCSClient()
	bucket := client.Bucket("test-bucket").(*mockGCSBucket)
	bucket.objects["file.txt"] = &mockGCSObject{key: "file.txt", exists: true, data: []byte("body")}

	signingClientCreations := 0
	signer := &lazyGCSIAMSigner{
		serviceAccountEmail: signerEmail,
		name:                signerName,
		newSignBlobFunc: func(ctx context.Context) (gcsSignBlobFunc, error) {
			signingClientCreations++
			return func(ctx context.Context, req *credentialspb.SignBlobRequest) (*credentialspb.SignBlobResponse, error) {
				if req.GetName() != signerName {
					t.Fatalf("SignBlob name = %q, want %q", req.GetName(), signerName)
				}
				return &credentialspb.SignBlobResponse{SignedBlob: append([]byte("signed:"), req.GetPayload()...)}, nil
			}, nil
		},
	}
	provider := &gcsObjectStoreProvider{
		client:                    client,
		signerServiceAccountEmail: signerEmail,
		signBytes:                 signer.SignBytes,
	}

	reader, err := provider.GetObjectReader(context.Background(), "test-bucket", "file.txt", nil, nil)
	if err != nil {
		t.Fatalf("GetObjectReader: %v", err)
	}
	reader.Close()
	if signingClientCreations != 0 {
		t.Fatalf("basic object read created signing client %d times, want 0", signingClientCreations)
	}

	bucket.invokeSignedURLSignBytes = true
	if _, err := provider.CreateReadOnlyPresignedURL(context.Background(), "test-bucket", "file.txt", time.Hour, slogt.New(t)); err != nil {
		t.Fatalf("CreateReadOnlyPresignedURL: %v", err)
	}
	if signingClientCreations != 1 {
		t.Fatalf("signed URL created signing client %d times, want 1", signingClientCreations)
	}

	bucket.invokePostPolicySignRawBytes = true
	if _, err := provider.CreateWritePresignedPost(context.Background(), "test-bucket", "uploads/", time.Hour, slogt.New(t)); err != nil {
		t.Fatalf("CreateWritePresignedPost: %v", err)
	}
	if signingClientCreations != 1 {
		t.Fatalf("signed post did not reuse signing client; creations = %d, want 1", signingClientCreations)
	}
}

func TestLazyGCSIAMSignerRetriesClientCreationFailure(t *testing.T) {
	t.Parallel()

	calls := 0
	signer := &lazyGCSIAMSigner{
		serviceAccountEmail: "maestro-gcs-signer@example.iam.gserviceaccount.com",
		name:                "projects/-/serviceAccounts/maestro-gcs-signer@example.iam.gserviceaccount.com",
		newSignBlobFunc: func(ctx context.Context) (gcsSignBlobFunc, error) {
			calls++
			if calls == 1 {
				return nil, errors.New("temporary IAM client failure")
			}
			return func(ctx context.Context, req *credentialspb.SignBlobRequest) (*credentialspb.SignBlobResponse, error) {
				return &credentialspb.SignBlobResponse{SignedBlob: []byte("signed")}, nil
			}, nil
		},
	}

	if _, err := signer.SignBytes(context.Background(), []byte("payload")); err == nil {
		t.Fatal("first SignBytes succeeded, want IAM client creation failure")
	}
	got, err := signer.SignBytes(context.Background(), []byte("payload"))
	if err != nil {
		t.Fatalf("second SignBytes failed: %v", err)
	}
	if string(got) != "signed" {
		t.Fatalf("signature = %q, want signed", string(got))
	}
	if calls != 2 {
		t.Fatalf("client creation calls = %d, want 2", calls)
	}
}

func TestGCSCreatePresignedRequestsWithSignerRequiresSignFunction(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		call func(*testing.T, *gcsObjectStoreProvider) error
	}{
		{
			name: "read URL",
			call: func(t *testing.T, provider *gcsObjectStoreProvider) error {
				_, err := provider.CreateReadOnlyPresignedURL(context.Background(), "test-bucket", "file.txt", 1*time.Hour, slogt.New(t))
				return err
			},
		},
		{
			name: "write POST",
			call: func(t *testing.T, provider *gcsObjectStoreProvider) error {
				_, err := provider.CreateWritePresignedPost(context.Background(), "test-bucket", "artifacts/runs/", 1*time.Hour, slogt.New(t))
				return err
			},
		},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			provider := &gcsObjectStoreProvider{
				client:                    newMockGCSClient(),
				signerServiceAccountEmail: "maestro-gcs-signer@example.iam.gserviceaccount.com",
			}

			err := tt.call(t, provider)
			if err == nil {
				t.Fatal("expected error")
			}
			if !strings.Contains(err.Error(), "configured without a signing function") {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}

func TestGCSCreatePresignedRequestsPropagateSigningErrors(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name      string
		configure func(*mockGCSBucket)
		call      func(*testing.T, *gcsObjectStoreProvider) error
	}{
		{
			name: "read URL",
			configure: func(bucket *mockGCSBucket) {
				bucket.invokeSignedURLSignBytes = true
			},
			call: func(t *testing.T, provider *gcsObjectStoreProvider) error {
				_, err := provider.CreateReadOnlyPresignedURL(context.Background(), "test-bucket", "file.txt", 1*time.Hour, slogt.New(t))
				return err
			},
		},
		{
			name: "write POST",
			configure: func(bucket *mockGCSBucket) {
				bucket.invokePostPolicySignRawBytes = true
			},
			call: func(t *testing.T, provider *gcsObjectStoreProvider) error {
				_, err := provider.CreateWritePresignedPost(context.Background(), "test-bucket", "artifacts/runs/", 1*time.Hour, slogt.New(t))
				return err
			},
		},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			client := newMockGCSClient()
			bucket := client.Bucket("test-bucket").(*mockGCSBucket)
			tt.configure(bucket)
			provider := &gcsObjectStoreProvider{
				client:                    client,
				signerServiceAccountEmail: "maestro-gcs-signer@example.iam.gserviceaccount.com",
				signBytes: func(ctx context.Context, payload []byte) ([]byte, error) {
					return nil, errors.New("sign failed")
				},
			}

			err := tt.call(t, provider)
			if err == nil {
				t.Fatal("expected error")
			}
			if !strings.Contains(err.Error(), "sign failed") {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}

func TestGCSCreateWritePresignedPost(t *testing.T) {
	t.Parallel()
	client := newMockGCSClient()
	provider := newGCSObjectStoreProvider(client)

	result, err := provider.CreateWritePresignedPost(context.Background(), "test-bucket", "artifacts/runs/", 1*time.Hour, slogt.New(t))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result.URL != "https://storage.googleapis.com/test-bucket" {
		t.Errorf("unexpected URL: %s", result.URL)
	}
	if result.Fields == nil {
		t.Fatal("expected non-nil fields map")
	}
	if result.Fields["key"] != "artifacts/runs/" {
		t.Errorf("expected key field 'artifacts/runs/', got %q", result.Fields["key"])
	}

	bucket := client.Bucket("test-bucket").(*mockGCSBucket)
	if bucket.postPolicyV4Opts == nil {
		t.Fatal("expected post policy options to be passed")
	}
	if bucket.postPolicyObject != "" {
		t.Errorf("post policy object = %q, want empty object so the prefix condition can authorize multiple files", bucket.postPolicyObject)
	}
	if len(bucket.postPolicyV4Opts.Conditions) != 1 {
		t.Fatalf("post policy conditions = %d, want 1", len(bucket.postPolicyV4Opts.Conditions))
	}
	condition, err := json.Marshal(bucket.postPolicyV4Opts.Conditions[0])
	if err != nil {
		t.Fatalf("marshal post policy condition: %v", err)
	}
	if got, want := string(condition), `["starts-with","$key","artifacts/runs/"]`; got != want {
		t.Errorf("post policy condition = %s, want %s", got, want)
	}
	if bucket.postPolicyV4Opts.GoogleAccessID != "" {
		t.Errorf("unexpected GoogleAccessID without configured signer: %s", bucket.postPolicyV4Opts.GoogleAccessID)
	}
}

func TestGCSSDKPrefixPostPolicyHasNoExactKeyCondition(t *testing.T) {
	t.Parallel()

	post, err := storage.GenerateSignedPostPolicyV4("test-bucket", "", &storage.PostPolicyV4Options{
		Expires:        time.Now().Add(time.Hour),
		GoogleAccessID: "signer@example.test",
		SignRawBytes: func([]byte) ([]byte, error) {
			return []byte("signature"), nil
		},
		Conditions: []storage.PostPolicyV4Condition{
			storage.ConditionStartsWith("$key", "uploads/"),
		},
	})
	if err != nil {
		t.Fatalf("GenerateSignedPostPolicyV4() with an empty object: %v", err)
	}

	encodedPolicy := post.Fields["policy"]
	policyJSON, err := base64.StdEncoding.DecodeString(encodedPolicy)
	if err != nil {
		t.Fatalf("decode policy: %v", err)
	}
	var policy struct {
		Conditions []json.RawMessage `json:"conditions"`
	}
	if err := json.Unmarshal(policyJSON, &policy); err != nil {
		t.Fatalf("unmarshal policy: %v", err)
	}

	wantPrefixCondition := `["starts-with","$key","uploads/"]`
	foundPrefixCondition := false
	for _, condition := range policy.Conditions {
		if string(condition) == wantPrefixCondition {
			foundPrefixCondition = true
		}
		var exactCondition map[string]string
		if err := json.Unmarshal(condition, &exactCondition); err == nil {
			if _, ok := exactCondition["key"]; ok {
				t.Fatalf("policy has contradictory exact key condition: %s", condition)
			}
		}
	}
	if !foundPrefixCondition {
		t.Fatalf("policy conditions = %s, want %s", policyJSON, wantPrefixCondition)
	}
}

func TestGCSCreateWritePresignedPostWithSigner(t *testing.T) {
	t.Parallel()
	client := newMockGCSClient()
	provider := &gcsObjectStoreProvider{
		client:                    client,
		signerServiceAccountEmail: "maestro-gcs-signer@example.iam.gserviceaccount.com",
		signBytes: func(ctx context.Context, payload []byte) ([]byte, error) {
			return append([]byte("signed:"), payload...), nil
		},
	}

	_, err := provider.CreateWritePresignedPost(context.Background(), "test-bucket", "artifacts/runs/", 1*time.Hour, slogt.New(t))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	bucket := client.Bucket("test-bucket").(*mockGCSBucket)
	if bucket.postPolicyV4Opts == nil {
		t.Fatal("expected post policy options to be passed")
	}
	if bucket.postPolicyV4Opts.GoogleAccessID != "maestro-gcs-signer@example.iam.gserviceaccount.com" {
		t.Errorf("unexpected GoogleAccessID: %s", bucket.postPolicyV4Opts.GoogleAccessID)
	}
	if bucket.postPolicyV4Opts.SignRawBytes == nil {
		t.Fatal("expected SignRawBytes to be set")
	}
	signature, err := bucket.postPolicyV4Opts.SignRawBytes([]byte("payload"))
	if err != nil {
		t.Fatalf("unexpected signing error: %v", err)
	}
	if string(signature) != "signed:payload" {
		t.Errorf("unexpected signature: %q", string(signature))
	}
}

func TestGCSCreateImmutableWritePresignedURL(t *testing.T) {
	t.Parallel()
	client := newMockGCSClient()
	provider := &gcsObjectStoreProvider{client: client}

	request, err := provider.CreateImmutableWritePresignedURL(t.Context(), "test-bucket", "provider-repair/run/node/signature/report.log.gz", time.Hour, slogt.New(t))
	if err != nil {
		t.Fatalf("CreateImmutableWritePresignedURL() error = %v", err)
	}
	if request.Method != "PUT" {
		t.Errorf("request method = %q, want PUT", request.Method)
	}
	if got := request.SignedHeader["x-goog-if-generation-match"]; len(got) != 1 || got[0] != "0" {
		t.Fatalf("generation header = %v, want [0]", got)
	}

	bucket := client.Bucket("test-bucket").(*mockGCSBucket)
	if bucket.signedURLOpts == nil {
		t.Fatal("SignedURL options were not recorded")
	}
	if len(bucket.signedURLOpts.Headers) != 1 || bucket.signedURLOpts.Headers[0] != "x-goog-if-generation-match:0" {
		t.Errorf("signed URL headers = %v, want create-only generation header", bucket.signedURLOpts.Headers)
	}
}

func TestGCSVerifyObjectReturnsExactGenerationAndDigest(t *testing.T) {
	t.Parallel()
	client := newMockGCSClient()
	bucket := client.Bucket("test-bucket").(*mockGCSBucket)
	contents := []byte("verified diagnostic archive")
	bucket.objects["provider-repair/run/node/signature/report.log.gz"] = &mockGCSObject{
		key:        "provider-repair/run/node/signature/report.log.gz",
		exists:     true,
		data:       contents,
		generation: 42,
	}
	digest := sha256.Sum256(contents)

	provider := &gcsObjectStoreProvider{client: client}
	verified, err := provider.VerifyObject(
		t.Context(),
		"test-bucket",
		"provider-repair/run/node/signature/report.log.gz",
		fmt.Sprintf("%x", digest[:]),
		int64(len(contents)),
	)
	if err != nil {
		t.Fatalf("VerifyObject() error = %v", err)
	}
	if verified.URI != "gs://test-bucket/provider-repair/run/node/signature/report.log.gz" {
		t.Errorf("verified URI = %q", verified.URI)
	}
	if verified.Generation != 42 {
		t.Errorf("verified generation = %d, want 42", verified.Generation)
	}
	if verified.SHA256 != fmt.Sprintf("%x", digest[:]) {
		t.Errorf("verified SHA-256 = %q", verified.SHA256)
	}
}
