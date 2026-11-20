// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package objectstore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"path/filepath"
	"strings"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/log"
	"go.temporal.io/sdk/temporal"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
)

const (
	activity_GetFile = "get_file"
	s3Prefix         = "s3://"
)

type objectStoreActivities struct {
	objectStoreProvider ObjectStoreProvider
	bucketName          string
	fileSourceName      string
}

func newActivity(objectStoreProvider ObjectStoreProvider, bucketName, fileSourceName string) *objectStoreActivities {
	return &objectStoreActivities{
		objectStoreProvider: objectStoreProvider,
		bucketName:          bucketName,
		fileSourceName:      fileSourceName,
	}
}

type (
	getFileArgs struct {
		FilePath string `json:"file_path"`
	}
	getFileResult struct {
		File *scriptrt.File `json:"file"`
	}
)

func (sa *objectStoreActivities) getFile(ctx context.Context, args getFileArgs) (*getFileResult, error) {
	l := activity.GetLogger(ctx)

	bucketName, filePath, err := parsePath(args.FilePath, sa.bucketName)
	if err != nil {
		return nil, temporal.NewNonRetryableApplicationError(
			"failed to parse file path",
			"InvalidFilePath",
			err,
		)
	}

	l = log.With(l, "BucketName", bucketName, "FilePath", filePath)

	l.Info("Fetching metadata of file")
	exists, size, err := sa.objectStoreProvider.ObjectExists(ctx, bucketName, filePath)
	if err != nil {
		return nil, fmt.Errorf("checking file exists: %w", err)
	}

	if !exists {
		return nil, temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("file %q does not exist", filePath),
			"FileNotFound",
			nil,
		)
	}

	fd := &fileDetails{
		bucketName:     bucketName,
		filePath:       filePath,
		fileSourceName: sa.fileSourceName,
	}
	return &getFileResult{
		File: &scriptrt.File{
			Name:                 fd.Name(),
			FileSource:           fd.FileSourceName(),
			FileSourceInternalID: fd.InternalID(),
			Size:                 size,
		},
	}, nil
}

type (
	ListArgs struct {
		Prefix string `json:"prefix"`
	}
	ListResult struct {
		Objects []string `json:"objects"`
	}
)

func (sa *objectStoreActivities) list(ctx context.Context, args ListArgs) (*ListResult, error) {
	l := activity.GetLogger(ctx)

	bucketName, prefix, err := parsePath(args.Prefix, sa.bucketName)
	if err != nil {
		return nil, temporal.NewNonRetryableApplicationError(
			"failed to parse prefix",
			"InvalidPrefix",
			err,
		)
	}

	l = log.With(l, "BucketName", bucketName, "Prefix", prefix)

	l.Info("listing objects")
	objects, err := sa.objectStoreProvider.List(ctx, bucketName, prefix)
	if err != nil {
		return nil, fmt.Errorf("listing objects: %w", err)
	}

	return &ListResult{Objects: objects}, nil
}

type (
	UploadFileArgs struct {
		File   *scriptrt.File `json:"file"`
		Prefix string         `json:"prefix"`
	}
	UploadFileResult struct {
		FilePath string `json:"file_path"`
	}
)

func (sa *objectStoreActivities) uploadFile(ctx context.Context, args UploadFileArgs) (*UploadFileResult, error) {
	l := activity.GetLogger(ctx)

	bucketName, filePath, err := parsePath(args.Prefix, sa.bucketName)
	if err != nil {
		return nil, temporal.NewNonRetryableApplicationError(
			"failed to parse prefix",
			"InvalidPrefix",
			err,
		)
	}
	filePath = strings.TrimRight(filePath, "/") + "/" + filepath.Base(args.File.Name)
	if filePath == "/" {
		return nil, temporal.NewNonRetryableApplicationError(
			"file path is empty",
			"InvalidFilePath",
			nil,
		)
	}

	l = log.With(l, "BucketName", bucketName, "FilePath", filePath)

	l.Info("opening source file")
	reader, err := args.File.Open(ctx)
	if err != nil {
		return nil, wrapFileUploadError(err, "reading file")
	}
	defer reader.Close()

	l.Info("uploading file")
	err = sa.objectStoreProvider.Upload(ctx, bucketName, filePath, reader)
	if err != nil {
		return nil, wrapFileUploadError(err, "uploading file")
	}

	return &UploadFileResult{FilePath: filePath}, nil
}

// Temporal serializes retry flags only on a top-level ApplicationError, even
// when a provider wraps a permanent File.Open or streaming failure.
func wrapFileUploadError(err error, operation string) error {
	var appErr *temporal.ApplicationError
	if errors.As(err, &appErr) && appErr.NonRetryable() {
		return temporalutil.WrapAsNonRetryable(err, "%s", operation)
	}
	return fmt.Errorf("%s: %w", operation, err)
}

type (
	// UploadTextArgs contains the text and destination path for an object upload.
	UploadTextArgs struct {
		Text string `json:"text"`
		Path string `json:"path"`
	}
	// UploadTextResult contains the object key written by upload_text.
	UploadTextResult struct {
		FilePath string `json:"file_path"`
	}
)

func (sa *objectStoreActivities) uploadText(ctx context.Context, args UploadTextArgs) (*UploadTextResult, error) {
	l := activity.GetLogger(ctx)

	bucketName, filePath, err := parsePath(args.Path, sa.bucketName)
	if err != nil {
		return nil, temporal.NewNonRetryableApplicationError(
			"failed to parse path",
			"InvalidPath",
			err,
		)
	}
	if filePath == "" {
		return nil, temporal.NewNonRetryableApplicationError(
			"file path is empty",
			"InvalidFilePath",
			nil,
		)
	}

	l = log.With(l, "BucketName", bucketName, "FilePath", filePath)

	l.Info("uploading text")
	err = sa.objectStoreProvider.Upload(ctx, bucketName, filePath, io.NopCloser(strings.NewReader(args.Text)))
	if err != nil {
		return nil, fmt.Errorf("uploading text: %w", err)
	}

	return &UploadTextResult{FilePath: filePath}, nil
}

type (
	CreateReadOnlyPresignedRequestArgs struct {
		Path     string
		Duration time.Duration
	}
	CreateReadOnlyPresignedRequestResult struct {
		Request *PresignedRequest
	}
)

func (sa *objectStoreActivities) createReadOnlyPresignedRequest(ctx context.Context, args CreateReadOnlyPresignedRequestArgs) (*CreateReadOnlyPresignedRequestResult, error) {
	l := activity.GetLogger(ctx)

	bucketName, path, err := parsePath(args.Path, sa.bucketName)
	if err != nil {
		return nil, temporal.NewNonRetryableApplicationError(
			"failed to parse prefix",
			"InvalidPrefix",
			err,
		)
	}

	if args.Duration == 0 {
		return nil, temporal.NewNonRetryableApplicationError(
			"duration is required",
			"InvalidDuration",
			nil,
		)
	}

	l = log.With(l, "BucketName", bucketName, "Path", path, "Duration", args.Duration)

	l.Info("creating read-only presigned URL")
	request, err := sa.objectStoreProvider.CreateReadOnlyPresignedURL(ctx, bucketName, path, args.Duration, slog.New(scriptrt.NewWorkflowSlogHandler(l)))
	if err != nil {
		return nil, fmt.Errorf("creating read-only presigned URL: %w", err)
	}

	return &CreateReadOnlyPresignedRequestResult{Request: request}, nil
}

type (
	CreateWritePresignedPostArgs struct {
		Path     string
		Duration time.Duration
	}
	CreateWritePresignedPostResult struct {
		Post *PresignedPost
	}
)

func (sa *objectStoreActivities) createWritePresignedPost(ctx context.Context, args CreateWritePresignedPostArgs) (*CreateWritePresignedPostResult, error) {
	l := activity.GetLogger(ctx)

	bucketName, path, err := parsePath(args.Path, sa.bucketName)
	if err != nil {
		return nil, temporal.NewNonRetryableApplicationError(
			"failed to parse prefix",
			"InvalidPrefix",
			err,
		)
	}

	if args.Duration == 0 {
		return nil, temporal.NewNonRetryableApplicationError(
			"duration is required",
			"InvalidDuration",
			nil,
		)
	}

	l = log.With(l, "Duration", args.Duration)

	l.Info("creating write presigned post")
	post, err := sa.objectStoreProvider.CreateWritePresignedPost(ctx, bucketName, path, args.Duration, slog.New(scriptrt.NewWorkflowSlogHandler(l)))
	if err != nil {
		return nil, fmt.Errorf("creating write presigned post: %w", err)
	}

	return &CreateWritePresignedPostResult{Post: post}, nil
}

type (
	CreateImmutableWritePresignedRequestArgs struct {
		Path     string
		Duration time.Duration
	}
	CreateImmutableWritePresignedRequestResult struct {
		Request *PresignedRequest
	}
)

func (sa *objectStoreActivities) createImmutableWritePresignedRequest(ctx context.Context, args CreateImmutableWritePresignedRequestArgs) (*CreateImmutableWritePresignedRequestResult, error) {
	bucketName, objectKey, err := parsePath(args.Path, sa.bucketName)
	if err != nil {
		return nil, temporal.NewNonRetryableApplicationError("failed to parse object path", "InvalidObjectPath", err)
	}
	if strings.TrimSpace(objectKey) == "" {
		return nil, temporal.NewNonRetryableApplicationError("object path is required", "InvalidObjectPath", nil)
	}
	if args.Duration <= 0 || args.Duration > MaxPresignedDuration {
		return nil, temporal.NewNonRetryableApplicationError("invalid presigned request duration", "InvalidDuration", nil)
	}

	provider, ok := sa.objectStoreProvider.(immutableObjectStoreProvider)
	if !ok {
		return nil, temporal.NewNonRetryableApplicationError("object store backend does not support immutable writes", "UnsupportedBackend", nil)
	}
	request, err := provider.CreateImmutableWritePresignedURL(ctx, bucketName, objectKey, args.Duration, slog.New(scriptrt.NewWorkflowSlogHandler(activity.GetLogger(ctx))))
	if err != nil {
		return nil, fmt.Errorf("creating immutable write request: %w", err)
	}
	return &CreateImmutableWritePresignedRequestResult{Request: request}, nil
}

type (
	VerifyObjectArgs struct {
		Path           string
		ExpectedSHA256 string
		ExpectedSize   int64
	}
	VerifyObjectResult struct {
		Object *VerifiedObject
	}
)

func (sa *objectStoreActivities) verifyObject(ctx context.Context, args VerifyObjectArgs) (*VerifyObjectResult, error) {
	bucketName, objectKey, err := parsePath(args.Path, sa.bucketName)
	if err != nil {
		return nil, temporal.NewNonRetryableApplicationError("failed to parse object path", "InvalidObjectPath", err)
	}
	provider, ok := sa.objectStoreProvider.(immutableObjectStoreProvider)
	if !ok {
		return nil, temporal.NewNonRetryableApplicationError("object store backend does not support immutable object verification", "UnsupportedBackend", nil)
	}
	object, err := provider.VerifyObject(ctx, bucketName, objectKey, args.ExpectedSHA256, args.ExpectedSize)
	if err != nil {
		return nil, fmt.Errorf("verifying immutable object: %w", err)
	}
	return &VerifyObjectResult{Object: object}, nil
}

func parsePath(path, defaultBucketName string) (string, string, error) {
	if strings.HasPrefix(path, s3Prefix) {
		path2 := strings.Split(path, s3Prefix)[1]
		parts := strings.Split(path2, "/")
		if len(parts) > 1 {
			return parts[0], strings.Join(parts[1:], "/"), nil
		}
		return "", "", fmt.Errorf("invalid path: %q", path)
	}
	return defaultBucketName, path, nil
}
