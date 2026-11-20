// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package s3rustfssim

import (
	"fmt"
	"net/http"
	"strconv"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	smithy_logging "github.com/aws/smithy-go/logging"
	"github.com/moby/moby/api/types/network"
	"github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

type S3RustFSSimulator struct {
	moduleName    string
	defaultBucket string
	endpoint      string
	accessKeyId   string
	secretKey     string
	networkName   string
}

func NewS3RustFSSimulator(t *testing.T, moduleName, defaultBucket string, bucketList []string) (*S3RustFSSimulator, error) {
	if moduleName == "" {
		return nil, fmt.Errorf("module name must be specified")
	}
	if defaultBucket == "" {
		return nil, fmt.Errorf("default bucket must be specified")
	}

	s := S3RustFSSimulator{
		moduleName:    moduleName,
		networkName:   fmt.Sprintf("s3-rustfs-network-%s", moduleName),
		defaultBucket: defaultBucket,
		accessKeyId:   "test-access-key",
		secretKey:     "test-secret-key",
	}

	// setting up rustfs server
	address, err := setupS3RustFS(t, moduleName, s.accessKeyId, s.secretKey)
	if err != nil {
		return nil, fmt.Errorf("couldn't setup s3 rustfs: %v", err)
	}
	s.endpoint = address

	// creating s3 client to provision buckets
	opts := s3.Options{
		BaseEndpoint:  aws.String(address),
		ClientLogMode: aws.LogRequestWithBody,
		Credentials:   credentials.NewStaticCredentialsProvider(s.accessKeyId, s.secretKey, ""),
		Logger:        &s3Logger{t: t},
		Region:        "us-east-1",
		UsePathStyle:  true,
	}
	s3Client := s3.New(opts, func(o *s3.Options) {})

	// creating all buckets
	bucketList = append(bucketList, defaultBucket)
	for _, bucket := range bucketList {
		err = createBucket(t, s3Client, bucket)
		if err != nil {
			return nil, fmt.Errorf("couldn't create bucket: %v", err)
		}
	}

	return &s, nil
}

type s3Logger struct {
	t *testing.T
}

func (s *s3Logger) Logf(classification smithy_logging.Classification, format string, v ...interface{}) {
	s.t.Logf(format, v...)
}

func (s *S3RustFSSimulator) ServeHTTP(w http.ResponseWriter, r *http.Request) {}

func (s *S3RustFSSimulator) AdditionalModuleConfig(handlerAddress string) (string, string) {
	return s.moduleName, fmt.Sprintf(`
base_endpoint = "%s"
bucket_name = "%s"
access_key_id = "%s"
secret_access_key = "%s"
`, s.endpoint, s.defaultBucket, s.accessKeyId, s.secretKey)
}

func setupS3RustFS(t *testing.T, objectStoreName string, accessKeyId, secretKey string) (string, error) {
	if objectStoreName == "" {
		return "", fmt.Errorf("object store name must be specified")
	}
	if accessKeyId == "" {
		return "", fmt.Errorf("access key id must be specified")
	}
	if secretKey == "" {
		return "", fmt.Errorf("secret key must be specified")
	}

	ctx := t.Context()

	dockerClient, err := client.New(client.FromEnv)
	if err != nil {
		return "", fmt.Errorf("couldn't create docker client: %w", err)
	}

	rustfsImage, err := ensureImage(ctx, dockerClient)
	if err != nil {
		return "", fmt.Errorf("couldn't get default rustfs image digest: %w", err)
	}

	// port 9000 is where the rustfs server listens to by default
	port, err := network.ParsePort("9000/tcp")
	if err != nil {
		return "", fmt.Errorf("couldn't setup port for rustfs: %w", err)
	}

	container, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			// Unique name so consecutive runs (e.g. -runs_per_test 10) don't fail: the previous run's container may still exist when the next starts.
			Name:         objectStoreName + "-" + strconv.FormatInt(time.Now().UnixNano(), 10),
			Image:        rustfsImage,
			ExposedPorts: []string{port.String()},
			WaitingFor:   wait.ForHTTP("/health").WithPort(port.String()),
			Env: map[string]string{
				"RUSTFS_ACCESS_KEY": accessKeyId,
				"RUSTFS_SECRET_KEY": secretKey,
			},
			Cmd: []string{"/data"},
		},
		Started: true,
	})
	if err != nil {
		return "", fmt.Errorf("couldn't start rustfs container: %w", err)
	}
	t.Cleanup(func() {
		container.Terminate(ctx)
	})

	host, err := container.Host(ctx)
	if err != nil {
		return "", fmt.Errorf("couldn't get rustfs container host: %w", err)
	}

	mappedPort, err := container.MappedPort(ctx, port.String())
	if err != nil {
		return "", fmt.Errorf("couldn't get mapped rustfs port: %w", err)
	}

	address := fmt.Sprintf("http://%s:%d", host, mappedPort.Num())
	t.Logf("S3RustFS %s address: %s", objectStoreName, address)

	return address, nil
}

func createBucket(t *testing.T, s3Client *s3.Client, bucketName string) error {
	ctx := t.Context()

	t.Logf("Creating bucket %s via s3 client...", bucketName)
	_, err := s3Client.CreateBucket(ctx, &s3.CreateBucketInput{
		Bucket: aws.String(bucketName),
	})
	if err != nil {
		return fmt.Errorf("couldn't create bucket: %w", err)
	}

	t.Logf("Bucket %s created via s3 client", bucketName)

	return nil
}
