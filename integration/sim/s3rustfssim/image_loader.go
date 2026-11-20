// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package s3rustfssim

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"os"
	"strings"
	"sync"

	"github.com/bazelbuild/rules_go/go/runfiles"
	"github.com/moby/moby/client"
)

// These variables will be set by x_defs during build
var (
	rustfsOciDigest  string
	rustfsOciTarball string
)

// imageLoadMutex serializes Docker image loading operations to prevent concurrent load conflicts
var imageLoadMutex sync.Mutex

// getDefaultImageDigest returns the digest of the OCI image
func getDefaultImageDigest() (string, error) {
	if rustfsOciDigest == "" {
		return "", fmt.Errorf("no embedded OCI digest available")
	}

	digestPath, err := runfiles.Rlocation(rustfsOciDigest)
	if err != nil {
		return "", fmt.Errorf("failed to resolve digest path: %v", err)
	}

	digestContent, err := os.ReadFile(digestPath)
	if err != nil {
		return "", fmt.Errorf("failed to read digest file: %v", err)
	}

	return strings.TrimSpace(string(digestContent)), nil
}

// loadOCIImage loads the embedded OCI tarball into Docker
func loadOCIImage(ctx context.Context, dockerClient *client.Client) (string, error) {
	if rustfsOciTarball == "" {
		return "", fmt.Errorf("no embedded OCI tarball available")
	}

	tarballPath, err := runfiles.Rlocation(rustfsOciTarball)
	if err != nil {
		return "", fmt.Errorf("failed to resolve tarball path: %v", err)
	}

	tarFile, err := os.Open(tarballPath)
	if err != nil {
		return "", fmt.Errorf("failed to open tarball: %v", err)
	}
	defer tarFile.Close()

	log.Printf("[loadOCIImage] calling ImageLoad for tarball: %s", tarballPath)
	loadResp, err := dockerClient.ImageLoad(ctx, tarFile)
	if err != nil {
		return "", fmt.Errorf("failed to load image: %v", err)
	}
	defer loadResp.Close()

	respBody, err := io.ReadAll(loadResp)
	if err != nil {
		return "", fmt.Errorf("failed to read load response: %v", err)
	}

	log.Printf("[loadOCIImage] ImageLoad response (%d bytes): %q", len(respBody), string(respBody))

	// Docker returns JSON lines with load progress
	// Look for lines containing "stream" with "Loaded image:" prefix
	loadedImage := ""
	for _, line := range strings.Split(string(respBody), "\n") {
		if line == "" {
			continue
		}

		var resp struct {
			Stream string `json:"stream"`
		}
		if err := json.Unmarshal([]byte(line), &resp); err != nil {
			continue
		}

		if strings.HasPrefix(resp.Stream, "Loaded image:") {
			loadedImage = strings.TrimSpace(strings.TrimPrefix(resp.Stream, "Loaded image:"))
			break
		}
		if strings.HasPrefix(resp.Stream, "Loaded image ID:") {
			loadedImage = strings.TrimSpace(strings.TrimPrefix(resp.Stream, "Loaded image ID:"))
			break
		}
	}

	if loadedImage == "" {
		log.Printf("[loadOCIImage] no 'Loaded image:' in response, falling back to digest lookup")
		digest, err := getDefaultImageDigest()
		if err != nil {
			return "", fmt.Errorf("failed to determine loaded image name and couldn't get digest: %v", err)
		}
		log.Printf("[loadOCIImage] looking for digest: %s", digest)

		imageList, err := dockerClient.ImageList(ctx, client.ImageListOptions{})
		if err != nil {
			return "", fmt.Errorf("failed to list images: %v", err)
		}
		images := imageList.Items
		log.Printf("[loadOCIImage] ImageList returned %d images", len(images))

		for _, img := range images {
			for _, repoDigest := range img.RepoDigests {
				if strings.Contains(repoDigest, digest) {
					log.Printf("[loadOCIImage] found matching digest, RepoTags=%v", img.RepoTags)
					if len(img.RepoTags) > 0 {
						loadedImage = img.RepoTags[0]
						break
					}
				}
			}
			if loadedImage != "" {
				break
			}
			if strings.HasPrefix(digest, "sha256:") && img.ID == digest {
				if len(img.RepoTags) > 0 {
					loadedImage = img.RepoTags[0]
					break
				}
				loadedImage = digest
				break
			}
		}

		if loadedImage == "" {
			return "", fmt.Errorf("failed to determine loaded image name (digest=%s, checked %d images)", digest, len(images))
		}
	}

	return loadedImage, nil
}

// ensureImage ensures the image is available, either by using existing or loading embedded
func ensureImage(ctx context.Context, dockerClient *client.Client) (string, error) {
	// Serialize image loading to prevent concurrent load conflicts in parallel tests
	imageLoadMutex.Lock()
	defer imageLoadMutex.Unlock()

	digest, err := getDefaultImageDigest()
	if err != nil {
		log.Printf("Loading embedded OCI image...")
		loadedImage, loadErr := loadOCIImage(ctx, dockerClient)
		if loadErr != nil {
			return "", fmt.Errorf("failed to load embedded image: %v", loadErr)
		}
		log.Printf("Successfully loaded image: %s", loadedImage)
		return loadedImage, nil
	}

	imageList, err := dockerClient.ImageList(ctx, client.ImageListOptions{})
	if err != nil {
		return "", fmt.Errorf("failed to list images: %v", err)
	}
	images := imageList.Items

	for _, img := range images {
		for _, repoDigest := range img.RepoDigests {
			if strings.Contains(repoDigest, digest) {
				if len(img.RepoTags) > 0 {
					log.Printf("Using existing image with matching digest: %s", img.RepoTags[0])
					return img.RepoTags[0], nil
				}
			}
		}

		if strings.HasPrefix(digest, "sha256:") && img.ID == digest {
			if len(img.RepoTags) > 0 {
				log.Printf("Using existing image with matching digest: %s", img.RepoTags[0])
				return img.RepoTags[0], nil
			}
		}
	}

	log.Printf("Loading OCI image...")
	loadedImage, err := loadOCIImage(ctx, dockerClient)
	if err != nil {
		return "", fmt.Errorf("failed to load image: %v", err)
	}

	log.Printf("Successfully loaded image: %s", loadedImage)
	return loadedImage, nil
}
