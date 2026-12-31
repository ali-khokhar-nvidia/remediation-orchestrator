// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package archive

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"testing/iotest"
	"testing/synctest"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

// MockFileSource implements scriptrt.FileSource for testing
type MockFileSource struct {
	Content string
	// Add a flag to simulate errors
	ShouldFail bool
	ReadError  error
}

func (m *MockFileSource) OpenFile(ctx context.Context, name, internalID string) (io.ReadCloser, error) {
	if m.ShouldFail {
		return nil, errors.New("simulated file error")
	}
	reader := io.Reader(strings.NewReader(m.Content))
	if m.ReadError != nil {
		reader = io.MultiReader(reader, iotest.ErrReader(m.ReadError))
	}
	return io.NopCloser(reader), nil
}

func TestArchiveListingPropagatesSourceErrors(t *testing.T) {
	for _, test := range []struct {
		name     string
		source   *MockFileSource
		size     int64
		addValid bool
	}{
		{name: "missing source", source: &MockFileSource{ShouldFail: true}},
		{name: "missing source after valid file", source: &MockFileSource{ShouldFail: true}, addValid: true},
		{name: "known size missing source", source: &MockFileSource{ShouldFail: true}, size: 12},
		{name: "read error", source: &MockFileSource{Content: "partial", ReadError: errors.New("simulated file error")}, size: 12},
	} {
		t.Run(test.name, func(t *testing.T) {
			registry := scriptrt.NewFileSourceRegistry()
			registry.Register(ArchiveCreatorSourceName, &ArchiveCreatorSource{})
			registry.Register("failing", test.source)
			registry.Register("valid", &MockFileSource{Content: "valid"})
			ctx := scriptrt.WithFileSourceRegistry(t.Context(), registry)
			files := map[string]*scriptrt.File{
				"qa/missing.txt": scriptrt.NewFileWithSize("missing.txt", "failing", "", test.size),
			}
			if test.addValid {
				files["a.txt"] = scriptrt.NewFileWithSize("a.txt", "valid", "", 5)
			}
			_, archiveFile, err := createArchive("test.tar.gz", files)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := listFilesInArchive(ctx, archiveFile); err == nil || !strings.Contains(err.Error(), "qa/missing.txt") || !strings.Contains(err.Error(), "simulated file error") {
				t.Fatalf("listing error = %v, want source error with archive path", err)
			}
		})
	}
}

func TestArchiveListingPropagatesTrailingStreamError(t *testing.T) {
	var archive strings.Builder
	if err := (&ArchiveCreatorSource{}).createArchiveStream(t.Context(), ArchiveCreatorID{}, &archive); err != nil {
		t.Fatal(err)
	}
	wantErr := errors.New("archive stream failed")
	registry := scriptrt.NewFileSourceRegistry()
	registry.Register("trailing-error", &MockFileSource{Content: archive.String(), ReadError: wantErr})
	ctx := scriptrt.WithFileSourceRegistry(t.Context(), registry)
	file := scriptrt.NewFile("test.tar.gz", "trailing-error", "")
	if _, err := listFilesInArchive(ctx, file); !errors.Is(err, wantErr) {
		t.Fatalf("listing error = %v, want %v", err, wantErr)
	}
}

func init() {
	// Register our mock file source for testing
	scriptrt.RegisterFileSource("mock_source", &MockFileSource{Content: "test content"})
	// Register a failing mock source for testing error conditions
	scriptrt.RegisterFileSource("failing_source", &MockFileSource{Content: "", ShouldFail: true})

	// Register our archive creator and extractor for testing
	scriptrt.RegisterFileSource(ArchiveCreatorSourceName, &ArchiveCreatorSource{})
	scriptrt.RegisterFileSource(ArchiveExtractorSourceName, &ArchiveExtractorSource{})
}

// Other init function that registers additional sources
func init() {
	// Register sources with extreme sleep durations
	scriptrt.RegisterFileSource("sleeping_500ms", &SleepingFileSource{
		Content:       "very slow content",
		SleepDuration: 500 * time.Millisecond,
	})
}

// Helper function to create a new archive creator with files
func createArchive(name string, files map[string]*scriptrt.File) (*archiveCreator, *scriptrt.File, error) {
	ac := &archiveCreator{
		files: make(map[string]*scriptrt.File),
		name:  name,
	}

	// Add files to the archive
	for path, file := range files {
		ac.files[path] = file
	}

	// Create a file reference to the archive
	archiveFile, err := ac.toFile(time.Time{})
	if err != nil {
		return ac, nil, err
	}

	return ac, archiveFile, nil
}

// Helper functions that directly call the activity functions without going through Starlark

// Helper to list files in an archive (calls listFilesInTarballActivity directly)
func listFilesInArchive(ctx context.Context, archiveFile *scriptrt.File) ([]string, error) {
	result, err := listFilesInTarballActivity(ctx, *archiveFile)
	if err != nil {
		return nil, err
	}
	return result.Files, nil
}

// Helper to extract a file from an archive (calls extractFileActivity directly)
func extractFileFromArchive(ctx context.Context, archiveFile *scriptrt.File, pathInArchive string) (*scriptrt.File, error) {
	extractInfo := extractFileInput{
		ArchiveFile:   archiveFile,
		PathInArchive: pathInArchive,
	}
	return extractFileActivity(ctx, extractInfo)
}

// Helper to extract files by pattern from an archive
func extractFilesByPattern(ctx context.Context, archiveFile *scriptrt.File, pattern string) ([]*scriptrt.File, error) {
	// Get the list of files first
	fileList, err := listFilesInArchive(ctx, archiveFile)
	if err != nil {
		return nil, err
	}

	var extractedFiles []*scriptrt.File

	// Extract each file that matches the pattern
	for _, filePath := range fileList {
		matched, err := filepath.Match(pattern, filePath)
		if err != nil {
			return nil, fmt.Errorf("invalid pattern %s: %w", pattern, err)
		}

		if matched {
			file, err := extractFileFromArchive(ctx, archiveFile, filePath)
			if err != nil {
				return nil, err
			}
			extractedFiles = append(extractedFiles, file)
		}
	}

	return extractedFiles, nil
}

// Helper function to verify file content
func verifyFileContent(t *testing.T, ctx context.Context, file *scriptrt.File, expectedSize int64, expectedContent string) {
	t.Helper()

	// Check size
	if file.Size != expectedSize {
		t.Errorf("Expected file size %d, got %d", expectedSize, file.Size)
	}

	// Read content
	rc, err := file.Open(ctx)
	if err != nil {
		t.Fatalf("Failed to open file: %v", err)
	}
	defer rc.Close()

	content, err := io.ReadAll(rc)
	if err != nil {
		t.Fatalf("Failed to read file content: %v", err)
	}

	if string(content) != expectedContent {
		t.Errorf("Expected content '%s', got '%s'", expectedContent, string(content))
	}
}

func TestArchiveCreationAndExtraction(t *testing.T) {
	// Define test cases for archive creation and extraction
	tests := []struct {
		name            string
		files           map[string]*scriptrt.File // path in archive -> file
		archiveName     string
		extractPath     string // specific file to extract
		extractPattern  string // pattern for extracting multiple files
		expectSize      int64  // expected size of extracted file
		expectedContent string // expected content of extracted file
		expectedFiles   int    // expected number of files in the archive
		expectedMatches int    // expected number of files matching the pattern
	}{
		{
			name: "simple_flat_files",
			files: map[string]*scriptrt.File{
				"file1.txt": scriptrt.NewFileWithSize("file1.txt", "mock_source", "id1", 12),
				"file2.txt": scriptrt.NewFileWithSize("file2.txt", "mock_source", "id2", 12),
			},
			archiveName:     "flat.tar.gz",
			extractPath:     "file1.txt",
			extractPattern:  "*.txt",
			expectSize:      12,
			expectedContent: "test content",
			expectedFiles:   2,
			expectedMatches: 2, // Both flat files should match *.txt
		},
		{
			name: "nested_directories",
			files: map[string]*scriptrt.File{
				"file1.txt":     scriptrt.NewFileWithSize("file1.txt", "mock_source", "id1", 12),
				"dir/file2.txt": scriptrt.NewFileWithSize("file2.txt", "mock_source", "id2", 12),
			},
			archiveName:     "nested.tar.gz",
			extractPath:     "dir/file2.txt",
			extractPattern:  "*/*.txt", // This should match files in directories one level deep
			expectSize:      12,
			expectedContent: "test content",
			expectedFiles:   2,
			expectedMatches: 1, // Only dir/file2.txt should match */*.txt
		},
		{
			name: "deeply_nested_files",
			files: map[string]*scriptrt.File{
				"root.txt":                  scriptrt.NewFileWithSize("root.txt", "mock_source", "id1", 12),
				"dir1/file1.txt":            scriptrt.NewFileWithSize("file1.txt", "mock_source", "id2", 12),
				"dir1/dir2/file2.txt":       scriptrt.NewFileWithSize("file2.txt", "mock_source", "id3", 12),
				"dir1/dir2/dir3/file3.json": scriptrt.NewFileWithSize("file3.json", "mock_source", "id4", 12),
			},
			archiveName:     "deep.tar.gz",
			extractPath:     "dir1/dir2/file2.txt",
			extractPattern:  "dir1/dir2/*.txt",
			expectSize:      12,
			expectedContent: "test content",
			expectedFiles:   4,
			expectedMatches: 1, // Only dir1/dir2/file2.txt should match the pattern
		},
		{
			name: "different_file_types",
			files: map[string]*scriptrt.File{
				"text.txt":  scriptrt.NewFileWithSize("text.txt", "mock_source", "id1", 12),
				"data.json": scriptrt.NewFileWithSize("data.json", "mock_source", "id2", 12),
				"code.go":   scriptrt.NewFileWithSize("code.go", "mock_source", "id3", 12),
			},
			archiveName:     "mixed.tar.gz",
			extractPath:     "data.json",
			extractPattern:  "*.json",
			expectSize:      12,
			expectedContent: "test content",
			expectedFiles:   3,
			expectedMatches: 1, // Only data.json should match *.json
		},
		{
			name: "files_without_extension",
			files: map[string]*scriptrt.File{
				"README":     scriptrt.NewFileWithSize("README", "mock_source", "id1", 12),
				"LICENSE":    scriptrt.NewFileWithSize("LICENSE", "mock_source", "id2", 12),
				"script.sh":  scriptrt.NewFileWithSize("script.sh", "mock_source", "id3", 12),
				"Dockerfile": scriptrt.NewFileWithSize("Dockerfile", "mock_source", "id4", 12),
			},
			archiveName:     "no_extension.tar.gz",
			extractPath:     "README",
			extractPattern:  "README",
			expectSize:      12,
			expectedContent: "test content",
			expectedFiles:   4,
			expectedMatches: 1, // Only README should match README
		},
		{
			name: "custom_archive_name",
			files: map[string]*scriptrt.File{
				"file.txt": scriptrt.NewFileWithSize("file.txt", "mock_source", "id", 12),
			},
			archiveName:     "custom_named.tar.gz",
			extractPath:     "file.txt",
			extractPattern:  "*.txt",
			expectSize:      12,
			expectedContent: "test content",
			expectedFiles:   1,
			expectedMatches: 1,
		},
	}

	// Run tests
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()

			// Create and populate the archive
			ac, archiveFile, err := createArchive(tt.archiveName, tt.files)
			if err != nil {
				t.Fatalf("Failed to create archive: %v", err)
			}

			// Verify the archive name was set correctly
			if ac.name != tt.archiveName {
				t.Errorf("Expected archive name to be '%s', got '%s'", tt.archiveName, ac.name)
			}

			// Test file listing using the direct activity function
			fileList, err := listFilesInArchive(ctx, archiveFile)
			if err != nil {
				t.Fatalf("Failed to list files: %v", err)
			}

			if len(fileList) != tt.expectedFiles {
				t.Errorf("Expected %d files, got %d", tt.expectedFiles, len(fileList))
				for i, file := range fileList {
					t.Logf("File %d: %s", i, file)
				}
			}

			// Test extracting a specific file using the direct activity function
			extractedFile, err := extractFileFromArchive(ctx, archiveFile, tt.extractPath)
			if err != nil {
				t.Fatalf("Failed to extract file %s: %v", tt.extractPath, err)
			}

			// Verify the extracted file's content
			verifyFileContent(t, ctx, extractedFile, tt.expectSize, tt.expectedContent)

			// Test pattern matching using the direct helper function
			matchingFiles, err := extractFilesByPattern(ctx, archiveFile, tt.extractPattern)
			if err != nil {
				t.Fatalf("Failed to extract files by pattern '%s': %v", tt.extractPattern, err)
			}

			if len(matchingFiles) != tt.expectedMatches {
				t.Errorf("Expected %d files matching pattern '%s', got %d",
					tt.expectedMatches, tt.extractPattern, len(matchingFiles))

				// Print all files in the archive for debugging
				t.Logf("All files in archive:")
				for _, f := range fileList {
					t.Logf("  %s", f)
				}

				// Print matched files
				t.Logf("Matched files:")
				for _, f := range matchingFiles {
					t.Logf("  %s", f.Name)
				}
			}
		})
	}
}

// TestEdgeCases tests error handling for the archive module
func TestErrorHandling(t *testing.T) {
	t.Run("EmptyArchive", func(t *testing.T) {
		// Create an empty archive
		ac := &archiveCreator{
			files: make(map[string]*scriptrt.File),
			name:  "empty.tar.gz",
		}

		// Finalizing an empty archive should fail
		_, err := ac.toFile(time.Time{})
		if err == nil {
			t.Error("toFile() succeeded with empty archive, expected an error")
		}
	})

	t.Run("NilFile", func(t *testing.T) {
		ac := &archiveCreator{
			files: make(map[string]*scriptrt.File),
			name:  "test.tar.gz",
		}

		// Adding a nil file should fail
		err := ac.addFile(nil, nil, "")
		if err == nil {
			t.Error("addFile(nil) succeeded, expected an error")
		}
	})

	t.Run("DefaultFilePath", func(t *testing.T) {
		ac := &archiveCreator{
			files: make(map[string]*scriptrt.File),
			name:  "test.tar.gz",
		}

		// Add file with default path (should use file's name)
		file := scriptrt.NewFile("default_name.txt", "mock_source", "id")
		err := ac.addFile(nil, file, "")
		if err != nil {
			t.Fatalf("addFile() with default path failed: %v", err)
		}

		// Check if file was added with default name
		if _, exists := ac.files["default_name.txt"]; !exists {
			t.Error("File not added with default name")
		}
	})

	t.Run("NonexistentFile", func(t *testing.T) {
		ctx := context.Background()

		// Create archive with one file
		ac, archiveFile, err := createArchive("test.tar.gz", map[string]*scriptrt.File{
			"file.txt": scriptrt.NewFile("file.txt", "mock_source", "id"),
		})
		if err != nil {
			t.Fatalf("Failed to create archive: %v", err)
		}

		// Verify archive name and content
		if ac.name != "test.tar.gz" {
			t.Errorf("Expected archive name to be 'test.tar.gz', got '%s'", ac.name)
		}

		files, err := listFilesInArchive(ctx, archiveFile)
		if err != nil {
			t.Fatalf("Failed to list files: %v", err)
		}
		if len(files) != 1 || files[0] != "file.txt" {
			t.Fatalf("Unexpected files in archive: %v", files)
		}

		// Try to extract non-existent file
		_, err = extractFileFromArchive(ctx, archiveFile, "nonexistent.txt")
		if err == nil {
			t.Error("extractFileFromArchive(nonexistent.txt) succeeded, expected an error")
		}
	})

	t.Run("FailingSource", func(t *testing.T) {
		ctx := context.Background()

		// Create a file with a failing source
		failingFile := scriptrt.NewFile("failing.txt", "failing_source", "id")

		// Create a mock tar writer
		dummyBuffer := &strings.Builder{}
		tw := tar.NewWriter(dummyBuffer)

		// Try to stream the failing file
		acs := &ArchiveCreatorSource{}
		err := acs.streamFileToTar(ctx, tw, "failing.txt", failingFile, time.Time{})

		// Should return an error
		if err == nil {
			t.Error("streamFileToTar() with failing source succeeded, expected an error")
		}
	})
}

// TestFilepathMatch tests the behavior of filepath.Match patterns used by extractFiles
func TestFilepathMatch(t *testing.T) {
	tests := []struct {
		pattern  string
		path     string
		expected bool
		comment  string
	}{
		{"*.txt", "file.txt", true, "Simple pattern matching"},
		{"*.txt", "dir/file.txt", false, "filepath.Match doesn't match across directories"},
		{"dir/*.txt", "dir/file.txt", true, "Directory-specific pattern"},
		{"dir/*.txt", "dir/subdir/file.txt", false, "Pattern doesn't match subdirectories"},
		{"*/*.txt", "dir/file.txt", true, "Single-level directory wildcard"},
		{"*/*/*.txt", "dir/subdir/file.txt", true, "Multi-level directory wildcard"},
	}

	for _, tt := range tests {
		t.Run(fmt.Sprintf("%s_%s", tt.pattern, tt.path), func(t *testing.T) {
			matched, err := filepath.Match(tt.pattern, tt.path)
			if err != nil {
				t.Fatalf("filepath.Match error: %v", err)
			}
			if matched != tt.expected {
				t.Errorf("filepath.Match(%q, %q) = %v, expected %v (%s)",
					tt.pattern, tt.path, matched, tt.expected, tt.comment)
			}
		})
	}
}

func TestArchiveBytesStableAcrossReads(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		creator := &archiveCreator{
			name: "inner.tar.gz",
			files: map[string]*scriptrt.File{
				"dir/file.txt": scriptrt.NewFile("file.txt", "mock_source", "file"),
			},
		}
		created := time.Unix(1700000000, 0)
		file, createErr := creator.toFile(created)
		if createErr != nil {
			t.Fatal(createErr)
		}
		read := func() []byte {
			t.Helper()
			rc, err := file.Open(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			defer rc.Close()
			data, err := io.ReadAll(rc)
			if err != nil {
				t.Fatal(err)
			}
			return data
		}

		first := read()
		<-time.After(time.Second)
		if !bytes.Equal(first, read()) {
			t.Error("archive bytes changed when only the clock advanced")
		}

		gz, err := gzip.NewReader(bytes.NewReader(first))
		if err != nil {
			t.Fatal(err)
		}
		defer gz.Close()
		tr := tar.NewReader(gz)
		for _, name := range []string{"dir/", "dir/file.txt"} {
			h, err := tr.Next()
			if err != nil {
				t.Fatal(err)
			}
			if h.Name != name || !h.ModTime.Equal(created) {
				t.Errorf("got %q modified %v, want %q modified %v", h.Name, h.ModTime, name, created)
			}
		}
	})
}

// TestNestedArchives tests the handling of complex nested archive structures
func TestNestedArchives(t *testing.T) {
	ctx := context.Background()

	// Create inner archive first with several files
	innerFiles := map[string]*scriptrt.File{
		"inner1.txt":             scriptrt.NewFileWithSize("inner1.txt", "mock_source", "inner1", 12),
		"inner2.txt":             scriptrt.NewFileWithSize("inner2.txt", "mock_source", "inner2", 12),
		"nested/inner3.txt":      scriptrt.NewFileWithSize("inner3.txt", "mock_source", "inner3", 12),
		"nested/deep/inner4.txt": scriptrt.NewFileWithSize("inner4.txt", "mock_source", "inner4", 12),
	}

	_, innerArchiveFile, err := createArchive("inner.tar.gz", innerFiles)
	if err != nil {
		t.Fatalf("Failed to create inner archive: %v", err)
	}

	// Create outer archive that contains the inner archive
	outerFiles := map[string]*scriptrt.File{
		"outer1.txt":             scriptrt.NewFileWithSize("outer1.txt", "mock_source", "outer1", 12),
		"outer2.txt":             scriptrt.NewFileWithSize("outer2.txt", "mock_source", "outer2", 12),
		"archives/inner.tar.gz":  innerArchiveFile,
		"nested/outer3.txt":      scriptrt.NewFileWithSize("outer3.txt", "mock_source", "outer3", 12),
		"nested/deep/outer4.txt": scriptrt.NewFileWithSize("outer4.txt", "mock_source", "outer4", 12),
	}

	_, outerArchiveFile, err := createArchive("outer.tar.gz", outerFiles)
	if err != nil {
		t.Fatalf("Failed to create outer archive: %v", err)
	}

	// Verify outer archive structure
	outerFileList, err := listFilesInArchive(ctx, outerArchiveFile)
	if err != nil {
		t.Fatalf("Failed to list files in outer archive: %v", err)
	}

	expectedOuterFiles := 5 // The outer files created above
	if len(outerFileList) != expectedOuterFiles {
		t.Errorf("Expected %d files in outer archive, got %d: %v",
			expectedOuterFiles, len(outerFileList), outerFileList)
	}

	// Extract inner archive from outer archive
	extractedInnerArchive, err := extractFileFromArchive(ctx, outerArchiveFile, "archives/inner.tar.gz")
	if err != nil {
		t.Fatalf("Failed to extract inner archive from outer archive: %v", err)
	}

	// List files in the extracted inner archive
	innerFileList, err := listFilesInArchive(ctx, extractedInnerArchive)
	if err != nil {
		t.Fatalf("Failed to list files in extracted inner archive: %v", err)
	}

	expectedInnerFiles := 4 // The inner files created above
	if len(innerFileList) != expectedInnerFiles {
		t.Errorf("Expected %d files in inner archive, got %d: %v",
			expectedInnerFiles, len(innerFileList), innerFileList)
	}

	// Extract a file from the inner archive
	extractedInnerFile, err := extractFileFromArchive(ctx, extractedInnerArchive, "inner1.txt")
	if err != nil {
		t.Fatalf("Failed to extract file from inner archive: %v", err)
	}

	// Verify content of the extracted inner file
	verifyFileContent(t, ctx, extractedInnerFile, 12, "test content")

	// Extract the deepest nested file from inner archive
	extractedDeepFile, err := extractFileFromArchive(ctx, extractedInnerArchive, "nested/deep/inner4.txt")
	if err != nil {
		t.Fatalf("Failed to extract deep nested file from inner archive: %v", err)
	}

	// Verify content of the extracted deep file
	verifyFileContent(t, ctx, extractedDeepFile, 12, "test content")
}

// TestDoubleExtraction tests extracting a file from an extracted archive repeatedly
func TestDoubleExtraction(t *testing.T) {
	ctx := context.Background()

	// First create a simple archive with a few files
	files := map[string]*scriptrt.File{
		"file1.txt": scriptrt.NewFileWithSize("file1.txt", "mock_source", "id1", 12),
		"file2.txt": scriptrt.NewFileWithSize("file2.txt", "mock_source", "id2", 12),
		"file3.txt": scriptrt.NewFileWithSize("file3.txt", "mock_source", "id3", 12),
	}

	_, archiveFile, err := createArchive("files.tar.gz", files)
	if err != nil {
		t.Fatalf("Failed to create archive: %v", err)
	}

	// Now repeatedly extract and verify each file to stress test the system
	for i := 0; i < 10; i++ {
		for filename := range files {
			t.Logf("Iteration %d: Extracting %s", i, filename)

			// Extract the file
			extractedFile, err := extractFileFromArchive(ctx, archiveFile, filename)
			if err != nil {
				t.Fatalf("Failed to extract %s (iteration %d): %v", filename, i, err)
			}

			// Verify the file content
			verifyFileContent(t, ctx, extractedFile, 12, "test content")
		}
	}
}

// TestSleepingFile creates a custom file source that simulates slow I/O
type SleepingFileSource struct {
	Content       string
	SleepDuration time.Duration
}

func (s *SleepingFileSource) OpenFile(ctx context.Context, name, internalID string) (io.ReadCloser, error) {
	// Return a reader that will sleep on reads
	return &sleepingReader{
		reader:        strings.NewReader(s.Content),
		sleepDuration: s.SleepDuration,
	}, nil
}

type sleepingReader struct {
	reader        *strings.Reader
	sleepDuration time.Duration
}

func (s *sleepingReader) Read(p []byte) (n int, err error) {
	// Sleep to simulate slow I/O
	time.Sleep(s.sleepDuration)
	return s.reader.Read(p)
}

func (s *sleepingReader) Close() error {
	return nil
}

// Register the sleeping source during init
func init() {
	// Register sources with different sleep durations
	scriptrt.RegisterFileSource("sleeping_10ms", &SleepingFileSource{
		Content:       "sleeping content",
		SleepDuration: 10 * time.Millisecond,
	})
	scriptrt.RegisterFileSource("sleeping_50ms", &SleepingFileSource{
		Content:       "sleeping content longer",
		SleepDuration: 50 * time.Millisecond,
	})
}

// TestSleepingFiles tests archives with files that have slow I/O
func TestSleepingFiles(t *testing.T) {
	ctx := context.Background()

	// Create archives with sleeping files that sleep for different durations
	sleepingFiles := map[string]*scriptrt.File{
		"quick.txt":      scriptrt.NewFileWithSize("quick.txt", "mock_source", "quick", 12),
		"sleeping10.txt": scriptrt.NewFileWithSize("sleeping10.txt", "sleeping_10ms", "sleep10", 16),
		"sleeping50.txt": scriptrt.NewFileWithSize("sleeping50.txt", "sleeping_50ms", "sleep50", 23),
	}

	_, archiveFile, err := createArchive("sleeping.tar.gz", sleepingFiles)
	if err != nil {
		t.Fatalf("Failed to create sleeping archive: %v", err)
	}

	// Verify we can list the files
	fileList, err := listFilesInArchive(ctx, archiveFile)
	if err != nil {
		t.Fatalf("Failed to list files in sleeping archive: %v", err)
	}

	if len(fileList) != 3 {
		t.Fatalf("Expected 3 files in sleeping archive, got %d: %v", len(fileList), fileList)
	}

	// Extract each file in parallel to test for race conditions
	var wg sync.WaitGroup

	for _, filename := range []string{"quick.txt", "sleeping10.txt", "sleeping50.txt"} {
		wg.Add(1)

		go func(name string) {
			defer wg.Done()

			extractedFile, err := extractFileFromArchive(ctx, archiveFile, name)
			if err != nil {
				t.Errorf("Failed to extract %s: %v", name, err)
				return
			}

			// Open and read the file
			rc, err := extractedFile.Open(ctx)
			if err != nil {
				t.Errorf("Failed to open extracted file %s: %v", name, err)
				return
			}
			defer rc.Close()

			content, err := io.ReadAll(rc)
			if err != nil {
				t.Errorf("Failed to read content from %s: %v", name, err)
				return
			}

			t.Logf("Successfully extracted and read %s: %s", name, string(content))
		}(filename)
	}

	wg.Wait()
}

// TestExtremelyLargeArchive tests handling of an archive with a large number of files
func TestExtremelyLargeArchive(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping test in short mode")
	}

	ctx := context.Background()

	// Create an archive with a large number of files (1000)
	const numFiles = 1000
	largeFiles := make(map[string]*scriptrt.File, numFiles)

	for i := 0; i < numFiles; i++ {
		filename := fmt.Sprintf("file%d.txt", i)
		largeFiles[filename] = scriptrt.NewFileWithSize(filename, "mock_source", fmt.Sprintf("id%d", i), 12)
	}

	_, largeArchiveFile, err := createArchive("large.tar.gz", largeFiles)
	if err != nil {
		t.Fatalf("Failed to create large archive: %v", err)
	}

	// Verify we can list all the files
	fileList, err := listFilesInArchive(ctx, largeArchiveFile)
	if err != nil {
		t.Fatalf("Failed to list files in large archive: %v", err)
	}

	if len(fileList) != numFiles {
		t.Errorf("Expected %d files in large archive, got %d", numFiles, len(fileList))
	}

	// Extract a random subset of files
	const extractCount = 50
	for i := 0; i < extractCount; i++ {
		fileIndex := i * (numFiles / extractCount)
		filename := fmt.Sprintf("file%d.txt", fileIndex)

		extractedFile, err := extractFileFromArchive(ctx, largeArchiveFile, filename)
		if err != nil {
			t.Fatalf("Failed to extract %s: %v", filename, err)
		}

		verifyFileContent(t, ctx, extractedFile, 12, "test content")
	}
}

// TestExtremelyDeepNesting tests archives with extremely deep directory structures
func TestExtremelyDeepNesting(t *testing.T) {
	ctx := context.Background()

	// Create an archive with files at many nesting levels
	const maxDepth = 10 // Reduced from 15 to avoid path issues
	deepFiles := make(map[string]*scriptrt.File)

	// Create files at each nesting level
	path := ""
	// Store the paths to use the same exact path for extraction
	var paths []string
	for depth := 0; depth < maxDepth; depth++ {
		if depth > 0 {
			path += "subdir/"
		}
		paths = append(paths, path)

		filename := fmt.Sprintf("%sfile_at_depth_%d.txt", path, depth)
		deepFiles[filename] = scriptrt.NewFileWithSize(
			fmt.Sprintf("file_at_depth_%d.txt", depth),
			"mock_source",
			fmt.Sprintf("deep%d", depth),
			12,
		)
	}

	_, deepArchiveFile, err := createArchive("deep.tar.gz", deepFiles)
	if err != nil {
		t.Fatalf("Failed to create deeply nested archive: %v", err)
	}

	// Verify we can list all the files
	fileList, err := listFilesInArchive(ctx, deepArchiveFile)
	if err != nil {
		t.Fatalf("Failed to list files in deeply nested archive: %v", err)
	}

	if len(fileList) != maxDepth {
		t.Errorf("Expected %d files in deeply nested archive, got %d: %v",
			maxDepth, len(fileList), fileList)
	}

	// Extract the deepest file
	deepestPath := fmt.Sprintf("%sfile_at_depth_%d.txt", paths[maxDepth-1], maxDepth-1)

	extractedDeepFile, err := extractFileFromArchive(ctx, deepArchiveFile, deepestPath)
	if err != nil {
		t.Fatalf("Failed to extract deepest file: %v", err)
	}

	verifyFileContent(t, ctx, extractedDeepFile, 12, "test content")
}

// TestRaceConditionWithArchiveExtractionDuringRead tests the scenario where an archive is being read
// by one goroutine while another goroutine is trying to extract a file from it
func TestRaceConditionWithArchiveExtractionDuringRead(t *testing.T) {
	ctx := context.Background()

	// Create a test archive with a sleeping file to ensure slow reading
	slowFiles := map[string]*scriptrt.File{
		"normal.txt":      scriptrt.NewFileWithSize("normal.txt", "mock_source", "normal", 12),
		"veryslow.txt":    scriptrt.NewFileWithSize("veryslow.txt", "sleeping_500ms", "slow500", 17),
		"nested/file.txt": scriptrt.NewFileWithSize("file.txt", "mock_source", "nested", 12),
	}

	_, slowArchiveFile, err := createArchive("slow.tar.gz", slowFiles)
	if err != nil {
		t.Fatalf("Failed to create archive with slow file: %v", err)
	}

	// Start a goroutine that repeatedly lists files in the archive (reading it)
	stopCh := make(chan struct{})
	readerErrCh := make(chan error, 10)

	go func() {
		defer close(readerErrCh)

		for {
			select {
			case <-stopCh:
				return
			default:
				// Read the archive by listing files
				_, err := listFilesInArchive(ctx, slowArchiveFile)
				if err != nil {
					readerErrCh <- fmt.Errorf("failed to list files in archive: %w", err)
					return
				}

				// Small delay to not flood the system
				time.Sleep(10 * time.Millisecond)
			}
		}
	}()

	// Start multiple goroutines that try to extract files while the archive is being read
	var extractWg sync.WaitGroup
	extractErrCh := make(chan error, 20)

	const numExtractions = 10

	for i := 0; i < numExtractions; i++ {
		extractWg.Add(1)

		go func(index int) {
			defer extractWg.Done()

			// Choose different files to extract to hit different code paths
			var fileToExtract string
			switch index % 3 {
			case 0:
				fileToExtract = "normal.txt"
			case 1:
				fileToExtract = "veryslow.txt"
			case 2:
				fileToExtract = "nested/file.txt"
			}

			t.Logf("Extraction attempt %d: extracting %s", index, fileToExtract)

			// Extract the file
			extractedFile, err := extractFileFromArchive(ctx, slowArchiveFile, fileToExtract)
			if err != nil {
				extractErrCh <- fmt.Errorf("extraction %d failed for %s: %w", index, fileToExtract, err)
				return
			}

			// Try to read from the extracted file
			rc, err := extractedFile.Open(ctx)
			if err != nil {
				extractErrCh <- fmt.Errorf("extraction %d failed to open %s: %w", index, fileToExtract, err)
				return
			}
			defer rc.Close()

			content, err := io.ReadAll(rc)
			if err != nil {
				extractErrCh <- fmt.Errorf("extraction %d failed to read %s: %w", index, fileToExtract, err)
				return
			}

			t.Logf("Extraction %d: Successfully read %s (%d bytes)", index, fileToExtract, len(content))
		}(i)
	}

	// Wait for all extractions to complete
	extractWg.Wait()

	// Stop the reader goroutine
	close(stopCh)

	// Check for errors in the reader goroutine
	close(extractErrCh)

	var readerErrors []error
	for err := range readerErrCh {
		readerErrors = append(readerErrors, err)
	}

	var extractErrors []error
	for err := range extractErrCh {
		extractErrors = append(extractErrors, err)
	}

	// Report any errors
	if len(readerErrors) > 0 {
		t.Errorf("Encountered %d errors in reader goroutine:", len(readerErrors))
		for i, err := range readerErrors {
			t.Errorf("  Reader error %d: %v", i+1, err)
		}
	}

	if len(extractErrors) > 0 {
		t.Errorf("Encountered %d errors during extraction:", len(extractErrors))
		for i, err := range extractErrors {
			t.Errorf("  Extraction error %d: %v", i+1, err)
		}
	}
}
