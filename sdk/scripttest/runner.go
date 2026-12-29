// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scripttest

import (
	"context"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

const cleanupGrace = 10 * time.Second

// Options describes one invocation. Executable must be the same installed
// maestroctl binary, so every case gets an independent copy of process globals.
type Options struct {
	Root               string
	Paths              []string
	Filter             string
	Timeout            time.Duration
	Jobs               int
	JUnit              string
	Executable         string
	PostgreSQLBinaries string
}

type Result struct {
	Case     Case
	Duration time.Duration
	Error    string
	Log      string
}

type caseOutcome struct {
	Error string `json:"error"`
}

// Run streams progress for selected cases and keeps JUnit results in discovery order.
func Run(ctx context.Context, opts Options, output io.Writer) (resultErr error) {
	if opts.Jobs <= 0 {
		return errors.New("jobs must be positive")
	}
	root, err := repositoryRoot(opts.Root)
	if err != nil {
		return err
	}
	opts.Root = root
	cases, err := Discover(root, opts.Paths, opts.Filter, opts.Timeout)
	if err != nil {
		reportErr := writeJUnit(opts.JUnit, []Result{{Case: Case{File: "discovery", Name: "selection"}, Error: err.Error()}})
		return errors.Join(err, reportErr)
	}
	start := time.Now()
	var files []string
	for _, test := range cases {
		if len(files) == 0 || files[len(files)-1] != test.File {
			files = append(files, test.File)
		}
	}
	fmt.Fprintf(output, "Discovered tests: %d; files: %d\n", len(cases), len(files))
	for _, file := range files {
		fmt.Fprintf(output, "FILE %s\n", file)
	}
	var template string
	if opts.PostgreSQLBinaries != "" && len(cases) > 0 {
		// Cases copy one migrated database instead of migrating their own.
		if template, err = os.MkdirTemp("", "maestro-script-test-template-"); err != nil {
			return err
		}
		defer func() {
			// The PostgreSQL of a case killed while migrating the template can outlive it.
			if stopErr := stopOwnedPostgres(template, opts.PostgreSQLBinaries); stopErr != nil {
				resultErr = errors.Join(resultErr, stopErr, fmt.Errorf("preserved template directory %s", template))
				return
			}
			resultErr = errors.Join(resultErr, os.RemoveAll(template))
		}()
	}
	results := make([]Result, len(cases))
	queue := make(chan int)
	var workers sync.WaitGroup
	var outputMu sync.Mutex
	for range min(opts.Jobs, len(cases)) {
		workers.Go(func() {
			for index := range queue {
				results[index] = runCaseProcess(ctx, opts, template, cases[index])
				outputMu.Lock()
				writeResult(output, results[index])
				outputMu.Unlock()
			}
		})
	}
	for index := range cases {
		queue <- index
	}
	close(queue)
	workers.Wait()
	var failures int
	for _, result := range results {
		if result.Error != "" {
			failures++
		}
	}
	fmt.Fprintf(output, "Tests: %d passed, %d failed (%s)\n", len(cases)-failures, failures, time.Since(start).Round(time.Millisecond))
	reportErr := writeJUnit(opts.JUnit, results)
	if failures > 0 {
		return errors.Join(fmt.Errorf("%d of %d script tests failed", failures, len(cases)), reportErr)
	}
	return reportErr
}

func writeResult(output io.Writer, result Result) {
	if result.Error == "" {
		fmt.Fprintf(output, "PASS %s (%s)\n", result.Case.ID(), result.Duration.Round(time.Millisecond))
		return
	}
	fmt.Fprintf(output, "FAIL %s (%s): %s\n", result.Case.ID(), result.Duration.Round(time.Millisecond), result.Error)
	if result.Log != "" {
		fmt.Fprintln(output, result.Log)
	}
}

func runCaseProcess(ctx context.Context, opts Options, template string, test Case) (result Result) {
	result.Case = test
	start := time.Now()
	defer func() { result.Duration = time.Since(start) }()
	if err := ctx.Err(); err != nil {
		result.Error = err.Error()
		return
	}
	dir, err := os.MkdirTemp("", "maestro-script-test-")
	if err != nil {
		result.Error = err.Error()
		return
	}
	defer func() {
		// PostgreSQL runs outside the worker's process group and can outlive it for a
		// moment. Stop databases in this case's own directory before removing it.
		if stopErr := stopOwnedPostgres(dir, opts.PostgreSQLBinaries); stopErr != nil {
			result.Error = errors.Join(errorText(result.Error), stopErr).Error()
			result.Log += "\nPreserved case directory: " + dir
			return
		}
		if removeErr := os.RemoveAll(dir); removeErr != nil {
			result.Error = errors.Join(errorText(result.Error), removeErr).Error()
		}
	}()
	logFile, err := os.Create(filepath.Join(dir, "worker.log"))
	if err != nil {
		result.Error = err.Error()
		return
	}
	defer func() {
		if closeErr := logFile.Close(); closeErr != nil {
			result.Error = errors.Join(errorText(result.Error), closeErr).Error()
		}
		file, openErr := os.Open(filepath.Join(dir, "worker.log"))
		if openErr == nil {
			defer file.Close()
			contents, readErr := io.ReadAll(io.LimitReader(file, 1024*1024))
			result.Log = string(contents)
			if readErr != nil {
				result.Error = errors.Join(errorText(result.Error), readErr).Error()
			}
		}
	}()
	child := exec.Command(opts.Executable, "__script-test-case", opts.Root, test.File, test.Name, test.Timeout.String(), dir, opts.PostgreSQLBinaries, template, "2")
	child.Dir = opts.Root
	// Native libraries also use os.TempDir, independently of testenv's paths.
	child.Env = append(os.Environ(), "TMPDIR="+dir)
	child.Stdout, child.Stderr = logFile, logFile
	child.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if startErr := child.Start(); startErr != nil {
		result.Error = startErr.Error()
		return
	}
	done := make(chan error, 1)
	go func() { done <- child.Wait() }()
	deadline, cancel := context.WithTimeout(ctx, test.Timeout)
	defer cancel()
	select {
	case err = <-done:
	case <-deadline.Done():
		_ = syscall.Kill(-child.Process.Pid, syscall.SIGTERM)
		timer := time.NewTimer(cleanupGrace)
		select {
		case <-done:
		case <-timer.C:
			_ = syscall.Kill(-child.Process.Pid, syscall.SIGKILL)
			<-done
		}
		timer.Stop()
		result.Error = deadline.Err().Error()
		return
	}
	// Exit status and the structured result must both say success. A worker
	// crash cannot accidentally pass merely because it left a partial file.
	data, readErr := os.ReadFile(filepath.Join(dir, "result.json"))
	var outcome caseOutcome
	if readErr == nil {
		readErr = json.Unmarshal(data, &outcome)
	}
	result.Error = outcome.Error
	if err != nil || readErr != nil {
		result.Error = errors.Join(errorText(result.Error), err, readErr).Error()
	}
	return
}

func stopOwnedPostgres(dir, binaries string) error {
	paths, err := filepath.Glob(filepath.Join(dir, "maestro-postgres-*", "data", "postmaster.pid"))
	if err != nil {
		return err
	}
	for _, pidFile := range paths {
		ctx, cancel := context.WithTimeout(context.Background(), cleanupGrace)
		command := exec.CommandContext(ctx, filepath.Join(binaries, "bin", "pg_ctl"),
			"-D", filepath.Dir(pidFile), "-m", "immediate", "-w", "stop")
		command.Env = append(os.Environ(), "TMPDIR="+dir)
		output, err := command.CombinedOutput()
		cancel()
		// pg_ctl also fails if the server has just stopped by itself.
		if _, statErr := os.Stat(pidFile); err != nil && !errors.Is(statErr, os.ErrNotExist) {
			return fmt.Errorf("stop owned PostgreSQL: %w: %s", err, output)
		}
	}
	return nil
}

func errorText(message string) error {
	if message == "" {
		return nil
	}
	return errors.New(message)
}

func writeJUnit(filename string, results []Result) error {
	if filename == "" {
		return nil
	}
	type failure struct {
		Message string `xml:"message,attr"`
		Text    string `xml:",chardata"`
	}
	type testCase struct {
		Name    string   `xml:"name,attr"`
		Class   string   `xml:"classname,attr"`
		Time    string   `xml:"time,attr"`
		Failure *failure `xml:"failure,omitempty"`
		Log     string   `xml:"system-out,omitempty"`
	}
	report := struct {
		XMLName  xml.Name   `xml:"testsuite"`
		Name     string     `xml:"name,attr"`
		Tests    int        `xml:"tests,attr"`
		Failures int        `xml:"failures,attr"`
		Cases    []testCase `xml:"testcase"`
	}{Name: "maestroctl scripts test", Tests: len(results)}
	for _, result := range results {
		entry := testCase{
			Name: result.Case.Name, Class: result.Case.File,
			Time: strconv.FormatFloat(result.Duration.Seconds(), 'f', 6, 64),
		}
		// Passing cases' logs would push the report past CI's size limit.
		if result.Error != "" {
			report.Failures++
			entry.Failure = &failure{Message: strings.SplitN(result.Error, "\n", 2)[0], Text: result.Error}
			entry.Log = result.Log
		}
		report.Cases = append(report.Cases, entry)
	}
	data, err := xml.MarshalIndent(report, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(filename, append([]byte(xml.Header), data...), 0o600)
}
