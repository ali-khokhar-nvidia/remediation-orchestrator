// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package app

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/peterbourgon/ff/v3/ffcli"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptbundle"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scripttest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/version"
)

// Run runs the maestroctl command line from os.Args and exits the process on
// failure. grpcFakes lists the modules script tests can point at a gRPC fake.
func Run(grpcFakes scripttest.GRPCFakes) {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var err error
	if len(os.Args) > 1 && os.Args[1] == "__script-test-case" {
		err = scripttest.Worker(ctx, os.Args[2:], os.Stderr, grpcFakes, preparePostgreSQL)
	} else {
		err = run(ctx, os.Args[1:], os.Stdout, os.Stderr)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "maestroctl: %v\n", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	command := newRootCommand(stdout, stderr)
	if err := command.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	return command.Run(ctx)
}

func newRootCommand(stdout, stderr io.Writer) *ffcli.Command {
	validateFlags := newFlagSet("maestroctl scripts validate", stderr)
	validateRoot, validatePattern := repositoryFlags(validateFlags)
	validateResults := validateFlags.String("results", "", "directory for each tenant's validation.json")
	validateCommand := &ffcli.Command{
		Name:       "validate",
		ShortUsage: "maestroctl scripts validate [-repository DIR] -deployments GLOB [-results DIR]",
		ShortHelp:  "Validate each tenant's script bundle and print its digest.",
		LongHelp: `EXAMPLES
  maestroctl scripts validate -repository .prepared-bundles -deployments 'deployments/*/deployment.yaml' -results results`,
		FlagSet: validateFlags,
		Exec: func(ctx context.Context, args []string) error {
			if len(args) > 0 {
				return errors.New("scripts validate accepts no arguments")
			}
			deployments, err := findDeployments(*validateRoot, *validatePattern)
			if err != nil {
				return err
			}
			return runTenants(stdout, stderr, scriptTenants(deployments), "validate", func(tenant tenant, output io.Writer) error {
				return validateBundle(ctx, output, *validateRoot, *validateResults, tenant)
			})
		},
	}
	client := newAPIHTTPClient()
	planCommand := newPlanCommand(stdout, stderr, client)
	deployCommand := newDeployCommand(stdout, stderr, client)

	scriptsFlags := newFlagSet("maestroctl scripts", stderr)
	scriptsCommand := &ffcli.Command{
		Name:        "scripts",
		ShortUsage:  "maestroctl scripts <discover|prepare|validate|plan|deploy|test|format>",
		ShortHelp:   "Manage Remediation Orchestrator script bundles.",
		FlagSet:     scriptsFlags,
		Subcommands: []*ffcli.Command{newDiscoverCommand(stdout, stderr), newPrepareCommand(stdout, stderr), validateCommand, planCommand, deployCommand, newTestCommand(stdout, stderr), newFormatCommand(stdout, stderr)},
		Exec: func(context.Context, []string) error {
			return errors.New("scripts requires the discover, prepare, validate, plan, deploy, test, or format subcommand")
		},
	}

	rootFlags := newFlagSet("maestroctl", stderr)
	printVersion := rootFlags.Bool("version", false, "print version information and exit")
	return &ffcli.Command{
		Name:        "maestroctl",
		ShortUsage:  "maestroctl <scripts|nexus> <command>",
		ShortHelp:   "Manage a Remediation Orchestrator deployment.",
		FlagSet:     rootFlags,
		Subcommands: []*ffcli.Command{scriptsCommand, newNexusCommand(stdout, stderr, client)},
		Exec: func(_ context.Context, args []string) error {
			if *printVersion {
				_, err := fmt.Fprintf(stdout, "maestroctl %s (revision %s, built %s)\n", version.Version, version.Revision, version.Date)
				return err
			}
			if len(args) == 0 {
				return errors.New("a command is required; expected scripts or nexus")
			}
			return fmt.Errorf("unknown command %q; expected scripts or nexus", strings.Join(args, " "))
		},
	}
}

func newFlagSet(name string, stderr io.Writer) *flag.FlagSet {
	flags := flag.NewFlagSet(name, flag.ContinueOnError)
	flags.SetOutput(stderr)
	return flags
}

const validationOutputSchemaVersion = 1

type validationOutput struct {
	Valid                 bool                `json:"valid"`
	OutputSchemaVersion   int                 `json:"output_schema_version"`
	ManifestSchemaVersion int                 `json:"manifest_schema_version"`
	ScriptCount           int                 `json:"script_count"`
	Scripts               []string            `json:"scripts"`
	BundleDigest          scriptbundle.Digest `json:"bundle_digest"`
}

func validateBundle(ctx context.Context, output io.Writer, root, results string, tenant tenant) error {
	bundle, err := scriptbundle.LoadFromManifest(ctx, root, filepath.Join(root, filepath.FromSlash(tenant.file)))
	if err != nil {
		return err
	}

	scriptNames := make([]string, len(bundle.Scripts))
	for i, script := range bundle.Scripts {
		scriptNames[i] = script.Name
	}
	if err = tenant.writeResult(results, "validation.json", validationOutput{
		Valid:                 true,
		OutputSchemaVersion:   validationOutputSchemaVersion,
		ManifestSchemaVersion: bundle.Payload.Manifest.SchemaVersion,
		ScriptCount:           len(bundle.Scripts),
		Scripts:               scriptNames,
		BundleDigest:          bundle.Digest,
	}); err != nil {
		return err
	}

	noun := "scripts"
	if len(bundle.Scripts) == 1 {
		noun = "script"
	}
	_, err = fmt.Fprintf(
		output,
		"Valid bundle: %d %s, %s\n",
		len(bundle.Scripts),
		noun,
		bundle.Digest,
	)
	return err
}
