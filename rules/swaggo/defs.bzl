# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

load("@aspect_bazel_lib//lib:jq.bzl", "jq")
load("@rules_go//go:def.bzl", "GoInfo", "GoPath", "go_context", "go_path")

def go_swag(name, main, out, deps = [], **kwargs):
    """
    A macro that generates a Swagger file from Go libraries.

    This macro simplifies the setup by creating a GOPATH context and invoking the internal `_go_swag` rule.

    Args:
        name: The name of the target.
        main: The Go library whose main.go holds the general API info.
        deps: Other Go libraries (`GoInfo`) whose sources swag scans.
        out: The path to the output Swagger file to be generated.
        **kwargs: Additional attributes forwarded to the `_go_swag` rule.

    This macro automatically creates a `go_path` rule to manage the GOPATH context
    required by the Swag tool, ensuring a streamlined configuration process.
    """
    path = "%s.go_path" % name
    go_path(
        name = path,
        deps = [main] + deps,
        visibility = ["//visibility:private"],
    )

    _go_swag(
        name = name,
        main = main,
        deps = deps,
        out = out,
        gopath_dep = path,
        **kwargs
    )

    jq(
        name = "%s_view" % name,
        srcs = [out],
        out = "%s_view.json" % name,
        filter = ".",
    )

def _go_swag_impl(ctx):
    """
    The implementation function for the `_go_swag` rule.

    This function sets up the build environment for Swagger generation, including GOPATH, and executes the
    Swag tool to create the Swagger file.
    """
    go_ctx = go_context(ctx)

    # Declare stdout/stderr files for quiet runner
    stdout = ctx.actions.declare_file("{}.out.log".format(ctx.label.name))
    stderr = ctx.actions.declare_file("{}.err.log".format(ctx.label.name))

    inputs = [ctx.file.swag_tool, go_ctx.sdk.go] + (
        ctx.attr.gopath_dep.files.to_list()
    )

    gopath = "$(pwd)/" + ctx.attr.gopath_dep[GoPath].gopath_file.path

    # Swag reads the general API info from the first directory.
    swaggo_dirs = []
    for dep in [ctx.attr.main] + ctx.attr.deps:
        swaggo_dirs.append("{gopath}/src/{importpath}".format(gopath = gopath, importpath = dep[GoInfo].importpath))

    # Create a wrapper script that will be executed by quiet_runner
    wrapper_script = ctx.actions.declare_file("{}_wrapper.sh".format(ctx.label.name))
    ctx.actions.write(
        output = wrapper_script,
        content = """#!/bin/bash
set -e
export GOPATH={gopath}
export GO111MODULE=off
export GOROOT=`$PWD/{godir}/go env GOROOT`
export PATH=$GOROOT/bin:$PWD/{godir}:$PATH
# The GOPATH tree is another action's output and is read-only when this action
# runs unsandboxed, so keep the build cache in a scratch directory.
export GOCACHE=$(mktemp -d)
trap 'rm -rf "$GOCACHE"' EXIT
# Swag runs `go list` in each --dir to get its import path. In the sandbox the
# GOPATH files are symlinks, which go:embed rejects, so `go list` fails and
# swag parses the package a second time under a placeholder path. That makes
# every type in the package a duplicate, and the generated names depend on map
# order. -e makes `go list` print the import path despite the embed error.
export GOFLAGS=-e
{tool} init \
  --dir {swaggo_dirs} \
  --outputTypes json \
  -o . \
  --parseDependency
cp swagger.json {out}
""".format(
            godir = go_ctx.sdk.go.path[:-1 - len(go_ctx.sdk.go.basename)],
            gopath = gopath,
            out = ctx.outputs.out.path,
            swaggo_dirs = ",".join(swaggo_dirs),
            tool = ctx.file.swag_tool.path,
        ),
        is_executable = True,
    )

    # Use quiet_runner instead of run_shell
    ctx.actions.run(
        inputs = inputs + [wrapper_script],
        outputs = [ctx.outputs.out, stdout, stderr],
        executable = ctx.executable._quiet_runner,
        arguments = [
            stdout.path,
            stderr.path,
            wrapper_script.path,
        ],
        tools = [ctx.file.swag_tool],
    )

    return [
        DefaultInfo(files = depset(direct = [ctx.outputs.out])),
        OutputGroupInfo(
            logs = depset([stdout, stderr]),
        ),
    ]

_go_swag = rule(
    implementation = _go_swag_impl,
    attrs = {
        "main": attr.label(
            doc = "The Go library whose main.go holds the general API info",
            providers = [GoInfo],
            mandatory = True,
        ),
        "deps": attr.label_list(
            doc = "The other Go libraries to generate srcs from",
            providers = [GoInfo],
        ),
        "out": attr.output(
            doc = "The swagger file generated.",
            mandatory = True,
        ),
        "gopath_dep": attr.label(
            doc = "The go_path used to create the GOPATH for the swag package. Is automatically populated by the go_swag macro.",
            providers = [GoPath],
            mandatory = False,
        ),
        "swag_tool": attr.label(
            doc = "The target of the swag tool to run.",
            default = Label("@com_github_swaggo_swag//cmd/swag"),
            allow_single_file = True,
            executable = True,
            cfg = "exec",
            mandatory = False,
        ),
        "_quiet_runner": attr.label(
            doc = "The quiet runner script.",
            default = Label("//rules:quiet_runner"),
            executable = True,
            cfg = "exec",
        ),
    },
    toolchains = ["@rules_go//go:toolchain"],
)
