# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Bazel surface for production Maestro workflow tests."""

load("//rules/go:defs.bzl", "go_test")

def maestro_workflow_test(
        name,
        srcs,
        script,
        config,
        deps = [],
        embed = ["//workflowtest"]):
    """Creates one isolated, local-only production Maestro workflow test.

    Args:
      name: Test target name.
      srcs: Caller assertion sources.
      script: One public-safe Starlark fixture loaded through the production folder loader.
      config: One public-safe TOML template containing {{SIMULATOR_URL}} exactly once.
      deps: Go dependencies required by the caller assertions and simulator.
      embed: Go libraries compiled into the test package.
    """
    go_test(
        name = name,
        srcs = srcs,
        data = [
            script,
            config,
            "//cmd/maestro:maestro",
            "//sdk/dbtest",
            "//third_party/embedded_postgres",
        ],
        env = {
            "MAESTRO_WORKFLOW_TEST_BINARY": "$(rlocationpath //cmd/maestro:maestro)",
            "MAESTRO_WORKFLOW_TEST_CONFIG": "$(rlocationpath %s)" % config,
            "MAESTRO_WORKFLOW_TEST_SCRIPT": "$(rlocationpath %s)" % script,
        },
        embed = embed,
        size = "large",
        tags = [
            "cpu:2",
            "no-remote-exec",
        ],
        timeout = "long",
        use_default_xunit_viewer = True,
        deps = deps,
    )
