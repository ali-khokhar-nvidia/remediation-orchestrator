# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

load("@aspect_bazel_lib//lib:copy_file.bzl", "copy_file")
load("@aspect_bazel_lib//lib:copy_to_bin.bzl", "copy_to_bin")
load("@aspect_rules_js//js:defs.bzl", "js_library")
load("@rules_go//go:def.bzl", "go_library")
load("//rules/go:defs.bzl", "go_test")
load("//rules/swaggo:defs.bzl", "go_swag")

go_library(
    name = "docserver",
    srcs = ["docserver.go"],
    embedsrcs = [
        "swagger.json",
        "templates/docs.html",
        "templates/api_docs.html",
    ],
    importpath = "github.com/dsx-ai-factory/remediation-orchestrator/sdk/docserver",
    visibility = ["//visibility:public"],
    deps = [
        "//sdk/auth/authz",
        "//sdk/htmlutil",
        "//sdk/md",
        "//sdk/scriptrt",
        "@com_github_sourcegraph_conc//panics",
        "@com_github_swaggo_http_swagger_v2//:http-swagger",
    ],
)

go_swag(
    name = "swagger_docs",
    out = "swagger_docs.json",
    main = "//:maestro",
    tags = ["no-remote"],
    visibility = ["//visibility:public"],
    deps = [
        "//modules/screentest",
        "//modules/slurm",
        "//sdk/scriptindexer",
        "//sdk/scriptserver",
        "//sdk/tenant",
        "//sdk/workflowserver",
    ],
)

# The repository .bazelrc can point this at a swagger file that documents
# more modules.
label_flag(
    name = "swagger",
    build_setting_default = ":swagger_docs",
    visibility = ["//docs:__pkg__"],
)

copy_file(
    name = "swagger_json",
    src = ":swagger",
    out = "swagger.json",
)

copy_to_bin(
    name = "templates_copy_to_bin",
    srcs = [
        ":templates",
    ],
    visibility = ["//visibility:public"],
)

filegroup(
    name = "templates",
    srcs = [
        "templates/api_docs.html",
        "templates/docs.html",
    ],
)

js_library(
    name = "docserver_embedsrcs_eslint",
    srcs = [":templates"],
    visibility = ["//visibility:public"],
    deps = ["//sdk/staticfiles:tailwind_srcs_js_library"],
)

go_test(
    name = "docserver_test",
    srcs = ["docserver_test.go"],
    embed = [":docserver"],
    deps = [
        "//sdk/auth/authz",
        "//sdk/scriptrt",
        "@com_github_neilotoole_slogt//:slogt",
    ],
)
