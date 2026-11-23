# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Helpers shared by the nro_helm rules and BUILD files. Private."""

visibility("//...")

# Pinned executables exposed through //tools, named as they appear on PATH.
TOOLS = ["cosign", "helm", "helmfile", "jq", "kubectl", "oras", "yq"]

# Tools staged for chart and Helmfile suites.
RENDER_TOOLS = ["helm", "helmfile", "jq", "yq"]

# The shipped charts: target name in //charts and chart root in the repository.
CHART_ROOTS = {
    "remediation_orchestrator": "charts/remediation-orchestrator",
    "remediation_orchestrator_bootstrap": "charts/remediation-orchestrator-bootstrap",
    "remediation_orchestrator_relay_agent": "charts/remediation-orchestrator-relay-agent",
}

# Only these charts run the server image. The relay chart runs //cmd/agent instead.
SERVER_CHARTS = ["remediation_orchestrator", "remediation_orchestrator_bootstrap"]

def repo_relative(file):
    """The file's path relative to the root of the repository that owns it."""
    path = file.short_path
    if path.startswith("../"):
        return path.split("/", 2)[2]
    return path

def rlocationpath(ctx, file):
    """The file's runfiles path, as $(rlocationpath) gives it."""
    path = file.short_path
    if path.startswith("../"):
        return path[3:]
    return ctx.workspace_name + "/" + path

def image_layout(ctx):
    """The OCI image layout directory that ctx.attr.image provides as its only default output."""
    files = ctx.attr.image[DefaultInfo].files.to_list()
    if len(files) != 1 or not files[0].is_directory:
        fail("{}: image must provide exactly one OCI layout directory, got {}".format(
            ctx.label,
            [file.short_path for file in files],
        ))
    return files[0]

# The image attribute of nro_helm_package and nro_oci_bundle; image_layout reads it.
IMAGE_ATTR = attr.label(
    allow_files = True,
    doc = "A target whose only default output is an OCI image layout directory with one root image manifest or image index, such as an oci_image or oci_image_index target.",
)

def run_offline(ctx, executable, args, inputs, outputs, mnemonic, message, tools = []):
    """Runs one of the module's Python writers as a build action with no network.

    The py_binary bootstrap finds python3 on the default shell PATH. block-network is a
    request; only sandboxed execution enforces it.
    """
    ctx.actions.run(
        executable = executable,
        arguments = [args],
        inputs = inputs,
        outputs = outputs,
        tools = tools,
        use_default_shell_env = True,
        mnemonic = mnemonic,
        progress_message = message,
        execution_requirements = {"block-network": ""},
    )

def source_manifest(ctx, files, name):
    """Writes the declared sources' repository-relative and runfiles paths."""
    manifest = ctx.actions.declare_file(name)
    ctx.actions.write(manifest, "".join([
        "{}\t{}\n".format(repo_relative(file), rlocationpath(ctx, file))
        for file in files
    ]))
    return manifest

def _nro_source_manifest_impl(ctx):
    manifest = source_manifest(ctx, ctx.files.srcs, ctx.label.name + ".sources")
    return [DefaultInfo(
        files = depset([manifest]),
        runfiles = ctx.runfiles(files = [manifest] + ctx.files.srcs),
    )]

nro_source_manifest = rule(
    implementation = _nro_source_manifest_impl,
    doc = "A staging manifest with only the declared sources in its runfiles.",
    attrs = {"srcs": attr.label_list(allow_files = True, mandatory = True)},
)
