# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""nro_charts_with_image_bundle. Private; load it from //bazel:defs.bzl."""

load(":chart.bzl", "nro_helm_package")
load(":common.bzl", "CHART_ROOTS", "SERVER_CHARTS")
load(":oci.bzl", "nro_helm_oci", "nro_oci_bundle")

visibility("//...")

def nro_charts_with_image_bundle(name, image, image_acquisition = "supplied", stamp = -1, **kwargs):
    """Declares an nro_oci_bundle of both NRO charts, pinned to the image it carries.

    Also declares `<name>_<chart>_package` and `<name>_<chart>_oci` for each chart. `tags`,
    `testonly` and `visibility` apply to those targets too. See the
    nro_charts_with_image_bundle section of docs/reference/bazel-rules.md.
    """
    common = {key: kwargs[key] for key in ("tags", "testonly", "visibility") if key in kwargs}
    charts = []
    for chart in SERVER_CHARTS:
        root = CHART_ROOTS[chart]
        package = "{}_{}_package".format(name, chart)
        nro_helm_package(
            name = package,
            srcs = [Label("//charts:" + chart + "_package_srcs")],
            chart_root = root,
            image = image,
            stamp = stamp,
            **common
        )
        oci = "{}_{}_oci".format(name, chart)
        nro_helm_oci(
            name = oci,
            chart = ":" + package,
            **common
        )
        charts.append(":" + oci)
    nro_oci_bundle(
        name = name,
        charts = charts,
        image = image,
        image_acquisition = image_acquisition,
        **kwargs
    )
