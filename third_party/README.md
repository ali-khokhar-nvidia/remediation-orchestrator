# Bundled third-party source

Built from the reviewed inventory for this distribution.
This inventory includes vendored source, adapted source outside this directory,
and upstream-derived patches. Bazel build wiring is not itself a vendored copy
of the dependency it downloads. Dependencies referenced only by manifests are
not included. Full license texts appear in [Third-Party Notices](../THIRD_PARTY_NOTICES.txt).

## clsx v2.1.1

Upstream: [clsx](https://github.com/lukeed/clsx)  
License: **MIT**

Projected paths:

- `sdk/staticfiles/third_party/clsx.js`
- `sdk/staticfiles/third_party/clsx.LICENSE.txt`

## ctreminiom/go-atlassian v2.7.1

Upstream: [ctreminiom/go-atlassian](https://github.com/ctreminiom/go-atlassian)  
License: **MIT**

Projected paths:

- `third_party/com_github_ctreminiom_go_atlassian_v2/*.patch`

## Databricks Zerobus SDK for Go v1.1.1

Upstream: [Databricks Zerobus SDK for Go](https://github.com/databricks/zerobus-sdk-go)  
License: **Apache-2.0**

Projected paths:

- `bazel/patches/zerobus-sdk-go.patch`

## Dex v0.0.0-20260805084507-3b2ad9a2169e

Upstream: [Dex](https://github.com/dexidp/dex)  
License: **Apache-2.0**

Projected paths:

- `third_party/dex/*.patch`

## google/starlark-go v0.0.0-20250603171236

Upstream: [google/starlark-go](https://github.com/google/starlark-go)  
License: **BSD-3-Clause**

Projected paths:

- `third_party/starlark-go`
- `third_party/patches/starlark-go/*.patch`

## LUCI docstring parser

Upstream: [LUCI docstring parser](https://chromium.googlesource.com/infra/luci/luci-go)  
License: **Apache-2.0**

Projected paths:

- `sdk/scriptrt/docstring/docstring.go`
- `sdk/scriptrt/docstring/docstring_test.go`

## quasilyte/go-ruleguard/dsl v0.3.23

Upstream: [quasilyte/go-ruleguard/dsl](https://github.com/quasilyte/go-ruleguard)  
License: **BSD-3-Clause**

Projected paths:

- `tools/go/ruleguard/third_party/dsl`

## rules_go v0.65.0

Upstream: [rules_go](https://github.com/bazel-contrib/rules_go)  
License: **Apache-2.0**

Projected paths:

- `third_party/rules_go/*.patch`

## sluongng/nogo-analyzer v0.0.0-20260723125808-cd483053fba7

Upstream: [sluongng/nogo-analyzer](https://github.com/sluongng/nogo-analyzer)  
License: **Apache-2.0**

Projected paths:

- `third_party/nogo-analyzer`

## Temporal workflowcheck v0.3.0

Upstream: [Temporal workflowcheck](https://github.com/temporalio/sdk-go)  
License: **MIT**

Projected paths:

- `sdk/temporalutil/analysis/passes/workflowchecker/checker.go`
- `sdk/temporalutil/analysis/passes/workflowchecker/determinism/*.go`

## uiw react-codemirror themes

Upstream: [uiw react-codemirror themes](https://github.com/uiwjs/react-codemirror)  
License: **MIT**

Projected paths:

- `sdk/staticfiles/themes/*.css`
- `sdk/staticfiles/themes/*.js`
- `sdk/staticfiles/themes/LICENSE.txt`

