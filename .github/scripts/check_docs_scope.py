# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

import argparse
import json
import re
from html import unescape
from pathlib import Path
from urllib.parse import urlsplit

TEXT_SUFFIXES = {".json", ".md", ".mdx", ".yaml", ".yml", ".js", ".jsx", ".ts", ".tsx"}
CORE_MODULES = {"globals", "json", "math", "time"}
CORE_TYPES = {"file", "result", "workflow"}


def page_modules(file, content):
    # Inspect the published pages even when a generator omits them from its JSON.
    parts = file.parts
    for section in ("modules", "types"):
        if ("reference", "starlark", section) != parts[-4:-1]:
            continue
        name = file.stem.split(".")[0]
        if name != "overview" and not (section == "types" and name in CORE_TYPES):
            yield name
    yield from re.findall(r"\bsignature=[\"']([a-z_][a-z0-9_]*)\.", content)


def catalog_modules(file, content):
    if file.name == "MODULES.md" or (file.name == "catalog.mdx" and file.parts[-3:-1] == ("reference", "starlark")):
        yield from re.findall(r"^[ \t]*\|[ \t]*\[?`([^`]+)`(?:\]\([^)]*\))?[ \t]*\|", content, re.MULTILINE)


def reserved_example_host(host):
    # example.com and example.org are reserved for documentation (RFC 2606).
    return any(host == domain or (host or "").endswith("." + domain) for domain in ("example.com", "example.org"))


def url_hosts(content):
    for match in re.finditer(r"(?<![\w/:])(?:https?:)?//[^\s\"'<>`\\)\]]+", content, re.IGNORECASE):
        url = match.group()
        host = urlsplit(url).hostname
        if url.startswith("//"):
            # Bazel labels in shell examples also start with //; actual link,
            # attribute and string destinations still include single-label hosts.
            destination = re.search(
                r"[\(\"']\s*<?$|\b(?:src|href)\s*=\s*$|:\s*$", content[: match.start()], re.IGNORECASE
            )
            if not destination and (not host or "." not in host.strip(".")):
                continue
        yield host


def audit_scope(sites, reference, scope):
    """Check the documentation sources against the reviewed scope.

    Every Remediation Orchestrator module the Starlark reference documents must
    be in the scope, and every URL in a page, navigation file or API
    specification must use a reviewed host.
    """
    errors = []
    for site in sites:
        if not site.exists():
            errors.append([site.as_posix(), "missing documentation input"])
    if reference is not None:
        if not reference.is_file():
            return [["reference", "missing generated reference data"]]
        modules = json.loads(reference.read_text(encoding="utf-8"))["maestroModules"]
        for module in modules:
            if module["name"] not in scope["modules"]:
                errors.append(["reference", "unreviewed module", module["name"]])
    allowed_hosts = set(scope["external_hosts"]) | {"localhost", "127.0.0.1"}
    files = sorted(
        file
        for site in sites
        for file in ([site] if site.is_file() else site.rglob("*"))
        if file.is_file() and file.suffix in TEXT_SUFFIXES
    )
    for file in files:
        content = unescape(file.read_text(encoding="utf-8"))
        for module in set(page_modules(file, content)) - set(scope["modules"]) - CORE_MODULES:
            errors.append([file.as_posix(), "unreviewed module", module])
        for name in set(catalog_modules(file, content)) - set(scope.get("catalog_registrations", [])):
            errors.append([file.as_posix(), "unreviewed catalog registration", name])
        try:
            hosts = set(url_hosts(content))
        except ValueError:
            errors.append([file.as_posix(), "invalid URL host"])
            continue
        for host in hosts:
            if re.fullmatch(r"\$[a-z_][a-z0-9_]*", host or ""):
                continue  # Shell-variable placeholders are not service addresses.
            if host not in allowed_hosts and not reserved_example_host(host):
                # Do not echo a possibly credential-bearing URL in CI logs.
                errors.append([file.as_posix(), "unreviewed URL host"])
    return errors, len(files)


def main():
    parser = argparse.ArgumentParser(
        description="Check the Fern documentation sources against the reviewed documentation scope."
    )
    parser.add_argument("sites", type=Path, nargs="+", help="Directories to scan, such as docs/docs and fern")
    parser.add_argument("--reference", type=Path, help="Also check generated Starlark reference metadata")
    parser.add_argument(
        "--scope", type=Path, required=True, help="Reviewed documentation scope generated with the projection"
    )
    args = parser.parse_args()
    result = audit_scope(args.sites, args.reference, json.loads(args.scope.read_text(encoding="utf-8")))
    if isinstance(result, list):
        errors, files = result, 0
    else:
        errors, files = result
    print(json.dumps({"files": files, "error_count": len(errors), "errors": errors[:30]}, indent=2))
    return int(not files or bool(errors))


if __name__ == "__main__":
    raise SystemExit(main())
