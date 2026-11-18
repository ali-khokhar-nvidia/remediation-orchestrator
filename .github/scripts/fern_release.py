#!/usr/bin/env python3
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Verify Fern artifacts as data against a fresh, trusted Git checkout."""

import argparse
import json
import os
import re
import stat
import subprocess
from pathlib import Path

RELEASE_TAG = re.compile(r"(?:v\d+\.\d+\.\d+(?:\.\d+)?|docs-v\d+\.\d+\.\d+(?:\.\d+)?-\d+)")
SOURCE_LINK = b"https://github.com/dsx-ai-factory/remediation-orchestrator/blob/main/"
TEXT_SUFFIXES = {".md", ".mdx", ".json", ".yaml", ".yml", ".js", ".jsx", ".ts", ".tsx"}
MAX_FILES = 2000
MAX_BYTES = 100 * 1024 * 1024


class PublicationError(ValueError):
    """A diagnostic that does not contain unvalidated artifact content."""


def git(repo, *args):
    return subprocess.run(
        ["git", "--no-replace-objects", "--no-optional-locks", "-c", "core.fsmonitor=false", "-C", str(repo), *args],
        check=True,
        capture_output=True,
    ).stdout


def select_revision(repo, target, tag):
    # The repository here is a fresh checkout of the workflow's trusted revision.
    current = git(repo, "rev-parse", "HEAD").decode().strip()
    if target == "preview":
        if tag:
            raise PublicationError("Preview publishes the default branch; omit release_tag.")
        return current
    if not RELEASE_TAG.fullmatch(tag):
        raise PublicationError("Production requires a release or docs-only tag.")
    revision = git(repo, "rev-parse", "--verify", f"refs/tags/{tag}^{{commit}}").decode().strip()
    git(repo, "merge-base", "--is-ancestor", revision, current)
    return revision


def safe_path(name):
    path = Path(name)
    # Transport committed ignore rules as data; they never select artifact files.
    if name == ".gitignore":
        return path
    if (
        not name
        or path.is_absolute()
        or path.as_posix() != name
        or any(part.startswith(".") or part == "node_modules" for part in path.parts)
        or "\\" in name
        or any(ord(char) < 32 for char in name)
    ):
        raise PublicationError("Unsupported Fern artifact path.")
    return path


def committed_tree(repo, revision):
    files = {}
    total = 0
    entries = git(repo, "ls-tree", "-r", "-z", "--full-tree", revision, "--", "fern").split(b"\0")
    for entry in filter(None, entries):
        metadata, name = entry.split(b"\t", 1)
        mode, kind, oid = metadata.split()
        if mode != b"100644" or kind != b"blob" or not name.startswith(b"fern/"):
            raise PublicationError("Fern publication requires regular, non-executable files.")
        rel = name.removeprefix(b"fern/").decode("utf-8")
        safe_path(rel)
        content = git(repo, "cat-file", "blob", oid.decode())
        total += len(content)
        files[rel] = content
        if len(files) > MAX_FILES or total > MAX_BYTES:
            raise PublicationError("Fern artifact exceeds publication limits.")
    if not files or "fern.config.json" not in files:
        raise PublicationError("Missing committed Fern configuration.")
    return files


def artifact_tree(root):
    if root.is_symlink() or not root.is_dir():
        raise PublicationError("Fern artifact must be a directory.")
    files = {}
    total = 0
    for directory, dirs, names in os.walk(root, followlinks=False):
        for name in dirs + names:
            file = Path(directory) / name
            rel = file.relative_to(root).as_posix()
            safe_path(rel)
            mode = file.lstat().st_mode
            if stat.S_ISDIR(mode):
                continue
            if not stat.S_ISREG(mode):
                raise PublicationError("Fern artifact contains a symlink or special file.")
            total += file.stat().st_size
            if len(files) >= MAX_FILES or total > MAX_BYTES:
                raise PublicationError("Fern artifact exceeds publication limits.")
            files[rel] = file.read_bytes()
    return files


def publication_tree(files, repo, target, revision):
    result = dict(files)
    if target == "production":
        # Retarget the verified committed export, including historical generators.
        prefix = SOURCE_LINK.replace(b"/main/", b"/" + revision.encode("ascii") + b"/")
        for name, content in result.items():
            if Path(name).suffix in TEXT_SUFFIXES:
                result[name] = content.replace(SOURCE_LINK, prefix)
    config = json.loads((repo / "fern/fern.config.json").read_text())
    if not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", config["version"]):
        raise PublicationError("Invalid trusted Fern CLI pin.")
    config = {"organization": "nvidia" if target == "production" else "nvidia-authed", "version": config["version"]}
    result["fern.config.json"] = (json.dumps(config, indent=4) + "\n").encode()
    return result


def verify(actual, expected):
    if actual.keys() != expected.keys() or any(actual[name] != content for name, content in expected.items()):
        # Paths or bytes in an unvalidated artifact may themselves be confidential.
        raise PublicationError("Fern artifact differs from the selected committed tree.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["select", "prepare", "verify"])
    parser.add_argument("--repository", type=Path, default=Path.cwd())
    parser.add_argument("--target", choices=["preview", "production"], required=True)
    parser.add_argument("--release-tag", default="")
    parser.add_argument("--artifact", type=Path)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--revision", help="Independently selected revision from the validation job")
    args = parser.parse_args()
    revision = select_revision(args.repository, args.target, args.release_tag)
    if args.revision is not None and revision != args.revision:
        raise PublicationError("The selected release revision changed after validation.")
    if args.command != "select":
        expected = committed_tree(args.repository, revision)
        actual = artifact_tree(args.artifact)
        published = publication_tree(expected, args.repository, args.target, revision)
        verify(actual, expected if args.command == "prepare" else published)
        if args.command == "prepare":
            # Never overlay candidate data onto the checkout containing trusted code.
            args.output.mkdir(parents=True, exist_ok=False)
            for name, content in published.items():
                path = args.output / safe_path(name)
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(content)
    if "GITHUB_OUTPUT" in os.environ:
        with open(os.environ["GITHUB_OUTPUT"], "a") as output:
            output.write(f"revision={revision}\n")
    print(f"Verified Fern revision: {revision}")


if __name__ == "__main__":
    try:
        main()
    except (ValueError, OSError, subprocess.CalledProcessError, KeyError, TypeError) as error:
        if isinstance(error, PublicationError):
            print(str(error))
        else:
            print("Fern artifact verification failed; check the selected tag and artifact.")
        raise SystemExit(1)
