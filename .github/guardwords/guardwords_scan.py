#!/usr/bin/env python3
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Shared guardword matcher and data-only Git scanner. Policy is supplied separately."""

from __future__ import annotations

import argparse
import fnmatch
import hashlib
import io
import json
import os
import re
import stat
import subprocess
import sys
import tempfile
from dataclasses import dataclass
from pathlib import Path

CLASS_PRIVATE = "private"
CLASS_PUBLIC = "public"

# Only these source-root exclusions also describe public-root artifacts.
# Other exclusions must be matched in the source namespace after projection.
PUBLIC_ROOT_EXCLUDES = frozenset({"MODULE.bazel.lock", "pnpm-lock.yaml", "**/node_modules/**"})
MAX_BLOB_BYTES = 16 * 1024 * 1024
MAX_TOTAL_BLOB_BYTES = 256 * 1024 * 1024
MAX_BLOB_LINES = 100_000
MAX_SCAN_FILES = 50_000
MAX_FINDINGS = 10_000


def bounded_size(size: int, total: int) -> int:
    if size < 0 or size > MAX_BLOB_BYTES or total + size > MAX_TOTAL_BLOB_BYTES:
        raise ValueError("candidate input exceeds scan limits")
    return total + size


# Waivers clear only their named severity. Corporate restricted/protected
# findings are never waivable.
COMPLIANCE_SEVERITIES = frozenset({"provenance", "codegen", "internal-url", "private-surface", "private-lexicon"})


ALLOW_MARKER = re.compile(r"oss-allow:\s*(?P<severity>\S+)")


@dataclass(frozen=True)
class Pattern:
    raw: str
    severity: str
    case_sensitive: bool
    is_regex: bool
    exclude_paths: tuple[str, ...]
    include_paths: tuple[str, ...] = ()
    module_class: str | None = None
    tree_only: bool = False
    line_exclusions: frozenset[tuple[str, str]] = frozenset()

    def compiled(self) -> re.Pattern:
        flags = 0 if self.case_sensitive else re.IGNORECASE
        pat = self.raw if self.is_regex else re.escape(self.raw)
        return re.compile(pat, flags)

    def is_excluded(self, filepath: str, module_class: str | None = None) -> bool:
        if self.module_class is not None and self.module_class != module_class:
            return True
        if self.include_paths and not any(fnmatch.fnmatch(filepath, g) for g in self.include_paths):
            return True
        return any(fnmatch.fnmatch(filepath, g) for g in self.exclude_paths)


@dataclass(frozen=True)
class Violation:
    filepath: str
    lineno: int
    line: str
    pattern: Pattern
    match_text: str


def load_config(path: Path, tree_mode: bool = False) -> tuple[list[Pattern], list[str]]:
    """Returns the patterns and global excludes. private_paths are excluded
    except in tree mode, where they can only appear if they were projected."""
    with open(path) as f:
        config = json.load(f)
    line_exclusions = config.get("public_line_exceptions", {})
    if not isinstance(line_exclusions, dict):
        raise ValueError("invalid public line exceptions")
    for severity, paths in line_exclusions.items():
        if severity not in COMPLIANCE_SEVERITIES or not isinstance(paths, dict):
            raise ValueError("invalid public line exception severity")
        for filepath, hashes in paths.items():
            if (
                not isinstance(filepath, str)
                or not filepath
                or filepath.startswith("/")
                or any(part in {"", ".", ".."} for part in filepath.split("/"))
                or not isinstance(hashes, list)
                or any(not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest) for digest in hashes)
            ):
                raise ValueError("invalid public line exception")
    patterns = [
        Pattern(
            raw=entry["pattern"],
            severity=entry.get("severity", "restricted"),
            case_sensitive=entry.get("case_sensitive", True),
            is_regex=entry.get("is_regex", False),
            exclude_paths=tuple(entry.get("exclude_paths", [])),
            include_paths=tuple(entry.get("include_paths", [])),
            module_class=entry.get("module_class"),
            tree_only=entry.get("tree_only", False),
            line_exclusions=frozenset(
                (filepath, digest)
                for filepath, hashes in line_exclusions.get(entry.get("severity"), {}).items()
                for digest in hashes
            )
            if tree_mode
            else frozenset(),
        )
        for entry in config.get("patterns", [])
    ]
    excludes = config.get("exclude_paths", [])
    if not tree_mode:
        excludes = excludes + config.get("private_paths", [])
    return patterns, excludes


def load_registry(path: Path) -> dict[str, str]:
    """Load module classifications, rejecting malformed entries.

    The legacy caller accepts a missing registry. Git-object modes require
    the file before invoking this function, so catalog loss fails closed.
    """
    if not path.is_file():
        return {}
    registry = json.loads(path.read_text())
    if not isinstance(registry, dict):
        raise ValueError(f"{path}: expected a JSON object mapping module to classification")
    for module, classification in registry.items():
        if classification not in (CLASS_PRIVATE, CLASS_PUBLIC):
            raise ValueError(
                f"{path}: module {module!r}: expected '{CLASS_PRIVATE}' or '{CLASS_PUBLIC}', got {classification!r}"
            )
    return registry


def is_globally_excluded(filepath: str, globs: list[str]) -> bool:
    return any(fnmatch.fnmatch(filepath, g) for g in globs)


def waived_severities(line: str) -> frozenset[str]:
    """Compliance severities signed off on this line via `oss-allow: <severity>`.

    Each marker names one severity to waive; any text after it is a free-form
    note and is not required. Only a name that is a real compliance severity
    waives anything, so a bare marker or a typo clears nothing.
    """
    return frozenset(
        m.group("severity") for m in ALLOW_MARKER.finditer(line) if m.group("severity") in COMPLIANCE_SEVERITIES
    )


def scan_lines(
    filepath: str,
    lines: list[tuple[int, str]],
    patterns: list[Pattern],
    global_excludes: list[str],
    module_class: str | None = None,
    display_path: str | None = None,
    tree_mode: bool = False,
) -> list[Violation]:
    if is_globally_excluded(filepath, global_excludes):
        return []
    line_waivers = {
        # Line 0 is the tree-mode filename pseudo-line: a file name must not
        # be able to waive its own finding.
        # Public exceptions must come from the approved policy, not candidate text.
        lineno: waived_severities(line) if lineno > 0 and not tree_mode else frozenset()
        for lineno, line in lines
    }
    line_hashes = (
        {
            lineno: hashlib.sha256(line.rstrip("\r\n").encode("utf-8")).hexdigest()
            for lineno, line in lines
            if lineno > 0
        }
        if tree_mode and any(pattern.line_exclusions for pattern in patterns)
        else {}
    )
    violations = []
    for pattern in patterns:
        if pattern.tree_only and not tree_mode:
            continue
        if pattern.is_excluded(filepath, module_class):
            continue
        waivable = pattern.severity in COMPLIANCE_SEVERITIES
        compiled = pattern.compiled()
        for lineno, line in lines:
            if tree_mode and (filepath, line_hashes.get(lineno)) in pattern.line_exclusions:
                continue
            if waivable and pattern.severity in line_waivers[lineno]:
                continue
            for m in compiled.finditer(line):
                violations.append(
                    Violation(
                        filepath=display_path or filepath,
                        lineno=lineno,
                        line=line.rstrip("\n"),
                        pattern=pattern,
                        match_text=m.group(0),
                    )
                )
                if len(violations) > MAX_FINDINGS:
                    raise ValueError("candidate exceeds finding limit")
    return violations


def git_bytes(repo: Path, *arguments: str, data: bytes | None = None) -> bytes:
    """Run Git plumbing without hooks, filters, external diffs, or textconv."""
    result = subprocess.run(
        ["git", "--no-optional-locks", "-c", "core.fsmonitor=false", "-C", str(repo), *arguments],
        input=data,
        capture_output=True,
        check=False,
    )
    if result.returncode:
        raise ValueError("could not read candidate Git objects")
    return result.stdout


def scan_tree(
    tree_root: Path,
    patterns: list[Pattern],
    excludes: list[str],
    registry: dict[str, str],
    public_tree: bool,
    path_prefix: str = "",
    module_roots: tuple[str, ...] | None = None,
) -> tuple[list[Violation], int]:
    """Snapshot every directory entry, then use the complete-commit scanner.

    Git metadata stays outside the distribution tree. Explicit blob/index
    plumbing preserves bytes and symlink targets without applying attributes,
    ignore rules, clean filters, or hooks. Read errors and special files fail
    the scan rather than silently omitting content.
    """
    if not tree_root.is_dir() or tree_root.is_symlink():
        raise ValueError("candidate tree must be a directory")

    def paths(directory):
        for path in sorted(directory.iterdir()):
            mode = path.lstat().st_mode
            if stat.S_ISDIR(mode):
                yield from paths(path)
            else:
                yield path, mode

    with tempfile.TemporaryDirectory(prefix="guardwords-tree-") as temporary:
        repo = Path(temporary)
        git_bytes(repo, "init", "-q", "--template=", "--object-format=sha1")
        entries = bytearray()
        total = 0
        for count, (path, mode) in enumerate(paths(tree_root), 1):
            if count > MAX_SCAN_FILES:
                raise ValueError("candidate exceeds file limit")
            if stat.S_ISLNK(mode):
                content = os.fsencode(os.readlink(path))
                git_mode = "120000"
            elif stat.S_ISREG(mode):
                bounded_size(path.lstat().st_size, total)
                content = path.read_bytes()
                git_mode = "100755" if mode & 0o111 else "100644"
            else:
                raise ValueError("unsupported candidate file type")
            total = bounded_size(len(content), total)
            oid = git_bytes(repo, "hash-object", "--no-filters", "-w", "--stdin", data=content).strip()
            rel = path.relative_to(tree_root).as_posix().encode("utf-8")
            entries.extend(git_mode.encode() + b" " + oid + b"\t" + rel + b"\0")
        git_bytes(repo, "update-index", "-z", "--index-info", data=bytes(entries))
        tree = git_bytes(repo, "write-tree").decode().strip()
        revision = (
            git_bytes(
                repo,
                "-c",
                "user.name=Guardwords Scanner",
                "-c",
                "user.email=guardwords@example.invalid",
                "-c",
                "commit.gpgsign=false",
                "commit-tree",
                tree,
                data=b"Guardwords candidate snapshot.\n",
            )
            .decode()
            .strip()
        )
        return scan_git_objects(repo, revision, patterns, excludes, registry, public_tree, path_prefix, module_roots)


def git_blobs(repo: Path, entries: list[tuple[str, str, str]]):
    """Stream blobs through one Git process, validating every response."""
    with subprocess.Popen(
        ["git", "--no-optional-locks", "-c", "core.fsmonitor=false", "-C", str(repo), "cat-file", "--batch"],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
    ) as process:
        try:
            total = 0
            for rel, mapped, oid in entries:
                process.stdin.write(oid.encode("ascii") + b"\n")
                process.stdin.flush()
                header = process.stdout.readline().split()
                if len(header) != 3 or header[:2] != [oid.encode("ascii"), b"blob"]:
                    raise ValueError("invalid Git blob response")
                size = int(header[2])
                total = bounded_size(size, total)
                data = process.stdout.read(size)
                if len(data) != size or process.stdout.read(1) != b"\n":
                    raise ValueError("incomplete Git blob response")
                yield rel, mapped, data.decode("utf-8", errors="replace")
        finally:
            process.stdin.close()
            process.stdout.close()
            try:
                status = process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
                raise ValueError("Git blob reader did not exit") from None
            if status != 0:
                raise ValueError("could not read Git blobs")


def staged_added_lines(repo: Path, path: str) -> list[tuple[int, str]] | None:
    """Use Git's staged diff; binary changes fall back to a complete blob scan."""
    patch = git_bytes(
        repo,
        "diff",
        "--cached",
        "--no-ext-diff",
        "--no-textconv",
        "--no-color",
        "--no-renames",
        "--unified=0",
        "--",
        ":(literal)" + path,
    ).decode("utf-8", errors="replace")
    lines = []
    lineno = None
    # Git patch records use LF. A CR inside added text must not turn the rest
    # of that record into an unprefixed line that would escape scanning.
    for raw in io.StringIO(patch, newline="\n"):
        if raw.startswith("Binary files "):
            return None
        hunk = re.match(r"@@ -\d+(?:,\d+)? \+(\d+)(?:,\d+)? @@", raw)
        if hunk:
            lineno = int(hunk[1])
        elif lineno is not None and raw.startswith("+"):
            if len(lines) >= MAX_BLOB_LINES:
                raise ValueError("candidate exceeds line limit")
            lines.append((lineno, raw[1:].rstrip("\n")))
            lineno += 1
        elif lineno is not None and raw.startswith(" "):
            lineno += 1
    return lines


def scan_git_objects(
    repo: Path,
    revision: str | None,
    patterns: list[Pattern],
    excludes: list[str],
    registry: dict[str, str],
    public_tree: bool,
    path_prefix: str = "",
    module_roots: tuple[str, ...] | None = None,
) -> tuple[list[Violation], int]:
    """Scan committed or staged bytes, never files from the candidate checkout.

    Source staged mode checks added lines; public staged mode checks changed blobs.
    Both read the index, so unstaged edits cannot conceal a staged finding.
    Symlink targets are scanned as text rather than followed. Gitlinks and
    unresolved index entries fail instead of returning an incomplete clean scan.
    """
    roots = (path_prefix + "modules/",) if public_tree or module_roots is None else module_roots
    changed = None
    if revision is None:
        changed = set(
            git_bytes(
                repo, "diff", "--cached", "--no-ext-diff", "--no-textconv", "--name-only", "--diff-filter=ACMRTU", "-z"
            ).split(b"\0")
        )
        listing = git_bytes(repo, "ls-files", "--stage", "-z")
    else:
        if not re.fullmatch(r"[0-9a-f]{40}(?:[0-9a-f]{24})?", revision):
            raise ValueError("a complete commit SHA is required")
        git_bytes(repo, "cat-file", "-e", revision + "^{commit}")
        listing = git_bytes(repo, "ls-tree", "-r", "-z", revision)

    findings: list[Violation] = []
    entries = []
    count = 0
    public_excludes = [glob for glob in excludes if glob in PUBLIC_ROOT_EXCLUDES] if public_tree else []
    for entry in listing.split(b"\0"):
        if not entry:
            continue
        metadata, path_bytes = entry.split(b"\t", 1)
        mode, oid_or_type, stage_or_oid = metadata.decode("ascii").split()
        rel = path_bytes.decode("utf-8")
        mapped = path_prefix + rel if public_tree else rel
        if changed is not None and path_bytes not in changed:
            continue
        oid = stage_or_oid if revision is not None else oid_or_type
        if mode not in {"100644", "100755", "120000"} or (revision is None and stage_or_oid != "0"):
            raise ValueError("unsupported or unresolved candidate entry")
        if is_globally_excluded(mapped, excludes) or is_globally_excluded(rel, public_excludes):
            continue
        entries.append((rel, mapped, oid))
        if len(entries) > MAX_SCAN_FILES:
            raise ValueError("candidate exceeds file limit")
    for rel, mapped, content in git_blobs(repo, entries):
        added = staged_added_lines(repo, rel) if revision is None and not public_tree else None
        lines = [(0, rel)]
        for numbered in added if added is not None else enumerate(io.StringIO(content, newline=None), 1):
            if len(lines) > MAX_BLOB_LINES:
                raise ValueError("candidate exceeds line limit")
            lines.append(numbered)
        module = module_of(mapped, roots)
        findings.extend(
            scan_lines(
                mapped,
                lines,
                patterns,
                excludes,
                registry.get(module, CLASS_PUBLIC) if module else None,
                display_path=rel,
                tree_mode=public_tree,
            )
        )
        if len(findings) > MAX_FINDINGS:
            raise ValueError("candidate exceeds finding limit")
        count += 1
    return findings, count


def git_mode_main(args: argparse.Namespace, default_policy_dir: Path | None = None) -> int:
    """Public reporting never includes source text, patterns, or exception details."""
    try:
        if args.skip_if_policy_unavailable and not args.staged:
            raise ValueError("optional policy is only supported by the local hook")
        verbose = getattr(args, "verbose", False)
        if verbose and (args.json or os.environ.get("CI")):
            raise ValueError("detailed diagnostics are only available for local text reports")
        policy_dir = Path(args.policy_dir) if args.policy_dir else (default_policy_dir or Path(__file__).parent)
        config = policy_dir / "guardwords.json"
        registry_file = policy_dir / "private-modules.json"
        if not registry_file.is_file():
            registry_file = policy_dir / "oss-compliance" / "private-modules.json"
        if not config.is_file() or not registry_file.is_file():
            if args.skip_if_policy_unavailable:
                print(
                    "Guardwords hook skipped: private policy unavailable; set GUARDWORDS_POLICY_DIR to an authenticated policy checkout."
                )
                return 0
            raise ValueError("private policy unavailable")
        patterns, excludes = load_config(config, tree_mode=args.public_tree)
        if not patterns:
            raise ValueError("empty guardword policy")
        for pattern in patterns:
            pattern.compiled()
        registry = load_registry(registry_file)
        metadata = json.loads(config.read_text())
        path_prefix = metadata.get("source_prefix", "")
        if not isinstance(path_prefix, str) or path_prefix.startswith("/") or ".." in path_prefix.split("/"):
            raise ValueError("invalid policy source prefix")
        if path_prefix and not path_prefix.endswith("/"):
            raise ValueError("invalid policy source prefix")
        roots = None
        if not args.public_tree:
            roots = metadata.get("module_roots", [path_prefix + "modules/"])
            if (
                not isinstance(roots, list)
                or not roots
                or any(
                    not isinstance(root, str)
                    or not root.endswith("/")
                    or root.startswith("/")
                    or any(part in {"", ".", ".."} for part in root[:-1].split("/"))
                    or "\\" in root
                    for root in roots
                )
            ):
                raise ValueError("invalid policy module roots")
            roots = tuple(roots)
        if args.tree:
            findings, count = scan_tree(
                Path(args.tree), patterns, excludes, registry, args.public_tree, path_prefix, roots
            )
        else:
            findings, count = scan_git_objects(
                Path(args.repo), args.git_tree, patterns, excludes, registry, args.public_tree, path_prefix, roots
            )
        rule_ids = {id(pattern): f"rule-{index}" for index, pattern in enumerate(patterns, 1)}
        locations = sorted(
            {(v.filepath, v.lineno, v.pattern.severity, rule_ids.get(id(v.pattern), "module-policy")) for v in findings}
        )
        report = {
            "scanned_files": count,
            "findings": [
                {"path": path, "line": line, "severity": severity, "rule_id": rule_id}
                for path, line, severity, rule_id in locations
            ],
        }
        if args.json:
            print(json.dumps(report, ensure_ascii=True))
        else:
            for path, line, severity, rule_id in locations:
                print(f"{json.dumps(path)}:{line}: {severity} ({rule_id})")
            if verbose:
                for finding in findings:
                    print(
                        f"  {json.dumps(finding.filepath)}:{finding.lineno}: matched {json.dumps(finding.match_text)}"
                    )
            print(f"Guardwords: {count} file(s) scanned, {len(locations)} finding location(s).")
        return 1 if findings else 0
    except Exception:
        # JSON/regex/Git errors can contain private patterns or candidate text.
        print("Guardwords scan could not complete; check policy and candidate configuration.", file=sys.stderr)
        return 2


def module_of(filepath: str, module_roots: str | tuple[str, ...]) -> str | None:
    roots = (module_roots,) if isinstance(module_roots, str) else module_roots
    for root in roots:
        rest = filepath.removeprefix(root)
        if rest != filepath and "/" in rest:
            return rest.split("/", 1)[0]
    return None


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--staged", action="store_true")
    mode.add_argument("--git-tree", metavar="SHA")
    mode.add_argument("--tree", metavar="DIR", help="Snapshot and scan a generated directory through Git objects")
    parser.add_argument("--repo", default=".")
    parser.add_argument("--policy-dir", default=os.environ.get("GUARDWORDS_POLICY_DIR"))
    parser.add_argument("--public-tree", action="store_true")
    parser.add_argument("--json", action="store_true")
    parser.add_argument("--verbose", action="store_true", help="Show matched text for local Git scans")
    parser.add_argument("--skip-if-policy-unavailable", action="store_true")
    return git_mode_main(parser.parse_args())


if __name__ == "__main__":
    sys.exit(main())
