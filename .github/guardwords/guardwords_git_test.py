#!/usr/bin/env python3
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Exercise staged and committed scanning with synthetic private policy."""

import contextlib
import hashlib
import io
import json
import os
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import guardwords_scan as gw


class GitScanning(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        self.repo = self.root / "candidate"
        self.repo.mkdir()
        self.policy = self.root / "policy"
        self.policy.mkdir()
        self.config = {"patterns": [{"pattern": "synthetic-restricted", "severity": "restricted"}]}
        self.write_policy()
        self.git("init", "-q")
        self.git("config", "user.name", "Fixture")
        self.git("config", "user.email", "fixture@example.org")
        self.git("config", "commit.gpgsign", "false")
        self.write("clean.txt", "clean\n")
        self.git("add", ".")
        self.git("commit", "-qm", "Initial fixture")

    def git(self, *args):
        return subprocess.run(
            ["git", "-C", str(self.repo), *args], capture_output=True, text=True, check=True
        ).stdout.strip()

    def write(self, path, text):
        target = self.repo / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(text)

    def write_policy(self):
        self.config["source_prefix"] = "source/"
        (self.policy / "guardwords.json").write_text(json.dumps(self.config))
        (self.policy / "private-modules.json").write_text('{"sample":"public"}')

    def scan(self, *args, json_output=True):
        stdout, stderr = io.StringIO(), io.StringIO()
        with (
            mock.patch.dict(os.environ, {}, clear=False),
            mock.patch.object(
                gw.sys,
                "argv",
                [
                    "guardwords",
                    "--repo",
                    str(self.repo),
                    "--policy-dir",
                    str(self.policy),
                    *(["--json"] if json_output else []),
                    *args,
                ],
            ),
            contextlib.redirect_stdout(stdout),
            contextlib.redirect_stderr(stderr),
        ):
            status = gw.main()
        return status, stdout.getvalue(), stderr.getvalue()

    def commit(self):
        self.git("add", ".")
        self.git("commit", "-qm", "Candidate fixture")
        return self.git("rev-parse", "HEAD")

    def test_staged_bytes_cannot_be_hidden_by_unstaged_edit(self):
        self.write("candidate.txt", "synthetic-restricted\n")
        self.git("add", "candidate.txt")
        self.write("candidate.txt", "clean\n")
        status, report, _ = self.scan("--staged")
        self.assertEqual(status, 1)
        self.assertNotIn("synthetic-restricted", report)
        self.assertEqual(
            json.loads(report)["findings"],
            [{"path": "candidate.txt", "line": 1, "severity": "restricted", "rule_id": "rule-1"}],
        )

    def test_unstaged_finding_is_not_part_of_commit(self):
        self.write("clean.txt", "clean staged content\n")
        self.git("add", "clean.txt")
        self.write("clean.txt", "synthetic-restricted\n")
        self.assertEqual(self.scan("--staged")[0], 0)

    def test_source_staged_ignores_existing_findings_but_public_checks_full_file(self):
        self.write("old.txt", "synthetic-restricted\n")
        self.commit()
        self.write("old.txt", "synthetic-restricted\nclean added line\n")
        self.git("add", ".")
        self.assertEqual(self.scan("--staged")[0], 0)
        self.assertEqual(self.scan("--staged", "--public-tree")[0], 1)

    def test_source_staged_added_line_numbers_and_literal_paths(self):
        self.write(":(glob)*.txt", "original\n")
        self.commit()
        self.write(":(glob)*.txt", "original\nsynthetic-restricted\n")
        self.git("add", ".")
        status, report, _ = self.scan("--staged")
        self.assertEqual(status, 1)
        self.assertEqual(json.loads(report)["findings"][0]["line"], 2)

    def test_binary_staged_changes_cannot_hide_findings(self):
        self.write("binary.txt", "\0synthetic-restricted\n")
        self.git("add", ".")
        self.assertEqual(self.scan("--staged")[0], 1)

    def test_carriage_return_cannot_hide_added_text(self):
        self.write("lines.txt", "clean\rsynthetic-restricted\n")
        self.git("add", ".")
        self.assertEqual(self.scan("--staged")[0], 1)

    def test_blob_reads_use_one_batch_process(self):
        for number in range(8):
            self.write(f"file-{number}.txt", "clean\n")
        revision = self.commit()
        popen = gw.subprocess.Popen
        batches = []

        def tracked(arguments, *args, **kwargs):
            if "cat-file" in arguments and "--batch" in arguments:
                batches.append(arguments)
            return popen(arguments, *args, **kwargs)

        with mock.patch.object(gw.subprocess, "Popen", side_effect=tracked):
            self.assertEqual(self.scan("--git-tree", revision)[0], 0)
        self.assertEqual(len(batches), 1)

    def test_line_numbers_match_universal_newlines(self):
        self.write("lines.txt", "first\fstill first\u2028still first\nsynthetic-restricted\n")
        status, report, _ = self.scan("--git-tree", self.commit())
        self.assertEqual(status, 1)
        self.assertEqual(json.loads(report)["findings"][0]["line"], 2)

    def test_full_commit_checks_unchanged_blobs(self):
        self.write("old.txt", "synthetic-restricted\n")
        sha = self.commit()
        self.assertEqual(self.scan("--git-tree", sha)[0], 1)
        self.assertEqual(self.scan("--staged")[0], 0)

    def test_local_commit_triage_can_show_matches_without_public_reporting(self):
        self.write("candidate.txt", "synthetic-restricted\n")
        revision = self.commit()
        with mock.patch.dict(os.environ, {"CI": ""}):
            status, report, _ = self.scan("--git-tree", revision, "--public-tree", "--verbose", json_output=False)
        self.assertEqual(status, 1)
        self.assertIn('"candidate.txt":1: matched "synthetic-restricted"', report)
        self.assertNotIn("synthetic-restricted", self.scan("--git-tree", revision, "--public-tree")[1])
        with mock.patch.dict(os.environ, {"CI": "true"}):
            status, report, error = self.scan("--git-tree", revision, "--public-tree", "--verbose", json_output=False)
        self.assertEqual(status, 2)
        self.assertNotIn("synthetic-restricted", report + error)

    def test_projected_path_scope_ignores_inline_waiver(self):
        self.config = {
            "patterns": [
                {
                    "pattern": "synthetic-\\d+",
                    "severity": "private-lexicon",
                    "is_regex": True,
                    "include_paths": ["source/modules/sample/*"],
                }
            ]
        }
        self.write_policy()
        self.write("modules/sample/a.txt", "synthetic-123 // oss-allow: private-lexicon\nsynthetic-456\n")
        self.write("outside.txt", "synthetic-789\n")
        status, text, _ = self.scan("--git-tree", self.commit(), "--public-tree")
        self.assertEqual(status, 1)
        self.assertEqual(
            json.loads(text)["findings"],
            [
                {"path": "modules/sample/a.txt", "line": line, "severity": "private-lexicon", "rule_id": "rule-1"}
                for line in (1, 2)
            ],
        )

    def test_public_waivers_cannot_clear_any_compliance_severity(self):
        severities = sorted(gw.COMPLIANCE_SEVERITIES)
        self.config = {
            "patterns": [{"pattern": f"synthetic-{severity}", "severity": severity} for severity in severities]
        }
        self.write_policy()
        self.write(
            "candidate.txt", "".join(f"synthetic-{severity} // oss-allow: {severity}\n" for severity in severities)
        )
        self.git("add", ".")
        self.assertEqual(self.scan("--staged")[0], 0)  # Source waivers remain supported.
        staged = self.scan("--staged", "--public-tree")
        revision = self.commit()
        generated = self.root / "generated"
        generated.mkdir()
        (generated / "candidate.txt").write_bytes((self.repo / "candidate.txt").read_bytes())
        for result in (
            staged,
            self.scan("--git-tree", revision, "--public-tree"),
            self.scan("--tree", str(generated), "--public-tree"),
        ):
            self.assertEqual(result[0], 1)
            self.assertEqual({finding["severity"] for finding in json.loads(result[1])["findings"]}, set(severities))

    def test_public_exception_requires_the_approved_path_severity_and_exact_line(self):
        line = "synthetic-marker // oss-allow: private-lexicon reviewed example"
        self.config = {
            "patterns": [{"pattern": "synthetic-marker", "severity": "private-lexicon"}],
            "public_line_exceptions": {
                "private-lexicon": {"source/candidate.txt": [hashlib.sha256(line.encode()).hexdigest()]}
            },
        }
        self.write_policy()
        self.write("candidate.txt", line + "\n")
        self.git("add", ".")
        self.assertEqual(self.scan("--staged", "--public-tree")[0], 0)
        self.assertEqual(self.scan("--git-tree", self.commit(), "--public-tree")[0], 0)
        self.write("candidate.txt", line + " changed\n")
        self.write("copy.txt", line + "\n")
        self.git("add", ".")
        staged = self.scan("--staged", "--public-tree")
        revision = self.commit()
        generated = self.root / "generated"
        shutil.copytree(self.repo, generated, ignore=shutil.ignore_patterns(".git"))
        for result in (
            staged,
            self.scan("--git-tree", revision, "--public-tree"),
            self.scan("--tree", str(generated), "--public-tree"),
        ):
            self.assertEqual(result[0], 1)
            self.assertEqual(
                {finding["path"] for finding in json.loads(result[1])["findings"]}, {"candidate.txt", "copy.txt"}
            )
        self.write("candidate.txt", line + "\n")
        self.config["patterns"][0]["severity"] = "codegen"
        self.write_policy()
        status, report, _ = self.scan("--git-tree", self.commit(), "--public-tree")
        self.assertEqual(status, 1)
        self.assertEqual({finding["severity"] for finding in json.loads(report)["findings"]}, {"codegen"})
        self.config["patterns"][0]["severity"] = "private-lexicon"
        self.config["public_line_exceptions"]["private-lexicon"]["source/synthetic-marker.txt"] = [
            hashlib.sha256(b"synthetic-marker.txt").hexdigest()
        ]
        self.write_policy()
        self.write("synthetic-marker.txt", "clean\n")
        status, report, _ = self.scan("--git-tree", self.commit(), "--public-tree")
        self.assertEqual(status, 1)
        self.assertTrue(
            any(
                finding["path"] == "synthetic-marker.txt" and finding["line"] == 0
                for finding in json.loads(report)["findings"]
            )
        )

    def test_malformed_or_hard_guardword_line_exceptions_fail_closed(self):
        digest = "a" * 64
        for invalid in (
            [],
            {"restricted": {"source/candidate.txt": [digest]}},
            {"private-lexicon": []},
            {"private-lexicon": {"../candidate.txt": [digest]}},
            {"private-lexicon": {"source/candidate.txt": ["invalid"]}},
            {"private-lexicon": {"source/candidate.txt": digest}},
        ):
            self.config["public_line_exceptions"] = invalid
            self.write_policy()
            self.assertEqual(self.scan("--git-tree", self.git("rev-parse", "HEAD"), "--public-tree")[0], 2)

    def test_public_paths_cannot_reuse_internal_exclusions(self):
        internal = [
            "workflow_scripts/example.txt",
            "tools/oss/projection/example.txt",
            "tools/mcp-maestro/example.txt",
            "ci/oss-compliance/example.txt",
            "ci/guardwords.json",
        ]
        self.config["exclude_paths"] = [
            "workflow_scripts/**",
            "tools/oss/projection/**",
            "tools/mcp-maestro/**",
            "ci/oss-compliance/**",
            "ci/guardwords.json",
            "MODULE.bazel.lock",
            "pnpm-lock.yaml",
            "**/node_modules/**",
            "source/third_party/vendor/**",
        ]
        self.write_policy()
        for path in internal:
            self.write(path, "synthetic-restricted\n")
        self.git("add", ".")
        self.assertEqual(self.scan("--staged")[0], 0)
        for path in ["MODULE.bazel.lock", "pnpm-lock.yaml", "node_modules/example/a.txt", "third_party/vendor/a.txt"]:
            self.write(path, "synthetic-restricted\n")
        self.git("add", ".")
        staged = self.scan("--staged", "--public-tree")
        revision = self.commit()
        generated = self.root / "generated"
        shutil.copytree(self.repo, generated, ignore=shutil.ignore_patterns(".git"))
        for result in [
            staged,
            self.scan("--git-tree", revision, "--public-tree"),
            self.scan("--tree", str(generated), "--public-tree"),
        ]:
            self.assertEqual(result[0], 1)
            self.assertEqual({finding["path"] for finding in json.loads(result[1])["findings"]}, set(internal))

    def test_oversized_blob_is_rejected_before_reading_payload(self):
        process = mock.MagicMock()
        process.stdout.readline.return_value = b"a" * 40 + b" blob 17\n"
        process.wait.return_value = 0
        with mock.patch.object(gw.subprocess, "Popen") as popen, mock.patch.object(gw, "MAX_BLOB_BYTES", 16):
            popen.return_value.__enter__.return_value = process
            with self.assertRaises(ValueError):
                list(gw.git_blobs(self.repo, [("file.txt", "source/file.txt", "a" * 40)]))
        process.stdout.read.assert_not_called()

    def test_blob_size_boundary_fails_closed_without_candidate_text(self):
        for size in (16, 17):
            self.write("size.txt", "x" * size)
            self.git("add", ".")
            with mock.patch.object(gw, "MAX_BLOB_BYTES", 16):
                status, report, errors = self.scan("--staged", "--public-tree")
            self.assertEqual(status, 0 if size == 16 else 2)
            self.assertNotIn("x" * size, report + errors)

    def test_total_size_file_and_finding_limits_fail_closed(self):
        self.write("a.txt", "synthetic-restricted\n")
        self.write("b.txt", "synthetic-restricted\n")
        revision = self.commit()
        generated = self.root / "generated"
        shutil.copytree(self.repo, generated, ignore=shutil.ignore_patterns(".git"))
        for limit, value in [("MAX_TOTAL_BLOB_BYTES", 8), ("MAX_SCAN_FILES", 1), ("MAX_FINDINGS", 1)]:
            with self.subTest(limit=limit), mock.patch.object(gw, limit, value):
                for args in [("--git-tree", revision), ("--tree", str(generated))]:
                    status, report, errors = self.scan(*args, "--public-tree")
                    self.assertEqual(status, 2)
                    self.assertNotIn("synthetic-restricted", report + errors)

    def test_newline_heavy_blobs_fail_before_building_unbounded_line_lists(self):
        self.write("lines.txt", "clean\n" * 3)
        self.git("add", ".")
        with mock.patch.object(gw, "MAX_BLOB_LINES", 2):
            self.assertEqual(self.scan("--staged")[0], 2)
            self.assertEqual(self.scan("--staged", "--public-tree")[0], 2)
        revision = self.commit()
        with mock.patch.object(gw, "MAX_BLOB_LINES", 2):
            self.assertEqual(self.scan("--git-tree", revision, "--public-tree")[0], 2)

    def test_public_default_covers_each_configured_source_root(self):
        self.config["patterns"].append({"pattern": "synthetic-public", "module_class": "public"})
        self.config["module_roots"] = ["source-private/modules/", "source-public/modules/"]
        self.write_policy()
        for root in self.config["module_roots"]:
            self.write(root + "sample/a.txt", "clean\n")
            self.write(root + "unknown/a.txt", "synthetic-public\n")
        self.git("add", ".")
        tree = self.root / "tree"
        tree.mkdir()
        for root in ("source-private", "source-public"):
            shutil.copytree(self.repo / root, tree / root)
        for mode in ("--staged", "--git-tree", "--tree"):
            arguments = (mode,) if mode == "--staged" else (mode, self.commit() if mode == "--git-tree" else str(tree))
            with self.subTest(arguments=arguments):
                status, report, _ = self.scan(*arguments)
                self.assertEqual(status, 1)
                self.assertEqual(
                    {finding["path"] for finding in json.loads(report)["findings"]},
                    {root + "unknown/a.txt" for root in self.config["module_roots"]},
                )

    def test_public_default_uses_projected_root(self):
        self.config["patterns"].append({"pattern": "synthetic-public", "module_class": "public"})
        self.config["module_roots"] = ["source-private/modules/", "source-public/modules/"]
        self.write_policy()
        self.write("modules/unknown/a.txt", "synthetic-public\n")
        status, report, _ = self.scan("--git-tree", self.commit(), "--public-tree")
        self.assertEqual(status, 1)
        self.assertEqual(json.loads(report)["findings"][0]["path"], "modules/unknown/a.txt")

    def test_invalid_source_module_roots_fail_closed(self):
        for roots in [[], "modules/", [None], ["../modules/"], ["/modules/"], ["modules"], ["./modules/"]]:
            with self.subTest(roots=roots):
                self.config["module_roots"] = roots
                self.write_policy()
                self.assertEqual(self.scan("--staged")[0], 2)

    def test_filename_and_symlink_target_are_scanned(self):
        self.write("synthetic-restricted.txt", "clean\n")
        (self.repo / "link").symlink_to("synthetic-restricted-target")
        status, report, _ = self.scan("--git-tree", self.commit())
        self.assertEqual(status, 1)
        findings = json.loads(report)["findings"]
        self.assertIn(
            {"path": "synthetic-restricted.txt", "line": 0, "severity": "restricted", "rule_id": "rule-1"}, findings
        )
        self.assertIn({"path": "link", "line": 1, "severity": "restricted", "rule_id": "rule-1"}, findings)

    def test_does_not_follow_symlink_or_execute_candidate_python(self):
        private = self.root / "private"
        private.write_text("synthetic-restricted\n")
        (self.repo / "link").symlink_to(private)
        self.write("sitecustomize.py", "raise RuntimeError('candidate code must not execute')\n")
        sha = self.commit()
        self.assertEqual(self.scan("--git-tree", sha)[0], 0)
        result = subprocess.run(
            [
                gw.sys.executable,
                "-I",
                gw.git_mode_main.__code__.co_filename,
                "--git-tree",
                sha,
                "--repo",
                str(self.repo),
                "--policy-dir",
                str(self.policy),
                "--json",
            ],
            cwd=self.repo,
            capture_output=True,
            text=True,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout)["findings"], [])

    def test_missing_policy_and_bad_regex_fail_without_private_details(self):
        (self.policy / "private-modules.json").unlink()
        self.assertEqual(self.scan("--git-tree", self.git("rev-parse", "HEAD"))[0], 2)
        self.assertEqual(self.scan("--staged", "--skip-if-policy-unavailable")[0], 0)
        self.config["patterns"][0].update(pattern="[synthetic-private-error", is_regex=True)
        self.write_policy()
        status, out, err = self.scan("--staged", "--skip-if-policy-unavailable")
        self.assertEqual(status, 2)
        self.assertNotIn("synthetic-private-error", out + err)

    def test_invalid_sha_and_optional_ci_policy_fail(self):
        self.assertEqual(self.scan("--git-tree", "main")[0], 2)
        self.assertEqual(self.scan("--git-tree", self.git("rev-parse", "HEAD"), "--skip-if-policy-unavailable")[0], 2)

    def test_new_module_needs_no_policy_update(self):
        self.write("modules/newmodule/a.txt", "clean\n")
        revision = self.commit()
        self.assertEqual(self.scan("--git-tree", revision, "--public-tree")[0], 0)
        self.write("modules/newmodule/a.txt", "synthetic-restricted\n")
        self.git("add", ".")
        self.assertEqual(self.scan("--staged", "--public-tree")[0], 1)
        self.assertEqual(self.scan("--git-tree", self.commit(), "--public-tree")[0], 1)

    def test_gitlink_fails(self):
        sha = self.git("rev-parse", "HEAD")
        self.git("update-index", "--add", "--cacheinfo", f"160000,{sha},submodule")
        self.assertEqual(self.scan("--staged")[0], 2)

    def test_generated_directory_matches_complete_commit_scan(self):
        generated = self.root / "generated"
        generated.mkdir()
        self.write(".gitignore", "ignored.txt\n")
        self.write("ignored.txt", "synthetic-restricted\n")
        self.write(".gitattributes", "*.txt filter=fixture\n")
        self.write("synthetic-restricted.txt", "clean\n")
        self.write("modules/unclassified/a.txt", "clean\n")
        self.write("MANIFEST.sha256", "synthetic-restricted manifest entry\n")
        (self.repo / "link").symlink_to("synthetic-restricted-target")
        private = self.root / "private"
        private.write_text("synthetic-restricted\n")
        (self.repo / "external").symlink_to(private)
        for path in self.repo.iterdir():
            if path.name != ".git":
                if path.is_symlink():
                    (generated / path.name).symlink_to(os.readlink(path))
                elif path.is_dir():
                    shutil.copytree(path, generated / path.name)
                else:
                    shutil.copyfile(path, generated / path.name)
        self.git("add", "-f", "ignored.txt")
        revision = self.commit()
        expected = self.scan("--git-tree", revision, "--public-tree")
        before = sorted(path.relative_to(generated).as_posix() for path in generated.rglob("*"))
        actual = self.scan("--tree", str(generated), "--public-tree")
        self.assertEqual(actual, expected)
        self.assertEqual(before, sorted(path.relative_to(generated).as_posix() for path in generated.rglob("*")))
        findings = json.loads(actual[1])["findings"]
        self.assertIn("ignored.txt", {finding["path"] for finding in findings})
        self.assertNotIn("external", {finding["path"] for finding in findings})

    def test_directory_snapshot_never_runs_filters_or_hooks(self):
        generated = self.root / "generated"
        generated.mkdir()
        (generated / ".gitattributes").write_text("*.txt filter=fixture\n")
        (generated / "finding.txt").write_text("synthetic-restricted\n")
        marker = self.root / "executed"
        config = self.root / "gitconfig"
        hooks = self.root / "hooks"
        hooks.mkdir()
        hook = hooks / "pre-commit"
        hook.write_text(f"#!/bin/sh\ntouch '{marker}'\n")
        hook.chmod(0o755)
        config.write_text(
            f"[filter \"fixture\"]\nclean = touch '{marker}'\nrequired = true\n"
            f"[core]\nhooksPath = {hooks}\nautocrlf = true\n"
        )
        with mock.patch.dict(os.environ, {"GIT_CONFIG_GLOBAL": str(config), "GIT_CONFIG_NOSYSTEM": "1"}):
            self.assertEqual(self.scan("--tree", str(generated), "--public-tree")[0], 1)
        self.assertFalse(marker.exists())

    def test_directory_read_errors_and_special_files_fail_closed(self):
        generated = self.root / "generated"
        generated.mkdir()
        candidate = generated / "unreadable.txt"
        candidate.write_text("synthetic-restricted\n")
        read_bytes = Path.read_bytes

        def unreadable(path):
            if path == candidate:
                raise OSError("synthetic read failure")
            return read_bytes(path)

        with mock.patch.object(Path, "read_bytes", unreadable):
            self.assertEqual(self.scan("--tree", str(generated), "--public-tree")[0], 2)
        candidate.unlink()
        if hasattr(os, "mkfifo"):
            os.mkfifo(candidate)
            self.assertEqual(self.scan("--tree", str(generated), "--public-tree")[0], 2)


if __name__ == "__main__":
    unittest.main()
