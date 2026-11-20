#!/usr/bin/env python3
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Check immutable candidate selection and fail-closed public reporting."""

import contextlib
import hashlib
import io
import json
import os
import subprocess
import tempfile
import unittest
import urllib.error
from pathlib import Path
from unittest import mock

import guardwords_github as gh
import guardwords_scan as scan

REPO = "example/project"
SHA = "a" * 40
EVENT = {"repository": {"full_name": REPO, "default_branch": "main"}}


def policy_lock(files):
    manifest = "".join(f"{digest}  {name}\n" for name, digest in sorted(files.items())).encode()
    return {"digest": hashlib.sha256(manifest).hexdigest(), "files": files}


class Candidates(unittest.TestCase):
    def test_dispatch_defaults_to_generic_report_for_any_candidate(self):
        for inputs in ({"commit_sha": SHA}, {}):
            with mock.patch.dict(os.environ, {"GITHUB_SHA": SHA}), mock.patch.object(gh, "api", return_value={}):
                self.assertEqual(gh.candidate(REPO, "workflow_dispatch", {**EVENT, "inputs": inputs}), (SHA, False))

    def test_direct_fork_pr_cannot_query_catalog(self):
        event = {**EVENT, "number": 17, "pull_request": {"head": {"sha": SHA}}}
        with mock.patch.object(gh, "api") as api, self.assertRaises(ValueError):
            gh.candidate(REPO, "pull_request_target", event)
        api.assert_not_called()

    def test_mirror_requires_approval_bot_and_current_exact_head(self):
        run = {
            "repository": {"full_name": REPO},
            "path": gh.REQUEST_PATH,
            "status": "completed",
            "event": "push",
            "head_branch": "pull-request/17",
            "head_sha": SHA,
            "actor": {"type": "Bot", "id": 123},
        }
        pr = {
            "base": {"repo": {"full_name": REPO}},
            "head": {"sha": SHA},
            "state": "open",
            "author_association": "NONE",
        }
        event = {**EVENT, "workflow_run": {"id": 42}}
        ref = {"object": {"sha": SHA}}
        with mock.patch.dict(os.environ, {"APPROVAL_BOT_ID": "123"}):
            with mock.patch.object(gh, "api", side_effect=[run, pr, ref, {}]):
                self.assertEqual(gh.candidate(REPO, "workflow_run", event), (SHA, False))
            for actor in [{"type": "User", "id": 123}, {"type": "Bot", "id": 456}]:
                with mock.patch.object(gh, "api", return_value={**run, "actor": actor}), self.assertRaises(ValueError):
                    gh.candidate(REPO, "workflow_run", event)
            for old_pr, old_ref in [
                ({**pr, "head": {"sha": "b" * 40}}, ref),
                (pr, {"object": {"sha": "b" * 40}}),
                ({**pr, "state": "closed"}, ref),
            ]:
                with mock.patch.object(gh, "api", side_effect=[run, old_pr, old_ref]):
                    self.assertIsNone(gh.candidate(REPO, "workflow_run", event))
            with mock.patch.object(gh, "api", side_effect=[run, {**pr, "author_association": "MEMBER"}, ref, {}]):
                self.assertEqual(gh.candidate(REPO, "workflow_run", event), (SHA, True))
        with (
            mock.patch.dict(os.environ, {"APPROVAL_BOT_ID": ""}),
            mock.patch.object(gh, "api", return_value=run),
            self.assertRaises(ValueError),
        ):
            gh.candidate(REPO, "workflow_run", event)

    def test_prepare_does_not_require_policy_before_starting_check(self):
        with tempfile.TemporaryDirectory() as temporary:
            event = Path(temporary) / "event.json"
            event.write_text(json.dumps(EVENT))
            output = Path(temporary) / "output"
            with (
                mock.patch.dict(
                    os.environ,
                    {
                        "GITHUB_EVENT_PATH": str(event),
                        "GITHUB_OUTPUT": str(output),
                        "GITHUB_EVENT_NAME": "workflow_run",
                        "POLICY_REPOSITORY": "",
                    },
                ),
                mock.patch.object(gh, "candidate", return_value=(SHA, False)),
            ):
                gh.prepare(REPO)
                self.assertIn("candidate_sha=" + SHA, output.read_text())

    def test_request_metadata_cannot_select_arbitrary_workflow_or_sha(self):
        run = {
            "repository": {"full_name": REPO},
            "path": gh.REQUEST_PATH,
            "status": "completed",
            "event": "merge_group",
            "head_branch": "gh-readonly-queue/main/pr-17",
            "head_sha": SHA,
        }
        event = {**EVENT, "workflow_run": {"id": 42, "head_sha": "b" * 40}}
        with mock.patch.object(gh, "api", side_effect=[run, {"object": {"sha": SHA}}, {}]):
            self.assertEqual(gh.candidate(REPO, "workflow_run", event), (SHA, False))
        for key, value in [
            ("event", "pull_request"),
            ("path", ".github/workflows/untrusted.yml"),
            ("head_branch", "feature"),
        ]:
            with (
                self.subTest(key=key),
                mock.patch.object(gh, "api", return_value={**run, key: value}),
                self.assertRaises(ValueError),
            ):
                gh.candidate(REPO, "workflow_run", event)

    def test_default_branch_push_audit(self):
        run = {
            "repository": {"full_name": REPO},
            "path": gh.REQUEST_PATH,
            "status": "completed",
            "event": "push",
            "head_branch": "main",
            "head_sha": SHA,
        }
        with mock.patch.object(gh, "api", side_effect=[run, {"object": {"sha": SHA}}, {}]):
            self.assertEqual(gh.candidate(REPO, "workflow_run", {**EVENT, "workflow_run": {"id": 42}}), (SHA, True))

    def test_native_branches_get_checks_before_queue_admission(self):
        for branch in ("oss/projection", "feat/example"):
            run = {
                "repository": {"full_name": REPO},
                "path": gh.REQUEST_PATH,
                "status": "completed",
                "event": "push",
                "head_branch": branch,
                "head_sha": SHA,
            }
            with mock.patch.object(gh, "api", side_effect=[run, {"object": {"sha": SHA}}, {}]) as api:
                self.assertEqual(
                    gh.candidate(REPO, "workflow_run", {**EVENT, "workflow_run": {"id": 42}}), (SHA, False)
                )
                self.assertEqual(api.call_args_list[1].args, (REPO, f"git/ref/heads/{branch}"))

    def test_superseded_or_deleted_native_and_queue_requests_are_skipped(self):
        for kind, branch in (("push", "oss/projection"), ("merge_group", "gh-readonly-queue/main/pr-17")):
            run = {
                "repository": {"full_name": REPO},
                "path": gh.REQUEST_PATH,
                "status": "completed",
                "event": kind,
                "head_branch": branch,
                "head_sha": SHA,
            }
            for ref in (
                {"object": {"sha": "b" * 40}},
                urllib.error.HTTPError("https://api.github.com/", 404, "missing", {}, None),
            ):
                with mock.patch.object(gh, "api", side_effect=[run, ref]):
                    self.assertIsNone(gh.candidate(REPO, "workflow_run", {**EVENT, "workflow_run": {"id": 42}}))

    def test_queue_validation_requires_the_default_branch_and_merge_group_event(self):
        for kind, branch in (
            ("merge_group", "gh-readonly-queue/other/pr-17"),
            ("push", "gh-readonly-queue/main/pr-17"),
            ("push", "pull-request/not-a-number"),
        ):
            run = {
                "repository": {"full_name": REPO},
                "path": gh.REQUEST_PATH,
                "status": "completed",
                "event": kind,
                "head_branch": branch,
                "head_sha": SHA,
            }
            with mock.patch.object(gh, "api", return_value=run), self.assertRaises(ValueError):
                gh.candidate(REPO, "workflow_run", {**EVENT, "workflow_run": {"id": 42}})

    def test_ref_api_failure_is_not_a_superseded_request(self):
        with (
            mock.patch.object(
                gh, "api", side_effect=urllib.error.HTTPError("https://api.github.com/", 403, "forbidden", {}, None)
            ),
            self.assertRaises(gh.RequestUnavailable),
        ):
            gh.current_ref(REPO, "oss/projection", SHA)

    def test_transient_request_reads_retry_and_recover(self):
        error = urllib.error.HTTPError("https://api.github.com/", 503, "synthetic", {}, None)
        with (
            mock.patch.object(gh, "api", side_effect=[error, {"object": {"sha": SHA}}]) as api,
            mock.patch.object(gh.time, "sleep"),
        ):
            self.assertTrue(gh.current_ref(REPO, "oss/projection", SHA))
        self.assertEqual(api.call_count, 2)

    def test_verified_request_failure_gets_a_generic_terminal_check(self):
        for kind, branch in [
            ("push", "oss/projection"),
            ("merge_group", "gh-readonly-queue/main/pr-17"),
            ("push", "pull-request/17"),
        ]:
            with self.subTest(branch=branch), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                event = root / "event.json"
                output = root / "output"
                event.write_text(json.dumps({**EVENT, "workflow_run": {"id": 42}}))
                run = {
                    "repository": {"full_name": REPO},
                    "path": gh.REQUEST_PATH,
                    "status": "completed",
                    "event": kind,
                    "head_branch": branch,
                    "head_sha": SHA,
                    "actor": {"type": "Bot", "id": 123},
                }
                checks = []
                reads = []

                def api(repository, resource, body=None, method=None):
                    reads.append(resource)
                    if resource == "actions/runs/42":
                        return run
                    if resource == "pulls/17":
                        return {"base": {"repo": {"full_name": REPO}}, "state": "open", "head": {"sha": SHA}}
                    if resource.startswith("git/ref/"):
                        raise urllib.error.URLError("synthetic-private-value")
                    if resource.startswith("check-runs"):
                        checks.append(body)
                        return {"id": 3}
                    raise AssertionError("unexpected controller operation")

                stdout = io.StringIO()
                with (
                    mock.patch.dict(
                        os.environ,
                        {
                            "GITHUB_EVENT_PATH": str(event),
                            "GITHUB_OUTPUT": str(output),
                            "GITHUB_EVENT_NAME": "workflow_run",
                            "GITHUB_RUN_ID": "42",
                            "APPROVAL_BOT_ID": "123",
                            "CANDIDATE_SHA": SHA,
                            "CHECK_ID": "3",
                            "SCAN_STATUS": "",
                        },
                    ),
                    mock.patch.object(gh, "api", side_effect=api),
                    mock.patch.object(gh.time, "sleep"),
                    contextlib.redirect_stdout(stdout),
                ):
                    gh.prepare(REPO)
                    values = dict(line.split("=", 1) for line in output.read_text().splitlines())
                    self.assertEqual(
                        values, {"candidate_sha": SHA, "detailed_report": "false", "request_failed": "true"}
                    )
                    gh.start(REPO)
                    gh.finish(REPO)
                self.assertEqual([body["status"] for body in checks], ["in_progress", "completed"])
                self.assertEqual(checks[-1]["conclusion"], "failure")
                self.assertNotIn("annotations", checks[-1]["output"])
                self.assertEqual(sum(resource.startswith("git/ref/") for resource in reads), 3)
                self.assertNotIn("synthetic-private-value", stdout.getvalue() + json.dumps(checks))

    def test_unapproved_request_is_rejected_without_a_reporting_candidate(self):
        with tempfile.TemporaryDirectory() as temporary:
            event = Path(temporary) / "event.json"
            output = Path(temporary) / "output"
            event.write_text(json.dumps({**EVENT, "workflow_run": {"id": 42}}))
            run = {
                "repository": {"full_name": REPO},
                "path": gh.REQUEST_PATH,
                "status": "completed",
                "event": "push",
                "head_branch": "pull-request/17",
                "head_sha": SHA,
                "actor": {"type": "User", "id": 123},
            }
            with (
                mock.patch.dict(
                    os.environ,
                    {
                        "GITHUB_EVENT_PATH": str(event),
                        "GITHUB_OUTPUT": str(output),
                        "GITHUB_EVENT_NAME": "workflow_run",
                        "APPROVAL_BOT_ID": "123",
                    },
                ),
                mock.patch.object(gh, "api", return_value=run) as api,
                self.assertRaises(ValueError),
            ):
                gh.prepare(REPO)
            self.assertFalse(output.exists())
            self.assertEqual(api.call_count, 1)


class PolicySelection(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.publication = "d" * 40
        self.repo = self.root / "candidate"
        self.repo.mkdir()
        self.git("init", "-q")
        self.git("config", "user.name", "Fixture")
        self.git("config", "user.email", "fixture@example.invalid")
        self.baseline = policy_lock({name: "a" * 64 for name in ("guardwords.json", "private-modules.json")})
        self.updated = policy_lock({**self.baseline["files"], "private-modules.json": "b" * 64})
        self.lock_path = self.repo / gh.POLICY_PATH
        self.lock_path.parent.mkdir()

    def git(self, *args):
        return (
            subprocess.run(["git", "-C", str(self.repo), *args], check=True, capture_output=True)
            .stdout.decode()
            .strip()
        )

    def commit(self, lock):
        self.lock_path.write_text(json.dumps(lock))
        self.git("add", ".")
        self.git("-c", "commit.gpgsign=false", "commit", "-qm", "Synthetic policy fixture")
        return self.git("rev-parse", "HEAD")

    def selected(self, sha):
        with (
            mock.patch.dict(
                os.environ,
                {
                    "CANDIDATE_SHA": sha,
                    "CANDIDATE_DIRECTORY": str(self.repo),
                    "POLICY_REPOSITORY": "example/policy",
                    "POLICY_REVISION": "untrusted-override",
                },
            ),
            mock.patch.object(gh, "policy_lock", return_value=self.baseline),
            mock.patch.object(gh, "policy_publication", return_value=self.publication),
            mock.patch.object(gh, "output") as output,
        ):
            gh.load_policy(REPO)
        return output.call_args.kwargs["policy_revision"]

    def test_unchanged_candidate_uses_baseline_snapshot(self):
        sha = self.commit(self.baseline)
        self.assertEqual(self.selected(sha), f"refs/heads/snapshots/{self.baseline['digest']}")

    def test_changed_policy_requires_repository_and_baseline_specific_approval(self):
        sha = self.commit(self.updated)
        expected = f"refs/heads/approvals/{REPO}/{self.baseline['digest']}/{self.updated['digest']}/{self.publication}"
        self.assertEqual(self.selected(sha), expected)
        # A newer baseline cannot reuse an approval issued for the old baseline.
        self.baseline = policy_lock({name: "c" * 64 for name in self.baseline["files"]})
        self.assertNotEqual(self.selected(sha), expected)

    def test_superseded_publication_cannot_reuse_a_historical_approval(self):
        sha = self.commit(self.updated)
        abandoned = self.selected(sha)
        self.publication = "e" * 40
        self.assertNotEqual(self.selected(sha), abandoned)
        self.assertTrue(self.selected(sha).endswith("/" + self.publication))

    def test_policy_publication_requires_the_exact_live_branch_commit(self):
        ref = {"ref": "refs/heads/policy/approved", "object": {"type": "commit", "sha": self.publication}}
        with mock.patch.dict(os.environ, {"CANDIDATE_SHA": SHA}), mock.patch.object(gh, "api", return_value=ref) as api:
            self.assertEqual(gh.policy_publication(REPO), self.publication)
            self.assertEqual(api.call_args.args[1], "git/ref/heads/policy%2Fapproved")
            for invalid in (
                {**ref, "ref": "refs/heads/other"},
                {**ref, "object": {"type": "tag", "sha": self.publication}},
                {**ref, "object": {"type": "commit", "sha": "invalid"}},
            ):
                api.return_value = invalid
                with self.assertRaises(ValueError):
                    gh.policy_publication(REPO)

    def test_working_tree_cannot_replace_the_candidate_lock(self):
        sha = self.commit(self.updated)
        self.lock_path.write_text(json.dumps(self.baseline))
        self.assertEqual(
            self.selected(sha),
            f"refs/heads/approvals/{REPO}/{self.baseline['digest']}/{self.updated['digest']}/{self.publication}",
        )

    def test_combined_queue_commit_uses_its_own_lock_and_check_sha(self):
        self.commit(self.baseline)
        self.git("checkout", "-qb", "feature")
        self.commit(self.updated)
        self.git("checkout", "-q", "-")
        self.git("-c", "commit.gpgsign=false", "merge", "--no-ff", "feature", "-m", "Synthetic merge group")
        sha = self.git("rev-parse", "HEAD")
        self.assertEqual(
            self.selected(sha),
            f"refs/heads/approvals/{REPO}/{self.baseline['digest']}/{self.updated['digest']}/{self.publication}",
        )
        with (
            mock.patch.dict(os.environ, {"CANDIDATE_SHA": sha, "GITHUB_RUN_ID": "42"}),
            mock.patch.object(gh, "api", return_value={"id": 3}) as api,
            mock.patch.object(gh, "output"),
        ):
            gh.start(REPO)
        self.assertEqual(api.call_args.args[2]["head_sha"], sha)

    def test_candidate_lock_must_be_a_valid_regular_git_blob(self):
        sha = self.commit(self.updated)
        self.lock_path.unlink()
        self.lock_path.symlink_to("../../outside.json")
        self.git("add", ".")
        self.git("-c", "commit.gpgsign=false", "commit", "-qm", "Synthetic symlink")
        with self.assertRaises(ValueError):
            self.selected(self.git("rev-parse", "HEAD"))
        self.lock_path.unlink()
        invalid = {**self.updated, "digest": "f" * 64}
        with self.assertRaises(ValueError):
            self.selected(self.commit(invalid))

    def test_new_module_uses_existing_policy_snapshot(self):
        self.commit(self.baseline)
        module = self.repo / "modules/example/example.txt"
        module.parent.mkdir(parents=True)
        module.write_text("A public example module.\n")
        sha = self.commit(self.baseline)
        self.assertEqual(self.selected(sha), f"refs/heads/snapshots/{self.baseline['digest']}")
        findings, _ = scan.scan_git_objects(self.repo, sha, [], [], {}, True)
        self.assertEqual(findings, [])

    def test_private_module_cleanup_can_land_with_policy_update_without_executing_candidate_code(self):
        policy = self.root / "policy"
        policy.mkdir()
        config = (
            b'{"patterns":[{"pattern":"synthetic-surface","severity":"private-surface","module_class":"private"}]}\n'
        )
        (policy / "guardwords.json").write_bytes(config)
        old_registry = b'{"example":"private"}\n'
        new_registry = b'{"example":"public"}\n'
        self.baseline = policy_lock(
            {
                "guardwords.json": hashlib.sha256(config).hexdigest(),
                "private-modules.json": hashlib.sha256(old_registry).hexdigest(),
            }
        )
        self.updated = policy_lock(
            {**self.baseline["files"], "private-modules.json": hashlib.sha256(new_registry).hexdigest()}
        )
        self.commit(self.baseline)
        module = self.repo / "modules/example/example.txt"
        module.parent.mkdir(parents=True)
        module.write_text("synthetic-surface\n")
        sha = self.commit(self.updated)
        patterns, excludes = scan.load_config(policy / "guardwords.json", tree_mode=True)
        findings, _ = scan.scan_git_objects(self.repo, sha, patterns, excludes, {"example": "private"}, True)
        self.assertEqual(len(findings), 1)  # Cleanup still needs a reviewed policy update.
        self.assertEqual(
            self.selected(sha),
            f"refs/heads/approvals/{REPO}/{self.baseline['digest']}/{self.updated['digest']}/{self.publication}",
        )
        (policy / "private-modules.json").write_bytes(new_registry)
        # Controller verification is against the committed candidate lock, not
        # the old default-branch lock. Candidate working-tree edits cannot alter it.
        self.lock_path.write_text("invalid working-tree lock")
        with mock.patch.dict(
            os.environ, {"CANDIDATE_SHA": sha, "CANDIDATE_DIRECTORY": str(self.repo), "POLICY_DIRECTORY": str(policy)}
        ):
            gh.verify_policy(REPO)
        findings, _ = scan.scan_git_objects(
            self.repo,
            sha,
            patterns,
            excludes,
            scan.load_registry(policy / "private-modules.json"),
            True,
        )
        self.assertEqual(findings, [])


class Reporting(unittest.TestCase):
    def test_publish_uses_current_snapshot_and_rejects_other_catalog_bytes(self):
        with tempfile.TemporaryDirectory() as temporary:
            policy = Path(temporary)
            files = {}
            for name in ("guardwords.json", "private-modules.json"):
                (policy / name).write_bytes(b"synthetic current policy")
                files[name] = hashlib.sha256((policy / name).read_bytes()).hexdigest()
            lock = policy_lock(files)
            with (
                mock.patch.dict(os.environ, {"POLICY_REPOSITORY": "example/policy", "POLICY_DIRECTORY": str(policy)}),
                mock.patch.object(gh, "policy_lock", return_value=lock),
                mock.patch.object(gh, "candidate_policy_lock", side_effect=AssertionError("release lock is untrusted")),
                mock.patch.object(gh, "output") as output,
            ):
                gh.load_publish_policy(REPO)
                self.assertEqual(output.call_args.kwargs["policy_revision"], f"refs/heads/snapshots/{lock['digest']}")
                gh.verify_publish_policy(REPO)
                (policy / "guardwords.json").write_bytes(b"old release policy")
                with self.assertRaises(ValueError):
                    gh.verify_publish_policy(REPO)

    def test_clean_scan_fails_if_policy_publication_moves_or_cannot_be_verified(self):
        for current in ("e" * 40, urllib.error.URLError("synthetic-private-error")):
            with (
                mock.patch.dict(
                    os.environ, {"CHECK_ID": "3", "POLICY_PUBLICATION_SHA": "d" * 40, "POLICY_READ_TOKEN": "read-token"}
                ),
                mock.patch.object(gh, "scan_output", return_value=("success", {"title": "Clean"})),
                mock.patch.object(
                    gh,
                    "policy_publication",
                    side_effect=current if isinstance(current, Exception) else None,
                    return_value=current,
                ),
                mock.patch.object(gh, "api", return_value={}) as api,
                self.assertRaises(ValueError),
            ):
                gh.finish(REPO)
            body = api.call_args.args[2]
            self.assertEqual(body["conclusion"], "failure")
            self.assertNotIn("synthetic-private-error", json.dumps(body))

    def test_current_publication_is_rechecked_with_read_only_credentials(self):
        with (
            mock.patch.dict(
                os.environ, {"CHECK_ID": "3", "POLICY_PUBLICATION_SHA": "d" * 40, "POLICY_READ_TOKEN": "read-token"}
            ),
            mock.patch.object(gh, "scan_output", return_value=("success", {"title": "Clean"})),
            mock.patch.object(gh, "policy_publication", return_value="d" * 40) as publication,
            mock.patch.object(gh, "api", return_value={}) as api,
        ):
            gh.finish(REPO)
        publication.assert_called_once_with(REPO, token="read-token")
        self.assertEqual(api.call_args.args[2]["conclusion"], "success")

    def report(self, status, findings):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "report.json"
            path.write_text(json.dumps({"scanned_files": 3, "findings": findings}))
            with (
                mock.patch.dict(
                    os.environ,
                    {
                        "SCAN_STATUS": status,
                        "SCAN_REPORT": str(path),
                        "CHECK_ID": "3",
                        "POLICY_REVISION": SHA,
                        "GH_TOKEN": "synthetic-token",
                        "DETAILED_REPORT": "true",
                    },
                ),
                mock.patch.object(gh, "api", return_value={}) as send,
            ):
                gh.finish(REPO)
                return send.call_args.args[2]

    def test_findings_fail_and_are_redacted(self):
        body = self.report(
            "1", [{"path": "file.txt", "line": 0, "severity": "restricted", "match_text": "synthetic-private-value"}]
        )
        self.assertEqual(body["conclusion"], "failure")
        self.assertNotIn("synthetic-private-value", json.dumps(body))
        self.assertEqual(body["output"]["annotations"][0]["start_line"], 1)

    def test_clean_success_and_missing_scan_failure(self):
        self.assertEqual(self.report("0", [])["conclusion"], "success")
        self.assertEqual(self.report("", [])["conclusion"], "failure")
        self.assertEqual(self.report("2", [])["conclusion"], "failure")
        self.assertEqual(self.report("0", [{"path": "bad"}])["conclusion"], "failure")

    def test_policy_lock_rejects_different_catalog_bytes(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            policy = root / "policy"
            policy.mkdir()
            lock = {}
            for name in ("guardwords.json", "private-modules.json"):
                (policy / name).write_bytes(b"synthetic policy")
                lock[name] = hashlib.sha256(b"synthetic policy").hexdigest()
            (root / "guardwords-policy.json").write_text(json.dumps(policy_lock(lock)))
            with (
                mock.patch.object(gh, "__file__", str(root / "scripts" / "guardwords_github.py")),
                mock.patch.object(gh, "candidate_policy_lock", return_value=policy_lock(lock)),
                mock.patch.dict(os.environ, {"POLICY_DIRECTORY": str(policy)}),
            ):
                gh.verify_policy(REPO)
                (policy / "guardwords.json").write_bytes(b"different policy")
                with self.assertRaises(ValueError):
                    gh.verify_policy(REPO)

    def test_policy_snapshot_ref_comes_from_trusted_lock_not_environment(self):
        lock = policy_lock({name: "c" * 64 for name in ("guardwords.json", "private-modules.json")})
        with (
            mock.patch.dict(os.environ, {"POLICY_REPOSITORY": "example/policy", "POLICY_REVISION": "b" * 40}),
            mock.patch.object(gh, "policy_lock", return_value=lock),
            mock.patch.object(gh, "candidate_policy_lock", return_value=lock),
            mock.patch.object(gh, "output") as output,
        ):
            gh.load_policy(REPO)
            self.assertEqual(output.call_args.kwargs["policy_revision"], f"refs/heads/snapshots/{lock['digest']}")

    def test_policy_lock_requires_valid_canonical_manifest_digest(self):
        files = {name: "c" * 64 for name in ("guardwords.json", "private-modules.json")}
        valid = policy_lock(files)
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            path = root / "guardwords-policy.json"
            with mock.patch.object(gh, "__file__", str(root / "scripts" / "guardwords_github.py")):
                path.write_text(json.dumps(valid))
                self.assertEqual(gh.policy_lock(), valid)
                for lock in (
                    {**valid, "digest": "a" * 64},
                    {**valid, "files": {**files, "guardwords.json": "b" * 64}},
                    {"revision": SHA, "files": files},
                    {**valid, "files": {**files, "extra.json": "c" * 64}},
                ):
                    path.write_text(json.dumps(lock))
                    with self.subTest(lock=lock), self.assertRaises(ValueError):
                        gh.policy_lock()

    def test_external_report_has_no_locations_rules_or_count(self):
        report = {
            "scanned_files": 3,
            "findings": [{"path": "file.txt", "line": 1, "severity": "restricted", "rule_id": "rule-17"}],
        }
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "report.json"
            path.write_text(json.dumps(report))
            with mock.patch.dict(
                os.environ, {"SCAN_STATUS": "1", "SCAN_REPORT": str(path), "DETAILED_REPORT": "false"}
            ):
                conclusion, output = gh.scan_output()
        self.assertEqual(conclusion, "failure")
        self.assertNotIn("annotations", output)
        self.assertNotIn("rule-17", json.dumps(output))
        self.assertNotIn("file.txt", json.dumps(output))
        self.assertNotIn("finding locations", output["summary"])

    def test_check_completion_retries_and_drops_rejected_annotations(self):
        annotated = {"title": "Synthetic finding", "summary": "Finding", "annotations": [{"path": "file.txt"}]}
        rejected = urllib.error.HTTPError("https://api.github.com/", 422, "synthetic", {}, None)
        with (
            mock.patch.dict(os.environ, {"CHECK_ID": "3"}),
            mock.patch.object(gh, "scan_output", return_value=("failure", annotated)),
            mock.patch.object(gh, "api", side_effect=[urllib.error.URLError("synthetic"), rejected, {}]) as api,
            mock.patch.object(gh.time, "sleep"),
        ):
            gh.finish(REPO)
        self.assertEqual(api.call_count, 3)
        last = api.call_args
        self.assertEqual(last.kwargs["method"], "PATCH")
        self.assertEqual(last.args[2]["conclusion"], "failure")
        self.assertNotIn("annotations", last.args[2]["output"])

    def test_check_completion_exhausted_retries_fail(self):
        with (
            mock.patch.dict(os.environ, {"CHECK_ID": "3"}),
            mock.patch.object(gh, "scan_output", return_value=("success", {"title": "Clean"})),
            mock.patch.object(gh, "api", side_effect=urllib.error.URLError("synthetic")) as api,
            mock.patch.object(gh.time, "sleep"),
            self.assertRaises(urllib.error.URLError),
        ):
            gh.finish(REPO)
        self.assertEqual(api.call_count, 3)

    def test_annotation_limit(self):
        body = self.report("1", [{"path": f"file-{i}.txt", "line": 1, "severity": "restricted"} for i in range(70)])
        self.assertEqual(len(body["output"]["annotations"]), 50)
        self.assertIn("70 finding locations", body["output"]["summary"])

    def test_private_exception_details_are_not_printed(self):
        out = io.StringIO()
        with (
            mock.patch.dict(os.environ, {"GITHUB_REPOSITORY": REPO}),
            mock.patch.object(gh.sys, "argv", ["controller", "prepare"]),
            mock.patch.object(gh, "prepare", side_effect=ValueError("synthetic-private-value")),
            contextlib.redirect_stderr(out),
        ):
            self.assertEqual(gh.main(), 2)
        self.assertNotIn("synthetic-private-value", out.getvalue())


if __name__ == "__main__":
    unittest.main()
