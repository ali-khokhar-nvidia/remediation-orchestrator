#!/usr/bin/env python3
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Validate scan requests and publish redacted checks on candidate commits."""

from __future__ import annotations

import json
import hashlib
import os
import re
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

SHA = re.compile(r"[0-9a-f]{40}")
REPOSITORY = re.compile(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+")
REQUEST_PATH = ".github/workflows/guardwords-request.yml"
POLICY_PATH = ".github/guardwords-policy.json"


class RequestUnavailable(Exception):
    """Trusted request metadata identified a SHA, but verification failed."""

    def __init__(self, sha: str):
        super().__init__("request verification unavailable")
        self.sha = sha


def request_data(repository: str, resource: str, sha: str, *, token: str | None = None, timeout: int = 30) -> dict:
    # Retry only reads. Repeating check creation could leave duplicate checks.
    options = {}
    if token is not None:
        options["token"] = token
    if timeout != 30:
        options["timeout"] = timeout
    for attempt in range(3):
        try:
            return api(repository, resource, **options)
        except urllib.error.HTTPError as error:
            if error.code == 404:
                raise
            if error.code not in {429, 500, 502, 503, 504}:
                raise RequestUnavailable(sha) from None
        except (urllib.error.URLError, TimeoutError, OSError):
            pass
        if attempt < 2:
            time.sleep(attempt + 1)
    raise RequestUnavailable(sha)


def current_ref(repository: str, branch: str, sha: str) -> bool:
    try:
        return request_data(repository, f"git/ref/heads/{branch}", sha)["object"]["sha"] == sha
    except urllib.error.HTTPError as error:
        if error.code != 404:
            raise
        return False


def api(
    repository: str,
    resource: str,
    body: dict | None = None,
    method: str | None = None,
    *,
    token: str | None = None,
    timeout: int = 30,
) -> dict:
    if not REPOSITORY.fullmatch(repository):
        raise ValueError("invalid repository")
    request = urllib.request.Request(
        f"https://api.github.com/repos/{repository}/{resource}",
        data=json.dumps(body).encode() if body is not None else None,
        method=method,
        headers={
            "Authorization": "Bearer " + (os.environ["GH_TOKEN"] if token is None else token),
            "Accept": "application/vnd.github+json",
            "Content-Type": "application/json",
            "X-GitHub-Api-Version": "2022-11-28",
        },
    )
    with urllib.request.urlopen(request, timeout=timeout) as response:
        return json.load(response)


def candidate(repository: str, event_name: str, event: dict) -> tuple[str, bool] | None:
    """Derive the SHA from GitHub metadata, never from candidate artifacts."""
    if event["repository"]["full_name"] != repository:
        raise ValueError("repository mismatch")
    detailed = True
    if event_name == "workflow_run":
        run_id = event["workflow_run"]["id"]
        if not isinstance(run_id, int) or run_id < 1:
            raise ValueError("invalid request run")
        run = api(repository, f"actions/runs/{run_id}")
        if (
            run["repository"]["full_name"] != repository
            or run["path"].split("@")[0] != REQUEST_PATH
            or run["status"] != "completed"
        ):
            raise ValueError("invalid request workflow")
        sha = run["head_sha"]
        if not isinstance(sha, str) or not SHA.fullmatch(sha):
            raise ValueError("invalid candidate SHA")
        branch = run["head_branch"]
        if run["event"] == "merge_group":
            if not branch.startswith(f"gh-readonly-queue/{event['repository']['default_branch']}/"):
                raise ValueError("invalid merge queue request")
            if not current_ref(repository, branch, sha):
                return None
            # A queue can contain outside contributions. Never expand reporting
            # merely because GitHub has combined them with trusted changes.
            detailed = False
        elif run["event"] == "push":
            mirror = re.fullmatch(r"pull-request/([1-9][0-9]*)", branch)
            if mirror:
                actor = run["actor"]
                bot_id = os.environ.get("APPROVAL_BOT_ID", "")
                if not bot_id.isdecimal() or actor["type"] != "Bot" or str(actor["id"]) != bot_id:
                    raise ValueError("request is not from the configured approval bot")
                pr = request_data(repository, f"pulls/{mirror[1]}", sha)
                if pr["base"]["repo"]["full_name"] != repository:
                    raise ValueError("invalid pull request")
                if pr["state"] != "open" or pr["head"]["sha"] != sha or not current_ref(repository, branch, sha):
                    return None
                detailed = pr.get("author_association") in {"MEMBER", "OWNER", "COLLABORATOR"}
            else:
                if branch.startswith(("gh-readonly-queue/", "pull-request/")):
                    raise ValueError("unsupported request branch")
                # Only repository writers can push native branches. This also
                # covers the publisher's projection PR before queue admission.
                if not current_ref(repository, branch, sha):
                    return None
                detailed = branch == event["repository"]["default_branch"]
        else:
            raise ValueError("unsupported request event")
    elif event_name == "workflow_dispatch":
        sha = event.get("inputs", {}).get("commit_sha") or os.environ["GITHUB_SHA"]
        # Dispatch may target an outside contributor's public commit. Detailed
        # triage belongs in a local scan, never in a publicly visible check.
        detailed = False
    else:
        raise ValueError("unsupported event")
    if not isinstance(sha, str) or not SHA.fullmatch(sha):
        raise ValueError("invalid candidate SHA")
    request_data(repository, f"git/commits/{sha}", sha)
    return sha, detailed


def output(**values: str | int) -> None:
    with open(os.environ["GITHUB_OUTPUT"], "a") as stream:
        for name, value in values.items():
            if "\n" in str(value) or "\r" in str(value):
                raise ValueError("invalid workflow output")
            stream.write(f"{name}={value}\n")


def prepare(repository: str) -> None:
    event = json.loads(Path(os.environ["GITHUB_EVENT_PATH"]).read_text())
    try:
        selected = candidate(repository, os.environ["GITHUB_EVENT_NAME"], event)
    except RequestUnavailable as error:
        # A reporting-only failure must not grant access to the private catalog.
        output(candidate_sha=error.sha, detailed_report="false", request_failed="true")
        print("Request verification could not complete; reporting a failed check without loading policy.")
        return
    if selected is None:
        output(candidate_sha="", detailed_report="false", request_failed="false")
        print("Superseded scan request; waiting for the current commit.")
        return
    sha, detailed = selected
    output(candidate_sha=sha, detailed_report=str(detailed).lower(), request_failed="false")


def parse_policy_lock(data: bytes) -> dict:
    lock = json.loads(data)
    if (
        not isinstance(lock, dict)
        or set(lock) != {"digest", "files"}
        or not isinstance(lock["digest"], str)
        or not re.fullmatch(r"[0-9a-f]{64}", lock["digest"])
    ):
        raise ValueError("invalid private policy lock")
    files = lock["files"]
    if (
        not isinstance(files, dict)
        or set(files) != {"guardwords.json", "private-modules.json"}
        or any(not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest) for digest in files.values())
    ):
        raise ValueError("invalid private policy hashes")
    manifest = "".join(f"{files[name]}  {name}\n" for name in sorted(files)).encode("ascii")
    if hashlib.sha256(manifest).hexdigest() != lock["digest"]:
        raise ValueError("private policy snapshot digest differs from its file manifest")
    return lock


def policy_lock() -> dict:
    return parse_policy_lock((Path(__file__).parent.parent / "guardwords-policy.json").read_bytes())


def candidate_policy_lock() -> dict:
    """Read the lock as Git data; candidate files never supply controller code."""
    sha = os.environ["CANDIDATE_SHA"]
    if not SHA.fullmatch(sha):
        raise ValueError("invalid candidate SHA")

    def git(*arguments: str) -> bytes:
        return subprocess.run(
            [
                "git",
                "--no-optional-locks",
                "-c",
                "core.fsmonitor=false",
                "-C",
                os.environ["CANDIDATE_DIRECTORY"],
                *arguments,
            ],
            check=True,
            capture_output=True,
        ).stdout

    entry = git("ls-tree", "-z", sha, "--", POLICY_PATH)
    metadata, separator, path = entry.partition(b"\t")
    if (
        not separator
        or path != POLICY_PATH.encode() + b"\0"
        or not re.fullmatch(rb"100644 blob [0-9a-f]{40}", metadata)
    ):
        raise ValueError("candidate must contain a regular policy lock")
    return parse_policy_lock(git("cat-file", "blob", f"{sha}:{POLICY_PATH}"))


def policy_publication(repository: str, *, token: str | None = None) -> str:
    """Resolve current publication intent independently of the candidate lock."""
    branch = os.environ.get("POLICY_APPROVAL_BRANCH", "policy/approved")
    if not branch or branch.startswith("/") or any(part in {"", ".", ".."} for part in branch.split("/")):
        raise ValueError("invalid policy approval branch")
    ref = request_data(
        repository,
        f"git/ref/heads/{urllib.parse.quote(branch, safe='')}",
        os.environ["CANDIDATE_SHA"],
        token=token,
        # Reserve most of the completion step's deadline for its check update.
        timeout=5,
    )
    sha = ref["object"]["sha"]
    if ref["ref"] != f"refs/heads/{branch}" or ref["object"]["type"] != "commit" or not SHA.fullmatch(sha):
        raise ValueError("invalid policy publication ref")
    return sha


def load_policy(repository: str) -> None:
    policy_repo = os.environ["POLICY_REPOSITORY"]
    if not REPOSITORY.fullmatch(policy_repo):
        raise ValueError("configure the private policy repository")
    baseline = policy_lock()
    lock = candidate_policy_lock()
    publication = ""
    if lock == baseline:
        revision = f"refs/heads/snapshots/{lock['digest']}"
    else:
        # Historical approvals are inert after the publication branch moves.
        # The publisher creates this ref only after its exact application push.
        publication = policy_publication(repository)
        revision = f"refs/heads/approvals/{repository}/{baseline['digest']}/{lock['digest']}/{publication}"
    owner, name = policy_repo.split("/")
    output(policy_owner=owner, policy_name=name, policy_revision=revision, policy_publication_sha=publication)


def load_publish_policy(repository: str) -> None:
    # Publishing uses today's reviewed default-branch lock, never a release tag's.
    policy_repo = os.environ["POLICY_REPOSITORY"]
    if not REPOSITORY.fullmatch(policy_repo):
        raise ValueError("configure the private policy repository")
    lock = policy_lock()
    owner, name = policy_repo.split("/")
    output(policy_owner=owner, policy_name=name, policy_revision=f"refs/heads/snapshots/{lock['digest']}")


def start(repository: str) -> None:
    sha = os.environ["CANDIDATE_SHA"]
    if not SHA.fullmatch(sha):
        raise ValueError("invalid candidate SHA")
    check = api(
        repository,
        "check-runs",
        {
            "name": "Guardwords",
            "head_sha": sha,
            "status": "in_progress",
            "details_url": f"https://github.com/{repository}/actions/runs/{os.environ['GITHUB_RUN_ID']}",
            "output": {"title": "Guardwords scan", "summary": "Scanning candidate with private policy."},
        },
    )
    output(check_id=int(check["id"]))


def verify_policy(repository: str) -> None:
    verify_policy_files(candidate_policy_lock())


def verify_publish_policy(repository: str) -> None:
    verify_policy_files(policy_lock())


def verify_policy_files(lock: dict) -> None:
    for name, digest in lock["files"].items():
        actual = hashlib.sha256((Path(os.environ["POLICY_DIRECTORY"]) / name).read_bytes()).hexdigest()
        if actual != digest:
            raise ValueError("private policy does not match the reviewed source snapshot")


def scan_output() -> tuple[str, dict]:
    status = os.environ.get("SCAN_STATUS", "")
    conclusion = "failure"
    report_output = {
        "title": "Guardwords scan could not complete",
        "summary": "The scan did not complete. Check policy configuration, catalog access, and workflow logs.",
    }
    if status in {"0", "1"}:
        report = json.loads(Path(os.environ["SCAN_REPORT"]).read_text())
        findings = report["findings"]
        count = report["scanned_files"]
        if not isinstance(findings, list) or not isinstance(count, int) or count < 0 or (status == "0" and findings):
            raise ValueError("invalid scanner report")
        annotations = []
        for finding in findings:
            path, line, severity = finding["path"], finding["line"], finding["severity"]
            rule_id = finding.get("rule_id", "rule")
            if (
                not isinstance(path, str)
                or not path
                or not isinstance(line, int)
                or line < 0
                or not isinstance(severity, str)
                or not re.fullmatch(r"[a-z-]{1,40}", severity)
                or not isinstance(rule_id, str)
                or not re.fullmatch(r"rule(?:-[0-9]+)?|module-policy", rule_id)
            ):
                raise ValueError("invalid scanner finding")
            annotations.append(
                {
                    "path": path,
                    "start_line": max(1, line),
                    "end_line": max(1, line),
                    "annotation_level": "failure",
                    "message": f"{severity} ({rule_id}): restricted content detected. Review this location; matched text is withheld.",
                }
            )
        conclusion = "success" if status == "0" else "failure"
        if os.environ.get("DETAILED_REPORT") != "true":
            return conclusion, {
                "title": "Guardwords scan passed" if conclusion == "success" else "Guardwords findings",
                "summary": "Scan completed."
                if conclusion == "success"
                else "A maintainer must review the scan result.",
            }
        report_output = {
            "title": "Guardwords scan passed" if conclusion == "success" else "Guardwords findings",
            "summary": f"Scanned {count} files; {len(findings)} finding locations. Policy snapshot: {os.environ['POLICY_REVISION']}.",
            # The Checks API accepts at most 50 annotations per request.
            "annotations": annotations[:50],
        }
    return conclusion, report_output


def finish(repository: str) -> None:
    publication_failed = False
    try:
        conclusion, report_output = scan_output()
        publication = os.environ.get("POLICY_PUBLICATION_SHA", "")
        if conclusion == "success" and publication:
            if policy_publication(repository, token=os.environ["POLICY_READ_TOKEN"]) != publication:
                raise ValueError("policy publication was superseded")
    except Exception:
        publication_failed = bool(os.environ.get("POLICY_PUBLICATION_SHA"))
        conclusion = "failure"
        report_output = {
            "title": "Guardwords scan could not complete",
            "summary": "The scanner report or current policy authorization could not be verified.",
        }
    check_id = int(os.environ["CHECK_ID"])
    for attempt in range(3):
        if attempt == 2:
            report_output = {key: value for key, value in report_output.items() if key != "annotations"}
        try:
            api(
                repository,
                f"check-runs/{check_id}",
                {"status": "completed", "conclusion": conclusion, "output": report_output},
                method="PATCH",
            )
            if publication_failed:
                raise ValueError("scan completion could not be verified")
            return
        except urllib.error.HTTPError as error:
            if error.code == 422 and "annotations" in report_output:
                report_output = {key: value for key, value in report_output.items() if key != "annotations"}
            elif error.code not in {429, 500, 502, 503, 504}:
                raise
            if attempt == 2:
                raise
        except (urllib.error.URLError, TimeoutError, OSError):
            if attempt == 2:
                raise
        time.sleep(attempt + 1)


def main() -> int:
    try:
        repository = os.environ["GITHUB_REPOSITORY"]
        if not REPOSITORY.fullmatch(repository):
            raise ValueError("invalid repository")
        {
            "prepare": prepare,
            "start": start,
            "load-policy": load_policy,
            "load-publish-policy": load_publish_policy,
            "verify-policy": verify_policy,
            "verify-publish-policy": verify_publish_policy,
            "finish": finish,
        }[sys.argv[1]](repository)
        return 0
    except Exception:
        # HTTP error bodies, policy errors and malformed reports must not leak.
        print(
            "Guardwords controller failed; check event, App permissions, and private policy configuration.",
            file=sys.stderr,
        )
        return 2


if __name__ == "__main__":
    sys.exit(main())
