# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Test subprocess supervision with real child processes and process groups.

Run as a unittest suite to check deadline cleanup and signal exit statuses,
including orphan descendants and CLI retry sleeps, without live services.
"""

import base64
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

from nro_helm import process

PACKAGE_ROOT = str(Path(process.__file__).resolve().parent.parent)


def alive(pid):
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    # A killed orphan may await PID 1's reap in a container. It cannot execute.
    stat = Path(f"/proc/{pid}/stat")
    if stat.exists() and stat.read_text().split()[2] == "Z":
        return False
    return True


def reaped(pid):
    for _ in range(100):
        if not alive(pid):
            break
        time.sleep(0.01)
    return not alive(pid)


def orphan_code(pidfile):
    """The leader exits, leaving a TERM-ignoring orphan that records its PID."""
    return (
        "import os,signal,time,pathlib; "
        "pid=os.fork(); "
        "\nif pid: os._exit(0)"
        "\nsignal.signal(signal.SIGTERM,signal.SIG_IGN)"
        # File existence is the parent's readiness signal, so publish only after
        # the PID has been written and the file closed.
        f"\npathlib.Path({str(pidfile) + '.tmp'!r}).write_text(str(os.getpid()))"
        f"\nos.replace({str(pidfile) + '.tmp'!r}, {str(pidfile)!r})"
        "\ntime.sleep(30)"
    )


class ProcessTest(unittest.TestCase):
    def signal_supervisor(self, code, ready, signum, not_ready):
        """Signal a supervisor once `ready` exists; it must exit with 128 + signum."""
        supervisor = subprocess.Popen(
            [sys.executable, "-I", "-c", code],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        try:
            deadline = time.monotonic() + 5
            while not ready.exists() and time.monotonic() < deadline:
                time.sleep(0.01)
            self.assertTrue(ready.exists(), not_ready)
            supervisor.send_signal(signum)
            _, stderr = supervisor.communicate(timeout=3)
            self.assertEqual(supervisor.returncode, 128 + signum, stderr)
        finally:
            if supervisor.poll() is None:
                supervisor.kill()
            supervisor.communicate()

    def test_binary_input_and_noninteractive_default(self):
        code = (
            "import sys; data=sys.stdin.buffer.read(); sys.stdout.buffer.write(data); sys.stderr.buffer.write(b'error')"
        )
        result = process.run([sys.executable, "-c", code], input=b"a\0\xff\n", deadline=time.monotonic() + 5)
        self.assertEqual((result.returncode, result.stdout, result.stderr), (0, b"a\0\xff\n", b"error"))
        result = process.run([sys.executable, "-c", code], deadline=time.monotonic() + 5)
        self.assertEqual(result.stdout, b"")

    def test_deadline_prevents_spawn(self):
        result = process.run(["this-command-does-not-exist"], deadline=time.monotonic() - 1)
        self.assertEqual(result.returncode, 124)
        with self.assertRaises(TypeError):
            process.run("echo untrusted", deadline=time.monotonic() + 1)

    def test_signal_during_spawn_still_reaps_child(self):
        popen = subprocess.Popen
        spawned = []

        def spawn(*args, **kwargs):
            child = popen(*args, **kwargs)
            spawned.append(child)
            # Interrupt before run() receives the new child's process handle.
            os.kill(os.getpid(), signal.SIGTERM)
            return child

        with patch.object(process.subprocess, "Popen", side_effect=spawn):
            with self.assertRaises(SystemExit) as caught:
                process.run([sys.executable, "-c", "import time;time.sleep(30)"], deadline=time.monotonic() + 5)
        self.assertEqual(caught.exception.code, 143)
        self.assertIsNotNone(spawned[0].poll())

    def test_timeout_kills_orphan_grandchild(self):
        with tempfile.TemporaryDirectory() as directory:
            pidfile = Path(directory) / "pid"
            # The leader exits, leaving a TERM-ignoring orphan holding its pipes.
            argv = [sys.executable, "-c", orphan_code(pidfile)]
            with subprocess.Popen(
                argv,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                start_new_session=True,
            ) as child:
                try:
                    startup_deadline = time.monotonic() + 5
                    pid_text = ""
                    while time.monotonic() < startup_deadline:
                        if pidfile.exists():
                            pid_text = pidfile.read_text()
                            if pid_text:
                                break
                        time.sleep(0.01)
                    self.assertTrue(pid_text, "orphan did not start")
                    pid = int(pid_text)
                    child.wait(timeout=5)

                    # Start the short deadline after Python startup and fork.
                    # communicate() and process-group cleanup still run for real.
                    started = time.monotonic()
                    with patch.object(process.subprocess, "Popen", return_value=child):
                        result = process.run(argv, deadline=started + 0.6)
                    self.assertEqual(result.returncode, 124)
                    self.assertLess(time.monotonic() - started, 2)
                    self.assertTrue(reaped(pid), f"orphan {pid} survived deadline cleanup")
                finally:
                    try:
                        os.killpg(child.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass

    def test_signals_clean_groups_and_preserve_exit_status(self):
        for signum in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
            with self.subTest(signal=signum), tempfile.TemporaryDirectory() as directory:
                pidfile = Path(directory) / "pid"
                child = orphan_code(pidfile)
                supervisor_code = (
                    f"import sys,time;sys.path.insert(0,{PACKAGE_ROOT!r});"
                    "from nro_helm.process import run;"
                    f"run([sys.executable,'-c',{child!r}],deadline=time.monotonic()+20)"
                )
                try:
                    self.signal_supervisor(supervisor_code, pidfile, signum, "child did not start")
                    descendant = int(pidfile.read_text())
                    self.assertTrue(reaped(descendant), "descendant survived signal cleanup")
                finally:
                    if pidfile.exists():
                        try:
                            os.kill(int(pidfile.read_text()), signal.SIGKILL)
                        except ProcessLookupError:
                            pass

    def test_cli_handles_signals_during_retry_sleep(self):
        # A Ready Cluster with a valid Secret but no recorded primary sends the
        # PostgreSQL gate into its retry sleep.
        secret = b"\n".join(base64.b64encode(value) for value in (b"postgres://db/nro", b"owner", b"password"))
        for signum in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
            with self.subTest(signal=signum), tempfile.TemporaryDirectory() as directory:
                marker = Path(directory) / "sleeping"
                code = (
                    f"import sys,time,pathlib,subprocess;sys.path.insert(0,{PACKAGE_ROOT!r});"
                    "from nro_helm import cli,gates;"
                    "from unittest.mock import patch;"
                    "sys.argv=['nro_helm','wait-for-postgresql','ns','db','app','nro','owner','60'];"
                    f"\ndef sleep(*args): pathlib.Path({str(marker)!r}).touch();time.sleep(30)"
                    f"\ndef run(argv,**kwargs): return subprocess.CompletedProcess(argv,0,{secret!r} if 'secret' in argv else b'',b'')"
                    "\nwith patch.object(gates,'pause',sleep), patch.object(gates,'run',run):"
                    "\n cli.main()"
                )
                self.signal_supervisor(code, marker, signum, "task did not reach its retry sleep")


if __name__ == "__main__":
    unittest.main()
