// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scripttest

import (
	"testing"
	"time"
)

func TestExec(t *testing.T) {
	root := t.TempDir()
	writeFixture(t, root, "exec_test.star", `load("maestro_test", "test", "assert")

PROGRAM = """
cat config/input.txt
printf '%s\\n' "$GREETING"
mkdir out
cat > out/stdin.txt
echo failed >&2
exit 3
"""

def test_exec():
    result = test.exec(["sh", "-c", PROGRAM], stdin="from stdin", env={"GREETING": "hello"}, files={"config/input.txt": "seeded\n"})
    assert.eq(result.exit_code, 3)
    assert.eq(result.stdout, "seeded\nhello\n")
    assert.eq(result.stderr, "failed\n")
    assert.eq(result.files, {"config/input.txt": "seeded\n", "out/stdin.txt": "from stdin"})
    assert.fails(lambda: test.exec([]), "argv is empty")
    assert.fails(lambda: test.exec(["true"], files={"../escape": ""}), "relative paths")
    assert.fails(lambda: test.exec(["/nonexistent/program"]), "test.exec /nonexistent/program")
`)
	err := Execute(t.Context(), Case{File: "exec_test.star", Name: "test_exec", Timeout: time.Minute}, sharedExecution(t, root))
	if err != nil {
		t.Fatal(err)
	}
}
