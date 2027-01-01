// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scripttest

import (
	"testing"
	"time"
)

func TestS3(t *testing.T) {
	root := t.TempDir()
	writeFixture(t, root, "s3_test.star", `load("maestro_test", "test", "assert")

SCRIPT = """
def names(prefix):
    '''List object names.

    Args:
        prefix: string, prefix to list.
    '''
    return objectstore.list(prefix)

def size(path):
    '''Read an object's size.

    Args:
        path: string, object to read.
    '''
    return objectstore.get_file(path).size

def copy(path, prefix):
    '''Copy an object under a prefix.

    Args:
        path: string, object to copy.
        prefix: string, prefix to copy it under.
    '''
    return objectstore.upload_file(objectstore.get_file(path), prefix)
"""

def test_s3():
    bucket = test.s3(objects={
        "logs/a.txt": "alpha",
        "logs/big.bin": {"body": "x", "size": 5000000000},
        "other/b.txt": "beta",
    })
    env = test.environment(mock_db=True, scripts={"store.star": SCRIPT}, config='''
[modules.objectstore]
bucket_name = "test"
access_key_id = "fake"
secret_access_key = "fake"
base_endpoint = "%s"
''' % bucket.url)

    assert.eq(env.call("store.star", "names", args={"prefix": "logs/"}).value, ["logs/a.txt", "logs/big.bin"])
    assert.eq(env.call("store.star", "size", args={"path": "logs/a.txt"}).value, 5)
    assert.eq(env.call("store.star", "size", args={"path": "logs/big.bin"}).value, 5000000000)
    assert.eq(env.call("store.star", "copy", args={"path": "logs/a.txt", "prefix": "copies"}).value, "copies/a.txt")
    assert.eq(bucket.objects(), {"copies/a.txt": "alpha", "logs/a.txt": "alpha", "logs/big.bin": "x", "other/b.txt": "beta"})
    # Uploaded objects carry metadata that initial fixture objects do not have.
    bucket.put("copies/a.txt", "overwritten upload")
    assert.eq(env.call("store.star", "size", args={"path": "copies/a.txt"}).value, 18)
    assert.eq(env.call("store.star", "copy", args={"path": "copies/a.txt", "prefix": "verified"}).value, "verified/a.txt")
    assert.eq(bucket.objects()["copies/a.txt"], "overwritten upload")
    assert.eq(bucket.objects()["verified/a.txt"], "overwritten upload")
    bucket.put("runtime/result.json", "published")
    bucket.put("logs/big.bin", "replaced")
    assert.eq(bucket.objects(), {"copies/a.txt": "overwritten upload", "logs/a.txt": "alpha", "logs/big.bin": "replaced", "other/b.txt": "beta", "runtime/result.json": "published", "verified/a.txt": "overwritten upload"})
    assert.eq(env.call("store.star", "size", args={"path": "logs/big.bin"}).value, 8)

    assert.fails(lambda: test.s3(objects={"a": 1}), "must be a string or a dict")
    assert.fails(lambda: test.s3(objects={"a": {"length": 1}}), "unknown object field")
    assert.fails(lambda: bucket.put("", "body"), "non-empty string")
`)
	err := Execute(t.Context(), Case{File: "s3_test.star", Name: "test_s3", Timeout: time.Minute}, sharedExecution(t, root))
	if err != nil {
		t.Fatal(err)
	}
}
