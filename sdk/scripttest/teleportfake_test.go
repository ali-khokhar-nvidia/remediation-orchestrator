// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scripttest

import (
	"testing"
	"time"
)

func TestTeleportFake(t *testing.T) {
	root := t.TempDir()
	writeFixture(t, root, "teleport_test.star", `load("maestro_test", "test", "assert")

SCRIPT = """
def nodes(hostname, labels):
    '''List Teleport nodes.

    Args:
        hostname: string, hostname to search for.
        labels: dict[string:string], labels to match.
    '''
    return [{"name": n.name, "hostname": n.hostname, "labels": n.labels} for n in teleport.get_nodes(hostname=hostname, labels=labels)]
"""

def test_teleport():
    fake = test.teleport_fake(nodes=[
        {"hostname": "node1", "labels": {"rack": "a"}},
        {"hostname": "node2", "name": "node-two", "labels": {"rack": "b"}},
    ])
    env = test.environment(mock_db=True, scripts={"nodes.star": SCRIPT}, config='''
[modules.teleport]
identity_path = "%s"
proxy_address = "%s"
''' % (fake.identity_path, fake.address))

    def nodes(hostname = "", labels = {}):
        return env.call("nodes.star", "nodes", args={"hostname": hostname, "labels": labels}).value

    node1 = {"name": "node1", "hostname": "node1", "labels": {"rack": "a"}}
    node2 = {"name": "node-two", "hostname": "node2", "labels": {"rack": "b"}}
    assert.eq(nodes(), [node1, node2])
    assert.eq(nodes(labels={"rack": "b"}), [node2])
    assert.eq(nodes(hostname="node1"), [node1])

    assert.fails(lambda: test.teleport_fake(nodes=[{"name": "node3"}]), "needs a hostname")
    assert.fails(lambda: test.teleport_fake(nodes=[{"hostname": "node3", "addr": "x"}]), "unknown node field")
    assert.fails(lambda: test.teleport_fake(nodes=[{"hostname": "node3", "labels": {"env": 1}}]), "labels must map strings to strings, got string: int")
`)
	err := Execute(t.Context(), Case{File: "teleport_test.star", Name: "test_teleport", Timeout: time.Minute}, sharedExecution(t, root))
	if err != nil {
		t.Fatal(err)
	}
}
