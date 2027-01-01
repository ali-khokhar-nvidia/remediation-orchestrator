// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scripttest

import (
	"io"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

func TestHTTPFakeAndForwards(t *testing.T) {
	root := t.TempDir()
	writeFixture(t, root, "http_test.star", `load("maestro_test", "test", "assert")

SCRIPT = """
def get(url, headers):
    '''Send a GET request.

    Args:
        url: string, URL to get.
        headers: dict[string:string], request headers.
    '''
    response = http.get(url, headers=headers)
    return {"status": response.status_code, "body": response.body}

def get_once(url):
    '''Send a GET request without retries.

    Args:
        url: string, URL to get.
    '''
    return http.get(url, retry=http.retry_policy(maximum_attempts=1)).status_code

def post_form(url, body):
    '''Post a form.

    Args:
        url: string, URL to post to.
        body: string, form-encoded body.
    '''
    response = http.post(url, body=body, content_type="application/x-www-form-urlencoded")
    return {"status": response.status_code, "body": response.body}

def post_json(url, body):
    '''Post a JSON body.

    Args:
        url: string, URL to post to.
        body: string, JSON body.
    '''
    return http.post(url, body=body, content_type="application/json").body

def timed_get(url):
    '''Time a GET request in whole seconds.

    Args:
        url: string, URL to get.
    '''
    start = time.now()
    http.get(url)
    return int((time.now() - start).seconds)

def systems():
    response = redfish.request("admin", "bmc", "node1", "GET", "/redfish/v1/Systems")
    return {"status": response.status_code, "body": response.body}
"""

CONFIG = '''
[modules.http]

[modules.redfish]
tunnel_host = "bridge"
secrets = {REDFISH_PASSWORD = "password"}
'''

def test_http():
    api = test.http_fake({
        "GET /items": [{"json": {"count": 1}}, {"status": 503, "body": "busy"}],
        "GET /whoami X-Team=blue": [{"body": "blue"}],
        "GET /whoami Authorization=Bearer token": [{"body": "bearer"}],
        "GET /whoami": [{"body": "anyone"}],
        "POST /token grant_type=client_credentials": [{"json": {"access_token": "token"}}],
        "POST /token": [{"status": 400}],
        'POST /rpc {"call": "list"}': [{"body": "list"}],
        'POST /rpc {"call": "get", "args": {"id": 7}}': [{"body": "get 7"}],
        "POST /rpc": [{"body": "other"}],
        "GET /slow": [{"body": "late", "delay": "1s"}],
    })
    bmc = test.http_fake({
        "GET /redfish/v1/": [{"json": {"Links": {"Sessions": {"@odata.id": "/redfish/v1/SessionService/Sessions"}}}}],
        "POST /redfish/v1/SessionService/Sessions": [{"status": 201, "headers": {"X-Auth-Token": "token", "Location": "/redfish/v1/SessionService/Sessions/1"}}],
        "DELETE /redfish/v1/SessionService/Sessions/1": [{"status": 204}],
        "GET /redfish/v1/Systems": [{"json": {"Members@odata.count": 1}}],
    }, tls=True)
    env = test.environment(mock_db=True, scripts={"calls.star": SCRIPT}, config=CONFIG, forwards={"node1.bmc:443": bmc})

    def get(path, headers={}):
        return env.call("calls.star", "get", args={"url": api.url + path, "headers": headers}).value

    assert.eq(get("/items"), {"status": 200, "body": '{"count":1}'})
    assert.eq(get("/items"), {"status": 503, "body": "busy"})
    assert.eq(get("/items"), {"status": 503, "body": "busy"})
    assert.eq(get("/whoami", {"X-Team": "blue"})["body"], "blue")
    assert.eq(get("/whoami", {"X-Team": "red"})["body"], "anyone")
    assert.eq(get("/whoami", {"Authorization": "Bearer token"})["body"], "bearer")
    assert.eq(get("/missing")["status"], 404)
    form = env.call("calls.star", "post_form", args={"url": api.url + "/token", "body": "grant_type=client_credentials"}).value
    assert.eq(form, {"status": 200, "body": '{"access_token":"token"}'})
    assert.eq(env.call("calls.star", "post_form", args={"url": api.url + "/token", "body": "grant_type=password"}).value["status"], 400)
    def post_json(body):
        return env.call("calls.star", "post_json", args={"url": api.url + "/rpc", "body": body}).value

    assert.eq(post_json('{"call": "list", "args": {}}'), "list")
    assert.eq(post_json('{"call": "get", "args": {"id": 7, "verbose": true}}'), "get 7")
    assert.eq(post_json('{"call": "get", "args": {"id": 8}}'), "other")
    assert.eq(post_json('{"call": "get"}'), "other")
    assert.eq(post_json("call=get"), "other")
    assert.true(env.call("calls.star", "timed_get", args={"url": api.url + "/slow"}).value >= 1)

    items = api.requests("GET /items")
    assert.eq([(r.method, r.path) for r in items], [("GET", "/items")] * 3)
    # Asterisk-form probes can reach the ephemeral test server; check normal request paths.
    missing = [r for r in api.requests() if r.route == None and r.path != "*"]
    assert.eq([r.path for r in missing], ["/missing"])
    assert.eq(api.requests("GET /whoami X-Team=blue")[0].headers["X-Team"], "blue")
    assert.eq(api.requests("POST /token")[0].body, "grant_type=password")
    assert.fails(lambda: api.requests("GET /item"), "no route")
    team = env.calls("http.get")[3]
    assert.eq([team.args, team.kwargs], [[api.url + "/whoami"], {"headers": {"X-Team": "blue"}}])
    assert.eq(env.call("calls.star", "get_once", args={"url": api.url + "/items"}).value, 503)
    retry = env.calls("http.get")[-1].kwargs["retry"]
    assert.eq(retry.maximum_attempts, 1)

    assert.eq(env.call("calls.star", "systems").value, {"status": 200, "body": '{"Members@odata.count":1}'})
    login = bmc.requests("POST /redfish/v1/SessionService/Sessions")[0]
    assert.eq(login.json, {"UserName": "admin", "Password": "password"})
    assert.eq(bmc.requests("GET /redfish/v1/Systems")[0].headers["X-Auth-Token"], "token")

    assert.fails(lambda: test.http_fake({"/items": [{}]}), "must be")
    assert.fails(lambda: test.http_fake({"get /items": [{}]}), "must be")
    assert.fails(lambda: test.http_fake({" /items": [{}]}), "must be")
    assert.fails(lambda: test.http_fake({"GET /items?page=2": [{}]}), "must be")
    assert.fails(lambda: test.http_fake({"GET /items": []}), "needs a list of responses")
    assert.fails(lambda: test.http_fake({"GET /items token=": [{}]}), "matcher must be name=value")
    assert.fails(lambda: test.http_fake({"GET /items": [{"status": 1000}]}), "not an HTTP status code")
    assert.fails(lambda: test.http_fake({"GET /items": [{"json": {}, "body": ""}]}), "json or body, not both")
    assert.fails(lambda: test.http_fake({"GET /items": [{"code": 200}]}), "unknown response field")
    assert.fails(lambda: test.http_fake({'POST /rpc {"call"': [{}]}), "matcher must be a JSON object")
    assert.fails(lambda: test.http_fake({"GET /items": [{"delay": "-1s"}]}), "delay -1s is negative")
    assert.fails(lambda: test.environment(mock_db=True, scripts={"calls.star": SCRIPT}, forwards={"node1": bmc}), "host:port")
    assert.fails(lambda: test.environment(mock_db=True, scripts={"calls.star": SCRIPT}, forwards={"node1:443": "fake"}), "test.http_fake")
`)
	err := Execute(t.Context(), Case{File: "http_test.star", Name: "test_http", Timeout: 2 * time.Minute}, sharedExecution(t, root))
	if err != nil {
		t.Fatal(err)
	}
}

func TestHTTPFakeCanonicalHeaders(t *testing.T) {
	headers := starlark.NewDict(1)
	fields := starlark.NewDict(2)
	for _, err := range []error{
		headers.SetKey(starlark.String("content-type"), starlark.String("text/plain")),
		fields.SetKey(starlark.String("json"), starlark.NewDict(0)),
		fields.SetKey(starlark.String("headers"), headers),
	} {
		if err != nil {
			t.Fatal(err)
		}
	}
	response, err := parseResponse(&starlark.Thread{}, fields)
	if err != nil {
		t.Fatal(err)
	}
	if want := map[string]string{"Content-Type": "text/plain"}; !maps.Equal(response.headers, want) {
		t.Fatalf("got %v, want %v", response.headers, want)
	}
}

func TestHTTPFakeIgnoresHTTP2Preface(t *testing.T) {
	fake := &httpFake{routes: []*httpRoute{{key: "GET /ok", method: "GET", path: "/ok", responses: []httpResponse{{status: http.StatusOK}}}}}
	fake.server = httptest.NewServer(fake)
	defer fake.server.Close()

	conn, err := net.Dial("tcp", fake.server.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	if _, err = io.WriteString(conn, "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	if _, err = io.ReadAll(conn); err != nil {
		t.Fatal(err)
	}
	conn.Close()

	response, err := http.Get(fake.server.URL + "/ok")
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()

	if len(fake.requests) != 1 || fake.requests[0].route != "GET /ok" {
		t.Fatalf("got requests %+v, want only GET /ok", fake.requests)
	}
}
