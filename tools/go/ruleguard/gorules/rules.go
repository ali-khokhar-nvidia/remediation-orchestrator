// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package gorules defines custom linting rules using the ruleguard DSL.
//
// Each function defines a rule group. Rules use AST pattern matching
// to find and report code patterns. To add a new rule, create a function
// that takes dsl.Matcher and chain Match/Where/Report/Suggest calls.
//
// DSL reference: https://go-ruleguard.github.io/by-example/
package gorules

import "github.com/quasilyte/go-ruleguard/dsl"

// directAuthTokenAccess flags code in /modules/ that reads auth tokens
// directly from HTTP headers instead of using auth.ClaimsFromContext.
// Infrastructure packages (auth, router, debug) are excluded because they
// implement the provider itself.
func directAuthTokenAccess(m dsl.Matcher) {
	m.Match(`$_.Header.Get("X-Nvproxy-Auth-Token")`).
		Where(m.File().PkgPath.Matches(`/modules/`)).
		Report(`do not read X-Nvproxy-Auth-Token directly; use auth.ClaimsFromContext(ctx)`)
}

// insecureTLSConfig flags tls.Config structs that disable certificate verification,
// whether via a literal true or a variable (e.g. InsecureSkipVerify: cfg.Disable).
// The $x capture is excluded when it is literally false to avoid false positives.
// Grandfathered exceptions are encoded in the Where clause:
//   - redfish: BMC endpoints serve vendor self-signed certs with no CA chain
//   - nico: temporary WAR pending cert deployment (see client.go)
//   - bcm: InsecureSkipVerify is config-gated via DisableSSLVerification
func insecureTLSConfig(m dsl.Matcher) {
	m.Match(
		`tls.Config{$*_, InsecureSkipVerify: $x, $*_}`,
		`$_.InsecureSkipVerify = $x`,
	).
		Where(
			m.File().PkgPath.Matches(`remediation-orchestrator/modules/`) &&
				!m.File().PkgPath.Matches(`remediation-orchestrator/modules/redfish`) &&
				!m.File().PkgPath.Matches(`remediation-orchestrator/modules/nico`) &&
				!m.File().PkgPath.Matches(`remediation-orchestrator/modules/bcm`) &&
				!m["x"].Text.Matches(`^false$`),
		).
		Report(`InsecureSkipVerify disables TLS certificate verification; pin a CA pool instead`)
}

// insecureSSHHostKey flags ssh.InsecureIgnoreHostKey, which accepts any host
// key and is vulnerable to MITM attacks.
// Grandfathered exceptions are scoped to the specific module files where
// the pattern is known and intentional:
//   - ssh/ssh.go: reached only when KnownHostsFile is unconfigured; tracked for removal
//   - ssh/*_test.go: test simulators that have no real host key to verify
//   - nico/ssh_tunnel.go: screening nodes install TrustedUserCAKeys only, so
//     no host certificate exists to verify; revisit when a host CA exists
//   - nico/*_test.go: container simulators that have no real host key to verify
func insecureSSHHostKey(m dsl.Matcher) {
	m.Match(`ssh.InsecureIgnoreHostKey()`).
		Where(
			m.File().PkgPath.Matches(`remediation-orchestrator/modules/`) &&
				!(m.File().PkgPath.Matches(`remediation-orchestrator/modules/ssh`) &&
					m.File().Name.Matches(`(^ssh\.go$|_test\.go$)`)) &&
				!(m.File().PkgPath.Matches(`remediation-orchestrator/modules/nico`) &&
					m.File().Name.Matches(`(^ssh_tunnel\.go$|_test\.go$)`)),
		).
		Report(`ssh.InsecureIgnoreHostKey skips host key verification; use knownhosts.New with a known_hosts file`)
}

// unverifiedJWTKeyFunc flags jwt.Parse and jwt.ParseWithClaims calls where the
// key function argument is nil, which causes the library to skip signature
// verification entirely.
func unverifiedJWTKeyFunc(m dsl.Matcher) {
	m.Match(
		`jwt.Parse($_, nil)`,
		`jwt.ParseWithClaims($_, $_, nil)`,
	).
		Where(m.File().PkgPath.Matches(`remediation-orchestrator/modules/`)).
		Report(`jwt.Parse/ParseWithClaims with nil key function skips signature verification; provide a keyfunc`)
}

// insecureGRPCTransport flags gRPC dial options that disable TLS entirely.
// Flagging insecure.NewCredentials() at the point of creation covers both the
// inline form (WithTransportCredentials(insecure.NewCredentials())) and the
// indirect form (creds := insecure.NewCredentials(); WithTransportCredentials(creds))
// without needing multi-statement data-flow analysis. grpc.WithInsecure() is the
// deprecated equivalent and is flagged for the same reason.
// Grandfathered exceptions:
//   - nebius: insecure transport is config-gated via ModuleConfig.Insecure
func insecureGRPCTransport(m dsl.Matcher) {
	m.Match(
		`insecure.NewCredentials()`,
		`grpc.WithInsecure()`,
	).
		Where(
			m.File().PkgPath.Matches(`remediation-orchestrator/modules/`) &&
				!m.File().PkgPath.Matches(`remediation-orchestrator/modules/nebius`),
		).
		Report(`insecure gRPC transport disables TLS entirely; use proper credentials instead`)
}

// weakHashMD5 flags use of the MD5 hash algorithm, which is cryptographically
// broken and must not be used in security-relevant contexts.
// Replace with crypto/sha256 or crypto/sha512.
func weakHashMD5(m dsl.Matcher) {
	m.Match(
		`md5.New()`,
		`md5.Sum($_)`,
	).
		Where(m.File().PkgPath.Matches(`remediation-orchestrator/modules/`)).
		Report(`crypto/md5 is cryptographically broken; use crypto/sha256 or crypto/sha512`)
}

// httpresponseHandlerMethodValue flags a httpresponse.Handler handler that is not a
// method value whose receiver expression is a pointer. A method value such as
// m.handleRequest cannot be nil. The rule also rejects package functions and
// function literals, which cannot be nil either, so that every module route
// takes one form.
func httpresponseHandlerMethodValue(m dsl.Matcher) {
	m.Import(`github.com/dsx-ai-factory/remediation-orchestrator/sdk/httpresponse`)
	m.Match(`httpresponse.Handler($_, $recv.$fn)`).
		Where(
			m.File().PkgPath.Matches(`remediation-orchestrator/modules/`) &&
				!(m["fn"].Object.Is(`Func`) && m["recv"].Type.Is(`*$_`)),
		).
		Report(`httpresponse.Handler needs a method value on a pointer receiver, such as m.handleRequest`)
	m.Match(`httpresponse.Handler($_, $fn)`).
		Where(
			m.File().PkgPath.Matches(`remediation-orchestrator/modules/`) &&
				!m["fn"].Node.Is(`SelectorExpr`),
		).
		Report(`httpresponse.Handler needs a method value on a pointer receiver, such as m.handleRequest`)
}

// httpresponseNilLogger flags a literal nil logger passed to httpresponse.Handler or
// httpresponse.WriteError. It cannot see a nil logger variable, so a module that uses
// httpresponse must reject a nil logger when it is built.
func httpresponseNilLogger(m dsl.Matcher) {
	m.Import(`github.com/dsx-ai-factory/remediation-orchestrator/sdk/httpresponse`)
	m.Match(
		`httpresponse.Handler(nil, $_)`,
		`httpresponse.WriteError($_, $_, nil, $_)`,
	).
		Where(m.File().PkgPath.Matches(`remediation-orchestrator/modules/`)).
		Report(`httpresponse requires a non-nil logger`)
}

// scriptrtOnly keeps starlark.Thread and scriptrt.Session out of modules, also in repositories that
// build on this one. Both belong to ScriptRT: a module function lists what it needs, and ScriptRT
// supplies it. It also keeps a REPL session, which runs any code, inside agent.
// It flags the types, and what code does with such a value, also when Go infers its type. It cannot
// see a value that a module only passes on, throws away or holds as an interface.
// Exceptions are encoded in the Where clause:
//   - *_test.go: a test runs scripts itself
//   - a REPL session in agent, which runs the code that the agent writes
func scriptrtOnly(m dsl.Matcher) {
	m.Import(`github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt`)
	m.Import(`github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark`)
	m.Match(`$x.$_`).
		Where(
			m.File().PkgPath.Matches(`/modules/`) &&
				!m.File().Name.Matches(`_test\.go$`) &&
				(m["$$"].Type.Is(`starlark.Thread`) || m["x"].Type.Is(`*starlark.Thread`) || m["x"].Type.Is(`starlark.Thread`)),
		).
		Report(`only ScriptRT uses starlark.Thread; list what the function needs, such as workflow.Context`)
	m.Match(`$x.$_`).
		Where(
			m.File().PkgPath.Matches(`/modules/`) &&
				!m.File().Name.Matches(`_test\.go$`) &&
				(m["$$"].Type.Is(`scriptrt.Session`) || m["x"].Type.Is(`*scriptrt.Session`) || m["x"].Type.Is(`scriptrt.Session`)),
		).
		Report(`only ScriptRT uses scriptrt.Session; list what the function needs, such as *scriptrt.Declarer`)
	m.Match(`$_.NewREPLSession`).
		Where(
			m.File().PkgPath.Matches(`/modules/`) &&
				!m.File().Name.Matches(`_test\.go$`) &&
				!m.File().PkgPath.Matches(`remediation-orchestrator/modules/agent$`),
		).
		Report(`only the agent module starts a REPL session; it runs the code that the agent writes`)
}
