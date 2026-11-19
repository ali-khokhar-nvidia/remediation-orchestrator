# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Check rejection of invalid authentication and authorization chart values.

The chart suite exercises mode-specific safety constraints and identity settings,
with nearby valid cases to distinguish input validation from rendering coverage.
"""

import json

from nrotest.chart import BASE, LOCAL, PROD, ChartTest, has_env, merge_json, query
from nrotest.helpers import has

from .fixtures import DEX_WITH_NVPROXY, NVPROXY, OIDC_PROXY, TELEPORT, TRUSTED_JWT_ISSUERS


def test_invalid_development_and_dex_auth():
    s = ChartTest()
    # developmentNone gating
    s.neg('{"development":{"allowUnauthenticated":false}}', "allowUnauthenticated=true", files=LOCAL)
    s.neg('{"service":{"type":"NodePort"}}', "service.type=ClusterIP", files=LOCAL)
    s.neg('{"ingress":{"enabled":true,"tlsSecretName":"tls"}}', "ingress.enabled=false", files=LOCAL)
    s.neg('{"httpRoute":{"enabled":true,"parentRefs":[{"name":"gw"}]}}', "httpRoute.enabled=false", files=LOCAL)
    s.neg('{"features":{"dynamicModules":true}}', "require auth.mode=dex", files=LOCAL)
    s.neg('{"features":{"onboarding":true}}', "require auth.mode=dex", files=LOCAL)
    s.neg(
        '{"auth":{"dex":{"backendUrl":"http://dex:5556"}}}',
        "auth.dex.issuerUrl, backendUrl, existingSecret and grpcAddress must be empty when auth.mode=developmentNone: only auth.mode=dex reads them",
        files=LOCAL,
    )
    s.neg('{"auth":{"siteAdminGroups":["admins"]}}', "siteAdminGroups must be empty", files=LOCAL)
    s.neg('{"auth":{"mode":"none"}}', "at '/auth/mode': value must be one of", files=LOCAL)
    s.neg(
        '{"temporal":{"ui":{"service":"temporal-web"},"uiProxy":{"enabled":true}}}',
        "temporal.uiProxy.enabled=true requires auth.mode=dex",
        files=LOCAL,
    )

    # dex mode
    s.neg('{"publicUrl":"http://remediation-orchestrator.example.com"}', "requires an https publicUrl")
    s.neg('{"publicUrl":"http://localhost:6787"}', "requires an https publicUrl")
    s.neg(
        '{"publicUrl":"http://remediation-orchestrator.example.com","development":{"allowInsecureHttp":true}}',
        "loopback",
    )
    s.neg('{"development":{"allowInsecureHttp":true}}', "loopback")
    s.neg('{"development":{"allowUnauthenticated":true}}', "must be false when auth.mode=dex")
    s.neg('{"auth":{"dex":{"backendUrl":""}}}', "auth.dex.backendUrl is required")
    s.neg('{"auth":{"dex":{"clientId":""}}}', "auth.dex.clientId is required")
    s.neg('{"auth":{"dex":{"existingSecret":""}}}', "auth.dex.existingSecret is required")
    s.neg('{"auth":{"dex":{"issuerUrl":"http://dex.example.com"}}}', "must use https")
    s.neg('{"auth":{"mode":"oidc"}}', "at '/auth/mode': value must be one of")


def test_invalid_proxy_auth():
    s = ChartTest()
    # nvproxy and teleport modes
    for mode, values in [("nvproxy", NVPROXY), ("teleport", TELEPORT)]:
        s.neg(
            merge_json(values, '{"networkPolicy":{"enabled":false}}'),
            "auth.mode="
            + mode
            + " requires networkPolicy.enabled: true with at least one networkPolicy.ingressPeers entry",
        )
        s.neg(
            merge_json(values, '{"networkPolicy":{"ingressPeers":[]}}'),
            "auth.mode="
            + mode
            + " requires networkPolicy.enabled: true with at least one networkPolicy.ingressPeers entry",
        )
        s.neg(
            merge_json(values, '{"ingress":{"enabled":true,"tlsSecretName":"tls"}}'),
            "auth.mode=" + mode + " requires ingress.enabled=false and httpRoute.enabled=false",
        )
        s.neg(
            merge_json(values, '{"httpRoute":{"enabled":true,"parentRefs":[{"name":"gw"}]}}'),
            "auth.mode=" + mode + " requires ingress.enabled=false and httpRoute.enabled=false",
        )
        s.neg(
            merge_json(values, '{"development":{"allowUnauthenticated":true}}'),
            "development.allowUnauthenticated must be false when auth.mode=" + mode,
        )
        s.neg(
            merge_json(values, '{"development":{"allowInsecureHttp":true}}'),
            "development.allowInsecureHttp applies only to auth.mode=dex; set it to false when auth.mode=" + mode,
        )
    s.neg(
        merge_json(NVPROXY, '{"networkPolicy":{"enabled":false}}'),
        "the proxy in front of the service must be the only source that reaches the pod",
    )
    s.neg(
        merge_json(NVPROXY, '{"temporal":{"ui":{"service":"temporal-web"},"uiProxy":{"enabled":true}}}'),
        "auth.mode=nvproxy requires temporal.uiProxy.enabled=false: the proxy in front of the service routes /temporal to the Temporal UI itself",
    )
    s.neg(
        merge_json(TELEPORT, '{"auth":{"teleport":{"appName":""}}}'),
        "auth.mode=teleport requires auth.teleport.appName (the Teleport application name set as teleport.dev/name on the frontend Service)",
    )
    s.neg(
        merge_json(TELEPORT, '{"auth":{"teleport":{"issuer":""}}}'),
        "auth.mode=teleport requires auth.teleport.issuer (the Teleport cluster name, for example teleport.example.org)",
    )
    s.neg(
        merge_json(TELEPORT, '{"auth":{"teleport":{"appName":"Bad_Name"}}}'),
        "at '/auth/teleport/appName': 'Bad_Name' does not match pattern",
    )
    s.neg(
        merge_json(TELEPORT, '{"auth":{"teleport":{"issuer":"https://teleport.example.org"}}}'),
        "at '/auth/teleport/issuer': 'https://teleport.example.org' does not match pattern",
    )
    s.neg(
        merge_json(TELEPORT, '{"auth":{"teleport":{"jwksUrl":"teleport.example.org/jwks"}}}'),
        "at '/auth/teleport/jwksUrl': 'teleport.example.org/jwks' does not match pattern",
    )

    # The schema rejects an empty cluster domain, so the templates carry no rule of their own for it.
    s.neg(
        merge_json(TELEPORT, '{"auth":{"teleport":{"clusterDomain":""}}}'),
        "at '/auth/teleport/clusterDomain': '' does not match pattern",
    )
    s.neg(
        merge_json(TELEPORT, '{"auth":{"teleport":{"serviceLabels":{"team":1}}}}'),
        "at '/auth/teleport/serviceLabels/team': got number, want string",
    )
    s.neg(
        merge_json(TELEPORT, '{"auth":{"teleport":{"serviceAnnotations":{"bad key":"x"}}}}'),
        'auth.teleport.serviceAnnotations key "bad key" is not a valid Kubernetes label or annotation key',
    )
    s.neg('{"auth":{"teleport":{"unknown":""}}}', "at '/auth/teleport': additional properties 'unknown' not allowed")

    # oidcProxy mode
    s.neg(
        merge_json(OIDC_PROXY, '{"networkPolicy":{"enabled":false}}'),
        "auth.mode=oidcProxy requires networkPolicy.enabled: true with at least one networkPolicy.ingressPeers entry: the OIDC proxy in front of the service must be the only source that reaches the pod",
    )
    s.neg(
        merge_json(OIDC_PROXY, '{"networkPolicy":{"ingressPeers":[]}}'),
        "auth.mode=oidcProxy requires networkPolicy.enabled: true with at least one networkPolicy.ingressPeers entry",
    )
    s.neg(
        merge_json(OIDC_PROXY, '{"ingress":{"enabled":true,"tlsSecretName":"tls"}}'),
        "auth.mode=oidcProxy requires ingress.enabled=false: an Ingress would bypass the OIDC proxy's authentication policy; expose the service through the proxy, for example with httpRoute",
    )
    s.neg(
        merge_json(OIDC_PROXY, '{"development":{"allowInsecureHttp":true}}'),
        "development.allowInsecureHttp applies only to auth.mode=dex; set it to false when auth.mode=oidcProxy",
    )
    s.neg(
        merge_json(OIDC_PROXY, '{"development":{"allowUnauthenticated":true}}'),
        "development.allowUnauthenticated must be false when auth.mode=oidcProxy",
    )

    # Proxy modes require issuers; Dex accepts them only when explicitly configured.
    for mode, values in [("nvproxy", NVPROXY), ("oidcProxy", OIDC_PROXY)]:
        s.neg(
            merge_json(values, '{"auth":{"trustedJwtIssuers":[]}}'),
            "auth.mode="
            + mode
            + " requires at least one auth.trustedJwtIssuers entry: the service verifies every forwarded token against them",
        )
    for mode, values, files in [("developmentNone", "{}", LOCAL), ("teleport", TELEPORT, BASE)]:
        s.neg(
            merge_json(values, '{"auth":{"trustedJwtIssuers":' + TRUSTED_JWT_ISSUERS + "}}"),
            "auth.trustedJwtIssuers must be empty when auth.mode="
            + mode
            + ": only auth.mode=dex, nvproxy and oidcProxy read it",
            files=files,
        )
    s.render(DEX_WITH_NVPROXY)
    for entry, error in [
        (
            {"issuer": "https://idp.example.org", "audience": "nro", "jwksUrl": "http://idp.example.org/keys"},
            "at '/auth/trustedJwtIssuers/0/jwksUrl': 'http://idp.example.org/keys' does not match pattern",
        ),
        (
            {"issuer": "https://idp.example.org", "audience": "nro", "jwksUrl": "http://dex.svc.example.org/keys"},
            "at '/auth/trustedJwtIssuers/0/jwksUrl': 'http://dex.svc.example.org/keys' does not match pattern",
        ),
        (
            {"issuer": "", "audience": "nro", "jwksUrl": "https://idp.example.org/keys"},
            "at '/auth/trustedJwtIssuers/0/issuer': '' does not match pattern",
        ),
        (
            {"issuer": "https://idp.example.org", "jwksUrl": "https://idp.example.org/keys"},
            "at '/auth/trustedJwtIssuers/0': missing property 'audience'",
        ),
        (
            {
                "issuer": "https://idp.example.org",
                "audience": "nro",
                "jwksUrl": "https://idp.example.org/keys",
                "x": "",
            },
            "at '/auth/trustedJwtIssuers/0': additional properties 'x' not allowed",
        ),
    ]:
        for values in [NVPROXY, DEX_WITH_NVPROXY]:
            s.neg(merge_json(values, json.dumps({"auth": {"trustedJwtIssuers": [entry]}})), error)
    entry = {"issuer": "https://idp.example.org", "audience": "nro", "jwksUrl": "https://idp.example.org/keys"}
    for values in [NVPROXY, DEX_WITH_NVPROXY]:
        s.neg(
            merge_json(values, json.dumps({"auth": {"trustedJwtIssuers": [entry, dict(entry, audience="other")]}})),
            "auth.trustedJwtIssuers lists issuer https://idp.example.org more than once: the service accepts one entry per issuer",
        )
    s.render(
        merge_json(
            OIDC_PROXY,
            '{"auth":{"trustedJwtIssuers":[{"issuer":"https://nro.example.org/auth/dex","audience":"nro","jwksUrl":"http://dex.identity.svc:5556/auth/dex/keys"}]}}',
        )
    )

    # Every proxy mode: only dex reads the Dex keys, and a NodePort or LoadBalancer Service is a
    # second path to the pod that bypasses the identity layer.
    for mode, values in [("nvproxy", NVPROXY), ("teleport", TELEPORT), ("oidcProxy", OIDC_PROXY)]:
        for dex in [
            {"grpcAddress": "dex.identity.svc:5557"},
            {"backendUrl": "http://dex.identity.svc:5556"},
            {"existingSecret": "remediation-orchestrator-dex-client"},
            {"issuerUrl": "https://idp.example.org/dex"},
        ]:
            s.neg(
                merge_json(values, json.dumps({"auth": {"dex": dex}})),
                "auth.dex.issuerUrl, backendUrl, existingSecret and grpcAddress must be empty when auth.mode="
                + mode
                + ": only auth.mode=dex reads them",
            )
        for service_type in ["NodePort", "LoadBalancer"]:
            s.neg(
                merge_json(values, json.dumps({"service": {"type": service_type}})),
                "auth.mode="
                + mode
                + " requires service.type=ClusterIP: a NodePort or LoadBalancer Service is a second path to the pod that bypasses the ",
            )

        # Nearest allowed: an explicit ClusterIP, and the Dex keys the chart does not check outside dex.
        s.render(
            merge_json(
                values,
                '{"service":{"type":"ClusterIP"},"auth":{"dex":{"clientId":"other","clientSecretKey":"other-key"}}}',
            )
        )
        has_env(s.out, "MAESTRO_DEX_CLIENT_ID", "")
    s.neg(
        merge_json(NVPROXY, '{"service":{"type":"LoadBalancer"}}'),
        "auth.mode=nvproxy requires service.type=ClusterIP: a NodePort or LoadBalancer Service is a second path to the pod that bypasses the proxy",
    )
    s.neg(
        merge_json(TELEPORT, '{"service":{"type":"NodePort"}}'),
        "auth.mode=teleport requires service.type=ClusterIP: a NodePort or LoadBalancer Service is a second path to the pod that bypasses the Teleport agent",
    )

    # dex verifies its own tokens, so it keeps every Service type.
    s.render('{"service":{"type":"NodePort"}}')
    has(s.out, "type: NodePort")

    # developmentNone rejects the insecure-http acknowledgement, which only dex reads.
    s.neg(
        '{"development":{"allowInsecureHttp":true}}',
        "development.allowInsecureHttp applies only to auth.mode=dex; set it to false when auth.mode=developmentNone",
        files=LOCAL,
    )


def test_invalid_temporal_ui_authorization():
    s = ChartTest()
    # The Temporal UI authorization endpoint denies every request without enforced authorization
    # and admits site administrators only.
    s.neg(
        '{"auth":{"authorizationProvider":"none","siteAdminGroups":[]}}',
        "temporal.uiProxy.enabled=true requires auth.authorizationProvider=rbac: the Temporal UI authorization endpoint denies every request when authorization is not enforced",
        files=PROD,
    )
    s.neg(
        '{"auth":{"siteAdminGroups":[],"allowEmptySiteAdminGroups":true}}',
        "temporal.uiProxy.enabled=true requires at least one auth.siteAdminGroups entry: the Temporal UI authorization endpoint admits site administrators only, so an empty list makes the Temporal UI unreachable for everyone",
        files=PROD,
    )


def test_invalid_teleport_identity():
    s = ChartTest()
    # The Teleport provider trims and rejects a blank audience and requires https for the JWKS URL,
    # allowing http on a loopback host or an in-cluster Service. The JWKS URL takes no userinfo,
    # query or fragment.
    s.neg(
        merge_json(TELEPORT, '{"auth":{"teleport":{"audience":"  "}}}'),
        "at '/auth/teleport/audience': '  ' does not match pattern",
    )
    s.neg(
        merge_json(TELEPORT, '{"auth":{"teleport":{"audience":" https://nro.example.org"}}}'),
        "at '/auth/teleport/audience': ' https://nro.example.org' does not match pattern",
    )
    for url in [
        "http://teleport.example.org/.well-known/jwks.json",
        "https://teleport.example.org/jwks with space",
        "https://user:secret@teleport.example.org/.well-known/jwks.json",
        "https://teleport.example.org/.well-known/jwks.json?x=1",
        "https://teleport.example.org/.well-known/jwks.json#keys",
        "http://user@localhost:3080/.well-known/jwks.json",
        "http://teleport.svc.example.org/.well-known/jwks.json",
    ]:
        s.neg(
            merge_json(TELEPORT, query(["jq", "-cn", "--arg", "url", url, "{auth: {teleport: {jwksUrl: $url}}}"])),
            "at '/auth/teleport/jwksUrl': '" + url + "' does not match pattern",
        )
    s.render(
        merge_json(
            TELEPORT,
            '{"auth":{"teleport":{"audience":"https://nro.example.org","jwksUrl":"http://localhost:3080/.well-known/jwks.json"}}}',
        )
    )
    s.render(
        merge_json(
            TELEPORT, '{"auth":{"teleport":{"jwksUrl":"http://teleport.teleport.svc:3080/.well-known/jwks.json"}}}'
        )
    )
    s.render(
        merge_json(
            TELEPORT, '{"auth":{"teleport":{"jwksUrl":"https://teleport.example.org:443/.well-known/jwks.json"}}}'
        )
    )
    s.render(merge_json(TELEPORT, '{"auth":{"teleport":{"jwksUrl":"https://[2001:db8::1]:3080"}}}'))
    has_env(s.out, "MAESTRO_TELEPORT_JWKS_URL", "https://[2001:db8::1]:3080")


def test_invalid_authorization_and_admin_groups():
    s = ChartTest()
    # Authorization. rbac without administrators is an explicit opt-in in every mode that
    # authenticates, and the flag must not outlive the groups.
    EMPTY_ADMINS_ERROR = "auth.siteAdminGroups is empty with auth.authorizationProvider=rbac: every administrator route is unreachable; list at least one group, or set auth.allowEmptySiteAdminGroups: true to deploy that way on purpose"
    for values in ["{}", NVPROXY, TELEPORT, OIDC_PROXY]:
        s.neg(merge_json(values, '{"auth":{"siteAdminGroups":[]}}'), EMPTY_ADMINS_ERROR)
        s.neg(
            merge_json(values, '{"auth":{"allowEmptySiteAdminGroups":true}}'),
            "auth.allowEmptySiteAdminGroups: true has no effect when auth.siteAdminGroups is set; remove it",
        )
        s.neg(
            merge_json(values, '{"auth":{"authorizationProvider":"none"}}'),
            "auth.siteAdminGroups must be empty when auth.authorizationProvider=none: site administrators exist only with rbac",
        )
        s.neg(
            merge_json(
                values,
                '{"auth":{"authorizationProvider":"none","siteAdminGroups":[],"allowEmptySiteAdminGroups":true}}',
            ),
            "auth.allowEmptySiteAdminGroups: true has no effect when auth.authorizationProvider=none, which has no site administrators; remove it",
        )
    s.neg(
        '{"auth":{"authorizationProvider":"rbac","siteAdminGroups":[],"allowEmptySiteAdminGroups":false}}',
        EMPTY_ADMINS_ERROR,
    )
    s.neg(
        '{"auth":{"authorizationProvider":"none","siteAdminGroups":["admins"]}}',
        "auth.siteAdminGroups must be empty when auth.mode=developmentNone",
        files=LOCAL,
    )
    s.neg('{"auth":{"authorizationProvider":"allowAll"}}', "at '/auth/authorizationProvider': value must be one of")
    s.neg(
        '{"auth":{"allowEmptySiteAdminGroups":"yes"}}', "at '/auth/allowEmptySiteAdminGroups': got string, want boolean"
    )

    # The binary splits the list on commas and trims each group, so a comma, a blank entry or
    # surrounding whitespace would change the administrators silently.
    for group in [" ", " admins", "admins ", "a,b"]:
        s.neg(
            query(["jq", "-cn", "--arg", "group", group, "{auth: {siteAdminGroups: [$group]}}"]),
            "at '/auth/siteAdminGroups/0': '" + group + "' does not match pattern",
        )
    s.render('{"auth":{"siteAdminGroups":["platform admins","a"]}}')
    has_env(s.out, "MAESTRO_SITE_ADMIN_GROUPS", "platform admins,a")


def test_invalid_site_role_mappings():
    s = ChartTest()
    group = '{"auth":{"siteRoleMappings":{"groupMappings":[{"group":"platform-operators","role":"operator"}]}}}'
    rbac_only = (
        "auth.siteRoleMappings requires auth.authorizationProvider=rbac outside auth.mode=developmentNone: "
        "the service applies site role mappings only with RBAC"
    )
    s.guard(merge_json(group, '{"auth":{"authorizationProvider":"none","siteAdminGroups":[]}}'), rbac_only)
    s.guard(group, rbac_only, files=LOCAL)

    # Duplicate keys fail at render, as the service would fail at startup; one row per list.
    for field, key in [("groupMappings", "group"), ("roleMappings", "claimRole"), ("clientMappings", "clientId")]:
        entry = '{"' + key + '":"dup","role":"viewer"}'
        s.guard(
            '{"auth":{"siteRoleMappings":{"' + field + '":[' + entry + "," + entry + "]}}}",
            "auth.siteRoleMappings."
            + field
            + " lists "
            + key
            + ' "dup" more than once: the service rejects duplicate mapping keys',
        )
    # The same key in two lists is two mappings, not a duplicate.
    s.render(
        '{"auth":{"siteRoleMappings":{"groupMappings":[{"group":"dup","role":"viewer"}],'
        '"clientMappings":[{"clientId":"dup","role":"viewer"}]}}}'
    )

    # The schema rejects what the service would: unknown roles, blank keys and unknown fields.
    s.neg('{"auth":{"siteRoleMappings":{"groupMappings":[{"group":"ops","role":"owner"}]}}}', "value must be one of")
    s.neg('{"auth":{"siteRoleMappings":{"groupMappings":[{"group":" ","role":"viewer"}]}}}', "does not match pattern")
    s.neg('{"auth":{"siteRoleMappings":{"roleMappings":[{"role":"viewer"}]}}}', "missing property 'claimRole'")
    s.neg('{"auth":{"siteRoleMappings":{"defaultRole":"viewer"}}}', "additional properties 'defaultRole' not allowed")

    # The chart owns the site RBAC volume name and mount path.
    s.neg(
        '{"extraVolumes":[{"name":"site-rbac","emptyDir":{}}]}', "extraVolumes name site-rbac is reserved by the chart"
    )
    s.neg(
        '{"extraVolumes":[{"name":"x","emptyDir":{}}],'
        '"extraVolumeMounts":[{"name":"x","mountPath":"/etc/remediation-orchestrator-site"}]}',
        "extraVolumeMounts mountPath /etc/remediation-orchestrator-site overlaps chart-managed path "
        "/etc/remediation-orchestrator-site",
    )
