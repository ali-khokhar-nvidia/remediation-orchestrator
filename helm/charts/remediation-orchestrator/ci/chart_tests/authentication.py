# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Check rendered authentication and authorization wiring across chart auth modes.

The chart suite asserts runtime environment settings, identity-related Service
metadata and operator notes, complementing the invalid-input checks in auth_validation.
"""

import json

from nrotest.chart import LOCAL, PROD, ROUTE, ChartTest, has_env, has_kind, merge_json, query
from nrotest.helpers import check, has, lacks

from .fixtures import DEX_WITH_NVPROXY, NVPROXY, OIDC_PROXY, TELEPORT

# auth.trustedJwtIssuers as the chart renders it: toJson sorts the keys and the value is quoted.
TRUSTED_JWT_ISSUERS_ENV = '[{\\"audience\\":\\"remediation-orchestrator\\",\\"issuer\\":\\"https://idp.example.org\\",\\"jwksUrl\\":\\"https://idp.example.org/keys\\"}]'

NRO_SVC = "custom-remediation-orchestrator"
NGINX_SVC = "custom-remediation-orchestrator-nginx"


def service_meta_check(text, name, filter):
    """Assert jq filter over the metadata of the Service called name in text."""
    docs = query(["yq", "-o", "json", "-I", "0"], text)
    meta = query(
        [
            "jq",
            "-sc",
            "--arg",
            "name",
            name,
            '.[] | select(.kind == "Service" and .metadata.name == $name) | .metadata',
        ],
        docs,
    )
    query(["jq", "-e", filter], meta)


def test_nvproxy_and_teleport_modes():
    s = ChartTest()
    base = s.render()
    has_env(base, "MAESTRO_DISABLE_NVPROXY_AUTH", "true")
    lacks(base, "MAESTRO_TRUSTED_JWT_ISSUERS")
    dex_with_nvproxy = s.render(DEX_WITH_NVPROXY)
    for name, value in [
        ("MAESTRO_DISABLE_NVPROXY_AUTH", "false"),
        ("MAESTRO_TRUSTED_JWT_ISSUERS", TRUSTED_JWT_ISSUERS_ENV),
        ("MAESTRO_ENABLE_OIDC_AUTH", "false"),
        ("MAESTRO_REQUIRE_UI_AUTH", "true"),
        ("MAESTRO_DEX_BACKEND_URL", "http://dex.identity.svc:5556"),
    ]:
        has_env(dex_with_nvproxy, name, value)
    has(dex_with_nvproxy, "remediation-orchestrator-dex-client")

    # Both trust the identity layer in front of the service, so they need the NetworkPolicy and
    # leave exposure to that layer. Only dex reads the Dex keys BASE sets, so the proxy fixtures
    # clear them; the Dex env must be empty.
    nvproxy = s.render(NVPROXY)
    for pair in [
        "MAESTRO_DISABLE_NVPROXY_AUTH=false",
        "MAESTRO_ENABLE_OIDC_AUTH=false",
        "MAESTRO_ENABLE_TELEPORT_AUTH=false",
        "MAESTRO_REQUIRE_UI_AUTH=true",
        "MAESTRO_AUTHORIZATION_PROVIDER=rbac",
        "MAESTRO_SITE_ADMIN_GROUPS=admins",
        "MAESTRO_DEX_ISSUER_URL=",
        "MAESTRO_DEX_BACKEND_URL=",
        "MAESTRO_DEX_CLIENT_ID=",
        "MAESTRO_DEX_GRPC_ADDR=",
        "MAESTRO_AUTH_REDIRECT_URL=",
        "MAESTRO_DEX_CLIENT_SECRET=",
        "MAESTRO_TRUSTED_JWT_ISSUERS=" + TRUSTED_JWT_ISSUERS_ENV,
    ]:
        name, value = pair.split("=", 1)
        has_env(nvproxy, name, value)
    lacks(nvproxy, "remediation-orchestrator-dex-client", "nvproxy mode must not reference the Dex client Secret")
    lacks(nvproxy, "MAESTRO_TELEPORT_")
    lacks(nvproxy, "teleport.dev/name")
    has_kind(nvproxy, "NetworkPolicy")
    s.render(merge_json(NVPROXY, '{"features":{"onboarding":true,"dynamicModules":true}}'))
    has_env(s.out, "MAESTRO_ENABLE_DYNAMIC_MODULES", "true")

    # teleport without the proxy: the NVIDIA Remediation Orchestrator Service is the frontend.
    teleport = s.render(TELEPORT)
    for pair in [
        "MAESTRO_ENABLE_TELEPORT_AUTH=true",
        "MAESTRO_TELEPORT_ISSUER=teleport.example.org",
        ("MAESTRO_TELEPORT_AUDIENCE=http://" + NRO_SVC + ".custom-namespace.svc.cluster.local:6787"),
        "MAESTRO_DISABLE_NVPROXY_AUTH=true",
        "MAESTRO_ENABLE_OIDC_AUTH=false",
        "MAESTRO_REQUIRE_UI_AUTH=true",
        "MAESTRO_AUTHORIZATION_PROVIDER=rbac",
        "MAESTRO_SITE_ADMIN_GROUPS=admins",
        "MAESTRO_DEX_ISSUER_URL=",
        "MAESTRO_DEX_BACKEND_URL=",
        "MAESTRO_DEX_CLIENT_SECRET=",
    ]:
        name, value = pair.split("=", 1)
        has_env(teleport, name, value)
    lacks(teleport, "MAESTRO_TELEPORT_JWKS_URL", "the JWKS URL is left to the binary default when unset")
    lacks(teleport, "remediation-orchestrator-dex-client", "teleport mode must not reference the Dex client Secret")
    service_meta_check(teleport, NRO_SVC, '.annotations == {"teleport.dev/name": "remediation-orchestrator"}')

    # teleport behind the Temporal UI proxy: the nginx Service is the frontend and the authz
    # subrequest forwards the Teleport JWT.
    teleport_proxy = s.render(
        merge_json(
            TELEPORT,
            '{"ingress":{"enabled":false},"commonAnnotations":{"team":"ops"},"auth":{"teleport":{"serviceLabels":{"teleport.example.org/expose":"yes"},"serviceAnnotations":{"teleport.dev/name":"ignored","teleport.example.org/rewrite":"on"}}}}',
        ),
        files=PROD,
    )
    has_env(
        teleport_proxy, "MAESTRO_TELEPORT_AUDIENCE", ("http://" + NGINX_SVC + ".custom-namespace.svc.cluster.local:80")
    )
    service_meta_check(
        teleport_proxy,
        NGINX_SVC,
        '.annotations == {"team": "ops", "teleport.dev/name": "remediation-orchestrator", "teleport.example.org/rewrite": "on"} and .labels["teleport.example.org/expose"] == "yes" and .labels["app.kubernetes.io/component"] == "nginx"',
    )
    service_meta_check(
        teleport_proxy,
        NRO_SVC,
        '(.annotations | has("teleport.dev/name") | not) and (.labels | has("teleport.example.org/expose") | not)',
    )
    has(teleport_proxy, "proxy_set_header Teleport-Jwt-Assertion $http_teleport_jwt_assertion;")
    has_kind(teleport_proxy, "NetworkPolicy")

    # Chart-owned label keys win over serviceLabels; an explicit audience, cluster domain and JWKS URL pass through.
    s.render(
        merge_json(
            TELEPORT,
            '{"auth":{"teleport":{"audience":"https://nro.teleport.example.org","jwksUrl":"https://teleport.example.org/.well-known/jwks.json","serviceLabels":{"app.kubernetes.io/component":"wrong"}}}}',
        )
    )
    has_env(s.out, "MAESTRO_TELEPORT_AUDIENCE", "https://nro.teleport.example.org")
    has_env(s.out, "MAESTRO_TELEPORT_JWKS_URL", "https://teleport.example.org/.well-known/jwks.json")
    service_meta_check(s.out, NRO_SVC, '.labels["app.kubernetes.io/component"] == "remediation-orchestrator"')
    s.render(merge_json(TELEPORT, '{"auth":{"teleport":{"clusterDomain":"cluster.example.org"}}}'))
    has_env(
        s.out, "MAESTRO_TELEPORT_AUDIENCE", ("http://" + NRO_SVC + ".custom-namespace.svc.cluster.example.org:6787")
    )

    # Dex modes never forward the Teleport header or annotate a Service.
    lacks(base, "Teleport-Jwt-Assertion")
    lacks(base, "teleport.dev/name")


def test_authorization_and_oidcproxy():
    s = ChartTest()
    base = s.render()
    local_out = s.render(files=LOCAL)
    nvproxy = s.render(NVPROXY)
    teleport = s.render(TELEPORT)

    # s.notes() captures the rendered NOTES.txt text through a scratch copy of the chart, offline.
    NO_AUTHZ = '{"auth":{"authorizationProvider":"none","siteAdminGroups":[]}}'
    NO_ADMINS = '{"auth":{"siteAdminGroups":[],"allowEmptySiteAdminGroups":true}}'

    # The defaults print neither warning; dex prints the port-forward hint.
    s.notes()
    has(s.out, "Auth mode:   dex")
    lacks(s.out, "WARNING")

    # The bootstrap instruction follows the schema migrator.
    has(
        s.out,
        """Complete remediation-orchestrator-bootstrap with --wait --wait-for-jobs before installing this release;
it migrates the schema and prepares Temporal.""",
    )
    lacks(s.out, "migrates the schema at startup")
    s.notes('{"database":{"migrateOnStartup":true}}')
    has(s.out, "database.migrateOnStartup=true: this release migrates the schema at startup.")
    lacks(s.out, "Complete remediation-orchestrator-bootstrap")

    has(s.out, "port-forward --address 127.0.0.1 service/custom-remediation-orchestrator 6787:6787")

    # none renders the provider and no administrators, in every mode that authenticates. UI auth
    # stays on, so the REPL refuses a caller without an identity even though none authorizes it.
    for values in ["{}", NVPROXY, TELEPORT, OIDC_PROXY]:
        s.render(merge_json(values, NO_AUTHZ))
        has_env(s.out, "MAESTRO_AUTHORIZATION_PROVIDER", "none")
        has_env(s.out, "MAESTRO_SITE_ADMIN_GROUPS", "")
        has_env(s.out, "MAESTRO_REQUIRE_UI_AUTH", "true")
    s.notes(NO_AUTHZ)
    has(s.out, "WARNING: auth.authorizationProvider=none.")

    # rbac with no administrators, on purpose.
    for values in ["{}", NVPROXY, TELEPORT, OIDC_PROXY]:
        s.render(merge_json(values, NO_ADMINS))
        has_env(s.out, "MAESTRO_AUTHORIZATION_PROVIDER", "rbac")
        has_env(s.out, "MAESTRO_SITE_ADMIN_GROUPS", "")
    s.notes(NO_ADMINS)
    has(s.out, "WARNING: auth.siteAdminGroups is empty (auth.allowEmptySiteAdminGroups=true). Every")
    lacks(s.out, "authorizationProvider=none")

    # developmentNone always renders none and prints no authorization warning.
    s.render('{"auth":{"authorizationProvider":"rbac"}}', files=LOCAL)
    check.true(s.out == local_out, "developmentNone must render the same with either authorizationProvider")

    # developmentNone has no administrators to opt out of, so the flag would only linger.
    s.neg(
        '{"auth":{"allowEmptySiteAdminGroups":true}}',
        "auth.allowEmptySiteAdminGroups: true has no effect when auth.mode=developmentNone; remove it",
        files=LOCAL,
    )
    s.notes(files=LOCAL)
    lacks(s.out, "WARNING")
    has(s.out, "port-forward --address 127.0.0.1 service/custom-remediation-orchestrator 6787:6787")

    # oidcProxy: the OIDC bearer token, the NVProxy header and the cookie are verified against the trusted issuers.
    oidc_proxy = s.render(OIDC_PROXY)
    for pair in [
        "MAESTRO_ENABLE_OIDC_AUTH=true",
        "MAESTRO_DISABLE_NVPROXY_AUTH=false",
        "MAESTRO_ENABLE_TELEPORT_AUTH=false",
        "MAESTRO_REQUIRE_UI_AUTH=true",
        "MAESTRO_AUTHORIZATION_PROVIDER=rbac",
        "MAESTRO_SITE_ADMIN_GROUPS=admins",
        "MAESTRO_DEX_ISSUER_URL=",
        "MAESTRO_DEX_BACKEND_URL=",
        "MAESTRO_DEX_CLIENT_ID=",
        "MAESTRO_DEX_GRPC_ADDR=",
        "MAESTRO_AUTH_REDIRECT_URL=",
        "MAESTRO_DEX_CLIENT_SECRET=",
        "MAESTRO_TRUSTED_JWT_ISSUERS=" + TRUSTED_JWT_ISSUERS_ENV,
    ]:
        name, value = pair.split("=", 1)
        has_env(oidc_proxy, name, value)
    lacks(oidc_proxy, "remediation-orchestrator-dex-client", "oidcProxy mode must not reference the Dex client Secret")
    lacks(oidc_proxy, "MAESTRO_TELEPORT_")
    has_kind(oidc_proxy, "NetworkPolicy")
    s.notes(OIDC_PROXY)
    has(s.out, "The chart cannot check that the proxy's policy")
    has(
        s.out,
        """The proxy must validate or strip the Authorization
and X-Nvproxy-Auth-Token headers and the nvproxyIdToken cookie on every request.""",
    )

    # The proxy modes answer users only through the identity layer, so NOTES omits the port-forward hint.
    has(s.out, "The service answers users only through the proxy; a port-forwarded request carries no identity.")
    lacks(s.out, "port-forward --address")
    s.notes(NVPROXY)
    has(
        s.out,
        "The proxy must set or strip the X-Nvproxy-Auth-Token\nheader and the nvproxyIdToken cookie on every request.",
    )
    has(s.out, "The service answers users only through the proxy;")
    lacks(s.out, "port-forward --address")
    s.notes(TELEPORT)
    has(s.out, "The service answers users only through Teleport;")
    lacks(s.out, "port-forward --address")

    # Other modes keep OIDC off, and only the modes that verify forwarded tokens get issuers.
    for out in [base, nvproxy, teleport, local_out]:
        has_env(out, "MAESTRO_ENABLE_OIDC_AUTH", "false")
    for out in [base, teleport, local_out]:
        lacks(out, "MAESTRO_TRUSTED_JWT_ISSUERS")

    # The proxy's policy attaches to the HTTPRoute, and the Temporal UI proxy may sit behind it.
    s.render(OIDC_PROXY, files=ROUTE)
    has_kind(s.out, "HTTPRoute")
    s.render(merge_json(OIDC_PROXY, '{"ingress":{"enabled":false}}'), files=PROD)
    has(s.out, "auth_request /_remediation_orchestrator_temporal_authz;")
    has_env(s.out, "MAESTRO_ENABLE_OIDC_AUTH", "true")
    s.render(merge_json(OIDC_PROXY, '{"features":{"onboarding":true,"dynamicModules":true}}'))
    has_env(s.out, "MAESTRO_ENABLE_ONBOARDING_UI", "true")
    check.true(s.negatives >= 1, "negative coverage dropped")


SITE_RBAC_CONFIGMAP = "custom-remediation-orchestrator-site-rbac"
SITE_FILE = "/etc/remediation-orchestrator-site/site.toml"
# The service's built-in roles, every value the schema's rbacRole enum must keep.
ROLES = ["no-access", "viewer", "operator", "maintainer", "admin", "script-uploader"]


def site_toml(text):
    """Return the site.toml data of the rendered site RBAC ConfigMap."""
    selector = 'select(.kind == "ConfigMap" and .metadata.name == "' + SITE_RBAC_CONFIGMAP + '")'
    return query(["yq", "-r", selector + ' | .data["site.toml"]'], text).strip()


def site_mappings(**lists):
    """Return values JSON that sets the given auth.siteRoleMappings lists."""
    return json.dumps({"auth": {"siteRoleMappings": lists}})


def test_site_role_mappings():
    s = ChartTest()

    # Without mappings the chart renders no file and leaves the variable unset, so an
    # extraEnvFrom source can still supply it.
    base = s.render()
    lacks(base, "MAESTRO_SITE_CONFIG_FILE")
    lacks(base, "checksum/site-rbac")
    s.jq_check(
        '[.[] | select(.kind == "ConfigMap" and .metadata.name == "' + SITE_RBAC_CONFIGMAP + '")] | length == 0',
        "no site RBAC ConfigMap without mappings",
    )
    s.deploy_jq('[$pod.volumes[].name, $c.volumeMounts[].name] | index("site-rbac") == null', "no site RBAC volume")

    # Each list renders as the service's TOML table, in list order. Quotes, backslashes,
    # HTML-sensitive and non-ASCII characters in any key stay one string.
    tricky = 'a "quoted" \\ <&> \u00e9'
    out = s.render(
        site_mappings(
            groupMappings=[
                {"group": "platform-operators", "role": "operator"},
                {"group": "g " + tricky, "role": "viewer"},
            ],
            roleMappings=[
                {"claimRole": "workflow-maintainer", "role": "maintainer"},
                {"claimRole": "r " + tricky, "role": "viewer"},
            ],
            clientMappings=[{"clientId": "c " + tricky, "role": "viewer"}],
        )
    )
    has_env(out, "MAESTRO_SITE_CONFIG_FILE", SITE_FILE)
    check.eq(
        json.loads(s.toml_json(site_toml(out))),
        {
            "rbac": {
                "group_mappings": [
                    {"group": "platform-operators", "role": "operator"},
                    {"group": "g " + tricky, "role": "viewer"},
                ],
                "role_mappings": [
                    {"claim_role": "workflow-maintainer", "role": "maintainer"},
                    {"claim_role": "r " + tricky, "role": "viewer"},
                ],
                "client_mappings": [{"client_id": "c " + tricky, "role": "viewer"}],
            }
        },
        "site.toml must hold every mapping with its key unchanged",
    )
    s.deploy_jq(
        '($pod.volumes[] | select(.name == "site-rbac") | .configMap)'
        ' == {"name": "' + SITE_RBAC_CONFIGMAP + '", "items": [{"key": "site.toml", "path": "site.toml"}]}'
        ' and ($c.volumeMounts[] | select(.name == "site-rbac"))'
        ' == {"name": "site-rbac", "mountPath": "/etc/remediation-orchestrator-site", "readOnly": true}',
        "site RBAC file mounted read-only at the path MAESTRO_SITE_CONFIG_FILE names",
    )

    # The site ConfigMap carries commonAnnotations like every other chart resource.
    s.render(
        merge_json(
            '{"commonAnnotations":{"example.org/owner":"platform"}}',
            site_mappings(groupMappings=[{"group": "platform-operators", "role": "viewer"}]),
        )
    )
    s.jq_check(
        '(.[] | select(.kind == "ConfigMap" and .metadata.name == "' + SITE_RBAC_CONFIGMAP + '")'
        ' | .metadata.annotations["example.org/owner"]) == "platform"',
        "site RBAC ConfigMap carries commonAnnotations",
    )

    # Every built-in role renders, and the service reads the file only at startup, so each
    # change must give the pod template a new checksum.
    checksums = set()
    for role in ROLES:
        s.render(site_mappings(groupMappings=[{"group": "platform-operators", "role": role}]))
        rendered = json.loads(s.toml_json(site_toml(s.out)))["rbac"]["group_mappings"][0]["role"]
        check.eq(rendered, role, "site.toml role")
        checksums.add(
            query(
                [
                    "yq",
                    "-r",
                    'select(.kind == "Deployment") | .spec.template.metadata.annotations["checksum/site-rbac"]',
                ],
                s.out,
            )
        )
    check.eq(len(checksums), len(ROLES), "each site mapping change must change checksum/site-rbac")
