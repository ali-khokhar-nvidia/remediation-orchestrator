{{/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: Apache-2.0
 */}}

{{/*
Fail-closed validation of values combinations the JSON schema cannot express.
Every message names the offending key and how to fix it. Keep validation in this
file so resource templates and shared helpers report the same checks.
*/}}
{{- define "remediation-orchestrator.validate" -}}
{{- $v := .Values -}}

{{- /* Schema validation is required: values.schema.json guarantees that the modes, auth.teleport
and the security contexts read below are present and well typed. */ -}}
{{- $teleport := $v.auth.teleport }}
{{- /* The hardening baseline the README promises. Operators may add fields but not weaken these. */ -}}
{{- $psc := $v.podSecurityContext }}
{{- $sc := $v.securityContext }}
{{- $secure := list "RuntimeDefault" "Localhost" }}
{{- $podNonRoot := dig "runAsNonRoot" "" $psc }}
{{- if not (and (kindIs "bool" $podNonRoot) $podNonRoot) }}{{ fail "podSecurityContext.runAsNonRoot must be true" }}{{ end }}
{{- if not (has (dig "seccompProfile" "type" "" $psc) $secure) }}{{ fail "podSecurityContext.seccompProfile.type must be RuntimeDefault or Localhost" }}{{ end }}
{{- $nonRoot := dig "runAsNonRoot" true $sc }}
{{- if not (and (kindIs "bool" $nonRoot) $nonRoot) }}{{ fail "securityContext.runAsNonRoot must be true or unset (the container setting overrides podSecurityContext.runAsNonRoot)" }}{{ end }}
{{- if and (hasKey $sc "seccompProfile") (not (has (dig "seccompProfile" "type" "" $sc) $secure)) }}{{ fail "securityContext.seccompProfile.type must be RuntimeDefault or Localhost when set (the container setting overrides podSecurityContext.seccompProfile)" }}{{ end }}
{{- $readOnlyRoot := dig "readOnlyRootFilesystem" "" $sc }}
{{- if not (and (kindIs "bool" $readOnlyRoot) $readOnlyRoot) }}{{ fail "securityContext.readOnlyRootFilesystem must be true; add writable paths with extraVolumes and extraVolumeMounts" }}{{ end }}
{{- $escalation := dig "allowPrivilegeEscalation" "" $sc }}
{{- if not (and (kindIs "bool" $escalation) (not $escalation)) }}{{ fail "securityContext.allowPrivilegeEscalation must be false" }}{{ end }}
{{- $drop := dig "capabilities" "drop" (list) $sc }}
{{- if not (and (kindIs "slice" $drop) (has "ALL" $drop)) }}{{ fail "securityContext.capabilities.drop must contain ALL; add back individual capabilities with securityContext.capabilities.add" }}{{ end }}
{{- $publicUrl := include "remediation-orchestrator.publicUrl" . -}}
{{- $loopbackHttp := regexMatch "^http://(localhost|127\\.0\\.0\\.1)(:[0-9]+)?$" $publicUrl -}}
{{- $exposed := or $v.ingress.enabled $v.httpRoute.enabled -}}

{{- /* Shared resource names must meet Service naming requirements. */ -}}
{{- $fullname := include "remediation-orchestrator.fullname" . -}}
{{- if not (regexMatch "^[a-z]" $fullname) }}{{ fail (printf "the generated resource name %q must start with a lowercase letter to be a valid Kubernetes Service name; set fullnameOverride to a letter-leading name or use a letter-leading release name" $fullname) }}{{ end }}
{{- if and (eq $v.workload.kind "StatefulSet") (not (deepEqual $v.deploymentStrategy (dict "type" "Recreate"))) }}{{ fail "deploymentStrategy applies only to workload.kind=Deployment; keep the default when using StatefulSet" }}{{ end }}
{{- with $v.workload.selectorLabels }}
{{- if or (ne (index . "app.kubernetes.io/name") (include "remediation-orchestrator.name" $)) (ne (index . "app.kubernetes.io/instance") $.Release.Name) }}{{ fail "workload.selectorLabels must include the chart's app.kubernetes.io/name and app.kubernetes.io/instance labels" }}{{ end }}
{{- if and (hasKey . "app.kubernetes.io/component") (ne (index . "app.kubernetes.io/component") "remediation-orchestrator") }}{{ fail "workload.selectorLabels app.kubernetes.io/component must be remediation-orchestrator when present" }}{{ end }}
{{- range $key, $value := . }}
{{- if or (gt (len $value) 63) (not (regexMatch "^([A-Za-z0-9]([-A-Za-z0-9_.]*[A-Za-z0-9])?)?$" $value)) }}{{ fail (printf "workload.selectorLabels value for %q must be an empty string or a Kubernetes label value of at most 63 characters, starting and ending with a letter or digit" $key) }}{{ end }}
{{- end }}
{{- end }}

{{- /* Label and annotation keys. The schema cannot report a map key at the right location, so this check names the map. */ -}}
{{- $keyMaps := dict "commonLabels" $v.commonLabels "commonAnnotations" $v.commonAnnotations "podLabels" $v.podLabels "workload.selectorLabels" $v.workload.selectorLabels "podAnnotations" $v.podAnnotations "nodeSelector" $v.nodeSelector "service.annotations" $v.service.annotations "ingress.annotations" $v.ingress.annotations "serviceAccount.annotations" $v.serviceAccount.annotations "httpRoute.annotations" $v.httpRoute.annotations "metrics.serviceMonitor.labels" $v.metrics.serviceMonitor.labels "temporal.uiProxy.networkPolicy.webPodSelector" $v.temporal.uiProxy.networkPolicy.webPodSelector "auth.teleport.serviceLabels" $teleport.serviceLabels "auth.teleport.serviceAnnotations" $teleport.serviceAnnotations }}
{{- range $owner, $map := $keyMaps }}
{{- range $key, $_ := $map }}
{{- $parts := splitn "/" 2 $key }}
{{- $name := ternary $parts._1 $key (contains "/" $key) }}
{{- $prefixValid := or (not (contains "/" $key)) (and (le (len $parts._0) 253) (regexMatch "^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$" $parts._0)) }}
{{- if not (and $prefixValid (regexMatch "^[A-Za-z0-9]([-A-Za-z0-9_.]{0,61}[A-Za-z0-9])?$" $name)) }}{{ fail (printf "%s key %q is not a valid Kubernetes label or annotation key; use a name of at most 63 characters (letters, digits, '-', '_' and '.', starting and ending with a letter or digit), optionally after a lowercase DNS subdomain prefix and '/', for example example.com/team" $owner $key) }}{{ end }}
{{- end }}
{{- end }}

{{- /* image and required connection settings */ -}}
{{- if not $v.image.repository }}{{ fail "image.repository is required; build an image from the NVIDIA Remediation Orchestrator source and set image.repository" }}{{ end }}
{{- if eq (empty $v.image.tag) (empty $v.image.digest) }}{{ fail "image requires exactly one of image.tag or image.digest" }}{{ end }}
{{- if not $v.database.existingSecret }}{{ fail "database.existingSecret is required (a Secret holding the PostgreSQL connection string under database.connectionStringKey)" }}{{ end }}
{{- if not $v.temporal.address }}{{ fail "temporal.address is required (the Temporal frontend host:port)" }}{{ end }}
{{- if not $v.temporal.namespace }}{{ fail "temporal.namespace is required (an existing Temporal namespace)" }}{{ end }}
{{- /* The application appends workflows/<workflow ID>/<run ID>/history to this base without a separator. */ -}}
{{- with $v.temporal.uiUrl }}
{{- $uiUrl := urlParse . }}
{{- /* Reject even empty query/fragment delimiters: the appended workflow path would become part of them. */ -}}
{{- if or (not (has $uiUrl.scheme (list "http" "https"))) (not $uiUrl.host) (contains "?" .) (contains "#" .) }}{{ fail (printf "temporal.uiUrl must be an absolute http(s) URL with a host and no query or fragment (got %q)" .) }}{{ end }}
{{- $uiSuffix := printf "/namespaces/%s/" $v.temporal.namespace }}
{{- if not (hasSuffix $uiSuffix $uiUrl.path) }}{{ fail (printf "temporal.uiUrl path must end with %s (got %q): NVIDIA Remediation Orchestrator appends workflows/<workflow ID>/<run ID>/history to it, so it must link to the temporal.namespace namespace with a trailing slash, for example https://temporal.example.org%s" $uiSuffix . $uiSuffix) }}{{ end }}
{{- end }}
{{- if regexMatch "^https?://[^/?#@]*:$" $publicUrl }}{{ fail (printf "publicUrl ends with a colon but no port (got %q); remove the colon or add a port, for example https://nro.example.org:8443" $v.publicUrl) }}{{ end }}
{{- if not (regexMatch "^https?://([^/?#@:\\[\\]]+|\\[[0-9A-Fa-f:.]+\\])(:[0-9]{1,5})?$" $publicUrl) }}{{ fail (printf "publicUrl must be scheme://host[:port] with an http or https scheme and no path, query or fragment (got %q)" $v.publicUrl) }}{{ end }}
{{- /* Ingress hosts and HTTPRoute hostnames must be DNS names; a plain IP publicUrl stays valid for local use. */ -}}
{{- $publicHostname := include "remediation-orchestrator.publicHostname" . }}
{{- if or (contains ":" $publicHostname) (regexMatch "^[0-9]+(\\.[0-9]+){3}$" $publicHostname) }}
{{- if $v.ingress.enabled }}{{ fail (printf "publicUrl host %s is an IP address, but ingress.enabled=true uses it as the Ingress host, which must be a DNS name; set publicUrl to a DNS name such as https://nro.example.org" $publicHostname) }}{{ end }}
{{- if and $v.httpRoute.enabled (not $v.httpRoute.hostnames) }}{{ fail (printf "publicUrl host %s is an IP address, but httpRoute.enabled=true with empty httpRoute.hostnames uses it as the HTTPRoute hostname, which must be a DNS name; set publicUrl to a DNS name or list DNS names in httpRoute.hostnames" $publicHostname) }}{{ end }}
{{- end }}
{{- if and (not $v.serviceAccount.create) (not $v.serviceAccount.name) }}{{ fail "serviceAccount.name is required when serviceAccount.create=false" }}{{ end }}
{{- if $v.tests.enabled }}
{{- if not $v.tests.image.repository }}{{ fail "tests.image.repository is required when tests.enabled=true" }}{{ end }}
{{- if eq (empty $v.tests.image.tag) (empty $v.tests.image.digest) }}{{ fail "tests.image requires exactly one of tag or digest" }}{{ end }}
{{- end }}

{{- /* authentication */ -}}
{{- if eq $v.auth.mode "developmentNone" }}
{{- if not $v.development.allowUnauthenticated }}{{ fail "auth.mode=developmentNone requires development.allowUnauthenticated=true" }}{{ end }}
{{- if or $exposed (ne $v.service.type "ClusterIP") }}{{ fail "auth.mode=developmentNone requires ingress.enabled=false, httpRoute.enabled=false and service.type=ClusterIP" }}{{ end }}
{{- if or $v.features.onboarding $v.features.dynamicModules }}{{ fail "features.onboarding and features.dynamicModules require auth.mode=dex, nvproxy, teleport or oidcProxy" }}{{ end }}
{{- if $v.auth.siteAdminGroups }}{{ fail "auth.siteAdminGroups must be empty when auth.mode=developmentNone" }}{{ end }}
{{- if $v.auth.allowEmptySiteAdminGroups }}{{ fail "auth.allowEmptySiteAdminGroups: true has no effect when auth.mode=developmentNone; remove it" }}{{ end }}
{{- else }}
{{- if $v.development.allowUnauthenticated }}{{ fail (printf "development.allowUnauthenticated must be false when auth.mode=%s" $v.auth.mode) }}{{ end }}
{{- end }}
{{- if eq $v.auth.mode "dex" }}
{{- if $v.development.allowInsecureHttp }}
{{- if or $exposed (ne $v.service.type "ClusterIP") (not $loopbackHttp) }}{{ fail "development.allowInsecureHttp requires a loopback http publicUrl (http://localhost[:port] or http://127.0.0.1[:port]), service.type=ClusterIP and no ingress or httpRoute" }}{{ end }}
{{- else if not (hasPrefix "https://" $publicUrl) }}{{ fail (printf "auth.mode=dex requires an https publicUrl (got %q); for a loopback-only development install set development.allowInsecureHttp=true with an http://localhost publicUrl" $v.publicUrl) }}{{ end }}
{{- if not $v.auth.dex.backendUrl }}{{ fail "auth.dex.backendUrl is required when auth.mode=dex (the in-cluster Dex root URL, for example http://dex.identity.svc:5556)" }}{{ end }}
{{- if not $v.auth.dex.clientId }}{{ fail "auth.dex.clientId is required when auth.mode=dex" }}{{ end }}
{{- if not $v.auth.dex.existingSecret }}{{ fail "auth.dex.existingSecret is required when auth.mode=dex (a Secret holding the Dex client secret)" }}{{ end }}
{{- if not $v.auth.dex.clientSecretKey }}{{ fail "auth.dex.clientSecretKey is required when auth.mode=dex" }}{{ end }}
{{- $issuer := include "remediation-orchestrator.dexIssuerUrl" . }}
{{- if not (regexMatch "^https://[^/?#]+(/[^?#]*)?$" $issuer) }}
{{- if not (and $v.development.allowInsecureHttp (regexMatch "^http://(localhost|127\\.0\\.0\\.1)(:[0-9]+)?(/[^?#]*)?$" $issuer)) }}{{ fail (printf "the Dex issuer %q must use https; only loopback http is allowed, and only with development.allowInsecureHttp=true" $issuer) }}{{ end }}
{{- end }}
{{- end }}
{{- /* nvproxy, teleport and oidcProxy are the proxy modes: the service trusts the identity layer in
front of it, so that layer must be the only path to the pod. */ -}}
{{- if has $v.auth.mode (list "nvproxy" "teleport" "oidcProxy") }}
{{- $mode := $v.auth.mode }}
{{- $front := ternary "Teleport application access is the entry point" "the proxy in front of the service owns exposure" (eq $mode "teleport") }}
{{- $peerOwner := ternary "the Teleport agent" "the proxy" (eq $mode "teleport") }}
{{- if eq $mode "teleport" }}
{{- if not $teleport.appName }}{{ fail "auth.mode=teleport requires auth.teleport.appName (the Teleport application name set as teleport.dev/name on the frontend Service)" }}{{ end }}
{{- if not $teleport.issuer }}{{ fail "auth.mode=teleport requires auth.teleport.issuer (the Teleport cluster name, for example teleport.example.org)" }}{{ end }}
{{- end }}
{{- if eq $mode "nvproxy" }}
{{- if not (and $v.networkPolicy.enabled $v.networkPolicy.ingressPeers) }}{{ fail "auth.mode=nvproxy requires networkPolicy.enabled: true with at least one networkPolicy.ingressPeers entry: the proxy in front of the service must be the only source that reaches the pod" }}{{ end }}
{{- else if eq $mode "oidcProxy" }}
{{- if not (and $v.networkPolicy.enabled $v.networkPolicy.ingressPeers) }}{{ fail "auth.mode=oidcProxy requires networkPolicy.enabled: true with at least one networkPolicy.ingressPeers entry: the OIDC proxy in front of the service must be the only source that reaches the pod" }}{{ end }}
{{- else if not (and $v.networkPolicy.enabled $v.networkPolicy.ingressPeers) }}{{ fail "auth.mode=teleport requires networkPolicy.enabled: true with at least one networkPolicy.ingressPeers entry selecting the Teleport agent pods: Teleport application access is the entry point, so it must be the only source that reaches the service" }}
{{- end }}
{{- /* A NodePort or LoadBalancer reaches the pod from outside the cluster, where the source is often
rewritten to a node address that no peer can tell apart from the proxy. */ -}}
{{- if ne $v.service.type "ClusterIP" }}{{ fail (printf "auth.mode=%s requires service.type=ClusterIP: a NodePort or LoadBalancer Service is a second path to the pod that bypasses %s" $mode $peerOwner) }}{{ end }}
{{- /* Each peer must select the proxy or agent pods. The chart rejects peers that are open by
construction: no selector, a selector without matchLabels or matchExpressions, an empty
namespaceSelector (every namespace) and a CIDR wider than /8 (IPv4) or /32 (IPv6). A CIDR outside
the address space (an IPv4 octet above 255, a prefix above /32 or /128) fails before the API server
sees it. Whether a labelled selector or a narrow CIDR covers only the proxy is the operator's to
check. */ -}}
{{- range $i, $peer := $v.networkPolicy.ingressPeers }}
{{- $open := "" }}
{{- if not (kindIs "map" $peer) }}{{ $open = "it is not a map" }}
{{- else if hasKey $peer "ipBlock" }}
{{- $ip := index $peer "ipBlock" }}
{{- $cidr := "" }}
{{- if kindIs "map" $ip }}{{ $cidr = index $ip "cidr" }}{{ end }}
{{- if not (and (kindIs "string" $cidr) (regexMatch "^([0-9]{1,3}(\\.[0-9]{1,3}){3}|[0-9A-Fa-f.]*:[0-9A-Fa-f:.]*)/[0-9]{1,3}$" $cidr)) }}{{ fail (printf "networkPolicy.ingressPeers[%d].ipBlock.cidr must be an IP address and prefix length such as 10.0.0.0/24 or fd00::/64 (got %s); auth.mode=%s checks every peer's range" $i (toJson $cidr) $mode) }}{{ end }}
{{- $prefix := atoi (regexReplaceAll "^.*/" $cidr "") }}
{{- $v6 := contains ":" $cidr }}
{{- if not $v6 }}{{ range splitList "." (regexReplaceAll "/.*$" $cidr "") }}{{ if gt (atoi .) 255 }}{{ fail (printf "networkPolicy.ingressPeers[%d].ipBlock.cidr IPv4 octets must be 0 to 255 (got %s); auth.mode=%s checks every peer's range" $i (toJson $cidr) $mode) }}{{ end }}{{ end }}{{ end }}
{{- if gt $prefix (ternary 128 32 $v6) }}{{ fail (printf "networkPolicy.ingressPeers[%d].ipBlock.cidr prefix length must be at most /32 for IPv4 or /128 for IPv6 (got %s); auth.mode=%s checks every peer's range" $i (toJson $cidr) $mode) }}{{ end }}
{{- if lt $prefix (ternary 32 8 $v6) }}{{ fail (printf "networkPolicy.ingressPeers[%d] %s (ipBlock %s); auth.mode=%s requires each peer to select only the pods of %s: use an ipBlock prefix of at least /8 for IPv4 or /32 for IPv6, or a selector with matchLabels or matchExpressions" $i (ternary "admits every source" "admits too wide a range" (eq $prefix 0)) $cidr $mode $peerOwner) }}{{ end }}
{{- else }}
{{- $pod := index $peer "podSelector" }}
{{- $ns := index $peer "namespaceSelector" }}
{{- $podOpen := false }}
{{- $nsOpen := false }}
{{- if kindIs "map" $pod }}{{ $podOpen = not (or (index $pod "matchLabels") (index $pod "matchExpressions")) }}{{ end }}
{{- if kindIs "map" $ns }}{{ $nsOpen = not (or (index $ns "matchLabels") (index $ns "matchExpressions")) }}{{ end }}
{{- if not (or (kindIs "map" $pod) (kindIs "map" $ns)) }}{{ $open = "no selector" }}
{{- else if $nsOpen }}
{{- if and (kindIs "map" $pod) (not $podOpen) }}{{ fail (printf "networkPolicy.ingressPeers[%d] selects pods in every namespace (an empty namespaceSelector); auth.mode=%s requires each peer to select only the pods of %s: name their namespace with matchLabels or matchExpressions on namespaceSelector, or remove namespaceSelector to select pods in the release namespace only" $i $mode $peerOwner) }}{{ end }}
{{- $open = "an empty namespaceSelector" }}
{{- else if and $podOpen (not (kindIs "map" $ns)) }}{{ $open = "an empty podSelector" }}
{{- end }}
{{- end }}
{{- if $open }}{{ fail (printf "networkPolicy.ingressPeers[%d] admits every source (%s); auth.mode=%s requires each peer to select only the pods of %s: set matchLabels or matchExpressions on podSelector or namespaceSelector, or use an ipBlock of at least /8 for IPv4 or /32 for IPv6" $i $open $mode $peerOwner) }}{{ end }}
{{- end }}
{{- /* oidcProxy attaches its policy to the HTTPRoute; an Ingress would reach the pod without it. */ -}}
{{- if eq $mode "oidcProxy" }}
{{- if $v.ingress.enabled }}{{ fail "auth.mode=oidcProxy requires ingress.enabled=false: an Ingress would bypass the OIDC proxy's authentication policy; expose the service through the proxy, for example with httpRoute" }}{{ end }}
{{- else if $exposed }}{{ fail (printf "auth.mode=%s requires ingress.enabled=false and httpRoute.enabled=false: %s" $mode $front) }}{{ end }}
{{- if and (eq $mode "nvproxy") $v.temporal.uiProxy.enabled }}{{ fail "auth.mode=nvproxy requires temporal.uiProxy.enabled=false: the proxy in front of the service routes /temporal to the Temporal UI itself" }}{{ end }}
{{- end }}

{{- /* Only dex reads the Dex settings and the insecure-http acknowledgement; in another mode a set
value would be silently ignored. */ -}}
{{- if ne $v.auth.mode "dex" }}
{{- if or $v.auth.dex.issuerUrl $v.auth.dex.backendUrl $v.auth.dex.existingSecret $v.auth.dex.grpcAddress }}{{ fail (printf "auth.dex.issuerUrl, backendUrl, existingSecret and grpcAddress must be empty when auth.mode=%s: only auth.mode=dex reads them" $v.auth.mode) }}{{ end }}
{{- if $v.development.allowInsecureHttp }}{{ fail (printf "development.allowInsecureHttp applies only to auth.mode=dex; set it to false when auth.mode=%s" $v.auth.mode) }}{{ end }}
{{- end }}

{{- /* Dex can opt into verified NVProxy tokens with a nonempty issuer list. Proxy modes require
that list; the other modes would silently ignore it. */ -}}
{{- if has $v.auth.mode (list "nvproxy" "oidcProxy") }}
{{- if not $v.auth.trustedJwtIssuers }}{{ fail (printf "auth.mode=%s requires at least one auth.trustedJwtIssuers entry: the service verifies every forwarded token against them" $v.auth.mode) }}{{ end }}
{{- else if and (ne $v.auth.mode "dex") $v.auth.trustedJwtIssuers }}{{ fail (printf "auth.trustedJwtIssuers must be empty when auth.mode=%s: only auth.mode=dex, nvproxy and oidcProxy read it" $v.auth.mode) }}{{ end }}
{{- $issuers := dict }}
{{- range $v.auth.trustedJwtIssuers }}
{{- if hasKey $issuers .issuer }}{{ fail (printf "auth.trustedJwtIssuers lists issuer %s more than once: the service accepts one entry per issuer" .issuer) }}{{ end }}
{{- $_ := set $issuers .issuer true }}
{{- end }}

{{- /* Authorization. developmentNone renders none whatever authorizationProvider says, and its own
checks above already keep siteAdminGroups empty and allowEmptySiteAdminGroups false. The empty-admin
case is an explicit opt-in, and the flag must go once groups are set so it never lingers. */ -}}
{{- if eq $v.auth.authorizationProvider "none" }}
{{- if $v.auth.siteAdminGroups }}{{ fail "auth.siteAdminGroups must be empty when auth.authorizationProvider=none: site administrators exist only with rbac" }}{{ end }}
{{- if $v.auth.allowEmptySiteAdminGroups }}{{ fail "auth.allowEmptySiteAdminGroups: true has no effect when auth.authorizationProvider=none, which has no site administrators; remove it" }}{{ end }}
{{- else if ne $v.auth.mode "developmentNone" }}
{{- if and (not $v.auth.siteAdminGroups) (not $v.auth.allowEmptySiteAdminGroups) }}{{ fail "auth.siteAdminGroups is empty with auth.authorizationProvider=rbac: every administrator route is unreachable; list at least one group, or set auth.allowEmptySiteAdminGroups: true to deploy that way on purpose" }}{{ end }}
{{- if and $v.auth.siteAdminGroups $v.auth.allowEmptySiteAdminGroups }}{{ fail "auth.allowEmptySiteAdminGroups: true has no effect when auth.siteAdminGroups is set; remove it" }}{{ end }}
{{- end }}
{{- /* The service reads the site config file only with rbac, so mappings anywhere else would be
dropped without a word. Keys match token claims exactly: padding would never match, no claim
carries a control character, and the service refuses duplicates at startup. */ -}}
{{- $siteMappings := $v.auth.siteRoleMappings }}
{{- if or $siteMappings.groupMappings $siteMappings.roleMappings $siteMappings.clientMappings }}
{{- if eq $v.auth.mode "developmentNone" }}{{ fail "auth.siteRoleMappings must be empty when auth.mode=developmentNone" }}{{ end }}
{{- if eq $v.auth.authorizationProvider "none" }}{{ fail "auth.siteRoleMappings must be empty when auth.authorizationProvider=none: site role mappings exist only with rbac" }}{{ end }}
{{- end }}
{{- range $field, $key := dict "groupMappings" "group" "roleMappings" "claimRole" "clientMappings" "clientId" }}
{{- $seen := dict }}
{{- range index $siteMappings $field }}
{{- $value := index . $key }}
{{- if ne (trim $value) $value }}{{ fail (printf "auth.siteRoleMappings.%s lists %s %q with surrounding whitespace: token claims match exactly, so it would never match" $field $key $value) }}{{ end }}
{{- if regexMatch "\\p{Cc}" $value }}{{ fail (printf "auth.siteRoleMappings.%s lists %s %q with a control character, which no token claim carries" $field $key $value) }}{{ end }}
{{- if hasKey $seen $value }}{{ fail (printf "auth.siteRoleMappings.%s lists %s %q more than once: the service rejects duplicate mapping keys" $field $key $value) }}{{ end }}
{{- $_ := set $seen $value true }}
{{- end }}
{{- end }}

{{- /* Temporal credentials */ -}}
{{- $t := $v.temporal.auth }}
{{- if eq $t.mode "apiKey" }}
{{- if not $t.apiKey.existingSecret }}{{ fail "temporal.auth.apiKey.existingSecret is required when temporal.auth.mode=apiKey" }}{{ end }}
{{- if $t.mtls.existingSecret }}{{ fail "Temporal apiKey and mtls credentials are mutually exclusive; clear temporal.auth.mtls.existingSecret" }}{{ end }}
{{- else if eq $t.mode "mtls" }}
{{- if not $t.mtls.existingSecret }}{{ fail "temporal.auth.mtls.existingSecret is required when temporal.auth.mode=mtls" }}{{ end }}
{{- if $t.apiKey.existingSecret }}{{ fail "Temporal apiKey and mtls credentials are mutually exclusive; clear temporal.auth.apiKey.existingSecret" }}{{ end }}
{{- if or (eq $t.mtls.certKey $t.mtls.keyKey) (and $t.mtls.caKey (has $t.mtls.caKey (list $t.mtls.certKey $t.mtls.keyKey))) }}{{ fail "temporal.auth.mtls certKey, keyKey and caKey must be distinct Secret keys" }}{{ end }}
{{- else }}
{{- if or $t.apiKey.existingSecret $t.mtls.existingSecret }}{{ fail "temporal.auth.mode=none requires temporal.auth.apiKey.existingSecret and temporal.auth.mtls.existingSecret to be empty" }}{{ end }}
{{- end }}
{{- if and (ne $t.mode "mtls") (or $t.mtls.caKey $t.mtls.serverName) }}{{ fail "temporal.auth.mtls.caKey and serverName require temporal.auth.mode=mtls" }}{{ end }}

{{- /* Temporal UI proxy */ -}}
{{- if $v.temporal.uiProxy.enabled }}
{{- if not (has $v.auth.mode (list "dex" "teleport" "oidcProxy")) }}{{ fail "temporal.uiProxy.enabled=true requires auth.mode=dex, teleport or oidcProxy so the proxy can authenticate and authorize Temporal UI users" }}{{ end }}
{{- if eq $v.auth.authorizationProvider "none" }}{{ fail "temporal.uiProxy.enabled=true requires auth.authorizationProvider=rbac: the Temporal UI authorization endpoint denies every request when authorization is not enforced" }}{{ end }}
{{- if not $v.auth.siteAdminGroups }}{{ fail "temporal.uiProxy.enabled=true requires at least one auth.siteAdminGroups entry: the Temporal UI authorization endpoint admits site administrators only, so an empty list makes the Temporal UI unreachable for everyone" }}{{ end }}
{{- if not $v.temporal.ui.service }}{{ fail "temporal.uiProxy.enabled=true requires temporal.ui.service (the Temporal web UI Service name the proxy forwards /temporal to)" }}{{ end }}
{{- if not $v.temporal.uiProxy.image.repository }}{{ fail "temporal.uiProxy.image.repository is required when temporal.uiProxy.enabled=true" }}{{ end }}
{{- if eq (empty $v.temporal.uiProxy.image.tag) (empty $v.temporal.uiProxy.image.digest) }}{{ fail "temporal.uiProxy.image requires exactly one of tag or digest; set tag to an empty string when you set digest" }}{{ end }}
{{- end }}

{{- /* configuration */ -}}
{{- if eq $v.config.mode "managedFile" }}
{{- if eq (empty $v.config.toml) (empty $v.config.existingConfigMap) }}{{ fail "config.mode=managedFile requires exactly one of config.toml or config.existingConfigMap" }}{{ end }}
{{- else if or $v.config.toml $v.config.existingConfigMap }}{{ fail "config.mode=database requires config.toml and config.existingConfigMap to be empty" }}
{{- end }}
{{- if and (or $v.config.extraToml $v.relatedEnvironments) (not $v.config.toml) }}{{ fail "config.extraToml and relatedEnvironments are appended to the chart-managed config and require config.mode=managedFile with config.toml set" }}{{ end }}
{{- /* The application rejects repeated keys and table headers, so parse the assembled file even without extension fragments.
This also rejects a top-level temporal_ui_base_url in config.toml or config.extraToml when the chart generates one, while the same key inside a table stays valid. */ -}}
{{- if and (eq $v.config.mode "managedFile") $v.config.toml }}
{{- $_ := include "remediation-orchestrator.parseConfigSource" (dict "root" .) }}
{{- end }}

{{- /* exposure */ -}}
{{- if and $v.ingress.enabled $v.httpRoute.enabled }}{{ fail "ingress.enabled and httpRoute.enabled are mutually exclusive; choose one" }}{{ end }}
{{- if and $v.ingress.enabled (not $v.ingress.tlsSecretName) }}{{ fail "ingress.tlsSecretName is required when ingress.enabled=true" }}{{ end }}
{{- if and $v.httpRoute.enabled (not $v.httpRoute.parentRefs) }}{{ fail "httpRoute.enabled requires at least one entry in httpRoute.parentRefs (the Gateway to attach to)" }}{{ end }}
{{- /* dateModify parses with Go's time.ParseDuration, which accepts every ms, s, m and h form the schema allows. */ -}}
{{- $sm := $v.metrics.serviceMonitor }}
{{- if $sm.enabled }}
{{- $epoch := toDate "2006-01-02" "2000-01-01" }}
{{- if gt (dateModify $sm.scrapeTimeout $epoch).UnixNano (dateModify $sm.interval $epoch).UnixNano }}{{ fail (printf "metrics.serviceMonitor.scrapeTimeout %s must not exceed metrics.serviceMonitor.interval %s; Prometheus rejects a scrape timeout longer than the scrape interval, so lower scrapeTimeout or raise interval" $sm.scrapeTimeout $sm.interval) }}{{ end }}
{{- end }}
{{- if and $v.metrics.serviceMonitor.enabled (not (.Capabilities.APIVersions.Has "monitoring.coreos.com/v1/ServiceMonitor")) }}{{ fail "metrics.serviceMonitor.enabled requires the monitoring.coreos.com/v1/ServiceMonitor API (Prometheus Operator CRDs); install them or disable it. When rendering offline pass --api-versions monitoring.coreos.com/v1/ServiceMonitor" }}{{ end }}
{{- if and $v.httpRoute.enabled (not (.Capabilities.APIVersions.Has "gateway.networking.k8s.io/v1/HTTPRoute")) }}{{ fail "httpRoute.enabled requires the gateway.networking.k8s.io/v1/HTTPRoute API (Gateway API CRDs); install them or disable it. When rendering offline pass --api-versions gateway.networking.k8s.io/v1/HTTPRoute" }}{{ end }}

{{- /* PodDisruptionBudget */ -}}
{{- $pdb := $v.podDisruptionBudget }}
{{- if and (eq (toString $pdb.enabled) "true") (lt (int $v.replicaCount) 2) }}{{ fail "podDisruptionBudget.enabled=true requires replicaCount >= 2; use enabled=auto to create it only for multiple replicas" }}{{ end }}
{{- if and (include "remediation-orchestrator.pdbEnabled" .) (eq (kindIs "invalid" $pdb.minAvailable) (kindIs "invalid" $pdb.maxUnavailable)) }}{{ fail "podDisruptionBudget requires exactly one of minAvailable or maxUnavailable (set the other to null)" }}{{ end }}

{{- /* Kubernetes access for modules */ -}}
{{- if and $v.kubernetesAccess.enabled (not $v.kubernetesAccess.rules) }}{{ fail "kubernetesAccess.enabled requires explicit namespace-scoped kubernetesAccess.rules" }}{{ end }}
{{- range $rule := $v.kubernetesAccess.rules }}
{{- range $field := list "apiGroups" "resources" "verbs" }}{{ range index $rule $field }}{{ if contains "*" . }}{{ fail "kubernetesAccess.rules must not contain wildcard permissions" }}{{ end }}{{ end }}{{ end }}
{{- end }}

{{- /* extensions, extra env and volumes */ -}}
{{- /* Env names: chart-set names first, then each extension, then extraEnv. The value is the owner, for messages. */ -}}
{{- $envOwners := dict }}
{{- range include "remediation-orchestrator.chartEnv" . | fromYamlArray }}{{ $_ := set $envOwners .name "the chart" }}{{ end }}
{{- /* Teleport settings and the site config variable are chart-owned in every mode, including those that leave them unset. */ -}}
{{- range list "MAESTRO_TELEPORT_ISSUER" "MAESTRO_TELEPORT_AUDIENCE" "MAESTRO_TELEPORT_JWKS_URL" "MAESTRO_SITE_CONFIG_FILE" }}{{ $_ := set $envOwners . "the chart" }}{{ end }}
{{- $reservedNames := list "tmp" "config" "temporal-tls" "site-config" }}
{{- $reservedPaths := list "/tmp" "/etc/remediation-orchestrator" "/etc/remediation-orchestrator-site" "/var/remediation-orchestrator/temporal-tls" "/bin/maestro" "/var/static" }}
{{- /* An extension also may not cover the service account token or the system trust store: either
would let a contribution swap credentials or trusted CAs. Operators keep extraVolumeMounts there. */ -}}
{{- $extensionReservedPaths := list "/var/run/secrets/kubernetes.io/serviceaccount" "/etc/ssl/certs" }}
{{- $portNameOwners := dict "http" "the chart" }}
{{- $portNumOwners := dict "6787/TCP" "the chart" }}
{{- $volumeOwners := dict }}
{{- range $reservedNames }}{{ $_ := set $volumeOwners . "the chart" }}{{ end }}
{{- $extMounts := list }}
{{- /* Names become resource-facing identifiers and error paths; the schema leaves them to this check for a clear message. */ -}}
{{- range $extName, $_ := $v.extensions }}
{{- if or (gt (len $extName) 45) (not (regexMatch "^[a-z0-9]([-a-z0-9]*[a-z0-9])?$" $extName)) }}{{ fail (printf "extensions key %q is not a valid extension name; use a lowercase DNS label of at most 45 characters (lowercase letters, digits and hyphens, starting and ending with a letter or digit)" $extName) }}{{ end }}
{{- end }}
{{- /* Only fragments that parse to a nonempty table contribute; comment-only fragments are no-ops. */ -}}
{{- $collected := dict "root" . "fragments" (list) }}
{{- $_ := include "remediation-orchestrator.configFragments" $collected }}
{{- with $collected.fragments }}
{{- if or (ne $v.config.mode "managedFile") (not $v.config.toml) $v.config.existingConfigMap }}{{ fail (printf "extensions.%s.configToml requires chart-managed config.toml (config.mode=managedFile with config.toml set and config.existingConfigMap empty)" (first .).name) }}{{ end }}
{{- end }}
{{- range $extName, $extRaw := $v.extensions }}
{{- $ext := $extRaw | default dict }}
{{- $at := printf "extensions.%s" $extName }}
{{- range $i, $e := $ext.env }}
{{- $path := printf "%s.env[%d]" $at $i }}
{{- if not $e.name }}{{ fail (printf "%s.name is required" $path) }}{{ end }}
{{- if hasKey $envOwners $e.name }}{{ fail (printf "%s sets %s, which %s already sets; rename or remove one" $path $e.name (index $envOwners $e.name)) }}{{ end }}
{{- $_ := set $envOwners $e.name (printf "%s.env" $at) }}
{{- end }}
{{- range $i, $p := $ext.ports }}
{{- $path := printf "%s.ports[%d]" $at $i }}
{{- $num := toString (int $p.containerPort) }}
{{- $port := printf "%s/%s" $num ($p.protocol | default "TCP") }}
{{- if hasKey $portNameOwners $p.name }}{{ fail (printf "%s.name %s is already used by %s; choose a unique port name" $path $p.name (index $portNameOwners $p.name)) }}{{ end }}
{{- if hasKey $portNumOwners $port }}{{ fail (printf "%s.containerPort %s is already used by %s; choose a unique port and protocol pair" $path $port (index $portNumOwners $port)) }}{{ end }}
{{- /* A port's own peer list is used only with ingressFrom portPeers, which must not leave the port open. */ -}}
{{- $from := $p.ingressFrom | default "ingressPeers" }}
{{- if eq $from "portPeers" }}
{{- if not $p.ingressPeers }}{{ fail (printf "%s.ingressFrom portPeers requires at least one %s.ingressPeers entry (the sources allowed to reach this port); use ingressFrom any to admit every source" $path $path) }}{{ end }}
{{- else if hasKey $p "ingressPeers" }}{{ fail (printf "%s.ingressPeers is read only with %s.ingressFrom: portPeers (got ingressFrom %s); set ingressFrom: portPeers or remove the list" $path $path $from) }}
{{- end }}
{{- $_ := set $portNameOwners $p.name (printf "%s.ports" $at) }}
{{- $_ := set $portNumOwners $port (printf "%s.ports" $at) }}
{{- end }}
{{- $ownVolumes := dict }}
{{- range $i, $vol := $ext.volumes }}
{{- $path := printf "%s.volumes[%d]" $at $i }}
{{- if hasKey $volumeOwners $vol.name }}{{ fail (printf "%s.name %s is already used by %s; choose a unique volume name" $path $vol.name (index $volumeOwners $vol.name)) }}{{ end }}
{{- $_ := set $volumeOwners $vol.name (printf "%s.volumes" $at) }}
{{- $_ := set $ownVolumes $vol.name true }}
{{- end }}
{{- range $i, $m := $ext.volumeMounts }}
{{- $path := printf "%s.volumeMounts[%d]" $at $i }}
{{- if not (hasKey $ownVolumes $m.name) }}{{ fail (printf "%s references volume %s, which is not listed in %s.volumes; a mount must name a volume of the same extension" $path $m.name $at) }}{{ end }}
{{- $mount := clean $m.mountPath }}
{{- range $reserved := $reservedPaths }}
{{- if include "remediation-orchestrator.pathsOverlap" (dict "a" $mount "b" $reserved) }}{{ fail (printf "%s.mountPath %s overlaps chart-managed path %s; choose another path" $path $mount $reserved) }}{{ end }}
{{- end }}
{{- range $reserved := $extensionReservedPaths }}
{{- if include "remediation-orchestrator.pathsOverlap" (dict "a" $mount "b" $reserved) }}{{ fail (printf "%s.mountPath %s overlaps reserved path %s: an extension cannot replace the service account token or the system trust store; choose another path" $path $mount $reserved) }}{{ end }}
{{- end }}
{{- range $other := $extMounts }}
{{- if include "remediation-orchestrator.pathsOverlap" (dict "a" $mount "b" $other.path) }}{{ fail (printf "%s.mountPath %s overlaps %s mountPath %s; choose a path that does not nest or repeat another mount" $path $mount $other.owner $other.path) }}{{ end }}
{{- end }}
{{- $extMounts = append $extMounts (dict "path" $mount "owner" (printf "%s.volumeMounts" $at)) }}
{{- end }}
{{- if $ext.singleReplica }}
{{- if or (ne (int $v.replicaCount) 1) (ne $v.deploymentStrategy.type "Recreate") }}{{ fail (printf "%s.singleReplica requires replicaCount: 1 and deploymentStrategy.type: Recreate" $at) }}{{ end }}
{{- end }}
{{- end }}

{{- range $v.extraEnv }}
{{- if hasPrefix "MAESTRO_" .name }}{{ fail (printf "extraEnv cannot set %s: the MAESTRO_ prefix is reserved for chart-managed variables" .name) }}{{ end }}
{{- if hasKey $envOwners .name }}
{{- if eq (index $envOwners .name) "extraEnv" }}{{ fail (printf "extraEnv contains duplicate name %s" .name) }}{{ end }}
{{- fail (printf "extraEnv name %s is already set by %s; rename or remove one" .name (index $envOwners .name)) }}
{{- end }}
{{- $_ := set $envOwners .name "extraEnv" }}
{{- end }}
{{- range $v.extraVolumes }}
{{- if has .name $reservedNames }}{{ fail (printf "extraVolumes name %s is reserved by the chart" .name) }}{{ end }}
{{- if hasKey $volumeOwners .name }}
{{- if eq (index $volumeOwners .name) "extraVolumes" }}{{ fail (printf "extraVolumes contains duplicate name %s" .name) }}{{ end }}
{{- fail (printf "extraVolumes name %s is already used by %s; rename it" .name (index $volumeOwners .name)) }}
{{- end }}
{{- $_ := set $volumeOwners .name "extraVolumes" }}
{{- end }}
{{- $mountPaths := dict }}
{{- range $v.extraVolumeMounts }}
{{- $mount := clean .mountPath }}
{{- range $reserved := $reservedPaths }}
{{- if include "remediation-orchestrator.pathsOverlap" (dict "a" $mount "b" $reserved) }}{{ fail (printf "extraVolumeMounts mountPath %s overlaps chart-managed path %s" $mount $reserved) }}{{ end }}
{{- end }}
{{- range $other := $extMounts }}
{{- if include "remediation-orchestrator.pathsOverlap" (dict "a" $mount "b" $other.path) }}{{ fail (printf "extraVolumeMounts mountPath %s overlaps %s mountPath %s; choose a path that does not nest or repeat an extension mount" $mount $other.owner $other.path) }}{{ end }}
{{- end }}
{{- if hasKey $mountPaths $mount }}{{ fail (printf "extraVolumeMounts contains duplicate mountPath %s" $mount) }}{{ end }}
{{- if ne (index $volumeOwners .name | default "") "extraVolumes" }}{{ fail (printf "extraVolumeMounts references %s, which is not listed in extraVolumes" .name) }}{{ end }}
{{- $_ := set $mountPaths $mount true }}
{{- end }}
{{- end -}}

{{/* Parse without exposing parser errors, which can include configuration values.
A temporary marker distinguishes parse failure from a valid TOML key named Error. */}}
{{- define "remediation-orchestrator.parseConfigToml" -}}
{{- $marker := printf "__remediation_orchestrator_parse_%s" (sha256sum .source) -}}
{{- $value := fromToml (printf "%s = true\n%s" $marker .source) -}}
{{- if not (hasKey $value $marker) -}}{{- fail .error -}}{{- end -}}
{{- $_ := unset $value $marker -}}
{{- $_ := set . "value" $value -}}
{{- end -}}

{{/* Encode a table with native toToml. Takes dict "value" <map>. toToml returns the encoder
error text instead of failing, so parse the result and fail with a fixed message; the encoder
text can quote configuration values. */}}
{{- define "remediation-orchestrator.encodeConfigToml" -}}
{{- $encoded := toToml .value -}}
{{- $_ := include "remediation-orchestrator.parseConfigToml" (dict "source" $encoded "error" "the chart could not re-encode the TOML configuration; the encoder message is withheld because it can quote configuration values") -}}
{{- $encoded -}}
{{- end -}}

{{/* Parse the operator document (configSource). Takes dict "root" .; sets .value.
The message covers every operator input because the parser text is withheld. */}}
{{- define "remediation-orchestrator.parseConfigSource" -}}
{{- $parsed := dict "source" (include "remediation-orchestrator.configSource" .root) "error" "config.toml, config.extraToml and the chart-generated temporal_ui_base_url and [[environments]] settings do not form a valid TOML document (a key or table header repeated across config.toml and config.extraToml is the usual cause); the parser message is withheld because it can quote configuration values" -}}
{{- $_ := include "remediation-orchestrator.parseConfigToml" $parsed -}}
{{- $_ := set . "value" $parsed.value -}}
{{- end -}}

{{/* Parse every extension configToml in name order. Takes dict "root" . "fragments" (list);
sets .fragments to that list plus one dict {name, value} per fragment whose parsed table is
not empty, so blank and comment-only fragments contribute nothing. A fragment may write only
[modules.<module>] tables, so an extension cannot change top-level settings such as [rbac] or
env_color; the message names the key, never its value. */}}
{{- define "remediation-orchestrator.configFragments" -}}
{{- $fragments := .fragments | default (list) -}}
{{- $extensions := .root.Values.extensions | default dict -}}
{{- range $name := keys $extensions | sortAlpha -}}
{{- $extension := index $extensions $name | default dict -}}
{{- $parsed := dict "source" (toString ($extension.configToml | default "")) "error" (printf "extensions.%s.configToml must contain valid TOML" $name) -}}
{{- $_ := include "remediation-orchestrator.parseConfigToml" $parsed -}}
{{- range $key, $value := $parsed.value -}}
{{- $outside := "" -}}
{{- if ne $key "modules" -}}
{{- $outside = $key -}}
{{- else if not (kindIs "map" $value) -}}
{{- $outside = "modules" -}}
{{- else -}}
{{- range $module, $table := $value -}}
{{- if and (not $outside) (not (kindIs "map" $table)) }}{{ $outside = printf "modules.%s" $module }}{{ end -}}
{{- end -}}
{{- end -}}
{{- if $outside -}}
{{- fail (printf "extensions.%s.configToml sets %s outside a [modules.<module>] table; an extension may write only module tables, so put other settings in config.toml or config.extraToml" $name $outside) -}}
{{- end -}}
{{- end -}}
{{- if $parsed.value -}}
{{- $fragments = append $fragments (dict "name" $name "value" $parsed.value) -}}
{{- end -}}
{{- end -}}
{{- $_ := set . "fragments" $fragments -}}
{{- end -}}

{{/* Recursively merge tables. Existing leaves and whole arrays must be identical;
retaining the existing value preserves its native TOML type. owners maps dotted paths to
the values key that set them; a missing path belongs to the operator. New tables are
rebuilt key by key so every nested leaf records its owner. */}}
{{- define "remediation-orchestrator.mergeConfigToml" -}}
{{- $owner := printf "extensions.%s.configToml" .extension -}}
{{- range $key, $incoming := .source -}}
{{- $path := $key -}}
{{- if $.path -}}{{- $path = printf "%s.%s" $.path $key -}}{{- end -}}
{{- if not (hasKey $.target $key) -}}
{{- $_ := set $.owners $path $owner -}}
{{- if kindIs "map" $incoming -}}
{{- $table := dict -}}
{{- $_ := set $.target $key $table -}}
{{- $_ := include "remediation-orchestrator.mergeConfigToml" (dict "target" $table "source" $incoming "extension" $.extension "path" $path "owners" $.owners) -}}
{{- else -}}
{{- $_ := set $.target $key $incoming -}}
{{- end -}}
{{- else -}}
{{- $existing := index $.target $key -}}
{{- if and (kindIs "map" $existing) (kindIs "map" $incoming) -}}
{{- $_ := include "remediation-orchestrator.mergeConfigToml" (dict "target" $existing "source" $incoming "extension" $.extension "path" $path "owners" $.owners) -}}
{{- /* Native encoding also recognizes identical NaN values, including arrays. Compare
unchecked toToml text: local times are not yet normalized (prepareConfigTimes runs on the
final document), so a boundary local datetime can encode to an invalid year here. Both
operands come from the native parser and this text is never emitted. */ -}}
{{- else if not (or (deepEqual $existing $incoming) (eq (toToml (dict "value" $existing)) (toToml (dict "value" $incoming)))) -}}
{{- fail (printf "extensions.%s.configToml conflicts at %s: value differs from the one set by %s" $.extension $path (get $.owners $path | default "config.toml or config.extraToml")) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/* Helm's TOML encoder prints local date/time marker zones in UTC. Offset those
native time values before encoding so their wall-clock fields stay unchanged. */}}
{{- define "remediation-orchestrator.prepareConfigTimes" -}}
{{- $value := .value -}}
{{- if typeIs "time.Time" $value -}}
{{- if has $value.Location.String (list "date-local" "time-local" "datetime-local") -}}
{{- $zone := $value.Format "-070000" | atoi -}}
{{- $seconds := add (mul (div $zone 10000) 3600) (mul (mod (div $zone 100) 100) 60) (mod $zone 100) -}}
{{- $_ := set . "value" (dateModify (printf "%ds" $seconds) $value) -}}
{{- end -}}
{{- else if kindIs "map" $value -}}
{{- range $key, $item := $value -}}
{{- $child := dict "value" $item -}}
{{- $_ := include "remediation-orchestrator.prepareConfigTimes" $child -}}
{{- $_ := set $value $key $child.value -}}
{{- end -}}
{{- else if kindIs "slice" $value -}}
{{- $items := list -}}
{{- range $item := $value -}}
{{- $child := dict "value" $item -}}
{{- $_ := include "remediation-orchestrator.prepareConfigTimes" $child -}}
{{- $items = append $items $child.value -}}
{{- end -}}
{{- $_ := set . "value" $items -}}
{{- end -}}
{{- end -}}

{{/* "true" when two mount paths are equal or one is nested in the other, otherwise nothing. Takes a dict with a and b. */}}
{{- define "remediation-orchestrator.pathsOverlap" -}}
{{- $a := clean .a -}}
{{- $b := clean .b -}}
{{- if or (eq $a "/") (eq $b "/") (eq $a $b) (hasPrefix (printf "%s/" $a) $b) (hasPrefix (printf "%s/" $b) $a) -}}true{{- end -}}
{{- end -}}
