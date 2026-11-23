{{/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: Apache-2.0
 */}}

{{/*
The chart's simple string-valued variables as a JSON object. Shared by the environment and
validation, so validation sees exactly the names this configuration renders.
*/}}
{{- define "remediation-orchestrator.envDict" -}}
{{- $authMode := .Values.auth.mode -}}
{{- $dex := eq $authMode "dex" -}}
{{- $teleport := eq $authMode "teleport" -}}
{{- $verifiedNVProxy := or (has $authMode (list "nvproxy" "oidcProxy")) (and $dex (not (empty .Values.auth.trustedJwtIssuers))) -}}
{{- /* oidcProxy reads the forwarded bearer token and keeps NVProxy on: an OIDC proxy such as an Envoy
Gateway SecurityPolicy can name its ID-token cookie nvproxyIdToken, and browser requests then carry
the token only in that cookie. The service verifies Authorization, X-Nvproxy-Auth-Token and that
cookie against auth.trustedJwtIssuers. */ -}}
{{- $oidcProxy := eq $authMode "oidcProxy" -}}
{{- /* developmentNone authenticates no one, so it renders none whatever authorizationProvider says.
Every other mode requires UI auth, which refuses REPL sessions to a caller without an identity. */ -}}
{{- $authorization := ternary "none" .Values.auth.authorizationProvider (eq $authMode "developmentNone") -}}
{{- $mtls := eq .Values.temporal.auth.mode "mtls" -}}
{{- $env := dict
  "MAESTRO_HOST" (include "remediation-orchestrator.publicHost" .)
  "MAESTRO_LISTEN_ADDRESS" "0.0.0.0"
  "MAESTRO_LISTEN_PORT" "6787"
  "MAESTRO_STATIC_DIR" "/var/static"
  "MAESTRO_FRONTEND_DEV_SERVER_PORT" "0"
  "MAESTRO_USE_STRUCTURED_LOGGING" "true"
  "MAESTRO_ENVIRONMENT_ID" (include "remediation-orchestrator.environmentId" .)
  "MAESTRO_TEMPORAL_URI" .Values.temporal.address
  "MAESTRO_TEMPORAL_NAMESPACE" .Values.temporal.namespace
  "MAESTRO_DISABLE_STARTUP_SCHEMA_MIGRATIONS" (toString (not .Values.database.migrateOnStartup))
  "MAESTRO_DISABLE_NVPROXY_AUTH" (toString (not $verifiedNVProxy))
  "MAESTRO_ENABLE_OIDC_AUTH" (toString $oidcProxy)
  "MAESTRO_ENABLE_TELEPORT_AUTH" (toString $teleport)
  "MAESTRO_ENABLE_PPROF" "false"
  "MAESTRO_REQUIRE_UI_AUTH" (toString (ne $authMode "developmentNone"))
  "MAESTRO_AUTHORIZATION_PROVIDER" $authorization
  "MAESTRO_SITE_ADMIN_GROUPS" (join "," .Values.auth.siteAdminGroups)
  "MAESTRO_ENABLE_ONBOARDING_UI" (toString .Values.features.onboarding)
  "MAESTRO_ENABLE_DYNAMIC_MODULES" (toString .Values.features.dynamicModules)
  "MAESTRO_CONFIG_FILE" (ternary "/etc/remediation-orchestrator/config.toml" "/etc/remediation-orchestrator/absent/config.toml" (eq .Values.config.mode "managedFile"))
  "MAESTRO_LOAD_SCRIPTS_FROM_FOLDER" ""
  "MAESTRO_LOAD_LATEST_SCRIPTS_AT_STARTUP" ""
  "MAESTRO_DEX_ISSUER_URL" (ternary (include "remediation-orchestrator.dexIssuerUrl" .) "" $dex)
  "MAESTRO_DEX_BACKEND_URL" (ternary .Values.auth.dex.backendUrl "" $dex)
  "MAESTRO_DEX_CLIENT_ID" (ternary .Values.auth.dex.clientId "" $dex)
  "MAESTRO_DEX_GRPC_ADDR" (ternary .Values.auth.dex.grpcAddress "" $dex)
  "MAESTRO_AUTH_REDIRECT_URL" (ternary (printf "%s/auth/callback" (include "remediation-orchestrator.publicUrl" .)) "" $dex)
  "MAESTRO_TEMPORAL_TLS_ENABLED" (toString $mtls)
  "MAESTRO_TEMPORAL_TLS_CERT_FILE" (ternary "/var/remediation-orchestrator/temporal-tls/tls.crt" "" $mtls)
  "MAESTRO_TEMPORAL_TLS_KEY_FILE" (ternary "/var/remediation-orchestrator/temporal-tls/tls.key" "" $mtls)
  "MAESTRO_TEMPORAL_TLS_CA_FILE" (ternary "/var/remediation-orchestrator/temporal-tls/ca.crt" "" (and $mtls (not (empty .Values.temporal.auth.mtls.caKey))))
  "MAESTRO_TEMPORAL_TLS_SERVER_NAME" .Values.temporal.auth.mtls.serverName
 -}}
{{- /* Teleport verification settings, set only in teleport mode. */ -}}
{{- if $teleport }}
{{- $_ := set $env "MAESTRO_TELEPORT_ISSUER" .Values.auth.teleport.issuer }}
{{- $_ := set $env "MAESTRO_TELEPORT_AUDIENCE" (include "remediation-orchestrator.teleportAudience" .) }}
{{- end }}
{{- /* The same issuer list enables verified NVProxy tokens alongside Dex when nonempty. */ -}}
{{- if $verifiedNVProxy }}
{{- $_ := set $env "MAESTRO_TRUSTED_JWT_ISSUERS" (toJson .Values.auth.trustedJwtIssuers) }}
{{- end }}
{{- /* Optional variables: left unset so the binary default applies. */ -}}
{{- if and $teleport .Values.auth.teleport.jwksUrl }}{{- $_ := set $env "MAESTRO_TELEPORT_JWKS_URL" .Values.auth.teleport.jwksUrl }}{{- end }}
{{- if .Values.telemetry.metricsEndpoint }}{{- $_ := set $env "MAESTRO_OPEN_TELEMETRY_METRICS_DESTINATION" .Values.telemetry.metricsEndpoint }}{{- end }}
{{- if .Values.telemetry.tracesEndpoint }}{{- $_ := set $env "MAESTRO_OPEN_TELEMETRY_TRACES_DESTINATION" .Values.telemetry.tracesEndpoint }}{{- end }}
{{- /* Unset without mappings, so an extraEnvFrom source can still supply a site file. */ -}}
{{- if include "remediation-orchestrator.siteConfig" . }}{{- $_ := set $env "MAESTRO_SITE_CONFIG_FILE" "/etc/remediation-orchestrator-site/site.toml" }}{{- end }}
{{- if gt (int .Values.database.poolMaxConnections) 0 }}{{- $_ := set $env "MAESTRO_DB_POOL_MAX_CONNECTIONS" (toString (int .Values.database.poolMaxConnections)) }}{{- end }}
{{- toJson $env -}}
{{- end -}}

{{/*
Chart-owned environment shared by rendering and collision validation. The simple
string-valued variables render in a stable, sorted order; Secret-backed variables follow.
*/}}
{{- define "remediation-orchestrator.chartEnv" -}}
{{- $dex := eq .Values.auth.mode "dex" -}}
{{- $env := include "remediation-orchestrator.envDict" . | fromJson -}}
{{- range $name, $value := $env }}
- name: {{ $name }}
  value: {{ $value | quote }}
{{- end }}
- name: MAESTRO_DB_CONNECTION_STRING
  valueFrom:
    secretKeyRef:
      name: {{ .Values.database.existingSecret | quote }}
      key: {{ .Values.database.connectionStringKey | quote }}
{{- if $dex }}
- name: MAESTRO_DEX_CLIENT_SECRET
  valueFrom:
    secretKeyRef:
      name: {{ .Values.auth.dex.existingSecret | quote }}
      key: {{ .Values.auth.dex.clientSecretKey | quote }}
{{- else }}
- name: MAESTRO_DEX_CLIENT_SECRET
  value: ""
{{- end }}
{{- if eq .Values.temporal.auth.mode "apiKey" }}
- name: MAESTRO_TEMPORAL_API_KEY
  valueFrom:
    secretKeyRef:
      name: {{ .Values.temporal.auth.apiKey.existingSecret | quote }}
      key: {{ .Values.temporal.auth.apiKey.key | quote }}
{{- else }}
- name: MAESTRO_TEMPORAL_API_KEY
  value: ""
{{- end }}
{{- end -}}

{{/* Chart environment followed by each extension's env in extension name order. */}}
{{- define "remediation-orchestrator.env" -}}
{{- include "remediation-orchestrator.chartEnv" . }}
{{- range $name, $extRaw := .Values.extensions }}
{{- $ext := $extRaw | default dict }}
{{- with $ext.env }}
{{ toYaml . }}
{{- end }}
{{- end }}
{{- end -}}
