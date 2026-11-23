{{/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: Apache-2.0
 */}}

{{/*
Shared helpers for the remediation-orchestrator chart. Naming and selector helpers live in
_identity.tpl; validation lives in _validate.tpl, including the parsing and merge checks used
by the config helper.
*/}}

{{/* Full labels for one component. Takes dict "root" . "component" "x" and optional "labels".
Precedence, lowest first: commonLabels, the resource's own labels, then the chart-owned keys. */}}
{{- define "remediation-orchestrator.componentLabels" -}}
{{- $labels := mergeOverwrite (deepCopy .root.Values.commonLabels) (deepCopy (.labels | default dict)) (include "remediation-orchestrator.componentSelectorLabels" . | fromYaml) -}}
{{- $_ := set $labels "helm.sh/chart" (printf "%s-%s" .root.Chart.Name .root.Chart.Version | replace "+" "_" | trunc 63 | trimAll "-._") -}}
{{- $_ := set $labels "app.kubernetes.io/managed-by" .root.Release.Service -}}
{{- toYaml $labels -}}
{{- end -}}

{{/* Immutable selector for the server controller; traffic selectors use selectorLabels. */}}
{{- define "remediation-orchestrator.workloadSelectorLabels" -}}
{{- with .Values.workload.selectorLabels -}}
{{- toYaml . -}}
{{- else -}}
{{- include "remediation-orchestrator.selectorLabels" . -}}
{{- end -}}
{{- end -}}

{{/* Pod labels with selector labels taking precedence. Takes root, component and optional podLabels. */}}
{{- define "remediation-orchestrator.componentPodLabels" -}}
{{- $labels := deepCopy .root.Values.commonLabels -}}
{{- with .podLabels -}}
{{- $labels = mergeOverwrite $labels . -}}
{{- end -}}
{{- $labels = mergeOverwrite $labels (include "remediation-orchestrator.componentSelectorLabels" . | fromYaml) -}}
{{- if eq .component "remediation-orchestrator" -}}
{{- $labels = mergeOverwrite $labels (include "remediation-orchestrator.workloadSelectorLabels" .root | fromYaml) -}}
{{- end -}}
{{- toYaml $labels -}}
{{- end -}}

{{- define "remediation-orchestrator.labels" -}}
{{- include "remediation-orchestrator.componentLabels" (dict "root" . "component" "remediation-orchestrator") -}}
{{- end -}}

{{- define "remediation-orchestrator.nginxName" -}}
{{- printf "%s-nginx" (include "remediation-orchestrator.fullname" .) -}}
{{- end -}}

{{- define "remediation-orchestrator.serviceAccount" -}}
{{- if .Values.serviceAccount.create -}}
{{- default (include "remediation-orchestrator.fullname" .) .Values.serviceAccount.name -}}
{{- else -}}
{{- .Values.serviceAccount.name -}}
{{- end -}}
{{- end -}}

{{/* Image reference from a map with repository, tag and digest. A digest wins over a tag. */}}
{{- define "remediation-orchestrator.image" -}}
{{- if .digest -}}
{{- printf "%s@%s" .repository .digest -}}
{{- else -}}
{{- printf "%s:%s" .repository .tag -}}
{{- end -}}
{{- end -}}

{{/* ---------- derived values ---------- */}}

{{/* publicUrl without a trailing slash. */}}
{{- define "remediation-orchestrator.publicUrl" -}}
{{- trimSuffix "/" .Values.publicUrl -}}
{{- end -}}

{{/* host[:port] of publicUrl, used for MAESTRO_HOST. */}}
{{- define "remediation-orchestrator.publicHost" -}}
{{- (urlParse (include "remediation-orchestrator.publicUrl" .)).host -}}
{{- end -}}

{{/* Hostname of publicUrl without a port, used for ingress and httpRoute hosts. */}}
{{- define "remediation-orchestrator.publicHostname" -}}
{{- (urlParse (include "remediation-orchestrator.publicUrl" .)).hostname -}}
{{- end -}}

{{/* MAESTRO_ENVIRONMENT_ID; the release name when environmentId is empty. */}}
{{- define "remediation-orchestrator.environmentId" -}}
{{- default .Release.Name .Values.environmentId -}}
{{- end -}}

{{/* Dex issuer: auth.dex.issuerUrl, else publicUrl + /auth/dex. */}}
{{- define "remediation-orchestrator.dexIssuerUrl" -}}
{{- default (printf "%s/auth/dex" (include "remediation-orchestrator.publicUrl" .)) .Values.auth.dex.issuerUrl -}}
{{- end -}}

{{/* Effective Temporal UI base URL; empty when unknown. */}}
{{- define "remediation-orchestrator.temporalUiUrl" -}}
{{- if .Values.temporal.uiUrl -}}
{{- .Values.temporal.uiUrl -}}
{{- else if .Values.temporal.uiProxy.enabled -}}
{{- printf "%s/temporal/namespaces/%s/" (include "remediation-orchestrator.publicUrl" .) .Values.temporal.namespace -}}
{{- end -}}
{{- end -}}

{{/* Service that Ingress and HTTPRoute send traffic to: the nginx proxy when enabled, else NVIDIA Remediation Orchestrator. */}}
{{- define "remediation-orchestrator.frontendServiceName" -}}
{{- if .Values.temporal.uiProxy.enabled -}}
{{- include "remediation-orchestrator.nginxName" . -}}
{{- else -}}
{{- include "remediation-orchestrator.fullname" . -}}
{{- end -}}
{{- end -}}

{{- define "remediation-orchestrator.frontendServicePort" -}}
{{- if .Values.temporal.uiProxy.enabled -}}80{{- else -}}{{ .Values.service.port }}{{- end -}}
{{- end -}}

{{/* MAESTRO_TELEPORT_AUDIENCE: auth.teleport.audience, else the in-cluster URL of the frontend Service. */}}
{{- define "remediation-orchestrator.teleportAudience" -}}
{{- $t := .Values.auth.teleport -}}
{{- if $t.audience -}}
{{- $t.audience -}}
{{- else -}}
{{- printf "http://%s.%s.svc.%s:%s" (include "remediation-orchestrator.frontendServiceName" .) .Release.Namespace $t.clusterDomain (include "remediation-orchestrator.frontendServicePort" .) -}}
{{- end -}}
{{- end -}}

{{/* Teleport metadata for one Service as YAML with labels and annotations. Takes dict "root" . and
"nginx" (true for the proxy Service). Empty maps unless auth.mode=teleport and that Service is the
frontend; then auth.teleport.serviceLabels and serviceAnnotations, with teleport.dev/name set to appName. */}}
{{- define "remediation-orchestrator.teleportServiceMetadata" -}}
{{- $v := .root.Values -}}
{{- $labels := dict -}}
{{- $annotations := dict -}}
{{- if and (eq $v.auth.mode "teleport") (eq .nginx $v.temporal.uiProxy.enabled) -}}
{{- $labels = deepCopy $v.auth.teleport.serviceLabels -}}
{{- $annotations = mergeOverwrite (deepCopy $v.auth.teleport.serviceAnnotations) (dict "teleport.dev/name" $v.auth.teleport.appName) -}}
{{- end -}}
{{- toYaml (dict "labels" $labels "annotations" $annotations) -}}
{{- end -}}

{{/* Renders "true" when a PodDisruptionBudget should exist, otherwise nothing. */}}
{{- define "remediation-orchestrator.pdbEnabled" -}}
{{- $mode := toString .Values.podDisruptionBudget.enabled -}}
{{- if eq $mode "true" -}}true
{{- else if and (eq $mode "auto") (gt (int .Values.replicaCount) 1) -}}true
{{- end -}}
{{- end -}}

{{/*
Site config file from auth.siteRoleMappings, in the TOML the service reads from
MAESTRO_SITE_CONFIG_FILE. Renders nothing when no mapping is listed, so the chart
then mounts no file and the service applies no site-wide roles.
*/}}
{{- define "remediation-orchestrator.siteConfig" -}}
{{- $m := .Values.auth.siteRoleMappings -}}
{{- $blocks := list -}}
{{- range $m.groupMappings -}}
{{- $blocks = append $blocks (printf "[[rbac.group_mappings]]\ngroup = %s\nrole = %s" (.group | toJson) (.role | toJson)) -}}
{{- end -}}
{{- range $m.roleMappings -}}
{{- $blocks = append $blocks (printf "[[rbac.role_mappings]]\nclaim_role = %s\nrole = %s" (.claimRole | toJson) (.role | toJson)) -}}
{{- end -}}
{{- range $m.clientMappings -}}
{{- $blocks = append $blocks (printf "[[rbac.client_mappings]]\nclient_id = %s\nrole = %s" (.clientId | toJson) (.role | toJson)) -}}
{{- end -}}
{{- join "\n\n" $blocks -}}
{{- end -}}

{{/*
Managed config.toml source: the effective temporal.uiUrl (when known), config.toml,
config.extraToml, then one [[environments]] block per relatedEnvironments entry.
These are the exact bytes rendered when no extension contributes configuration.
tpl is not applied.
*/}}
{{- define "remediation-orchestrator.configSource" -}}
{{- $parts := list -}}
{{- $ui := include "remediation-orchestrator.temporalUiUrl" . -}}
{{- if $ui -}}
{{- $parts = append $parts (printf "temporal_ui_base_url = %s" ($ui | toJson)) -}}
{{- end -}}
{{- $parts = append $parts (trim .Values.config.toml) -}}
{{- with .Values.config.extraToml -}}
{{- $parts = append $parts (trim .) -}}
{{- end -}}
{{- range .Values.relatedEnvironments -}}
{{- $block := list "[[environments]]" (printf "name = %s" (.name | toJson)) (printf "url = %s" (.url | toJson)) -}}
{{- if .color -}}{{- $block = append $block (printf "color = %s" (.color | toJson)) -}}{{- end -}}
{{- if .description -}}{{- $block = append $block (printf "description = %s" (.description | toJson)) -}}{{- end -}}
{{- $parts = append $parts (join "\n" $block) -}}
{{- end -}}
{{- join "\n\n" $parts -}}
{{- end -}}

{{/*
Managed config.toml. Without an extension fragment that parses to a nonempty table,
configSource is returned literally, so comment-only fragments change nothing. Otherwise
the fragments merge, in extension name order, into the parsed source and the result is
reserialized. validate parses the source in both cases.
*/}}
{{- define "remediation-orchestrator.config" -}}
{{- $collected := dict "root" . "fragments" (list) -}}
{{- $_ := include "remediation-orchestrator.configFragments" $collected -}}
{{- if not $collected.fragments -}}
{{- include "remediation-orchestrator.configSource" . -}}
{{- else -}}
{{- $parsed := dict "root" . -}}
{{- $_ := include "remediation-orchestrator.parseConfigSource" $parsed -}}
{{- $config := $parsed.value -}}
{{- /* Owners of keys an extension added, named in conflict messages. Fragments write only
module tables (configFragments), so they never meet the generated top-level keys; a key
without an owner belongs to the operator. */ -}}
{{- $owners := dict -}}
{{- range $fragment := $collected.fragments -}}
{{- $_ := include "remediation-orchestrator.mergeConfigToml" (dict "target" $config "source" $fragment.value "extension" $fragment.name "path" "" "owners" $owners) -}}
{{- end -}}
{{- $prepared := dict "value" $config -}}
{{- $_ := include "remediation-orchestrator.prepareConfigTimes" $prepared -}}
{{- include "remediation-orchestrator.encodeConfigToml" $prepared -}}
{{- end -}}
{{- end -}}
