{{/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: Apache-2.0
 */}}

{{- define "remediation-orchestrator.pod" -}}
metadata:
  labels:
    {{- include "remediation-orchestrator.componentPodLabels" (dict "root" . "component" "remediation-orchestrator" "podLabels" .Values.podLabels) | nindent 4 }}
  {{- $annotations := deepCopy (.Values.podAnnotations | default dict) }}
  {{- if and (eq .Values.config.mode "managedFile") .Values.config.toml }}
  {{- $_ := set $annotations "checksum/config" (include "remediation-orchestrator.config" . | sha256sum) }}
  {{- end }}
  {{- /* The service reads the site config file only at startup, so a change must roll the pods. */}}
  {{- with include "remediation-orchestrator.siteConfig" . }}
  {{- $_ := set $annotations "checksum/site-config" (. | sha256sum) }}
  {{- end }}
  {{- with $annotations }}
  annotations:
    {{- toYaml . | nindent 4 }}
  {{- end }}
spec:
  serviceAccountName: {{ include "remediation-orchestrator.serviceAccount" . | quote }}
  automountServiceAccountToken: {{ .Values.kubernetesAccess.enabled }}
  terminationGracePeriodSeconds: {{ .Values.terminationGracePeriodSeconds }}
  securityContext:
    {{- toYaml .Values.podSecurityContext | nindent 4 }}
  {{- with .Values.imagePullSecrets }}
  imagePullSecrets:
    {{- toYaml . | nindent 4 }}
  {{- end }}
  {{- with .Values.priorityClassName }}
  priorityClassName: {{ . | quote }}
  {{- end }}
  {{- with .Values.nodeSelector }}
  nodeSelector:
    {{- toYaml . | nindent 4 }}
  {{- end }}
  {{- with .Values.affinity }}
  affinity:
    {{- toYaml . | nindent 4 }}
  {{- end }}
  {{- with .Values.tolerations }}
  tolerations:
    {{- toYaml . | nindent 4 }}
  {{- end }}
  {{- with .Values.topologySpreadConstraints }}
  topologySpreadConstraints:
    {{- toYaml . | nindent 4 }}
  {{- end }}
  containers:
    - name: remediation-orchestrator
      image: {{ include "remediation-orchestrator.image" .Values.image | quote }}
      imagePullPolicy: {{ .Values.image.pullPolicy }}
      command: [/bin/maestro]
      ports:
        - name: http
          containerPort: 6787
        {{- range $name, $extRaw := .Values.extensions }}
        {{- $ext := $extRaw | default dict }}
        {{- range $ext.ports }}
        - name: {{ .name | quote }}
          containerPort: {{ .containerPort }}
          protocol: {{ .protocol | default "TCP" }}
        {{- end }}
        {{- end }}
      securityContext:
        {{- toYaml .Values.securityContext | nindent 8 }}
      resources:
        {{- toYaml .Values.resources | nindent 8 }}
      env:
        {{- include "remediation-orchestrator.env" . | nindent 8 }}
        {{- with .Values.extraEnv }}
        {{- toYaml . | nindent 8 }}
        {{- end }}
      {{- with .Values.extraEnvFrom }}
      envFrom:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      startupProbe:
        tcpSocket:
          port: http
        {{- toYaml .Values.probes.startup | nindent 8 }}
      livenessProbe:
        httpGet:
          path: /healthz
          port: http
        {{- toYaml .Values.probes.liveness | nindent 8 }}
      readinessProbe:
        httpGet:
          path: /readyz
          port: http
        {{- toYaml .Values.probes.readiness | nindent 8 }}
      volumeMounts:
        - name: tmp
          mountPath: /tmp
        {{- if eq .Values.config.mode "managedFile" }}
        - name: config
          mountPath: /etc/remediation-orchestrator
          readOnly: true
        {{- end }}
        {{- if include "remediation-orchestrator.siteConfig" . }}
        - name: site-config
          mountPath: /etc/remediation-orchestrator-site
          readOnly: true
        {{- end }}
        {{- if eq .Values.temporal.auth.mode "mtls" }}
        - name: temporal-tls
          mountPath: /var/remediation-orchestrator/temporal-tls
          readOnly: true
        {{- end }}
        {{- range $name, $extRaw := .Values.extensions }}
        {{- $ext := $extRaw | default dict }}
        {{- with $ext.volumeMounts }}
        {{- toYaml . | nindent 8 }}
        {{- end }}
        {{- end }}
        {{- with .Values.extraVolumeMounts }}
        {{- toYaml . | nindent 8 }}
        {{- end }}
  volumes:
    - name: tmp
      emptyDir: {}
    {{- if eq .Values.config.mode "managedFile" }}
    - name: config
      configMap:
        name: {{ default (printf "%s-config" (include "remediation-orchestrator.fullname" .)) .Values.config.existingConfigMap | quote }}
        items:
          - key: config.toml
            path: config.toml
    {{- end }}
    {{- if include "remediation-orchestrator.siteConfig" . }}
    - name: site-config
      configMap:
        name: {{ printf "%s-site-config" (include "remediation-orchestrator.fullname" .) | quote }}
        items:
          - key: site.toml
            path: site.toml
    {{- end }}
    {{- if eq .Values.temporal.auth.mode "mtls" }}
    - name: temporal-tls
      secret:
        secretName: {{ .Values.temporal.auth.mtls.existingSecret | quote }}
        defaultMode: 0440
        items:
          - key: {{ .Values.temporal.auth.mtls.certKey | quote }}
            path: tls.crt
          - key: {{ .Values.temporal.auth.mtls.keyKey | quote }}
            path: tls.key
          {{- with .Values.temporal.auth.mtls.caKey }}
          - key: {{ . | quote }}
            path: ca.crt
          {{- end }}
    {{- end }}
    {{- range $name, $extRaw := .Values.extensions }}
    {{- $ext := $extRaw | default dict }}
    {{- with $ext.volumes }}
    {{- toYaml . | nindent 4 }}
    {{- end }}
    {{- end }}
    {{- with .Values.extraVolumes }}
    {{- toYaml . | nindent 4 }}
    {{- end }}
{{- end -}}
