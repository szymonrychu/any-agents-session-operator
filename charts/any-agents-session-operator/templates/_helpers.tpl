{{- define "aaso.fullname" -}}
{{- if contains .Chart.Name .Release.Name -}}
{{- .Release.Name | trunc 50 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name .Chart.Name | trunc 50 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{/* The labels the controller admits to session pods: every Deployment carries them. */}}
{{- define "aaso.selector" -}}
app.kubernetes.io/name: {{ .Chart.Name }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{- define "aaso.labels" -}}
{{ include "aaso.selector" . }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | quote }}
{{- with .Values.commonLabels }}
{{ toYaml . }}
{{- end }}
{{- end -}}

{{- define "aaso.namespaces" -}}
{{- required "namespaces: at least one namespace for Sessions is required" .Values.namespaces | join "," -}}
{{- end -}}

{{- define "aaso.image" -}}
{{- $repo := required "image.repository is required" .Values.image.repository -}}
{{- if .Values.image.digest -}}
{{- printf "%s@%s" $repo .Values.image.digest -}}
{{- else -}}
{{- printf "%s:%s" $repo (.Values.image.tag | default .Chart.AppVersion) -}}
{{- end -}}
{{- end -}}

{{- define "aaso.cnpgName" -}}
{{ include "aaso.fullname" . | trunc 46 | trimSuffix "-" }}-db
{{- end -}}

{{- define "aaso.bucketName" -}}
{{ include "aaso.fullname" . }}-bucket
{{- end -}}

{{/*
One secret value. Takes (dict "path" <values path> "entry" <its values> "name" <Secret to make>
"key" <its key> "fallback" <{name, key} or nil> "optional" <bool>) and returns {name, key} of
the Secret to read, with "value" when the chart has to make it.
*/}}
{{- define "aaso.secretRef" -}}
{{- $e := .entry | default dict -}}
{{- $from := $e.secretFrom | default dict -}}
{{- $given := or $from.name $from.value -}}
{{- if and $e.value $given }}{{ fail (printf "%s: set value or secretFrom, not both" .path) }}{{ end -}}
{{- if and $given (not (and $from.name $from.value)) }}{{ fail (printf "%s.secretFrom: name (the Secret) and value (the key in it) go together" .path) }}{{ end -}}
{{- if $e.value }}{{ dict "name" .name "key" .key "value" $e.value | toJson }}
{{- else if $given }}{{ dict "name" $from.name "key" $from.value | toJson }}
{{- else if .fallback }}{{ .fallback | toJson }}
{{- else if .optional }}{}
{{- else }}{{ fail (printf "%s: set value or secretFrom" .path) }}
{{- end -}}
{{- end -}}

{{/* Refuses an MCP server that would not start or could not be reached. */}}
{{- define "aaso.mcpServerCheck" -}}
{{- $m := .Values.mcpServer -}}
{{- $oidc := $m.auth.oidc -}}
{{- if ne (empty $oidc.issuer) (empty $oidc.audience) }}{{ fail "mcpServer.auth.oidc: issuer and audience go together" }}{{ end -}}
{{- $token := $m.auth.token | default dict -}}
{{- $from := $token.secretFrom | default dict -}}
{{- if not (or $token.value $from.name $from.value $oidc.issuer) }}{{ fail "mcpServer.auth: set token, oidc or both" }}{{ end -}}
{{- with $token.value }}{{ if lt (len (trim (toString .))) 32 }}{{ fail "mcpServer.auth.token.value: at least 32 characters, random" }}{{ end }}{{ end -}}
{{- include "aaso.exposureCheck" (dict "path" "mcpServer" "m" $m) -}}
{{- end -}}

{{/* The address and routes of a server. Takes (dict "path" <values path> "m" <its values>). */}}
{{- define "aaso.exposureCheck" -}}
{{- $m := .m -}}
{{- $p := .path -}}
{{- if and $m.publicURL (not (regexMatch "^https?://[^/?#@]+$" $m.publicURL)) }}{{ fail (printf "%s.publicURL: https://host, without a path or query" $p) }}{{ end -}}
{{- if and (or $m.ingress.enabled $m.httpRoute.enabled) (not $m.publicURL) }}{{ fail (printf "%s.publicURL: needed for the ingress and the HTTPRoute" $p) }}{{ end -}}
{{- if and $m.httpRoute.enabled (eq (empty $m.httpRoute.parentRefs) (not $m.gateway.enabled)) }}{{ fail (printf "%s.httpRoute: set one of parentRefs and %[1]s.gateway.enabled" $p) }}{{ end -}}
{{- if $m.gateway.enabled -}}
{{- if regexMatch ":[0-9]+$" $m.publicURL }}{{ fail (printf "%s.publicURL: without a port, the Gateway of the chart listens on 80 and 443" $p) }}{{ end -}}
{{- if not $m.httpRoute.enabled }}{{ fail (printf "%s.gateway: needs %[1]s.httpRoute.enabled" $p) }}{{ end -}}
{{- if not $m.gateway.className }}{{ fail (printf "%s.gateway.className is required" $p) }}{{ end -}}
{{- if and (hasPrefix "https:" $m.publicURL) (not $m.gateway.tlsSecret) }}{{ fail (printf "%s.gateway.tlsSecret is required with an https publicURL" $p) }}{{ end -}}
{{- end -}}
{{- end -}}

{{/* Every secret of the release namespace the pods read. */}}
{{- define "aaso.secrets" -}}
{{- $v := .Values -}}
{{- $full := include "aaso.fullname" . -}}
{{- $db := dict -}}
{{- if $v.cnpg.enabled }}{{ $db = dict "name" (printf "%s-app" (include "aaso.cnpgName" .)) "key" "uri" }}{{ end -}}
{{- $access := dict -}}
{{- $secret := dict -}}
{{- if $v.objectBucket.enabled -}}
{{- $access = dict "name" (include "aaso.bucketName" .) "key" "AWS_ACCESS_KEY_ID" -}}
{{- $secret = dict "name" (include "aaso.bucketName" .) "key" "AWS_SECRET_ACCESS_KEY" -}}
{{- end -}}
{{- $admin := include "aaso.secretRef" (dict "path" "adminToken" "entry" $v.adminToken "name" (printf "%s-admin" $full) "key" "token") | fromJson -}}
{{- $url := include "aaso.secretRef" (dict "path" "database.url" "entry" $v.database.url "name" (printf "%s-database" $full) "key" "uri" "fallback" $db) | fromJson -}}
{{- $ak := include "aaso.secretRef" (dict "path" "s3.accessKey" "entry" $v.s3.accessKey "name" (printf "%s-s3" $full) "key" "AWS_ACCESS_KEY_ID" "fallback" $access) | fromJson -}}
{{- $sk := include "aaso.secretRef" (dict "path" "s3.secretKey" "entry" $v.s3.secretKey "name" (printf "%s-s3" $full) "key" "AWS_SECRET_ACCESS_KEY" "fallback" $secret) | fromJson -}}
{{- $ca := include "aaso.secretRef" (dict "path" "s3.ca" "entry" $v.s3.ca "name" (printf "%s-s3-ca" $full) "key" "ca.crt" "optional" true) | fromJson -}}
{{- if and $ca $v.s3.ca.configMap }}{{ fail "s3.ca: set one of value, secretFrom and configMap" }}{{ end -}}
{{- $mcp := include "aaso.secretRef" (dict "path" "mcpGatewayKey" "entry" $v.mcpGatewayKey "name" (printf "%s-mcp-key" $full) "key" "key") | fromJson -}}
{{- with $v.mcpGatewayKey.value }}{{ if lt (len (toString .)) 32 }}{{ fail "mcpGatewayKey.value: at least 32 characters, random" }}{{ end }}{{ end -}}
{{- $pull := include "aaso.secretRef" (dict "path" "imagePullSecret" "entry" $v.imagePullSecret "name" (printf "%s-pull" $full) "key" ".dockerconfigjson" "optional" true) | fromJson -}}
{{- if and $pull (ne $pull.key ".dockerconfigjson") }}{{ fail "imagePullSecret.secretFrom.value: a pull Secret has the key .dockerconfigjson" }}{{ end -}}
{{- $mcpToken := dict -}}
{{- if $v.webhook.enabled -}}
{{- include "aaso.exposureCheck" (dict "path" "webhook" "m" $v.webhook) -}}
{{- end -}}
{{- if $v.mcpServer.enabled -}}
{{- include "aaso.mcpServerCheck" . -}}
{{- $mcpToken = include "aaso.secretRef" (dict "path" "mcpServer.auth.token" "entry" $v.mcpServer.auth.token "name" (printf "%s-mcp-token" $full) "key" "token" "optional" true) | fromJson -}}
{{- end -}}
{{- dict "mcpToken" $mcpToken "admin" $admin "database" $url "accessKey" $ak "secretKey" $sk "ca" $ca "mcp" $mcp "pull" $pull | toJson -}}
{{- end -}}

{{/*
The annotation that rolls the pods when a value they read only at start changes. Salted with a
random string kept in a Secret, so that whoever reads pods cannot guess a value from the hash.
*/}}
{{- define "aaso.checksum" -}}
{{- $s := include "aaso.secrets" . | fromJson -}}
{{- $values := dict -}}
{{- range $name := list "database" "accessKey" "secretKey" "ca" "mcp" -}}
{{- with (get $s $name).value }}{{ $_ := set $values $name . }}{{ end -}}
{{- end -}}
{{- if $values }}{{ printf "%s%s" (include "aaso.salt" .) (toJson $values) | sha256sum }}{{ end -}}
{{- end -}}

{{/* Kept across upgrades by lookup; one value per render. */}}
{{- define "aaso.salt" -}}
{{- if not (hasKey .Values "checksumSalt") -}}
{{- $old := lookup "v1" "Secret" .Release.Namespace (printf "%s-checksum-salt" (include "aaso.fullname" .)) -}}
{{- $_ := set .Values "checksumSalt" (dig "data" "salt" "" ($old | default dict) | default (randAlphaNum 48 | b64enc)) -}}
{{- end -}}
{{- .Values.checksumSalt -}}
{{- end -}}

{{/* The key that signs what a session pod shows the MCP gateway: controller, gateway and, for the chat, API. */}}
{{- define "aaso.mcpKeyEnv" -}}
{{- $s := include "aaso.secrets" . | fromJson -}}
- name: MCP_GATEWAY_KEY
  valueFrom: {secretKeyRef: {name: {{ $s.mcp.name }}, key: {{ $s.mcp.key }}}}
{{- end -}}

{{- define "aaso.databaseEnv" -}}
{{- $s := include "aaso.secrets" . | fromJson -}}
- name: DATABASE_URL
  valueFrom:
    secretKeyRef:
      name: {{ $s.database.name }}
      key: {{ $s.database.key }}
{{- end -}}

{{- define "aaso.env" -}}
{{- $s := include "aaso.secrets" . | fromJson -}}
{{- $bucketCM := .Values.s3.bucketConfigMap -}}
{{- if .Values.objectBucket.enabled -}}
{{- $bucketCM = $bucketCM | default (include "aaso.bucketName" .) -}}
{{- end -}}
- name: POD_NAMESPACE
  valueFrom: {fieldRef: {fieldPath: metadata.namespace}}
{{ include "aaso.databaseEnv" . }}
{{- if $bucketCM }}
{{- range list "BUCKET_HOST" "BUCKET_PORT" "BUCKET_NAME" }}
- name: {{ . }}
  valueFrom: {configMapKeyRef: {name: {{ $bucketCM }}, key: {{ . }}}}
{{- end }}
- name: S3_ENDPOINT
  value: {{ .Values.s3.endpoint | default (printf "%s://$(BUCKET_HOST):$(BUCKET_PORT)" .Values.s3.scheme) | quote }}
- name: S3_BUCKET
  value: {{ .Values.s3.bucket | default "$(BUCKET_NAME)" | quote }}
{{- else }}
- name: S3_ENDPOINT
  value: {{ required "s3.endpoint is required without a bucket ConfigMap" .Values.s3.endpoint | quote }}
- name: S3_BUCKET
  value: {{ required "s3.bucket is required without a bucket ConfigMap" .Values.s3.bucket | quote }}
{{- end }}
- name: S3_REGION
  value: {{ .Values.s3.region | quote }}
- name: S3_PREFIX
  value: {{ .Values.s3.prefix | quote }}
- name: S3_ACCESS_KEY
  valueFrom: {secretKeyRef: {name: {{ $s.accessKey.name }}, key: {{ $s.accessKey.key }}}}
- name: S3_SECRET_KEY
  valueFrom: {secretKeyRef: {name: {{ $s.secretKey.name }}, key: {{ $s.secretKey.key }}}}
{{- if or $s.ca .Values.s3.ca.configMap }}
- name: S3_CA_FILE
  value: /etc/aaso/s3-ca/ca.crt
{{- end }}
{{- with .Values.extraEnv }}
{{ toYaml . }}
{{- end }}
{{- end -}}

{{/* Takes (dict "root" $ "component" "api"). */}}
{{- define "aaso.deployment" -}}
{{- $root := .root -}}
{{- $v := $root.Values -}}
{{- $api := eq .component "api" -}}
{{- $gateway := eq .component "mcp-gateway" -}}
{{- $webhook := eq .component "webhook" -}}
{{- $s := include "aaso.secrets" $root | fromJson -}}
{{- $mcpServer := and $api $v.mcpServer.enabled -}}
{{- $c := index $v (ternary "mcpGateway" .component $gateway) -}}
{{- $name := printf "%s-%s" (include "aaso.fullname" $root) .component -}}
apiVersion: apps/v1
kind: Deployment
metadata:
  name: {{ $name }}
  labels:
    {{- include "aaso.labels" $root | nindent 4 }}
    app.kubernetes.io/component: {{ .component }}
spec:
  {{- if not (and $gateway $c.autoscaling.enabled) }}
  replicas: {{ $c.replicas }}
  {{- end }}
  selector:
    matchLabels:
      {{- include "aaso.selector" $root | nindent 6 }}
      app.kubernetes.io/component: {{ .component }}
  template:
    metadata:
      labels:
        {{- include "aaso.labels" $root | nindent 8 }}
        app.kubernetes.io/component: {{ .component }}
      {{- with include "aaso.checksum" $root }}
      annotations:
        any-agents.io/secrets-checksum: {{ . }}
      {{- end }}
    spec:
      serviceAccountName: {{ $name }}
      {{- if or $api $gateway $webhook }}
      # A stopping copy accepts for 5s more, then gives what is in flight up to 60s.
      terminationGracePeriodSeconds: 75
      {{- end }}
      {{- with $s.pull }}
      imagePullSecrets: [{name: {{ .name }}}]
      {{- end }}
      securityContext:
        runAsNonRoot: true
        runAsUser: 65532
        runAsGroup: 65532
        fsGroup: 65532
        seccompProfile: {type: RuntimeDefault}
      containers:
        - name: {{ .component }}
          image: {{ include "aaso.image" $root }}
          imagePullPolicy: {{ $v.image.pullPolicy }}
          args:
            - {{ .component }}
            - --namespaces={{ include "aaso.namespaces" $root }}
            {{- if $api }}
            - --listen=:{{ $c.port }}
            - --admission-listen=:9443
            - --admission-cert-dir=/etc/aaso/admission
            {{- if $v.chat.enabled }}
            - --chat-listen=:{{ $v.chat.port }}
            {{- end }}
            {{- if $mcpServer }}
            - --mcp-listen=:{{ $v.mcpServer.port }}
            {{- if $s.mcpToken }}
            - --mcp-token-file=/etc/aaso/mcp/token
            {{- end }}
            {{- with $v.mcpServer.auth.oidc.issuer }}
            - {{ printf "--mcp-oidc-issuer=%s" . | quote }}
            - {{ printf "--mcp-oidc-audience=%s" $v.mcpServer.auth.oidc.audience | quote }}
            {{- end }}
            {{- with $v.mcpServer.publicURL }}
            - {{ printf "--mcp-public-url=%s" . | quote }}
            {{- end }}
            {{- if $v.mcpServer.enableSlashCommands }}
            - --mcp-enable-slash-commands
            {{- end }}
            {{- if $v.mcpServer.enableAtCommands }}
            - --mcp-enable-at-commands
            {{- end }}
            {{- if $v.mcpServer.enableExclCommands }}
            - --mcp-enable-excl-commands
            {{- end }}
            {{- end }}
            {{- else if $gateway }}
            - --listen=:{{ $c.port }}
            - --service-namespaces={{ without $v.serviceNamespaces "" | join "," }}
            - --denied-cidrs={{ join "," $c.deniedCIDRs }}
            {{- else if $webhook }}
            - --listen=:{{ $c.port }}
            - {{ printf "--public-url=%s" ($c.publicURL | default (printf "http://%s.%s.svc:%v" $name $root.Release.Namespace $c.port)) | quote }}
            {{- else }}
            - --mcp-gateway={{ include "aaso.fullname" $root }}-mcp-gateway:{{ $v.mcpGateway.port }}
            {{- if $v.chat.enabled }}
            - --chat={{ include "aaso.fullname" $root }}-chat:{{ $v.chat.port }}
            {{- end }}
            - --operator-labels=app.kubernetes.io/name={{ $root.Chart.Name }},app.kubernetes.io/instance={{ $root.Release.Name }}
            - --gvisor-image={{ $c.gvisorImage.repository }}:{{ $c.gvisorImage.tag | default $root.Chart.AppVersion }}
            {{- if $v.metrics.contextGauges }}
            - --context-gauges
            {{- end }}
            {{- with $s.pull }}
            - --session-pull-secret={{ .name }}
            {{- end }}
            {{- range $flag, $value := dict "workers" $c.workers "start-timeout" $c.startTimeout "default-history-hours" $c.defaultHistoryHours "dedup-retention" $c.dedupRetention "proxy-image" $c.proxyImage }}
            {{- if ne (toString $value) "" }}
            - --{{ $flag }}={{ $value }}
            {{- end }}
            {{- end }}
            {{- end }}
            {{- if and $api (ne (toString $v.controller.defaultHistoryHours) "") }}
            - --default-history-hours={{ $v.controller.defaultHistoryHours }}
            {{- end }}
            {{- range $c.extraArgs }}
            - {{ . | quote }}
            {{- end }}
          env:
            - name: MEMORY_LIMIT
              valueFrom: {resourceFieldRef: {resource: limits.memory}}
            {{- if and $api $c.goMemLimit }}
            - name: GOMEMLIMIT
              value: {{ $c.goMemLimit | quote }}
            {{- end }}
            {{- if or $gateway $webhook }}
            - name: POD_NAMESPACE
              valueFrom: {fieldRef: {fieldPath: metadata.namespace}}
            {{- if $gateway }}
            {{- include "aaso.mcpKeyEnv" $root | nindent 12 }}
            {{- else }}
            {{- include "aaso.databaseEnv" $root | nindent 12 }}
            {{- end }}
            {{- with $v.extraEnv }}
            {{- toYaml . | nindent 12 }}
            {{- end }}
            {{- else }}
            {{- include "aaso.env" $root | nindent 12 }}
            {{- if or (not $api) $v.chat.enabled }}
            {{- include "aaso.mcpKeyEnv" $root | nindent 12 }}
            {{- end }}
            {{- end }}
            {{- if $api }}
            - name: ADMIN_TOKEN_FILE
              value: /etc/aaso/admin/token
            {{- end }}
          ports:
            {{- if or $api $gateway $webhook }}
            - {name: http, containerPort: {{ $c.port }}}
            {{- end }}
            {{- if $api }}
            - {name: admission, containerPort: 9443}
            {{- end }}
            {{- if and $api $v.chat.enabled }}
            - {name: chat, containerPort: {{ $v.chat.port }}}
            {{- end }}
            {{- if $mcpServer }}
            - {name: mcp, containerPort: {{ $v.mcpServer.port }}}
            {{- end }}
            {{- if not (or $api $webhook) }}
            - {name: metrics, containerPort: 8081}
            {{- end }}
            {{- if not $api }}
            - {name: health, containerPort: 8082}
            {{- end }}
          livenessProbe:
            httpGet: {path: /healthz, port: {{ ternary "http" "health" $api }}}
          readinessProbe:
            httpGet: {path: /readyz, port: {{ ternary "http" "health" $api }}}
          resources:
            {{- toYaml $c.resources | nindent 12 }}
          securityContext:
            allowPrivilegeEscalation: false
            readOnlyRootFilesystem: true
            capabilities: {drop: [ALL]}
          {{- if not (or $gateway $webhook) }}
          volumeMounts:
            {{- if $api }}
            - {name: admin-token, mountPath: /etc/aaso/admin, readOnly: true}
            - {name: admission, mountPath: /etc/aaso/admission, readOnly: true}
            {{- if $s.mcpToken }}
            - {name: mcp-token, mountPath: /etc/aaso/mcp, readOnly: true}
            {{- end }}
            {{- else }}
            # Transcripts are spooled here on their way to the object store.
            - {name: tmp, mountPath: /tmp}
            {{- end }}
            {{- if or $v.s3.ca.configMap $s.ca }}
            - {name: s3-ca, mountPath: /etc/aaso/s3-ca, readOnly: true}
            {{- end }}
          {{- end }}
      {{- if not (or $gateway $webhook) }}
      volumes:
        {{- if not $api }}
        - name: tmp
          emptyDir: {sizeLimit: {{ $c.tmpSizeLimit }}}
        {{- else }}
        - name: admin-token
          secret:
            secretName: {{ $s.admin.name }}
            defaultMode: 0440
            items: [{key: {{ $s.admin.key }}, path: token}]
        - name: admission
          secret:
            secretName: {{ include "aaso.fullname" $root }}-admission
            defaultMode: 0440
            items: [{key: tls.crt, path: tls.crt}, {key: tls.key, path: tls.key}]
        {{- if $s.mcpToken }}
        - name: mcp-token
          secret:
            secretName: {{ $s.mcpToken.name }}
            defaultMode: 0440
            items: [{key: {{ $s.mcpToken.key }}, path: token}]
        {{- end }}
        {{- end }}
        {{- if $v.s3.ca.configMap }}
        - name: s3-ca
          configMap:
            name: {{ $v.s3.ca.configMap }}
            items: [{key: {{ $v.s3.ca.key }}, path: ca.crt}]
        {{- else if $s.ca }}
        - name: s3-ca
          secret:
            secretName: {{ $s.ca.name }}
            items: [{key: {{ $s.ca.key }}, path: ca.crt}]
        {{- end }}
      {{- end }}
      {{- with $v.nodeSelector }}
      nodeSelector:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      {{- with $v.tolerations }}
      tolerations:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      {{- with $v.affinity }}
      affinity:
        {{- toYaml . | nindent 8 }}
      {{- end }}
{{- end -}}

{{/*
The ingress, HTTPRoute and Gateway of a server, on the host of its publicURL. Takes (dict
"root" $ "m" <its values> "name" <its Service> "paths" <list> "ingressType" <pathType>
"routeType" <path type of the HTTPRoute>).
*/}}
{{- define "aaso.exposure" -}}
{{- $root := .root -}}
{{- $m := .m -}}
{{- $name := .name -}}
{{- $paths := .paths -}}
{{- $type := .ingressType -}}
{{- $routeType := .routeType -}}
{{- if $m.ingress.enabled }}
{{- $host := (urlParse $m.publicURL).hostname }}
---
apiVersion: networking.k8s.io/v1
kind: Ingress
metadata:
  name: {{ $name }}
  labels:
    {{- include "aaso.labels" $root | nindent 4 }}
  {{- with $m.ingress.annotations }}
  annotations:
    {{- toYaml . | nindent 4 }}
  {{- end }}
spec:
  {{- with $m.ingress.className }}
  ingressClassName: {{ . }}
  {{- end }}
  {{- with $m.ingress.tlsSecret }}
  tls:
    - hosts: [{{ $host | quote }}]
      secretName: {{ . }}
  {{- end }}
  rules:
    - host: {{ $host | quote }}
      http:
        paths:
          {{- range $paths }}
          - path: {{ . }}
            pathType: {{ $type }}
            backend:
              service:
                name: {{ $name }}
                port: {number: {{ $m.port }}}
          {{- end }}
{{- end }}
{{- if $m.httpRoute.enabled }}
---
apiVersion: gateway.networking.k8s.io/v1
kind: HTTPRoute
metadata:
  name: {{ $name }}
  labels:
    {{- include "aaso.labels" $root | nindent 4 }}
  {{- with $m.httpRoute.annotations }}
  annotations:
    {{- toYaml . | nindent 4 }}
  {{- end }}
spec:
  parentRefs:
    {{- if $m.gateway.enabled }}
    - name: {{ $name }}
    {{- else }}
    {{- toYaml $m.httpRoute.parentRefs | nindent 4 }}
    {{- end }}
  hostnames: [{{ (urlParse $m.publicURL).hostname | quote }}]
  rules:
    - matches:
        {{- range $paths }}
        - path: {type: {{ $routeType }}, value: {{ . }}}
        {{- end }}
      backendRefs:
        - {name: {{ $name }}, port: {{ $m.port }}}
{{- end }}
{{- if $m.gateway.enabled }}
{{- $tls := hasPrefix "https:" $m.publicURL }}
---
apiVersion: gateway.networking.k8s.io/v1
kind: Gateway
metadata:
  name: {{ $name }}
  labels:
    {{- include "aaso.labels" $root | nindent 4 }}
  {{- with $m.gateway.annotations }}
  annotations:
    {{- toYaml . | nindent 4 }}
  {{- end }}
spec:
  gatewayClassName: {{ $m.gateway.className }}
  listeners:
    - name: {{ ternary "https" "http" $tls }}
      hostname: {{ (urlParse $m.publicURL).hostname | quote }}
      port: {{ ternary 443 80 $tls }}
      protocol: {{ ternary "HTTPS" "HTTP" $tls }}
      {{- if $tls }}
      tls:
        mode: Terminate
        certificateRefs: [{name: {{ $m.gateway.tlsSecret }}}]
      {{- end }}
      allowedRoutes: {namespaces: {from: Same}}
{{- end }}
{{- end -}}
