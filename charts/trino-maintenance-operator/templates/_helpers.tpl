{{/*
Expand the name of the chart.
*/}}
{{- define "trino-maintenance-operator.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Create a default fully qualified app name.
*/}}
{{- define "trino-maintenance-operator.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- $name := default .Chart.Name .Values.nameOverride }}
{{- if contains $name .Release.Name }}
{{- .Release.Name | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" }}
{{- end }}
{{- end }}
{{- end }}

{{/*
Create chart name and version as used by the chart label.
*/}}
{{- define "trino-maintenance-operator.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Common labels
*/}}
{{- define "trino-maintenance-operator.labels" -}}
helm.sh/chart: {{ include "trino-maintenance-operator.chart" . }}
{{ include "trino-maintenance-operator.selectorLabels" . }}
{{- if .Chart.AppVersion }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{/*
Selector labels
*/}}
{{- define "trino-maintenance-operator.selectorLabels" -}}
app.kubernetes.io/name: {{ include "trino-maintenance-operator.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
control-plane: controller-manager
{{- end }}

{{/*
Create the name of the service account to use
*/}}
{{- define "trino-maintenance-operator.serviceAccountName" -}}
{{- if .Values.serviceAccount.create }}
{{- default (include "trino-maintenance-operator.fullname" .) .Values.serviceAccount.name }}
{{- else }}
{{- default "default" .Values.serviceAccount.name }}
{{- end }}
{{- end }}

{{/*
Image reference
*/}}
{{- define "trino-maintenance-operator.image" -}}
{{- printf "%s:%s" .Values.image.repository (default .Chart.AppVersion .Values.image.tag) }}
{{- end }}

{{/*
Validate gateway values
*/}}
{{- define "trino-maintenance-operator.validateGateway" -}}
{{- if and (gt (int .Values.replicaCount) 1) (not .Values.leaderElection.enabled) }}
{{- fail "leader election is required for multiple operator replicas" }}
{{- end }}
{{- if not .Values.gateway.url }}
{{- fail "gateway.url is required (base URL of the Trino Gateway)" }}
{{- end }}
{{- if hasKey .Values.gateway "username" }}
{{- $user := .Values.gateway.username }}
{{- $secret := .Values.gateway.credentialsSecret }}
{{- if or (not (kindIs "string" $user)) (empty $user) (ne (trim $user) $user) (regexMatch `[:\p{Cc}]` $user) }}
{{- fail "gateway.username must be a nonempty string without colons, control characters or surrounding whitespace" }}
{{- end }}
{{- if not $secret.name }}
{{- fail "gateway.username requires gateway.credentialsSecret.name" }}
{{- end }}
{{- if or (hasKey $secret "usernameKey") (hasKey $secret "tokenKey") }}
{{- fail "gateway.username cannot be combined with usernameKey or tokenKey" }}
{{- end }}
{{- end }}
{{- range $role := list "gateway" "coordinator" }}
{{- $secret := (index $.Values $role).credentialsSecret }}
{{- if and $secret.namespace (ne $secret.namespace $.Release.Namespace) }}
{{- fail (printf "%s credentials must be in the operator release namespace" $role) }}
{{- end }}
{{- range $field := list "usernameKey" "passwordKey" "tokenKey" }}
{{- if hasKey $secret $field }}
{{- $key := index $secret $field }}
{{- if or (not (kindIs "string" $key)) (not (regexMatch `^[a-zA-Z0-9._-]{1,253}$` $key)) (eq $key ".") (hasPrefix ".." $key) }}
{{- fail (printf "%s.credentialsSecret.%s must be a valid Secret key" $role $field) }}
{{- end }}
{{- end }}
{{- end }}
{{- $basic := or $secret.usernameKey $secret.passwordKey }}
{{- if and (or $basic $secret.tokenKey) (not $secret.name) }}
{{- fail (printf "%s.credentialsSecret.name is required for key mappings" $role) }}
{{- end }}
{{- if and $secret.tokenKey (eq $role "coordinator") }}
{{- fail "coordinator supports Basic authentication only; tokenKey is not supported" }}
{{- end }}
{{- if and $basic $secret.tokenKey }}
{{- fail "gateway.credentialsSecret.tokenKey cannot be combined with Basic authentication settings" }}
{{- end }}
{{- $static := and (eq $role "gateway") $.Values.gateway.username }}
{{- if and (not $static) (eq (default "username" $secret.usernameKey) (default "password" $secret.passwordKey)) }}
{{- fail (printf "%s username and password keys must be different" $role) }}
{{- end }}
{{- end }}
{{- $gw := .Values.gateway.credentialsSecret.name }}
{{- $co := .Values.coordinator.credentialsSecret.name }}
{{- if and $gw (eq $gw $co) }}
{{- fail "Gateway and coordinator must use different credential Secrets" }}
{{- end }}
{{- if and $gw (not (hasPrefix "https://" .Values.gateway.url)) }}
{{- fail "Gateway authentication requires HTTPS" }}
{{- end }}
{{- if ne (empty $co) (empty .Values.coordinator.allowedURLs) }}
{{- fail "configure coordinator.credentialsSecret.name and coordinator.allowedURLs together" }}
{{- end }}
{{- range .Values.coordinator.allowedURLs }}
{{- if not (hasPrefix "https://" .) }}
{{- fail "coordinator authentication requires HTTPS" }}
{{- end }}
{{- end }}
{{- end }}
