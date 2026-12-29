{{/*
Name of the TrinoCluster: trino.commonLabels["trino-cluster"] or the release name.
*/}}
{{- define "trino.maintenance.clusterName" -}}
{{- $fromLabels := "" -}}
{{- with .Values.trino -}}
{{- with .commonLabels -}}
{{- $fromLabels = index . "trino-cluster" | default "" -}}
{{- end -}}
{{- end -}}
{{- default .Release.Name $fromLabels -}}
{{- end -}}

{{/*
Coordinator URL.
*/}}
{{- define "trino.maintenance.coordinatorUrl" -}}
{{- default (printf "http://%s-trino.%s.svc:%v" .Release.Name .Release.Namespace .Values.maintenance.coordinator.port) .Values.maintenance.coordinator.url -}}
{{- end -}}

{{- define "trino.maintenance.serviceAccount" -}}
{{- $sa := .Values.maintenance.serviceAccount -}}
{{- if $sa.create -}}
{{- default (printf "%s-maintenance" (include "trino.maintenance.clusterName" .)) $sa.name -}}
{{- else -}}
{{- required "set maintenance.serviceAccount.name for an existing dedicated ServiceAccount" $sa.name -}}
{{- end -}}
{{- end -}}
