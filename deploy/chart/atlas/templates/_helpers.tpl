{{- define "atlas.labels" -}}
app.kubernetes.io/part-of: atlas
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{- define "atlas.image" -}}
{{ .Values.image.repository }}:{{ .Values.image.tag }}
{{- end }}

{{- define "atlas.dbenv" -}}
- name: ATLAS_DATABASE_URL
  valueFrom:
    secretKeyRef:
      name: {{ .Values.postgres.cluster }}-app
      key: uri
{{- if .Values.otel.endpoint }}
- name: OTEL_EXPORTER_OTLP_ENDPOINT
  value: {{ .Values.otel.endpoint | quote }}
{{- end }}
{{- end }}
