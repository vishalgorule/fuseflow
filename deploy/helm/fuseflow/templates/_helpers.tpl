{{- define "fuseflow.secretName" -}}
{{- .Values.secrets.existingSecret -}}
{{- end -}}

{{- define "fuseflow.configMapName" -}}
fuseflow-config
{{- end -}}

{{- define "fuseflow.dbUrl" -}}
jdbc:postgresql://{{ .Values.database.host }}:{{ .Values.database.port }}/{{ .Values.database.name }}{{ if ne .Values.database.sslMode "disable" }}?sslmode={{ .Values.database.sslMode }}{{ end }}
{{- end -}}

{{- define "fuseflow.dbEnv" -}}
- name: FUSEFLOW_DB_URL
  valueFrom:
    configMapKeyRef:
      name: {{ include "fuseflow.configMapName" . }}
      key: FUSEFLOW_DB_URL
- name: FUSEFLOW_DB_USER
  valueFrom:
    secretKeyRef:
      name: {{ include "fuseflow.secretName" . }}
      key: db-username
- name: FUSEFLOW_DB_PASSWORD
  valueFrom:
    secretKeyRef:
      name: {{ include "fuseflow.secretName" . }}
      key: db-password
{{- end -}}

{{- define "fuseflow.imagePullPolicy" -}}
{{- .Values.global.imagePullPolicy -}}
{{- end -}}
