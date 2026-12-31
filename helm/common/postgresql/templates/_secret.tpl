{{/*
TODO: Remove the Helm hook logic in a future release (e.g. v1.0.0).
*/}}
{{- define "postgresql.secret" -}}
apiVersion: v1
kind: Secret
metadata:
  name: {{ .secretName }}
  namespace: {{ .root.Release.Namespace }}
  annotations:
    {{- if not .root.Values.useStandardResources }}
    "helm.sh/hook": pre-install,pre-upgrade
    "helm.sh/hook-weight": "10"
    "helm.sh/hook-delete-policy": before-hook-creation
    {{- end }}
  labels:
    app.kubernetes.io/name: postgresql
    app.kubernetes.io/instance: {{ .root.Release.Name }}
    app.kubernetes.io/component: database
    app.kubernetes.io/managed-by: {{ .root.Release.Service }}
    olake.io/part-of: olake
type: Opaque
data:
  host: {{ printf "%s.%s.svc.cluster.local" .name .root.Release.Namespace | b64enc }}
  port: {{ "5432" | b64enc }}
  database: {{ .database | default "temporal" | b64enc }}
  fusion_database: {{ "fusion" | b64enc }}
  username: {{ .root.Values.postgresql.auth.postgresUser | b64enc }}
  password: {{ .root.Values.postgresql.auth.postgresPassword | b64enc }}
  ssl_mode: {{ "disable" | b64enc }}
{{- end }}
