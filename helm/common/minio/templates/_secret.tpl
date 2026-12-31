{{- define "minio.secret" -}}
apiVersion: v1
kind: Secret
metadata:
  name: {{ .secretName }}
  namespace: {{ .root.Release.Namespace }}
  labels:
    app.kubernetes.io/name: {{ .nameLabel }}
    app.kubernetes.io/instance: {{ .root.Release.Name }}
    app.kubernetes.io/component: minio
    app.kubernetes.io/managed-by: {{ .root.Release.Service }}
    olake.io/part-of: olake
type: Opaque
stringData:
  OLAKE_S3_ACCESS_KEY_ID: {{ .root.Values.minio.auth.rootUser | quote }}
  OLAKE_S3_SECRET_ACCESS_KEY: {{ .root.Values.minio.auth.rootPassword | quote }}
{{- end }}
