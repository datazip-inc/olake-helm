{{- define "postgresql.service" -}}
apiVersion: v1
kind: Service
metadata:
  name: {{ .name }}
  namespace: {{ .root.Release.Namespace }}
  {{- with ((.root.Values.postgresql.service).annotations | default dict) }}
  annotations:
    {{- toYaml . | nindent 4 }}
  {{- end }}
  labels:
    app.kubernetes.io/name: postgresql
    app.kubernetes.io/instance: {{ .root.Release.Name }}
    app.kubernetes.io/component: database
    app.kubernetes.io/managed-by: {{ .root.Release.Service }}
    olake.io/part-of: olake
spec:
  type: ClusterIP
  ports:
  - port: 5432
    targetPort: 5432
    protocol: TCP
    name: postgres
  selector:
    app.kubernetes.io/name: postgresql
    app.kubernetes.io/instance: {{ .root.Release.Name }}
    app.kubernetes.io/component: database
{{- end }}
