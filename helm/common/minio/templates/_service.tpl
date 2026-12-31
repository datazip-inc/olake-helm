{{- define "minio.service" -}}
apiVersion: v1
kind: Service
metadata:
  name: {{ .name }}
  namespace: {{ .root.Release.Namespace }}
  labels:
    app.kubernetes.io/name: {{ .nameLabel }}
    app.kubernetes.io/instance: {{ .root.Release.Name }}
    app.kubernetes.io/component: minio
    app.kubernetes.io/managed-by: {{ .root.Release.Service }}
    olake.io/part-of: olake
spec:
  type: ClusterIP
  ports:
  - name: api
    port: 9000
    protocol: TCP
  - name: console
    port: 9001
    protocol: TCP
  selector:
    app.kubernetes.io/name: {{ .nameLabel }}
    app.kubernetes.io/instance: {{ .root.Release.Name }}
    app.kubernetes.io/component: minio
{{- end }}
