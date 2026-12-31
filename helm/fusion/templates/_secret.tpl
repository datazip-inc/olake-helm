{{- define "fusion.secret" }}
apiVersion: v1
kind: Secret
metadata:
  name: {{ $.auth.secret }}
  namespace: {{ $.root.Release.Namespace }}
  labels:
    {{- toYaml $.labels | nindent 4 }}
    app.kubernetes.io/component: fusion
type: Opaque
data:
  AdminUsername: {{ $.auth.username | b64enc | quote }}
  AdminPassword: {{ $.auth.password | b64enc | quote }}
{{- end }}
