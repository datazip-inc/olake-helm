{{- define "fusion.serviceaccount" }}
apiVersion: v1
kind: ServiceAccount
metadata:
  name: {{ $.serviceAccountName }}
  namespace: {{ $.root.Release.Namespace }}
  labels:
    {{- toYaml $.labels | nindent 4 }}
    app.kubernetes.io/component: fusion
  {{- with $.serviceAccountAnnotations }}
  annotations:
    {{- toYaml . | nindent 4 }}
  {{- end }}
{{- with $.root.Values.global.imagePullSecrets }}
imagePullSecrets:
  {{- toYaml . | nindent 2 }}
{{- end }}
{{- end }}
