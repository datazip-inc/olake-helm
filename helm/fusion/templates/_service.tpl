{{- define "fusion.service" }}
apiVersion: v1
kind: Service
metadata:
  name: {{ $.name }}-rest
  namespace: {{ $.root.Release.Namespace }}
  labels:
    {{- toYaml $.labels | nindent 4 }}
    app.kubernetes.io/component: fusion
spec:
  type: ClusterIP
  ports:
    - name: rest
      port: 1630
      targetPort: 1630
      protocol: TCP
  selector:
    app.kubernetes.io/name: {{ $.nameLabel }}
    app.kubernetes.io/instance: {{ $.root.Release.Name }}
    app.kubernetes.io/component: fusion

---
apiVersion: v1
kind: Service
metadata:
  name: {{ $.name }}-table
  namespace: {{ $.root.Release.Namespace }}
  labels:
    {{- toYaml $.labels | nindent 4 }}
    app.kubernetes.io/component: fusion
spec:
  type: ClusterIP
  ports:
    - name: table
      port: 1260
      targetPort: 1260
      protocol: TCP
  selector:
    app.kubernetes.io/name: {{ $.nameLabel }}
    app.kubernetes.io/instance: {{ $.root.Release.Name }}
    app.kubernetes.io/component: fusion

---
apiVersion: v1
kind: Service
metadata:
  name: {{ $.name }}-optimizing
  namespace: {{ $.root.Release.Namespace }}
  labels:
    {{- toYaml $.labels | nindent 4 }}
    app.kubernetes.io/component: fusion
spec:
  type: ClusterIP
  ports:
    - name: optimizing
      port: 1261
      targetPort: 1261
      protocol: TCP
  selector:
    app.kubernetes.io/name: {{ $.nameLabel }}
    app.kubernetes.io/instance: {{ $.root.Release.Name }}
    app.kubernetes.io/component: fusion
{{- end }}
