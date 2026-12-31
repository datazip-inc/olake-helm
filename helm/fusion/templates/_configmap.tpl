{{- define "fusion.configmap" }}
apiVersion: v1
kind: ConfigMap
metadata:
  name: {{ $.name }}-config
  namespace: {{ $.root.Release.Namespace }}
  labels:
    {{- toYaml $.labels | nindent 4 }}
    app.kubernetes.io/component: fusion
data:
  config.yaml: |
    ams:
      server-expose-host: "127.0.0.1"

      thrift-server:
        table-service:
          bind-port: 1260
        optimizing-service:
          bind-port: 1261

      http-server:
        bind-port: 1630

      optimizer:
        task-execute-timeout: 1h
        max-planning-parallelism: {{ $.values.optimizer.spark.desiredParallelism }}
        bootstrap:
          group-name: spark-container

      {{- if or $.values.shade.identifier $.values.shade.sensitiveKeywords }}
      shade:
        {{- if $.values.shade.identifier }}
        identifier: {{ $.values.shade.identifier }}
        {{- end }}
        {{- if $.values.shade.sensitiveKeywords }}
        sensitive-keywords: {{ $.values.shade.sensitiveKeywords }}
        {{- end }}
      {{- end }}

      database:
        type: postgres
        jdbc-driver-class: org.postgresql.Driver
        url: >-
            {{ $.postgresql.url }}

      terminal:
        local:
          using-session-catalog-for-hive: false
          spark.sql.iceberg.handle-timestamp-without-timezone: false
          spark.sql.codegen.wholeStage: false
{{- end }}
