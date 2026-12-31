{{- define "fusion.optimizerConfigmap" }}
{{/*
  Configuration for the optimizer pod only. It is deliberately a separate ConfigMap from
  ams's config.yaml: the optimizer deployment checksums this file, so an ams-only setting
  change does not restart the optimizer, and an optimizer setting change does not need ams
  to be restarted to take effect.
*/}}
apiVersion: v1
kind: ConfigMap
metadata:
  name: {{ $.name }}-optimizer-config
  namespace: {{ $.root.Release.Namespace }}
  labels:
    app.kubernetes.io/name: {{ $.nameLabel }}
    app.kubernetes.io/instance: {{ $.root.Release.Name }}
    app.kubernetes.io/component: fusion-optimizer
data:
  # Spark configuration for the optimizer pod, which runs spark-submit in client mode and is
  # therefore itself the Spark driver. Fusion does not read this file.
  spark-defaults.conf: |
    spark.master                                     k8s://https://kubernetes.default.svc:443
    spark.kubernetes.namespace                       {{ $.root.Release.Namespace }}
    spark.kubernetes.container.image                 {{ include "fusion.registryBase" $.root }}/{{ $.values.optimizer.spark.image.repository }}:{{ $.values.optimizer.spark.image.tag }}
    spark.kubernetes.container.image.pullPolicy      {{ $.values.optimizer.spark.image.pullPolicy }}
    spark.kubernetes.authenticate.executor.serviceAccountName {{ $.serviceAccountName }}
    spark.kubernetes.executor.podTemplateFile        /usr/local/amoro/conf/executor-pod-template.yaml
    # No spark.kubernetes.executor.podNamePrefix: Spark then generates one per driver run, so the
    # executors of a restarted driver never collide with executor pods left by the previous one.
    spark.kubernetes.executor.label.olake.io/workload fusion-executor
    spark.kubernetes.executor.deleteOnTermination    true
    # The driver is the optimizer pod: it publishes the headless service name, which stays the same
    # when Kubernetes replaces the pod. spark.driver.bindAddress is passed on the command line,
    # because only Kubernetes expands the pod IP.
    spark.driver.host                                {{ $.name }}-optimizer.{{ $.root.Release.Namespace }}.svc.cluster.local
    spark.driver.port                                7078
    spark.driver.blockManager.port                   7079
    # Keep the Spark context alive across executor failures.
    # Number of retries by spark = spark.task.maxFailures - 1
    spark.executor.maxNumFailures                    2147483647
    spark.executor.failuresValidityInterval          10ms
    spark.task.maxFailures                           4
    {{- if eq $.storage.mode "nfs" }}
    # Shared storage for logs (NFS mode only; in S3 mode the optimizer sends its logs to ams)
    spark.kubernetes.executor.volumes.persistentVolumeClaim.fusion-logs.mount.path /data/fusion-logs
    spark.kubernetes.executor.volumes.persistentVolumeClaim.fusion-logs.mount.readOnly false
    spark.kubernetes.executor.volumes.persistentVolumeClaim.fusion-logs.mount.subPath fusion-logs
    spark.kubernetes.executor.volumes.persistentVolumeClaim.fusion-logs.options.claimName {{ $.storage.claim }}
    spark.executorEnv.LOG_DIR                        /data/fusion-logs
    {{- end }}
    # Force Log4j2 to use the routing config (belt-and-suspenders with the Dockerfile COPY)
    spark.driver.extraJavaOptions                    -Dlog4j2.configurationFile=file:///opt/spark/conf/log4j2.xml -XX:+ExitOnOutOfMemoryError
    spark.executor.extraJavaOptions                  -Dlog4j2.configurationFile=file:///opt/spark/conf/log4j2.xml
    {{- range $key, $value := $.values.optimizer.spark.extraConfig }}
    {{ $key }} {{ $value }}
    {{- end }}

  executor-pod-template.yaml: |
    apiVersion: v1
    kind: Pod
    metadata:
      {{- with $.root.Values.global.podAnnotations }}
      annotations:
        {{- toYaml . | nindent 8 }}
      {{- end }}
    spec:
      {{- if empty ($.values.optimizer.spark.executor.nodeSelector | default $.values.nodeSelector) }}
      nodeSelector: {}
      {{- else }}
      nodeSelector:
        {{- toYaml ($.values.optimizer.spark.executor.nodeSelector | default $.values.nodeSelector) | nindent 8 }}
      {{- end }}
      {{- if empty ($.values.optimizer.spark.executor.tolerations | default $.values.tolerations) }}
      tolerations: []
      {{- else }}
      tolerations:
        {{- toYaml ($.values.optimizer.spark.executor.tolerations | default $.values.tolerations) | nindent 8 }}
      {{- end }}
      {{- if empty ($.values.optimizer.spark.executor.affinity | default $.values.affinity) }}
      affinity: {}
      {{- else }}
      affinity:
        {{- toYaml ($.values.optimizer.spark.executor.affinity | default $.values.affinity) | nindent 8 }}
      {{- end }}
{{- end }}
