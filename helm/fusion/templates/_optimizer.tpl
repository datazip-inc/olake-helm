{{- define "fusion.optimizer" }}
{{/*
  The Spark optimizer. The pod runs spark-submit in client mode, so the pod itself is the Spark
  driver and Kubernetes owns its lifecycle: it is restarted when it dies, and rolled out when the
  Spark configuration changes. The optimizer registers itself into Fusion's external optimizer
  group; Fusion neither starts nor stops it.
*/}}
# Headless service giving the driver a stable address for its executors to connect back to.
apiVersion: v1
kind: Service
metadata:
  name: {{ $.name }}-optimizer
  namespace: {{ $.root.Release.Namespace }}
  labels:
    app.kubernetes.io/name: {{ $.nameLabel }}
    app.kubernetes.io/instance: {{ $.root.Release.Name }}
    app.kubernetes.io/component: fusion-optimizer
spec:
  clusterIP: None
  selector:
    app.kubernetes.io/name: {{ $.nameLabel }}
    app.kubernetes.io/instance: {{ $.root.Release.Name }}
    app.kubernetes.io/component: fusion-optimizer
  ports:
    - name: driver-rpc
      port: 7078
      targetPort: 7078
    - name: block-manager
      port: 7079
      targetPort: 7079
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: {{ $.name }}-optimizer
  namespace: {{ $.root.Release.Namespace }}
  labels:
    app.kubernetes.io/name: {{ $.nameLabel }}
    app.kubernetes.io/instance: {{ $.root.Release.Name }}
    app.kubernetes.io/component: fusion-optimizer
spec:
  replicas: 1
  strategy:
    type: RollingUpdate
  selector:
    matchLabels:
      app.kubernetes.io/name: {{ $.nameLabel }}
      app.kubernetes.io/instance: {{ $.root.Release.Name }}
      app.kubernetes.io/component: fusion-optimizer
  template:
    metadata:
      annotations:
        # Any change to the optimizer's own configuration rolls the driver pod. An ams-only
        # setting change does not, because it lives in a different ConfigMap.
        checksum/config: {{ include "fusion.optimizerConfigmap" . | printf "%s\n" | sha256sum }}
        {{- with $.root.Values.global.podAnnotations }}
        {{- toYaml . | nindent 8 }}
        {{- end }}
      labels:
        app.kubernetes.io/name: {{ $.nameLabel }}
        app.kubernetes.io/instance: {{ $.root.Release.Name }}
        app.kubernetes.io/component: fusion-optimizer
        olake.io/workload: fusion-master
    spec:
      serviceAccountName: {{ $.serviceAccountName }}
      {{- with $.root.Values.global.imagePullSecrets }}
      imagePullSecrets:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      {{- with ($.values.optimizer.nodeSelector | default $.values.nodeSelector) }}
      nodeSelector:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      {{- with ($.values.optimizer.tolerations | default $.values.tolerations) }}
      tolerations:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      {{- with ($.values.optimizer.affinity | default $.values.affinity) }}
      affinity:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      volumes:
        - name: optimizer-config
          configMap:
            name: {{ $.name }}-optimizer-config
        {{- if eq $.storage.mode "nfs" }}
        - name: shared-storage
          persistentVolumeClaim:
            claimName: {{ $.storage.claim }}
        {{- end }}
      containers:
        - name: optimizer
          image: "{{ include "fusion.registryBase" $.root }}/{{ $.values.optimizer.spark.image.repository }}:{{ $.values.optimizer.spark.image.tag }}"
          imagePullPolicy: {{ $.values.optimizer.spark.image.pullPolicy }}
          ports:
            - name: driver-rpc
              containerPort: 7078
            - name: block-manager
              containerPort: 7079
          volumeMounts:
            - name: optimizer-config
              mountPath: /usr/local/amoro/conf/spark-defaults.conf
              subPath: spark-defaults.conf
            - name: optimizer-config
              mountPath: /usr/local/amoro/conf/executor-pod-template.yaml
              subPath: executor-pod-template.yaml
            {{- if eq $.storage.mode "nfs" }}
            - name: shared-storage
              mountPath: /data/fusion-logs
              subPath: fusion-logs
            {{- end }}
          env:
            - name: POD_IP
              valueFrom:
                fieldRef:
                  fieldPath: status.podIP
            - name: POD_NAME
              valueFrom:
                fieldRef:
                  fieldPath: metadata.name
            {{- if eq $.storage.mode "nfs" }}
            - name: LOG_DIR
              value: "/data/fusion-logs"
            {{- end }}
            {{- range $key, $value := $.root.Values.global.env }}
            - name: {{ $key }}
              value: {{ $value | quote }}
            {{- end }}
            {{- range $key, $value := $.values.env }}
            - name: {{ $key }}
              value: {{ $value | quote }}
            {{- end }}
          command:
            - /opt/spark/bin/spark-submit
          args:
            - --properties-file
            - /usr/local/amoro/conf/spark-defaults.conf
            - --deploy-mode
            - client
            - --conf
            - spark.driver.bindAddress=$(POD_IP)
            # The pod owns its executors, so Kubernetes deletes them together with the pod.
            - --conf
            - spark.kubernetes.driver.pod.name=$(POD_NAME)
            - --class
            - org.apache.amoro.optimizer.spark.SparkOptimizer
            - {{ $.values.optimizer.spark.jobUri | quote }}
            - -a
            - thrift://{{ $.name }}-optimizing.{{ $.root.Release.Namespace }}.svc.cluster.local:1261
            - -p
            - {{ $.values.optimizer.spark.desiredParallelism | quote }}
            - -g
            - spark-container
            - -id
            - {{ $.name }}-optimizer
          {{- $defaultResources := dict
            "requests" (dict "memory" "2Gi" "cpu" "500m")
          }}
          {{- $resources := mergeOverwrite $defaultResources ($.values.optimizer.resources | default dict) }}
          resources:
            {{- toYaml $resources | nindent 12 }}
{{- end }}
