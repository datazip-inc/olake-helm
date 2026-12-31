{{- define "fusion.rbac" }}

apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: {{ $.name }}-spark-role
  labels:
    {{- toYaml $.labels | nindent 4 }}
    app.kubernetes.io/component: fusion
  namespace: {{ $.root.Release.Namespace }}
rules:
# Pod management - required for driver/executor pods
- apiGroups: [""]
  resources: ["pods"]
  verbs: ["get", "watch", "list", "create", "delete", "deletecollection", "patch"]
- apiGroups: [""]
  resources: ["pods/exec"]
  verbs: ["create"]
- apiGroups: [""]
  resources: ["pods/log"]
  verbs: ["get", "list"]
- apiGroups: [""]
  resources: ["pods/status"]
  verbs: ["get", "list", "watch"]
# Services - required for driver service discovery
- apiGroups: [""]
  resources: ["services"]
  verbs: ["get", "list", "watch", "create", "update", "delete", "patch"]
# ConfigMaps - required for Spark configuration
- apiGroups: [""]
  resources: ["configmaps"]
  verbs: ["get", "list", "watch", "create", "update", "delete", "patch","deletecollection"]
# PVCs - required if using dynamic volume provisioning
- apiGroups: [""]
  resources: ["persistentvolumeclaims"]
  verbs: ["get", "list", "watch", "create", "delete"]
# Secrets - required for pulling images from private registries
- apiGroups: [""]
  resources: ["secrets"]
  verbs: ["get", "list", "watch"]
# Events - helpful for debugging
- apiGroups: [""]
  resources: ["events"]
  verbs: ["get", "list", "watch"]
  
---

apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: {{ $.name }}-spark-role-binding
  labels:
    {{- toYaml $.labels | nindent 4 }}
    app.kubernetes.io/component: fusion
  namespace: {{ $.root.Release.Namespace }}
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: Role
  name: {{ $.name }}-spark-role
subjects:
  - kind: ServiceAccount
    name: {{ $.serviceAccountName }}
    namespace: {{ $.root.Release.Namespace }}
{{- end }}
