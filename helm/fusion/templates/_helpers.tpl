{{/*
The templates of Fusion are in the files "_<resource>.tpl" of this chart, and nowhere else. Two charts
render them: this one (fusion.yaml) and olake (its templates/fusion.yaml). They take a dict with
everything that differs between the two:

  root                       the chart that renders (.Release, .Values.global)
  values                     the Fusion settings: this chart's values, or the "fusion" block of olake
  name, nameLabel, labels    prefix of the resource names, app.kubernetes.io/name, common labels
  serviceAccountName, serviceAccountCreate, serviceAccountAnnotations
  auth                       secret, keys (username, password), create, username, password
  postgresql                 secret, keys, url, urlFromSecret, image, and database when it is not in the Secret
  storage                    mode (nfs or s3), claim (nfs), secret (s3 keys, empty for an IAM role), and
                             configMap or bucket, region, prefix, endpoint
  checksums                  extra pod annotations that restart Fusion when they change

In olake, a changed name or label replaces the resources of existing installs.
*/}}
{{- define "fusion.resources" -}}
{{- if $.auth.create }}
{{- include "fusion.secret" $ }}
---
{{- end }}
{{- if $.serviceAccountCreate }}
{{- include "fusion.serviceaccount" $ }}
---
{{- end }}
{{- include "fusion.rbac" $ }}
---
{{- include "fusion.configmap" $ }}
---
{{- include "fusion.optimizerConfigmap" $ }}
---
{{- include "fusion.service" $ }}
---
{{- include "fusion.deployment" $ }}
---
{{- include "fusion.optimizer" $ }}
{{- end }}

{{- define "fusion.registryBase" -}}
{{- .Values.global.env.CONTAINER_REGISTRY_BASE | default "docker.io" -}}
{{- end }}

{{/*
"true" when this chart is the dependency of olake, which renders Fusion itself.
*/}}
{{- define "fusion.insideOlake" -}}
{{- contains "olake/charts/fusion/templates/" (printf "%s/" .Template.BasePath) -}}
{{- end }}
