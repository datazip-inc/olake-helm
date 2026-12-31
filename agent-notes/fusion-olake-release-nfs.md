---
name: fusion-olake-release-nfs
kind: by-design
affects: ">=0.0.43"
fixed_in: ""
description: Load when installing the separate fusion chart with olakeRelease fails, with "OLake keeps its logs on NFS" or "no olake release with this name shares its settings".
---

`olakeRelease` in the `fusion` chart takes PostgreSQL, log storage and login from the `olake` release, which shares their names in the ConfigMap `olake-fusion-source`.
NFS, still the default log mode of the `olake` chart, is not supported: it is deprecated and will be removed.

How to confirm: `kubectl get configmap olake-fusion-source -n <namespace> -o yaml`. It is missing when `fusion.external.enabled` is not `true` or the chart is older than 0.0.43, and shows `storageMode: nfs` with NFS.

Fix: upgrade the `olake` release with `fusion.external.enabled: true` and `global.logFileStorageMode: s3`, or keep the Fusion inside the `olake` chart, which supports NFS.
