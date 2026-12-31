---
name: minio-key-moved
kind: by-design
affects: ">=0.0.42"
fixed_in: ""
description: Load when helm fails with "s3LogFileStorage.minio moved to the top-level key minio".
---

The settings of the built-in MinIO moved from `s3LogFileStorage.minio` to a top-level `minio` key, with the same names.
The chart stops instead of ignoring the old key, because ignoring it could turn MinIO back on or change its login.
Nothing changes in the cluster when this error appears.

How to confirm: `helm get values <release> -n <namespace>` still shows `s3LogFileStorage.minio`.

Fix: move the block to `minio`, with the same values. With `--reset-then-reuse-values` or `--reuse-values`, also pass `--set s3LogFileStorage.minio=null`.
See "Migrating to v0.0.42" in `helm/olake/README.md`.
