# The worker binary is prebuilt by `make dist`. This file only copies it in.

FROM alpine:3.25 AS base

# Prepare the runtime files on the host arch, so no QEMU is needed. The base image can lag
# behind Alpine's package fixes, so upgrade its files for the target arch.
# --no-scripts: install scripts would run target binaries.
FROM --platform=$BUILDPLATFORM alpine:3.25 AS rootfs
COPY --from=base / /rootfs
RUN apk upgrade --no-cache --no-scripts --root /rootfs \
 && mkdir -p /rootfs/mnt/config /rootfs/tmp/olake-config \
 && chmod 777 /rootfs/mnt/config /rootfs/tmp/olake-config \
 && chmod 1777 /rootfs/tmp

# The files are a full Alpine system: the Helm chart's worker probes run /bin/sh and wget, and
# the CA bundle is at /etc/ssl/certs/ca-certificates.crt.
FROM scratch

COPY --from=rootfs /rootfs/ /
ENV PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin

ARG TARGETOS
ARG TARGETARCH
# chmod: the binaries come through a workflow artifact, which drops the exec bit.
COPY --chmod=0755 dist/${TARGETOS}/${TARGETARCH}/olake-worker /app/olake-worker

WORKDIR /app

# Health server port (/health, /ready, /metrics)
EXPOSE 8090

# Runs as root: in Docker mode the worker needs the mounted docker.sock.
CMD ["./olake-worker"]
