# syntax=docker/dockerfile:1

# renovate: datasource=github-tags depName=google/gvisor extractVersion=^release-(?<version>.+)$
ARG GVISOR_VERSION=20261223.0

FROM --platform=$BUILDPLATFORM golang:1.27.4-bookworm@sha256:ce59b41415e2524ae99926fe1f37ce48ba8c194dcbd2a56a65436cdcefa2bd34 AS build
ARG TARGETARCH
WORKDIR /src
COPY go.mod go.sum ./
COPY cmd/gvisor-launcher ./cmd/gvisor-launcher
RUN CGO_ENABLED=0 GOOS=linux GOARCH=$TARGETARCH go build -trimpath -ldflags="-s -w" -o /out/launcher ./cmd/gvisor-launcher

# The release is checked against the checksum it publishes itself.
FROM --platform=$BUILDPLATFORM debian:bookworm-slim@sha256:8fc23199a66929a35c183c2592c022cd5a99f07fd512fc0e1b9cee4b7329fe2c AS fetch
ARG TARGETARCH
ARG GVISOR_VERSION
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl zstd
WORKDIR /tmp/fetch
RUN set -eu; \
    case "$TARGETARCH" in \
    amd64) arch=x86_64 ;; \
    arm64) arch=aarch64 ;; \
    *) echo "no gVisor release for $TARGETARCH" >&2; exit 1 ;; \
    esac; \
    url="https://storage.googleapis.com/gvisor/releases/release/${GVISOR_VERSION}/$arch"; \
    curl -fsSLO "$url/gvisor.tar.zstd"; \
    curl -fsSLO "$url/gvisor.tar.zstd.sha512"; \
    sha512sum -c gvisor.tar.zstd.sha512; \
    mkdir /out; \
    tar --zstd --no-same-owner -xf gvisor.tar.zstd -C /out; \
    rm /out/containerd-shim-runsc-v1

FROM scratch
COPY --from=fetch /out/ /
COPY --from=build /out/launcher /launcher
COPY LICENSE /LICENSE
