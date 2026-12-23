# syntax=docker/dockerfile:1

# renovate: release=cli/cli
ARG GH_VERSION=2.107.0
ARG CLAUDE_CODE_VERSION=2.1.357
ARG DEBIAN=debian:bookworm-slim@sha256:8fc23199a66929a35c183c2592c022cd5a99f07fd512fc0e1b9cee4b7329fe2c

FROM --platform=$BUILDPLATFORM golang:1.27.4-bookworm@sha256:ce59b41415e2524ae99926fe1f37ce48ba8c194dcbd2a56a65436cdcefa2bd34 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
RUN set -eu; \
    CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="-s -w" -o /out/wrapper ./cmd/wrapper; \
    go run ./cmd/wrapper -print-managed-settings > /out/managed-settings.json

# Every download is checked against the checksum its own release publishes.
FROM ${DEBIAN} AS fetch
ARG GH_VERSION
ARG CLAUDE_CODE_VERSION
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl jq
WORKDIR /tmp/fetch
RUN set -eu; \
    gh="gh_${GH_VERSION}_linux_amd64"; \
    url="https://github.com/cli/cli/releases/download/v${GH_VERSION}"; \
    curl -fsSLO "$url/$gh.tar.gz"; \
    curl -fsSL -o checksums.txt "$url/gh_${GH_VERSION}_checksums.txt"; \
    grep " $gh.tar.gz\$" checksums.txt | sha256sum -c -; \
    tar -xzf "$gh.tar.gz"; \
    install -D -m 0755 "$gh/bin/gh" /out/gh; \
    url="https://downloads.claude.ai/claude-code-releases/${CLAUDE_CODE_VERSION}"; \
    curl -fsSL -o manifest.json "$url/manifest.json"; \
    sum="$(jq -er '.platforms["linux-x64"].checksum' manifest.json)"; \
    curl -fsSL -o claude "$url/linux-x64/claude"; \
    echo "$sum  claude" | sha256sum -c -; \
    install -m 0755 claude /out/claude

FROM ${DEBIAN}
RUN set -eu; \
    apt-get update; \
    apt-get install -y --no-install-recommends ca-certificates curl git jq ripgrep tini; \
    rm -rf /var/lib/apt/lists/*; \
    groupadd -g 65532 agent; \
    useradd -u 65532 -g 65532 -m -d /home/agent -s /bin/bash agent; \
    install -d -o 65532 -g 65532 /workspace /home/agent/.claude
COPY --from=fetch /out/gh /out/claude /usr/local/bin/
COPY --from=build /out/wrapper /usr/local/bin/wrapper
# The directory is made by COPY with 0755, the file is root's and read-only to the agent.
COPY --from=build --chmod=0644 /out/managed-settings.json /etc/claude-code/managed-settings.json
RUN chmod 0755 /etc/claude-code

ENV HOME=/home/agent \
    CLAUDE_CONFIG_DIR=/home/agent/.claude \
    DISABLE_AUTOUPDATER=1 \
    CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC=1 \
    GH_PROMPT_DISABLED=1 \
    GH_NO_UPDATE_NOTIFIER=1
USER 65532:65532
WORKDIR /workspace
EXPOSE 8080
ENTRYPOINT ["/usr/bin/tini", "--", "/usr/local/bin/wrapper"]
