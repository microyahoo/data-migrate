# ── Shared build source ───────────────────────────────────────────────────────
FROM golang:1.25-alpine AS source

WORKDIR /app

# Cache module downloads separately from source
COPY go.mod go.sum ./
RUN go mod download

COPY . .

# Separate build stages keep single-component image builds fast.
FROM node:20-alpine AS frontend-builder
WORKDIR /app/web
# .npmrc pins the public npm registry and retry settings for reproducible
# installs.
COPY web/package.json web/package-lock.json web/.npmrc ./
RUN npm ci --no-audit --no-fund
COPY web/ .
RUN npm run build:embed

FROM source AS server-builder
COPY --from=frontend-builder /app/cmd/server/static ./cmd/server/static
RUN CGO_ENABLED=0 GOOS=linux go build \
      -trimpath \
      -ldflags="-s -w" \
      -o /dataflux-server \
      ./cmd/server

FROM source AS migrate-builder
RUN CGO_ENABLED=0 GOOS=linux go build \
      -trimpath \
      -ldflags="-s -w" \
      -o /dataflux-db \
      ./cmd/migrate

FROM source AS agent-builder
ARG VERSION=dev
RUN CGO_ENABLED=0 GOOS=linux go build \
      -trimpath \
      -ldflags="-s -w -X main.buildVersion=${VERSION}" \
      -o /dataflux-agent \
      ./cmd/agent

# Keep container and bare-metal workers on the same verified rclone release.
FROM alpine:3.21 AS rclone

ARG RCLONE_VERSION=1.74.4
ARG RCLONE_SHA256=fe435e0c36228e7c2f116a8701f01127bb1f694005fc11d1f27186c8bca4115d
RUN apk add --no-cache curl unzip && \
    curl -fL --retry 3 -o /tmp/rclone.zip \
      "https://downloads.rclone.org/v${RCLONE_VERSION}/rclone-v${RCLONE_VERSION}-linux-amd64.zip" && \
    echo "${RCLONE_SHA256}  /tmp/rclone.zip" | sha256sum -c - && \
    unzip -q /tmp/rclone.zip -d /tmp && \
    install -m 0755 "/tmp/rclone-v${RCLONE_VERSION}-linux-amd64/rclone" /rclone

# ── Runtime base ──────────────────────────────────────────────────────────────
FROM alpine:3.21 AS runtime-base

ARG VERSION=dev
ENV DATAFLUX_VERSION=${VERSION}
# Pin the container clock zone. Cron expressions carry no time-zone suffix, so
# the server's local zone decides when a schedule fires; Alpine defaults to UTC
# and "0 2 * * *" would otherwise run at 10:00 China time. Override with
# `-e TZ=...` only if every schedule should move with it.
ENV TZ=Asia/Shanghai

# ca-certificates is needed for TLS connections to PostgreSQL / Redis
RUN apk add --no-cache ca-certificates tzdata && \
    addgroup -S dataflux && \
    adduser  -S -G dataflux dataflux

# ── Server image ──────────────────────────────────────────────────────────────
FROM runtime-base AS server

COPY --from=server-builder /dataflux-server /usr/local/bin/dataflux-server

# The embedded static frontend is compiled into the binary; no extra files needed.
# Mount a ConfigMap at /etc/dataflux/dataflux.toml if you want file-based config.
RUN mkdir -p /etc/dataflux && chown dataflux:dataflux /etc/dataflux

USER dataflux

EXPOSE 8080 9090 9091

ENTRYPOINT ["/usr/local/bin/dataflux-server"]

# Default: look for config in /etc/dataflux/dataflux.toml (mounted ConfigMap)
# Secrets are injected via DATAFLUX_PG_DSN / DATAFLUX_REDIS_ADDR env vars.
CMD ["--config=/etc/dataflux/dataflux.toml"]

# ── Migration image ───────────────────────────────────────────────────────────
FROM runtime-base AS migrate

COPY --from=migrate-builder /dataflux-db /usr/local/bin/dataflux-db

USER dataflux

ENTRYPOINT ["/usr/local/bin/dataflux-db"]

# ── Worker Agent image ────────────────────────────────────────────────────────
FROM runtime-base AS agent

COPY --from=agent-builder /dataflux-agent /usr/local/bin/dataflux-agent
COPY --from=rclone /rclone /usr/local/bin/rclone

RUN mkdir -p /etc/dataflux /var/lib/dataflux-agent && \
    chown -R dataflux:dataflux /etc/dataflux /var/lib/dataflux-agent

USER dataflux

EXPOSE 5572 9081

ENTRYPOINT ["/usr/local/bin/dataflux-agent"]

# Preserve `docker build .` behavior for callers that do not select a target.
FROM server AS default
