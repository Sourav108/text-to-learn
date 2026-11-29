# syntax=docker/dockerfile:1
# Build context: the repo root (the worker needs contracts/ at runtime).
#   docker build -f worker/Dockerfile .
# Multi-arch (amd64 + arm64): Go cross-compiles for the target platform.
FROM --platform=$BUILDPLATFORM golang:1.27.4 AS build
ARG TARGETOS TARGETARCH
WORKDIR /src
COPY worker/go.mod worker/go.sum ./
RUN go mod download
COPY worker/ ./
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -trimpath -ldflags="-s -w" -o /out/worker ./cmd/worker

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/worker /worker
# Schemas the worker validates against; it fails fast at startup if any is missing or invalid.
COPY contracts/llm /contracts/llm
COPY contracts/events /contracts/events
COPY contracts/http /contracts/http
ENV CONTRACTS_DIR=/contracts
EXPOSE 8081
ENTRYPOINT ["/worker"]
