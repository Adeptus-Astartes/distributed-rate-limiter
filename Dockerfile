# syntax=docker/dockerfile:1

FROM --platform=$BUILDPLATFORM golang:1.27-alpine AS build
ARG TARGETOS
ARG TARGETARCH
ARG VERSION=dev
WORKDIR /src

COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download

COPY . .
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -trimpath -ldflags "-s -w -X main.version=${VERSION}" -o /out/ratelimiter ./cmd/ratelimiter

FROM gcr.io/distroless/static-debian13:nonroot
COPY --from=build /out/ratelimiter /ratelimiter
COPY config/rules.yaml /config/rules.yaml
ENV CONFIG_PATH=/config/rules.yaml \
    HTTP_ADDR=:8080
EXPOSE 8080
USER nonroot:nonroot
HEALTHCHECK --interval=5s --timeout=3s --start-period=5s --retries=5 CMD ["/ratelimiter", "healthcheck"]
ENTRYPOINT ["/ratelimiter"]
