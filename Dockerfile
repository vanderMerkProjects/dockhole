# syntax=docker/dockerfile:1

# Build on the runner's own architecture and cross-compile; Go needs no
# emulation for that.
FROM --platform=$BUILDPLATFORM golang:1.27.5-alpine AS build
RUN apk add --no-cache ca-certificates
WORKDIR /src
COPY . .
ARG TARGETOS TARGETARCH TARGETVARIANT
ARG VERSION=dev
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH GOARM=${TARGETVARIANT#v} \
    go build -trimpath -ldflags="-s -w -X main.version=${VERSION}" -o /out/dockhole . \
 && mkdir -p /out/data

FROM scratch
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /out/dockhole /dockhole
COPY --from=build /out/data /data
VOLUME /data
HEALTHCHECK --interval=30s --timeout=5s --start-period=30s --retries=3 CMD ["/dockhole", "healthcheck"]
ENTRYPOINT ["/dockhole"]
