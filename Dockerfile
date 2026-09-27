# Build stage: compile static binaries with the full toolchain.
# Dependencies are vendored (vendor/), so the build needs no network:
# DNS filters and dead proxies cannot break it.
FROM golang:1.25-alpine AS build

WORKDIR /src
COPY go.mod go.sum ./
COPY vendor ./vendor
ENV GOFLAGS=-mod=vendor GOPROXY=off

COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/gateway ./cmd/gateway \
 && CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/mockupstream ./cmd/mockupstream \
 && CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/ingress-controller ./cmd/ingress-controller

# Runtime stage: from scratch — the binaries are fully static (CGO off),
# so no base image is needed at all: no shell, no libc, no package
# manager. Unprivileged user (nobody).
FROM scratch AS gateway
COPY --from=build /out/gateway /gateway
USER 65534:65534
EXPOSE 8080 8443
ENTRYPOINT ["/gateway"]

FROM scratch AS mockupstream
COPY --from=build /out/mockupstream /mockupstream
USER 65534:65534
EXPOSE 9001
ENTRYPOINT ["/mockupstream"]

FROM scratch AS ingress-controller
COPY --from=build /out/ingress-controller /ingress-controller
USER 65534:65534
EXPOSE 8080
ENTRYPOINT ["/ingress-controller"]
