# Build stage: compile static binaries with the full toolchain.
FROM golang:1.25-alpine AS build

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/gateway ./cmd/gateway \
 && CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/mockupstream ./cmd/mockupstream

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
