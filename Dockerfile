# Build stage: compile static binaries with the full toolchain.
FROM golang:1.25-alpine AS build

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/gateway ./cmd/gateway \
 && CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/mockupstream ./cmd/mockupstream

# Runtime stage: distroless — no shell, no package manager, nothing to
# break into. The gateway is a static binary.
FROM gcr.io/distroless/static-debian12:nonroot AS gateway
COPY --from=build /out/gateway /gateway
EXPOSE 8080 8443
ENTRYPOINT ["/gateway"]

FROM gcr.io/distroless/static-debian12:nonroot AS mockupstream
COPY --from=build /out/mockupstream /mockupstream
EXPOSE 9001
ENTRYPOINT ["/mockupstream"]
