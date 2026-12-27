FROM golang:1.23-alpine AS builder

WORKDIR /src
COPY go.mod ./
COPY cmd ./cmd
COPY internal ./internal
COPY scripts ./scripts

RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/nexus-gateway ./cmd/gateway

FROM alpine:3.20
WORKDIR /app
COPY --from=builder /out/nexus-gateway /app/nexus-gateway
COPY scripts /app/scripts
EXPOSE 8080
ENTRYPOINT ["/app/nexus-gateway"]
