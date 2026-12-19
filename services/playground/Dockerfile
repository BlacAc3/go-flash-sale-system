# Playground: browser UI for trying the system by hand (dev only).
# Stage 1: Compile statically linked binary
FROM golang:1.26-alpine AS builder
WORKDIR /app

ENV GOPROXY=https://proxy.golang.org,direct
ENV GO111MODULE=on

RUN apk add --no-cache git ca-certificates

# Copy workspace configuration and shared packages
COPY go.work ./
COPY pkg/ ./pkg/
COPY services/ ./services/

# The web UI (services/playground/web/static) is embedded into the binary
WORKDIR /app/services/playground
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -ldflags="-s -w" -o /bin/playground ./cmd

# Stage 2: Minimal alpine runtime
FROM alpine:3.20
RUN apk --no-cache add ca-certificates tzdata

WORKDIR /app
COPY --from=builder /bin/playground /app/playground

# Non-root security user
RUN addgroup -S appgroup && adduser -S appuser -G appgroup
USER appuser

EXPOSE 4000
ENTRYPOINT ["/app/playground"]
