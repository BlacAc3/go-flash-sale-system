# Stage 1: Compile statically linked binary
FROM golang:1.26-alpine AS builder
WORKDIR /app

# Configure Go to bypass proxy or fallback directly to source repositories
ENV GOPROXY=https://proxy.golang.org,direct
ENV GO111MODULE=on

RUN apk add --no-cache git ca-certificates

# Copy workspace configuration and shared packages
COPY go.work ./
COPY pkg/ ./pkg/
COPY services/ ./services/

WORKDIR /app/services/api-gateway
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -ldflags="-s -w" -o /bin/api-gateway ./cmd/main.go

# Stage 2: Minimal runtime
FROM alpine:3.20
RUN apk --no-cache add ca-certificates tzdata

WORKDIR /app
COPY --from=builder /bin/api-gateway /app/api-gateway

RUN addgroup -S appgroup && adduser -S appuser -G appgroup
USER appuser

EXPOSE 8080
ENTRYPOINT ["/app/api-gateway"]
