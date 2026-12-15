# Distributed "Flash Sale" Ticket Booking System
## End-to-End Implementation Roadmap & Engineering Guide (Go)

---

## 1. Executive Summary & Language Recommendation

### Why Go is the Premier Choice for This Architecture
When evaluating **Go**, **Node.js**, and **Python** for a distributed flash-sale booking system, **Go** is the definitive choice for the following core reasons:

| Capability | Go | Node.js | Python (FastAPI/AsyncIO) |
| :--- | :--- | :--- | :--- |
| **Concurrency Model** | **Goroutines (M:N scheduler)**: Millions of lightweight concurrent threads with ~2KB initial stack size. | **Single-threaded Event Loop**: CPU-bound work (like crypto/JWT validation or hashing) easily blocks the loop. | **AsyncIO / GIL**: Overhead of GIL and Python runtime limits raw multi-threaded throughput. |
| **P99 Latency & Memory** | **Sub-millisecond P99**, predictable GC pauses, 15–30 MB memory per service instance. | Good I/O latency, but higher memory footprint (70–150 MB per instance) and V8 GC spikes. | Higher latency variance; typical memory footprint 100–200 MB per worker process. |
| **Containerization** | **Multi-stage Scratch/Distroless**: Static binary compiles to **< 20 MB** container image. | Requires Node runtime and `node_modules` (~120–250 MB). | Requires Python runtime and system dependencies (~150–300 MB). |
| **Production Tooling** | Native `slog`, `net/http`, top-tier Redis client (`go-redis`), robust Kafka drivers (`segmentio/kafka-go` or `confluent-kafka-go`). | `ioredis`, `kafkajs` (widely used, but single-threaded processing per pod). | `redis-py`, `aiokafka` (functional, but lower maximum throughput). |

> **Verdict**: For a flash-sale system where high concurrency, sub-millisecond distributed locking, and strict zero-double-booking guarantees are critical, **Go provides the optimal balance of raw performance, low resource consumption, and concurrent reliability.**

---

## 2. High-Level Architecture & Event Flow

### System Architecture Diagram

```mermaid
flowchart TD
    Client(["Millions of Concurrent Users"]) -->|HTTP / REST| Gateway["API Gateway (Go / Chi or Fiber)<br/>• JWT Authentication<br/>• Redis Rate Limiter (Token Bucket)"]
    
    Gateway -->|HTTP| LB["Traefik (Internal Load Balancer)<br/>• Docker service discovery<br/>• P2C strategy + health checks"]

    LB -->|HTTP, per-request balancing| Inventory["Inventory Service (Go) × N replicas<br/>• Redis Distributed Lock (Lua/Redlock)<br/>• Atomic Stock Decrement"]
    
    Inventory -->|Cache / Lock| Redis[("Redis Cluster / Standalone<br/>• Key: ticket:event_1:stock<br/>• Lock: lock:ticket_123")]
    Inventory -->|Produces Event| Kafka{"Apache Kafka<br/>Message Broker"}
    
    subgraph Kafka_Topics ["Kafka Topics"]
        T1["Topic: ticket.reserved"]
        T2["Topic: payment.completed / failed"]
        T3["Topic: ticket.dlq (Dead Letter Queue)"]
    end
    
    Kafka --> T1
    Kafka --> T2
    Kafka --> T3
    
    T1 -->|Consumes| Payment["Payment Service (Go)<br/>• Idempotent Consumer<br/>• Mock Payment Gateway<br/>• 10-Minute Expiration Timer"]
    
    T2 -->|Consumes: payment.failed| Inventory
    T2 -->|Consumes: payment.completed| Notification["Notification Service (Go)<br/>• Async Email/SMS Dispatcher<br/>• Worker Pool"]
    
    Payment -->|Persists Order| DB[("PostgreSQL<br/>Orders & Payments")]
    Notification -->|Sends Email| MockEmail["Mock SMTP / Twilio API"]
    
    subgraph Observability ["Observability & Infrastructure"]
        Prometheus["Prometheus Metrics"]
        Grafana["Grafana Dashboards"]
        Prometheus -. Scrapes .-> Gateway
        Prometheus -. Scrapes .-> Inventory
        Prometheus -. Scrapes .-> Payment
    end
```

### The Flash-Sale Saga Lifecycle

```
[1. User Request]
        │
        ▼
[API Gateway] ──(Rate Limit Exceeded? 429)──► Return Error
        │ (Passed)
        ▼
[Traefik] ──(P2C: pick 2 healthy replicas, send to the less busy one)
        │
        ▼
[Inventory Service (replica 1..N)]
        │
   [Redis Lua Script] ──(Stock == 0?)──► Return "Sold Out" (HTTP 410)
        │ (Stock > 0)
        ├─► Atomically Decrement Stock
        ├─► Set Lock: `reserve:{order_id}` with TTL (e.g., 600s)
        └─► Emit Kafka Event: `ticket.reserved`
        │
        ▼
[User Receives: HTTP 202 Accepted (Order Pending Reservation)]
        │
        ▼
[Payment Service] (Listens to `ticket.reserved`)
        ├─► Success: Emits `payment.completed` ──► Notification Service sends confirmation email
        └─► Failure/Timeout: Emits `payment.failed` ──► Inventory Service rolls back Redis stock (+1)
```

---

## 3. Recommended Repository Layout (Go Monorepo)

```
flash-sale-system/
├── .github/
│   └── workflows/
│       ├── ci.yml                 # Lint, test, sonar scan, docker build
│       └── cd.yml                 # Push to registry / deploy
├── build/
│   ├── docker-compose.yml         # Full local stack (Kafka, Redis, Postgres, Services)
│   └── docker-compose.infra.yml   # Infrastructure-only stack
├── deployments/
│   ├── k8s/                       # Kubernetes manifests (deployments, services, HPA)
│   │   ├── api-gateway.yaml
│   │   ├── inventory-service.yaml
│   │   ├── payment-service.yaml
│   │   ├── notification-service.yaml
│   │   └── ingress.yaml
│   └── terraform/                 # AWS Free Tier provisioning
│       ├── main.tf
│       ├── vpc.tf
│       ├── ec2.tf
│       └── outputs.tf
├── monitoring/
│   ├── prometheus/prometheus.yml
│   └── grafana/dashboards/
├── proto/                         # Protocol Buffer definitions (if using gRPC)
│   └── inventory/v1/inventory.proto
├── services/
│   ├── api-gateway/
│   │   ├── cmd/main.go
│   │   ├── internal/handler/
│   │   ├── internal/middleware/   # Rate limiting & JWT
│   │   ├── Dockerfile
│   │   └── go.mod
│   ├── inventory-service/
│   │   ├── cmd/main.go
│   │   ├── internal/redis/        # Lua atomic scripts & locking
│   │   ├── internal/kafka/        # Event publisher
│   │   ├── internal/service/
│   │   ├── Dockerfile
│   │   └── go.mod
│   ├── payment-service/
│   │   ├── cmd/main.go
│   │   ├── internal/consumer/     # Kafka consumer group
│   │   ├── internal/repository/   # PostgreSQL repository
│   │   ├── Dockerfile
│   │   └── go.mod
│   └── notification-service/
│       ├── cmd/main.go
│       ├── internal/consumer/
│       ├── internal/worker/       # Worker pool for outbound notifications
│       ├── Dockerfile
│       └── go.mod
├── pkg/                           # Shared Go packages
│   ├── events/                    # Event definitions (CloudEvents standard)
│   ├── logger/                    # Structured logging (slog)
│   └── metric/                    # Prometheus metrics helpers
├── scripts/
│   └── load_test.js               # k6 or Vegeta load testing script
├── go.work                        # Go multi-module workspace
└── README.md
```

---

## 4. Step-by-Step Implementation Roadmap

### Phase 1: Local Infrastructure Setup (Day 1)
**Objective**: Stand up the core backing services using Docker Compose with zero local host contamination.

1. **Initialize Go Workspace**:
   ```bash
   mkdir -p flash-sale-system && cd flash-sale-system
   go work init
   ```
2. **Draft Infrastructure `docker-compose.yml`**:
   - **Kafka & KRaft mode** (avoid Zookeeper overhead using `apache/kafka:latest` or `confluentinc/cp-kafka:7.5.0`).
   - **Redis 7.x** with persistence (AOF enabled).
   - **PostgreSQL 16** with pre-seeded order tables.
   - **Kafka UI** (`provectuslabs/kafka-ui`) for inspecting topics and consumer lag.
   - **Prometheus & Grafana** for service monitoring.

*Deliverable*: Running `docker compose up -d` boots all backing services with healthy status checks.

---

### Phase 2: API Gateway Service (Day 2–3)
**Objective**: Build a high-throughput gateway that guards downstream services against DDoS and validates requests.

1. **Framework Selection**: Use Go standard library with `go-chi/chi/v5` or `gofiber/fiber/v2` for raw speed.
2. **Key Capabilities**:
   - **JWT Validation Middleware**: Cryptographically verify RS256/HS256 tokens in-memory without contacting a centralized auth service for every request.
   - **Token Bucket Rate Limiting**:
     - Local in-memory rate limiting using `golang.org/x/time/rate` for sub-microsecond filtering.
     - Distributed rate limiter backed by Redis (`redis-cell` or Redis Lua script) to enforce per-user limits across multiple gateway replicas (e.g., maximum 5 requests/sec per IP or user ID).
   - **Reverse Proxy / Routing**: Proxy `/api/v1/tickets/reserve` to the Inventory Microservice.
   - **Prometheus Metric Exporter**: Expose `/metrics` with `http_requests_total` and `http_request_duration_seconds` histograms.

---

### Phase 3: Inventory Microservice & Redis Concurrency (Day 4–5)
**Objective**: Ensure 100% data integrity with **Zero Double-Bookings** under 50,000+ RPS.

1. **The Anti-Double-Booking Strategy**:
   - Traditional relational DB updates (`SELECT ... FOR UPDATE`) lock rows and saturate database connection pools.
   - **Solution**: Execute an atomic Lua script in Redis. Redis is single-threaded per command, guaranteeing atomic check-and-decrement.

2. **Atomic Lua Script Pattern**:
   ```lua
   -- KEYS[1]: stock key (e.g., "event:101:stock")
   -- KEYS[2]: user order lock (e.g., "event:101:user:usr_999")
   -- ARGV[1]: user_id
   -- ARGV[2]: order_id
   -- ARGV[3]: lock_ttl_seconds

   if redis.call("EXISTS", KEYS[2]) == 1 then
       return -1 -- User already has an active reservation
   end

   local stock = tonumber(redis.call("GET", KEYS[1]) or "0")
   if stock <= 0 then
       return 0 -- Sold out
   end

   -- Decrement stock and store reservation lock
   redis.call("DECR", KEYS[1])
   redis.call("SET", KEYS[2], ARGV[2], "EX", ARGV[3])
   return 1 -- Success
   ```

3. **Event Publishing**:
   - On successful reservation, produce a `TicketReservedEvent` to Kafka topic `ticket.reserved`.
   - Use `segmentio/kafka-go` with async delivery (`Writer` with batching and lz4 compression) to avoid blocking the HTTP handler.

---

### Phase 3.5: Horizontal Scaling & Load Balancing with Traefik ✅
**Objective**: Run several identical Inventory replicas and spread traffic across them, without the gateway knowing how many exist.

```
Before:  client → api-gateway → inventory-service (1 container)
After:   client → api-gateway → Traefik → inventory-service #1 | #2 | #3
```

1. **Traefik as an internal load balancer** (`traefik:v3.6` in `build/docker-compose.yml`):
   - `--providers.docker=true` + read-only `/var/run/docker.sock` mount: Traefik discovers containers from the Docker API (service discovery).
   - `--providers.docker.exposedbydefault=false`: only containers labelled `traefik.enable=true` are routed.
   - `--entrypoints.web.address=:80`: listens on port 80 *inside* `flashsale-net` only (not published to the host).
   - Dashboard at http://localhost:8090 (dev only, no auth).
2. **Inventory made scalable**:
   - Removed `container_name` (names must be unique, so it blocked replicas) and the `8081:8081` host port (replicas would clash, and it let clients bypass the gateway's JWT check by spoofing `X-User-ID`).
   - `deploy.replicas: 3`; change at runtime with `--scale inventory-service=N`.
   - Routing is declared as labels on the container (`traefik.<protocol>.<routers|services|middlewares>.<name>.<option>=<value>`):
     ```yaml
     traefik.http.routers.inventory.rule=PathPrefix(`/api/v1/tickets`)
     traefik.http.routers.inventory.entrypoints=web
     traefik.http.services.inventory.loadbalancer.server.port=8081
     traefik.http.services.inventory.loadbalancer.strategy=${INVENTORY_LB_STRATEGY:-p2c}
     traefik.http.services.inventory.loadbalancer.healthcheck.path=/healthz
     traefik.http.services.inventory.loadbalancer.healthcheck.interval=5s
     ```
3. **Load-balancing strategy: Power of Two Choices (P2C)**: for each request Traefik picks two healthy replicas at random and sends to the one with fewer in-flight requests. It steers traffic away from slow or busy replicas, unlike round-robin (`wrr`, Traefik's default), which gives every replica an equal share regardless of load. Unhealthy replicas (failing `/healthz`) are removed from rotation automatically.
4. **Gateway re-pointed with config only**: `INVENTORY_SERVICE_URL=http://traefik:80`. No Go changes; `httputil.NewSingleHostReverseProxy` forwards to Traefik, which balances each request (Docker DNS round-robin alone would stick to one replica because of HTTP keep-alive).
5. **Observability hook**: Inventory sets an `X-Served-By: <container hostname>` response header (`servedBy` middleware in `services/inventory-service/cmd/main.go`) so you can see which replica answered.

6. **Self-healing**: `restart: unless-stopped` makes Docker restart a replica that crashes. Docker treats `docker stop` *and* `docker kill` as deliberate, so to simulate a real crash use `scripts/crash-replica.sh`, which calls `POST /debug/crash` (only registered when `CHAOS_ENABLED=true`, and not routed by Traefik).
7. **Retries**: a Traefik `retry` middleware (3 attempts) sends a failed request to another replica. Retrying `POST /reserve` is safe because it is **idempotent per user**: the Lua script allows one active reservation per user, so a duplicate gets `409`, never a second ticket.
8. **Upstream connection reuse**: the gateway's reverse proxy uses a transport with `MaxIdleConnsPerHost=512`. Go's default of 2 makes a busy proxy open and close a TCP connection per request, which exhausts ephemeral ports (`connect: cannot assign requested address`). Note also: Go only reuses a connection if the response body was read to EOF before `Close()`.

#### Measured results (`scripts/lb-test.sh`, 3 replicas)

| Experiment | Result |
| :--- | :--- |
| 3 healthy replicas, P2C | ~33% each, ~7,000–8,500 req/s, p95 ≈ 5 ms |
| +1 slow replica (200 ms), round-robin (`wrr`) | slow replica still gets **25%** of traffic |
| +1 slow replica (200 ms), P2C | slow replica gets **1.5%** of traffic |
| Crash a replica mid-load, no retries | 99.7% success, 282 × `502` |
| Crash a replica mid-load, with retry middleware | 99.993% success, 7 × `502` (requests already inside the dying process) |
| Load tester without connection reuse | port exhaustion after ~28k requests, 2,059 req/s |
| Load tester with connection reuse | zero errors, 8,454 req/s |

> **Why this is safe**: Inventory is stateless. All stock and reservation state lives in Redis, so any replica can serve any request.
> **Known limitation**: the gateway's rate limiter is in-memory, so the gateway stays at 1 replica. Scaling it would multiply each client's limit by N. Move the limiter to Redis before scaling the gateway.

---

### Phase 4: Kafka Event Pipeline & Topic Design (Day 6)
**Objective**: Define immutable event schemas and topic partitions for high throughput.

1. **Partition Strategy**:
   - Topic: `ticket.reserved` with 6–12 partitions.
   - Partition Key: `EventID` or `OrderID` to guarantee in-order delivery per order.
2. **Event Schema (CloudEvents JSON Format)**:
   ```json
   {
     "specversion": "1.0",
     "type": "com.flashsale.ticket.reserved",
     "source": "/services/inventory",
     "id": "evt_c0183bf2-98b7-4a0b",
     "time": "2026-10-18T11:30:00Z",
     "datacontenttype": "application/json",
     "data": {
       "order_id": "ord_8821948",
       "user_id": "usr_4412",
       "event_id": "evt_rock_fest_2026",
       "ticket_count": 1,
       "amount_cents": 7500,
       "expires_at": 1792323600
     }
   }
   ```
3. **Resilience & Dead Letter Queue (DLQ)**:
   - Configure retry topics (`ticket.reserved.retry`) with exponential backoff.
   - Route unprocessable messages to `ticket.reserved.dlq` after 3 failed attempts.

---

### Phase 5: Payment Microservice (Saga Consumer) (Day 7–8)
**Objective**: Process payments asynchronously and handle compensation transactions.

1. **Kafka Consumer Group**:
   - Consumer group `payment-service-group` listening to `ticket.reserved`.
   - **Idempotency Check**: Check PostgreSQL `orders` table with unique constraint on `order_id` to prevent double-charging on duplicate Kafka messages.
2. **Mock Payment Processor**:
   - Simulate random network latency (50–200ms) and success rate (95%).
3. **Dual Outcomes (The Saga Orchestrator)**:
   - **Success**: Update order status to `PAID` in PostgreSQL, emit `payment.completed`.
   - **Failure / Timeout**: Update status to `FAILED`, emit `payment.failed`.
4. **Compensation in Inventory Service**:
   - Inventory service listens to `payment.failed`, runs Redis `INCR` to restore the ticket stock, and removes the reservation lock.

---

### Phase 6: Notification Microservice (Day 9)
**Objective**: Decouple slow external I/O (email/SMS) using concurrent worker pools.

1. **Architecture**:
   - Consumer group `notification-service-group` listening to `payment.completed`.
2. **Worker Pool Pattern**:
   - In-memory buffered channel `chan NotificationJob` fed by Kafka consumers.
   - 20–50 concurrent Go worker goroutines reading from the channel and calling mock email/SMS providers.
   - Context cancellation with graceful shutdown to finish in-flight emails when receiving `SIGTERM`.

---

### Phase 7: Platform Engineering, Docker & CI/CD (Day 10–12)

#### 1. Ultra-Lean Multi-Stage Dockerfile (For Each Go Service)
```dockerfile
# Stage 1: Build binary
FROM golang:1.23-alpine AS builder
WORKDIR /app
RUN apk add --no-cache git ca-certificates
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -ldflags="-w -s" -o /service ./cmd/main.go

# Stage 2: Minimal Distroless Runtime
FROM gcr.io/distroless/static-debian12:nonroot
WORKDIR /
COPY --from=builder /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=builder /service /service
USER nonroot:nonroot
EXPOSE 8080
ENTRYPOINT ["/service"]
```
*(Produces a secure, vulnerability-free container of ~15–22 MB).*

#### 2. GitHub Actions CI/CD Pipeline (`.github/workflows/ci.yml`)
- **Lint**: Run `golangci-lint` with strict settings (errcheck, revive, gosec).
- **Unit & Race Tests**: Run `go test -race -covermode=atomic -coverprofile=coverage.out ./...`.
- **SonarQube / Codecov**: Target ≥90% code coverage.
- **Security Audit**: Run `govulncheck` and `trivy` container scanning.
- **Docker Build & Push**: Build multi-arch images and push to GitHub Container Registry (`ghcr.io`).

---

### Phase 8: Infrastructure as Code (Terraform) on AWS Free Tier (Day 13)
**Objective**: Automate reproducible deployment targeting AWS Free Tier resources.

- **VPC & Subnets**: Single-region VPC with public subnets and strict security groups.
- **Compute**:
  - `t3.micro` or `t4g.small` EC2 instance with Docker & Docker Compose or lightweight k3s cluster.
- **Managed Cache & DB** (Optional on Free Tier, or run as containers on EC2):
  - RDS PostgreSQL `db.t3.micro` (Free Tier 750 hrs/month).
- **Terraform State**: S3 bucket with DynamoDB state locking.

---

### Phase 9: Kubernetes & Observability (Day 14–15)

1. **Kubernetes Resources**:
   - Deployments with `readinessProbe` and `livenessProbe` (`/healthz`).
   - `HorizontalPodAutoscaler` (HPA) configured to scale based on CPU (>70%) and custom Kafka lag metrics.
   - `ConfigMap` and `Secret` for environment configurations.
2. **Prometheus & Grafana Dashboard**:
   - Metric 1: **Tickets Remaining** gauge (`ticket_inventory_stock`).
   - Metric 2: **Reservation Rate** (`rate(tickets_reserved_total[1m])`).
   - Metric 3: **Kafka Consumer Lag** per partition.
   - Metric 4: **API Gateway P95 and P99 Latency**.

---

### Phase 10: Load & Chaos Testing (The Proof of Zero Double-Booking) (Day 16)
**Objective**: Simulate a real flash sale with 10,000 concurrent requests competing for 100 tickets.

- **Load Tool**: [k6](https://k6.io/) or [Vegeta](https://github.com/tsenart/vegeta).
- **Test Scenario**:
  - Pre-seed Redis stock: `100`.
  - Spin up 5,000 virtual users across 10 seconds.
  - All users hit `POST /api/v1/tickets/reserve` simultaneously with unique JWT tokens.
- **Success Criteria**:
  - Exactly **100 orders** reach status `PAID`.
  - Redis stock reaches exactly **0** (never negative).
  - PostgreSQL record count matches Redis sold count.
  - Zero double-booked ticket IDs.
  - P99 latency remains < 150ms.

---

## 5. Running the Local Stack

All commands run from `build/`.

```bash
cd build
docker compose up -d --build                  # Redis, Kafka, Traefik, 3× inventory, gateway
docker compose ps                             # replicas show as build-inventory-service-1..3
docker compose up -d --scale inventory-service=5   # scale replicas up/down at runtime
docker compose down                           # stop everything
```

**Host port overrides.** The gateway's host port comes from Compose variable interpolation: `"${GATEWAY_HOST_PORT:-8080}:8080"`. Compose takes the value from your shell environment, then from `build/.env`, and otherwise uses the default `8080`. If port 8080 is already in use on your machine:

```bash
GATEWAY_HOST_PORT=8088 docker compose up -d   # one-off
echo "GATEWAY_HOST_PORT=8088" > .env          # persistent (machine-specific, don't commit)
```

| URL | What |
| :--- | :--- |
| `http://localhost:${GATEWAY_HOST_PORT:-8080}` | API Gateway (only public entry point) |
| http://localhost:8090 | Traefik dashboard (routers, services, replica health) |
| http://localhost:8082 | Kafka UI |
| `localhost:6379` / `localhost:29092` | Redis / Kafka from the host |

**Verify load balancing** (needs an HS256 JWT signed with the gateway's `JWT_SECRET` and a `user_id` claim):

```bash
for i in $(seq 1 9); do
  curl -s -o /dev/null -D - -X POST localhost:8080/api/v1/tickets/reserve \
    -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
    -d '{"event_id":"evt-1","ticket_count":1,"amount_cents":5000}' | grep -i x-served-by
done
curl -s localhost:8090/api/http/services/inventory@docker   # strategy + per-replica UP/DOWN
```

Different `X-Served-By` values show requests landing on different replicas.

**Load-balancing experiments** (repo root):

```bash
scripts/seed-stock.sh evt-1 1000000                   # load stock into Redis
scripts/lb-test.sh -n 600 -c 30                       # per-replica share and latency (runs tools/lbtest in the network)

docker compose -f build/docker-compose.yml --profile lb-demo up -d   # add a replica with +200 ms per request
INVENTORY_LB_STRATEGY=wrr docker compose -f build/docker-compose.yml --profile lb-demo up -d   # compare with round-robin

scripts/crash-replica.sh & scripts/lb-test.sh -n 100000 -c 20   # crash a replica mid-load; watch retries + restart
```

---

## 6. Next Steps: Quick-Start Checklist

1. [ ] Create project root: `mkdir flash-sale-system && cd flash-sale-system`
2. [ ] Set up the multi-container development environment with `docker-compose.yml`.
3. [ ] Implement the atomic Redis Lua reservation script and unit test it against concurrent race conditions.
4. [ ] Build the API Gateway with JWT & Token Bucket rate limiting.
5. [ ] Wire Kafka event streams between Inventory, Payment, and Notification services.
6. [ ] Execute the k6 load test script to validate the architecture under pressure.
