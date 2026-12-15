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
    Client(["Millions of Concurrent Users"]) -->|HTTP / REST| Edge["Traefik public entrypoint :8000<br/>• P2C across gateway replicas<br/>• Sets X-Forwarded-For"]

    Edge --> Gateway["API Gateway (Go / Chi) × N replicas<br/>• JWT Authentication<br/>• Redis Rate Limiter (Token Bucket, shared)"]

    Gateway -->|Token bucket per client IP| Redis
    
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
[Traefik :8000] ──(P2C: pick a healthy gateway replica)
        │
        ▼
[API Gateway (replica 1..N)] ──(Rate Limit Exceeded? 429)──► Return Error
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
> **Follow-up**: the gateway's original rate limiter was in-memory, so scaling the gateway would have multiplied each client's limit by N. Phase 3.6 moves it to Redis and scales the gateway.

---

### Phase 3.6: Distributed Rate Limiter & Scaled Gateway ✅
**Objective**: Run several gateway replicas while every client still gets exactly one rate-limit budget.

#### The problem
The first limiter (`golang.org/x/time/rate`) kept one token bucket per IP in a Go `map` inside each gateway process. With 3 gateway replicas, a client got 3 buckets: up to 3 × burst requests. The fix is to keep the bucket in one shared place, Redis, and update it atomically.

#### How a token bucket works
Each client has a bucket that holds at most `burst` tokens (default **20**) and refills at `rate` tokens per second (default **10**).
- Every request takes 1 token. No token left → `429 Too Many Requests`.
- A client that has been idle starts with a full bucket, so short bursts are fine; sustained traffic is capped at `rate` per second.
- Tokens are refilled *lazily*: the bucket stores only `tokens` and `ts` (last update time). On each request the refill is computed as `elapsed × rate`, capped at `burst`. No background job is needed.

Example with burst 20, rate 10/s: 60 requests in 0.3 s → 20 from the full bucket + ~3 refilled = **~23 allowed, 37 rejected**, however many gateway replicas share the load.

#### The code, file by file

| File | Responsibility |
| :--- | :--- |
| `services/api-gateway/internal/middleware/token_bucket.lua` | The algorithm. Runs inside Redis, atomically. |
| `services/api-gateway/internal/middleware/rate_limiter.go` | Go side: `RedisRateLimiter.Allow`, the HTTP middleware, and `ClientIP`. |
| `services/api-gateway/cmd/main.go` | Wiring: Redis client, config from env, which routes are limited. |
| `services/api-gateway/internal/middleware/rate_limiter_test.go` | Tests against a real Redis. |

**1. `token_bucket.lua`: the algorithm, atomic in Redis**
```lua
local t   = redis.call("TIME")                          -- Redis's clock, shared by all replicas
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000
local state  = redis.call("HMGET", key, "tokens", "ts")
local tokens = tonumber(state[1]) or burst              -- unknown client: full bucket
local ts     = tonumber(state[2]) or now
tokens = math.min(burst, tokens + math.max(0, now - ts) * rate)   -- lazy refill
if tokens >= 1 then tokens = tokens - 1; allowed = 1               -- take a token
else retry_after = (1 - tokens) / rate end                         -- time until next token
redis.call("HSET", key, "tokens", tokens, "ts", now)
redis.call("EXPIRE", key, math.ceil(burst / rate) + 1)  -- idle buckets disappear
return { tostring(allowed), tostring(tokens), tostring(retry_after) }
```
- **Why Lua?** Redis runs a script to completion before running any other command. Read → refill → take → write is one indivisible step, so two replicas can never both read "1 token left" and both spend it. Doing it as separate `GET`/`SET` calls from Go would be a race condition.
- **Why `redis.call("TIME")`?** Replicas on different machines can have clocks that disagree. Using Redis's clock gives everyone one timeline.
- **Why `tostring`?** Redis converts Lua numbers to integers in replies, which would drop the fractional tokens.
- **Why `EXPIRE`?** After `burst / rate` seconds of silence the bucket would be full again anyway, so Redis can forget it. Memory stays proportional to *active* clients.

**2. `rate_limiter.go`: the Go side**
- The Lua file is compiled into the binary with `//go:embed token_bucket.lua`.
- `NewRedisRateLimiter(client, rate, burst)` wraps it in `redis.NewScript`. `script.Run` uses `EVALSHA` (send only the script's hash) and falls back to `EVAL` (send the full script) the first time, so the script body isn't resent on every request.
- `Allow(ctx, key)` runs the script on key `ratelimit:<key>` and returns a `Decision{Allowed, Remaining, RetryAfter}`.
- `RateLimitMiddleware(limiter, trustProxy)` runs for each request:
  1. `ClientIP` works out who the client is.
  2. It calls `Allow` with a **50 ms timeout**, so a slow Redis can't stall the API.
  3. If Redis fails, it **fails open**: it logs a warning and lets the request through. A limiter outage shouldn't become an API outage. (If Redis is down, inventory is down too, so this doesn't let a flood reach anything that works.)
  4. It sets `X-RateLimit-Limit` and `X-RateLimit-Remaining`. When the request is rejected it returns `429` with `Retry-After` (seconds, rounded up).
- `ClientIP(r, trustProxy)`: behind Traefik, `r.RemoteAddr` is Traefik's IP, which would put *every* client in one bucket. Traefik records the real client in `X-Forwarded-For` (`client, proxy1, proxy2`). Only the **rightmost** entry was written by our own proxy; anything to its left could come from the client. So the gateway takes the rightmost entry, and only when `TRUST_PROXY_HEADERS=true`.

**3. `cmd/main.go`: the wiring**
```go
redisClient := redis.NewClient(&redis.Options{
    Addr:                  getEnv("REDIS_ADDR", "localhost:6379"),
    ContextTimeoutEnabled: true, // without this go-redis ignores the 50 ms context deadline
})
limiter := middleware.NewRedisRateLimiter(redisClient,
    getEnvFloat("RATE_LIMIT_RPS", 10), int(getEnvFloat("RATE_LIMIT_BURST", 20)))

r.Get("/healthz", ...)                    // NOT rate-limited, no Redis dependency
r.Group(func(r chi.Router) {
    r.Use(middleware.RateLimitMiddleware(limiter, trustProxy))   // 1. limit by IP (cheap, rejects floods early)
    r.Use(middleware.JWTAuth(jwtSecret))                         // 2. then verify the token
    r.HandleFunc("/api/v1/tickets/*", ...)                       // 3. then proxy to Traefik → inventory
})
```
`/healthz` sits outside the limiter on purpose. If health checks needed Redis, a Redis slowdown would make Traefik mark *every* gateway unhealthy and remove them all.

| Env var | Default | Meaning |
| :--- | :--- | :--- |
| `REDIS_ADDR` | `localhost:6379` | Redis holding the buckets |
| `RATE_LIMIT_RPS` | `10` | Refill rate (tokens per second) |
| `RATE_LIMIT_BURST` | `20` | Bucket size (max burst) |
| `TRUST_PROXY_HEADERS` | `false` | Use `X-Forwarded-For` for the client IP. Set `true` only behind Traefik. |

#### The gateway tier, scaled
Traefik now has two entrypoints:
- **`public` (:8000)**: published on the host as `${GATEWAY_HOST_PORT:-8080}`. It routes `PathPrefix(/)` to the `gateway` service: 3 replicas, P2C, health-checked.
- **`web` (:80)**: internal only. It routes `/api/v1/tickets` to the `inventory` service.

A router only listens on the entrypoints it names, so the public entrypoint can't reach inventory without going through a gateway. Each gateway response carries `X-Gateway-Instance`, and each inventory response carries `X-Served-By`.

#### Verified behaviour

| Test | Result |
| :--- | :--- |
| `TestSharedAcrossReplicas`: 3 limiter instances × 50 concurrent requests, burst 20 | exactly **20** allowed (in-memory limiters: 60) |
| 60 concurrent requests from one IP through 3 gateway replicas | **23** × `202`, 37 × `429` (20 burst + ~3 refilled) |
| 40 requests, each with a different fake `X-Forwarded-For` | **20** allowed: spoofing does not create new buckets |
| Redis paused | `/healthz` answers in ~3 ms (outside the limiter). The limiter gives up after 50 ms and fails open. Before `ContextTimeoutEnabled` it hung for 5 s. Reservations still fail (`502`), because inventory itself needs Redis. |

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

## 5. Build, Run, Use & Test

### 5.1 Prerequisites
- **Docker** with Compose v2 (`docker compose version`)
- **Go 1.26+**, only for running unit tests and building outside Docker
- **Python 3**, only for `scripts/make-token.py` (stdlib, no packages)
- **curl**

### 5.2 What runs where

```
host :8080 (GATEWAY_HOST_PORT) ─► Traefik "public" :8000 ─► api-gateway × 3 ─► Traefik "web" :80 ─► inventory-service × 3
                                                                │                                         │
                                                                └──────────── Redis (rate limits) ◄───────┴──► Kafka (ticket.reserved)
```

| Host URL / port | What |
| :--- | :--- |
| `http://localhost:${GATEWAY_HOST_PORT:-8080}` | Public API (Traefik → gateways). The **only** way in. |
| http://localhost:8090 | Traefik dashboard: routers, services, replica health, strategy |
| http://localhost:8082 | Kafka UI: topics and `ticket.reserved` events |
| `localhost:6379` | Redis (stock, reservations, rate-limit buckets) |
| `localhost:29092` | Kafka, for clients running on the host |

### 5.3 Build and start

All Compose commands run from `build/`:

```bash
cd build
docker compose up -d --build        # build images and start everything
docker compose ps                   # all replicas should be "healthy"
docker compose logs -f api-gateway  # follow logs (all gateway replicas)
docker compose down                 # stop and remove containers (keeps volumes)
```

**Port 8080 already in use?** The public port uses Compose variable interpolation: `"${GATEWAY_HOST_PORT:-8080}:8000"`. Compose reads `GATEWAY_HOST_PORT` from your shell, then from `build/.env`, and otherwise uses `8080`:

```bash
GATEWAY_HOST_PORT=8088 docker compose up -d          # one-off
echo "GATEWAY_HOST_PORT=8088" > .env                 # persistent (machine-specific; don't commit)
```
Every example below uses `$PORT`. Set it to match: `export PORT=8080` (or `8088`).

**Scale replicas at runtime:**
```bash
docker compose up -d --scale inventory-service=5 --scale api-gateway=2
```

**Build Go binaries without Docker** (from the repo root; `go.work` ties the modules together):
```bash
go build ./services/api-gateway/... ./services/inventory-service/...
```

### 5.4 Use the API

```bash
# 1. Load ticket stock for an event into Redis (key: ticket:<event>:stock)
scripts/seed-stock.sh evt-1 100

# 2. Get a JWT. The gateway expects HS256, a "user_id" claim, signed with JWT_SECRET
TOKEN=$(scripts/make-token.py alice)

# 3. Reserve a ticket
curl -i -X POST localhost:$PORT/api/v1/tickets/reserve \
  -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"event_id":"evt-1","ticket_count":1,"amount_cents":5000}'
```

| Response | Meaning |
| :--- | :--- |
| `202 Accepted` + `{"order_id":...,"status":"PENDING_PAYMENT"}` | Reserved; `ticket.reserved` event published to Kafka |
| `409 Conflict` | This user already has an active reservation (10-min lock) |
| `410 Gone` | Sold out (or the event was never seeded) |
| `401 Unauthorized` | Missing, invalid or expired JWT |
| `429 Too Many Requests` | Rate limit hit; see `Retry-After` |
| `502 Bad Gateway` | No healthy inventory replica answered |

Useful response headers: `X-Gateway-Instance` (gateway replica), `X-Served-By` (inventory replica), `X-RateLimit-Limit`, `X-RateLimit-Remaining`, `Retry-After`.

Inspect state:
```bash
docker exec flashsale-redis redis-cli GET ticket:evt-1:stock          # stock left
docker exec flashsale-redis redis-cli --scan --pattern 'ratelimit:*'  # active rate-limit buckets
curl -s localhost:8090/api/http/services/inventory@docker             # replicas, health, strategy
curl -s localhost:8090/api/http/services/gateway@docker
```

### 5.5 Unit tests

Run them from the module you are testing. Redis-backed tests need Redis on `localhost:6379` (`docker compose up -d redis`) and **skip** themselves if it isn't running.

```bash
cd services/api-gateway     && go test -race -count=1 ./...   # rate limiter: burst, refill, shared-across-replicas, ClientIP
cd services/inventory-service && go test -race -count=1 ./... # zero double-booking under concurrency
go test -race -count=1 -v -run TestSharedAcrossReplicas ./internal/middleware/   # one test, verbose
```
- `-race` turns on Go's data-race detector (important for concurrent code).
- `-count=1` turns off the test result cache, so tests really run again.

### 5.6 System tests (stack running)

```bash
# Rate limit: 60 concurrent requests from one IP; expect ~20-25 × 202, the rest 429,
# spread across several X-Gateway-Instance values
scripts/ratelimit-test.sh 60 $PORT

# Load balancing: per-replica share and latency (runs tools/lbtest inside the
# Docker network against Traefik directly, bypassing the gateway's rate limit)
scripts/seed-stock.sh evt-1 1000000
scripts/lb-test.sh -n 600 -c 30

# Slow replica: P2C vs round-robin
docker compose -f build/docker-compose.yml --profile lb-demo up -d                              # P2C (default)
INVENTORY_LB_STRATEGY=wrr docker compose -f build/docker-compose.yml --profile lb-demo up -d    # round-robin
scripts/lb-test.sh -n 600 -c 30
docker compose -f build/docker-compose.yml --profile lb-demo rm -sf inventory-slow             # remove it again

# Self-healing + retries: crash a replica while under load
(sleep 4; scripts/crash-replica.sh) & scripts/lb-test.sh -n 100000 -c 20
docker inspect -f '{{.Name}} restarts={{.RestartCount}}' $(docker compose -f build/docker-compose.yml ps -q inventory-service)

# Rate-limiter outage: pause Redis; /healthz stays fast, API requests fail open (logged)
docker pause flashsale-redis; curl -s -w '%{http_code} %{time_total}s\n' -o /dev/null localhost:$PORT/healthz; docker unpause flashsale-redis
```

### 5.7 Troubleshooting

| Symptom | Cause / fix |
| :--- | :--- |
| `Bind for 0.0.0.0:8080 failed: port is already allocated` | Another app uses 8080. Use `GATEWAY_HOST_PORT=8088`. |
| `410 Gone` on every request | No stock loaded. Run `scripts/seed-stock.sh`. |
| Everything is `429` | You used up the burst. Wait 2 s or raise `RATE_LIMIT_BURST`. |
| `502` from Traefik | No healthy replica: `docker compose ps`, then check the dashboard. |
| `no space left on device` during build | Free disk space; `docker system df` shows Docker's usage. |
| `connect: cannot assign requested address` in a Go client | Connections aren't reused: drain response bodies and raise `MaxIdleConnsPerHost`. |

---

## 6. Next Steps: Quick-Start Checklist

1. [ ] Create project root: `mkdir flash-sale-system && cd flash-sale-system`
2. [ ] Set up the multi-container development environment with `docker-compose.yml`.
3. [ ] Implement the atomic Redis Lua reservation script and unit test it against concurrent race conditions.
4. [ ] Build the API Gateway with JWT & Token Bucket rate limiting.
5. [ ] Wire Kafka event streams between Inventory, Payment, and Notification services.
6. [ ] Execute the k6 load test script to validate the architecture under pressure.
