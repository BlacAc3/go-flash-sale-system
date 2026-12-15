# Architecture

[← Back to README](../README.md)

- [The problem this system solves](#the-problem-this-system-solves)
- [The components](#the-components)
- [The life of one request](#the-life-of-one-request)
- [How double-booking is prevented](#how-double-booking-is-prevented)
- [Why the services can be copied freely](#why-the-services-can-be-copied-freely)
- [The full design (built and planned)](#the-full-design-built-and-planned)

---

## The problem this system solves

At 10:00 a concert goes on sale with 100 tickets, and 50,000 people press "buy" in the same second. A naive backend does this:

```
1. read stock          → 1
2. stock > 0? yes
3. write stock = 0
```

If two requests both do step 1 before either does step 3, both see "1 left" and **both get the last ticket**. That's a race condition, and under flash-sale traffic it happens constantly.

This system has to:
1. **Never oversell**, however many requests arrive at once.
2. **Stay up** when one server crashes.
3. **Protect itself** from clients that send too many requests.
4. **Answer fast** and do slow work (payment, emails) afterwards.

## The components

| Component | What it is | Its job here | Copies |
| :--- | :--- | :--- | :--- |
| **Traefik** | Reverse proxy and load balancer | Front door; picks which copy of a service handles each request | 1 |
| **API Gateway** | Go service (`services/api-gateway`) | Checks the login token (JWT), enforces the rate limit, forwards the request | 3 |
| **Inventory Service** | Go service (`services/inventory-service`) | Reserves tickets in Redis, publishes an event to Kafka | 3 |
| **Redis** | In-memory database | Holds ticket stock, reservations and rate-limit counters | 1 |
| **Kafka** | Event log (message broker) | Records every "ticket reserved" event for other services to process later | 1 |
| **Kafka UI** | Web app | Lets you browse Kafka topics and messages | 1 |

Everything runs in Docker containers on one private network, `flashsale-net`. From your machine you can reach only the ports listed in [Configuration](configuration.md#ports).

```mermaid
flowchart TD
    Client(["Client"]) -->|":8080 → :8000 (public)"| TP["Traefik<br/>public entrypoint"]
    TP -->|P2C| GW1["API Gateway #1"]
    TP -->|P2C| GW2["API Gateway #2"]
    TP -->|P2C| GW3["API Gateway #3"]
    GW1 & GW2 & GW3 -->|rate-limit buckets| Redis[("Redis")]
    GW1 & GW2 & GW3 -->|":80 (internal)"| TW["Traefik<br/>web entrypoint"]
    TW -->|P2C + retry| INV1["Inventory #1"]
    TW -->|P2C + retry| INV2["Inventory #2"]
    TW -->|P2C + retry| INV3["Inventory #3"]
    INV1 & INV2 & INV3 -->|Lua reserve script| Redis
    INV1 & INV2 & INV3 -->|ticket.reserved| Kafka{{"Kafka"}}
    Kafka --> UI["Kafka UI :8082"]
```

There is one Traefik container but two **entrypoints** (ports it listens on):
- **`public`** (`:8000`, published to your machine as `:8080`) leads only to the gateways.
- **`web`** (`:80`, internal only) leads to the inventory service.

So nothing from outside can reach inventory without passing the gateway's login and rate-limit checks.

## The life of one request

```
POST localhost:8080/api/v1/tickets/reserve   (Authorization: Bearer <JWT>)
 │
 ▼  1. Traefik (public)     picks a healthy gateway with Power of Two Choices
 │                          and adds X-Forwarded-For: <your IP>
 ▼  2. API Gateway
 │     a. Rate limit         Redis token bucket for your IP        → 429 if empty
 │     b. JWT check          signature and expiry, reads user_id   → 401 if bad
 │     c. Forward            adds X-User-ID: <user_id>, sends to http://traefik:80
 ▼  3. Traefik (web)        picks a healthy inventory replica (P2C);
 │                          retries on another replica if the connection fails
 ▼  4. Inventory Service
 │     a. Redis Lua script   "already reserved?" → 409   "stock 0?" → 410
 │                           otherwise: stock - 1, save reservation (10-minute expiry)
 │     b. Kafka              publish ticket.reserved event
 ▼  5. 202 Accepted  {"order_id": "...", "status": "PENDING_PAYMENT"}
```

Response headers show who handled the request: `X-Gateway-Instance` (step 2) and `X-Served-By` (step 4).

| Step | Code |
| :--- | :--- |
| Traefik routing | labels in `build/docker-compose.yml` |
| Rate limit | `services/api-gateway/internal/middleware/rate_limiter.go`, `token_bucket.lua` |
| JWT check | `services/api-gateway/internal/middleware/jwt.go` |
| Forwarding | `services/api-gateway/cmd/main.go` |
| Reservation handler | `services/inventory-service/internal/handler/inventory_handler.go` |
| Lua reservation script | `services/inventory-service/internal/repository/redis_inventory.go` |
| Kafka publisher | `services/inventory-service/internal/kafka/producer.go` |
| Event format | `pkg/events/ticket_events.go` |

## How double-booking is prevented

The check and the update happen **inside Redis, in one Lua script**:

```lua
-- KEYS[1] = ticket:<event>:stock        KEYS[2] = ticket:<event>:lock:<user>
if redis.call("EXISTS", KEYS[2]) == 1 then return -1 end     -- this user already has one → 409
local stock = tonumber(redis.call("GET", KEYS[1]) or "0")
if stock <= 0 then return 0 end                               -- sold out → 410
redis.call("DECR", KEYS[1])                                   -- take one ticket
redis.call("SET", KEYS[2], order_id, "EX", ttl_seconds)       -- remember who has it (10 min)
return 1                                                      -- success → 202
```

**Why this is safe:** Redis runs one command or script at a time and never interleaves two scripts. While one request runs this script, every other request waits its turn. "Read stock, then decrease it" can't be split by another buyer, so two buyers can never both take the last ticket.

**The proof:** the 800,000-request test in the [README](../README.md) seeded 600,000 tickets. Exactly 600,000 requests got `202`, the other 200,000 got `410`, and the stock ended at 0, not negative. [Testing](testing.md) has more results.

The per-user lock (`ticket:<event>:lock:<user>`) also makes a reservation **idempotent**: sending the same request twice can't give one user two tickets. That's what makes automatic retries safe (see [Load balancing](load-balancing.md#retries)).

## Why the services can be copied freely

The gateway and inventory services are **stateless**: they keep nothing important in memory. Stock, reservations and rate-limit counters all live in Redis. So:
- any copy can handle any request,
- a copy can crash or be removed without losing data,
- adding copies is one command: `docker compose up -d --scale inventory-service=5`.

That's why the rate limiter had to move to Redis before the gateway could be scaled. See [Rate limiting](rate-limiting.md).

**Still single copies:** Traefik, Redis and Kafka. If one of them stops, the system stops. That's fine for learning on one machine. Production setups run these with replication (Redis Sentinel or Cluster, a Kafka cluster with 3+ brokers, several load balancers).

## The full design (built and planned)

The target system adds a payment service, a notification service, PostgreSQL and monitoring. ✅ is built; the rest is planned in the [Roadmap](roadmap.md).

```mermaid
flowchart TD
    Client(["Users"]) --> Edge["Traefik public ✅"]
    Edge --> Gateway["API Gateway × N ✅<br/>JWT, Redis rate limiter"]
    Gateway --> LB["Traefik internal ✅"]
    LB --> Inventory["Inventory × N ✅<br/>atomic Lua reservation"]
    Gateway --> Redis[("Redis ✅")]
    Inventory --> Redis
    Inventory -->|ticket.reserved ✅| Kafka{{"Kafka ✅"}}
    Kafka -->|ticket.reserved| Payment["Payment Service ⏳<br/>idempotent consumer"]
    Payment --> DB[("PostgreSQL ⏳")]
    Payment -->|payment.completed| Notification["Notification Service ⏳"]
    Payment -->|payment.failed| Inventory
    Prom["Prometheus + Grafana ⏳"] -.-> Gateway & Inventory & Payment
```

The **saga**: when payment fails or the 10-minute hold expires, a `payment.failed` event makes the inventory service put the ticket back (`stock + 1`). Each service undoes its own part; no shared database transaction is needed.
