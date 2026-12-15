# Flash Sale Ticket System (Go microservices)

A learning project: a ticket-booking backend built to survive a **flash sale**, where thousands of people try to buy a small number of tickets at the same moment, without ever **selling the same ticket twice**.

It is built step by step in Go, with Redis, Kafka, Traefik and Docker Compose. Each step is documented so you can follow how and why it works.

![800,000 requests spread evenly across 3 inventory replicas: exactly 600,000 tickets sold, 200,000 sold out](docs/images/lb-test-800k.png)

*800,000 requests competing for 600,000 tickets. Traefik split the load evenly across 3 replicas (33.4 / 33.3 / 33.3%). **Exactly 600,000** were sold (`202`), and the remaining 200,000 were told "sold out" (`410`). Not one ticket was oversold.*

---

## What it does, in one picture

```
            You (curl, a browser, a load test)
                          │
                          ▼
              Traefik  :8080 on your machine        ← front door, spreads traffic
                          │
            ┌─────────────┼─────────────┐
            ▼             ▼             ▼
       API Gateway   API Gateway   API Gateway       ← checks login (JWT) and rate limit
            └─────────────┼─────────────┘
                          ▼
                 Traefik (internal)                  ← spreads traffic again
            ┌─────────────┼─────────────┐
            ▼             ▼             ▼
        Inventory     Inventory     Inventory        ← reserves the ticket
            └──────┬──────┴──────┬──────┘
                   ▼             ▼
                 Redis         Kafka                 ← stock lives here / "ticket reserved" events go here
```

1. A request arrives at **Traefik**, which picks one of the gateway copies.
2. The **API Gateway** checks your login token and makes sure you are not sending too many requests.
3. Traefik picks one of the **Inventory** copies.
4. Inventory runs a small script **inside Redis** that checks the stock and takes one ticket, all in a single step. Two buyers can never get the same last ticket.
5. A "ticket reserved" event goes to **Kafka** so that later services (payment, email) can react to it.

Every service runs as several copies (**replicas**). If one crashes, the others keep serving and Docker restarts it.

## Quick start

You need **Docker** (with Compose v2), **Python 3** and **curl**.

```bash
cd build
docker compose up -d --build              # build and start everything (first run takes a few minutes)
docker compose ps                         # wait until everything says "healthy"
cd ..

scripts/seed-stock.sh evt-1 100           # put 100 tickets on sale
TOKEN=$(scripts/make-token.py alice)      # log in as "alice"
curl -i -X POST localhost:8080/api/v1/tickets/reserve \
  -H "Authorization: Bearer $TOKEN" \
  -d '{"event_id":"evt-1","ticket_count":1,"amount_cents":5000}'
```

You should get **`202 Accepted`** with an `order_id`. Run the same `curl` again and you get **`409 Conflict`**, because alice already holds a ticket.

> Port 8080 already taken? Start with `GATEWAY_HOST_PORT=8088 docker compose up -d` and use `localhost:8088`. See [Getting started](docs/getting-started.md#port-8080-is-already-in-use).

## Documentation

Read them in this order if you're new:

| Document | What you'll learn |
| :--- | :--- |
| [**Getting started**](docs/getting-started.md) | Install, run, use the API, open the dashboards, fix common problems |
| [**Architecture**](docs/architecture.md) | Every component, the path of a request, how double-booking is prevented |
| [**Load balancing**](docs/load-balancing.md) | How Traefik spreads traffic, Power of Two Choices, health checks, retries, self-healing |
| [**Rate limiting**](docs/rate-limiting.md) | The token bucket, why it lives in Redis, and the code line by line |
| [**Concurrency limiting**](docs/concurrency-limiting.md) | A 200-request ceiling in Traefik plus an adaptive (AIMD) limit per replica, Little's Law, and what the measurements showed |
| [**Observability**](docs/observability.md) | Prometheus and Grafana: requests per replica, latency, tickets left, health |
| [**Testing**](docs/testing.md) | Unit tests, load tests, chaos tests, and the measured results |
| [**Configuration**](docs/configuration.md) | Every environment variable, port and script |
| [**Roadmap**](docs/roadmap.md) | What's built, what's next (Kafka consumers, payments, Kubernetes, tracing) |

Background reading:
- [Walkthrough: phases 1–3](docs/walkthrough-phase-1-3.md): how the inventory service and its Redis script were first built
- [Original design](docs/original-design.md): the full plan this project started from, including why Go was chosen

## Project layout

```
flash-sale-system/
├── build/docker-compose.yml       # the whole local system: Traefik, gateways, inventory, Redis, Kafka
├── services/
│   ├── api-gateway/               # login check, rate limit, forwards requests
│   └── inventory-service/         # reserves tickets in Redis, publishes Kafka events
├── build/monitoring/              # Prometheus config, Grafana data source and dashboard
├── pkg/events/                    # event formats shared between services
├── pkg/metrics/                   # shared Prometheus metrics for every service
├── pkg/limiter/                   # concurrency limiter middleware (fixed or adaptive AIMD)
├── tools/lbtest/                  # load-testing tool (Go)
├── scripts/                       # helpers: seed stock, make tokens, run tests, crash a replica
├── docs/                          # the documentation linked above
└── go.work                        # ties the Go modules together
```

## Status

| Step | | |
| :--- | :--- | :--- |
| Inventory service with atomic Redis reservation | ✅ | [Architecture](docs/architecture.md) |
| API gateway: JWT login check, reverse proxy | ✅ | [Architecture](docs/architecture.md) |
| Kafka `ticket.reserved` events | ✅ | [Architecture](docs/architecture.md) |
| Several replicas behind Traefik (load balancing, health checks, retries) | ✅ | [Load balancing](docs/load-balancing.md) |
| Shared rate limit across gateway replicas (Redis) | ✅ | [Rate limiting](docs/rate-limiting.md) |
| Metrics and dashboards (Prometheus + Grafana) | ✅ | [Observability](docs/observability.md) |
| Concurrency limits: Traefik ceiling + adaptive per-replica limit | ✅ | [Concurrency limiting](docs/concurrency-limiting.md) |
| Kubernetes, payment service, notifications, tracing | ⏳ | [Roadmap](docs/roadmap.md) |
