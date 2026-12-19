# Flash Sale Ticket System (Go microservices)

A learning project: a ticket-booking backend built to survive a **flash sale**, where thousands of people try to buy a small number of tickets at the same moment, without ever **selling the same ticket twice**.

It is built step by step in Go, with Redis, Kafka, Traefik and Docker Compose. Each step is documented so you can follow how and why it works.

## Run the playground

The quickest way to understand this project is to play with it. The playground is a web page where you buy tickets, send a crowd of buyers, and knock a server over, while a live map shows what each part of the system does and how fast it answers. No coding needed.

You need [Docker](https://docs.docker.com/get-docker/) installed and running. Then, from this folder:

```bash
scripts/playground.sh
```

When it says **Ready**, open **http://localhost:4000** (it tries to open your browser for you). The first run takes a few minutes while Docker builds everything. Later runs take seconds.

| To | Run |
| :--- | :--- |
| Start, or restart after a change | `scripts/playground.sh` |
| Stop everything | `scripts/playground.sh stop` |

If another program already uses one of the ports this project needs, the script picks the next free port and tells you which. On Windows, run it from WSL or Git Bash.

See [what you can do in the playground](#try-it-in-your-browser). If you'd rather read, the [book](#the-book) explains everything from the big picture down to the code.

## Contents

- [Run the playground](#run-the-playground)
- [Try it in your browser](#try-it-in-your-browser)
- [What it does, in one picture](#what-it-does-in-one-picture)
- [Words you'll see](#words-youll-see)
- [Use it from the command line](#use-it-from-the-command-line)
- [The book](#the-book)
- [Documentation](#documentation)
- [Project layout](#project-layout)
- [Status](#status)

## Try it in your browser

Start it with `scripts/playground.sh` (see [Run the playground](#run-the-playground)), then open **http://localhost:4000**.

![The playground: a live map of the system on the right, missions on the left, and the speed strip under the map. 300 buyers have just competed for 100 tickets, and the board stopped at zero.](docs/images/playground.png)

The playground is a web page connected to the real running system. Every button sends real requests, and the map shows each one travelling through the system: blue dots on the way in, a yellow ticket back when someone buys, a pink cross where a request was turned away. Underneath the map:

- **A speed strip** shows how fast the system is answering, live: answers in the last second, the typical answer time, the time 95 in 100 answers beat, and a one-minute chart of answers per second.
- **A short explanation** tells you what just happened and why, with the numbers from your run, including its pace in requests a second and how long answers took. Mission 6 also compares how long sales took with how long refusals took.

Six missions walk you through it, one idea each:

| Mission | What you do | What it shows |
| :--- | :--- | :--- |
| 1. Buy one ticket | Buy a ticket, then try without signing in | The gateway checks who you are before anything else |
| 2. Try to buy a second ticket | Buy again with the same name | One ticket per person, enforced in Redis |
| 3. Open the sale to a crowd | Send 300 buyers for 100 tickets | Exactly 100 sold, never more, shared across three servers, in a few milliseconds each |
| 4. Click much too fast | Send 40 requests at once | The rate limit stops floods at the gateway |
| 5. Knock out a ticket counter | Crash one server mid-sale | The others keep selling, and Docker brings it back |
| 6. Overload the system | Send 3,000 buyers at once | The system says "busy" quickly instead of slowing down for everyone, and you can see the answer times stay low |

The **Refill** box at the top puts tickets back on sale and clears everyone's holds, so you can repeat any mission.

> **Ports.** The playground uses 4000 and the system's front door (the API) uses 8080. When one is taken, `scripts/playground.sh` moves to the next free port, prints it, and saves it in `build/.env` so `docker compose` commands in `build/` use the same ports. To choose ports yourself, set them before starting, for example `GATEWAY_HOST_PORT=8088 PLAYGROUND_HOST_PORT=4001 scripts/playground.sh`.
>
> The playground is for your own computer only. It holds the login secret so it can sign requests for you, so never deploy it.

When you're done: `scripts/playground.sh stop`.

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

It holds up under real load:

![800,000 requests spread evenly across 3 inventory replicas: exactly 600,000 tickets sold, 200,000 sold out](docs/images/lb-test-800k.png)

*800,000 requests competing for 600,000 tickets. Traefik split the load evenly across 3 replicas (33.4 / 33.3 / 33.3%). **Exactly 600,000** were sold (`202`), and the remaining 200,000 were told "sold out" (`410`). Not one ticket was oversold.*

## Words you'll see

| Word | Meaning here |
| :--- | :--- |
| **Replica** | One running copy of a service. There are three of each, so one can fail without stopping the sale. |
| **Gateway** | The service that checks your login and how fast you're sending requests, then passes you on. |
| **Inventory** (the "counters" in the playground) | The service that actually reserves a ticket. |
| **Traefik** | The load balancer. It spreads requests across the replicas and skips ones that are down. |
| **Redis** | A fast in-memory database. The ticket count and the holds live here. |
| **Kafka** | A log of events. Every sale writes a receipt here so other services (payment, email) can act on it later. |
| **JWT** | The signed login token sent with each request. |
| **Rate limit** | A cap on how many requests one person can send per second. Above it you get `429`. |
| **Answer time (latency)** | How long one request takes, from sending it to getting the answer, in milliseconds (ms). |
| **Requests a second** | How many answers the system gives each second. Also called throughput. |
| **Concurrency limit** | A cap on how many requests are being worked on at once. Above it you get a quick `429` or `503`. |

The status codes you'll meet: `202` reserved, `409` you already hold one, `410` sold out, `429` slow down, `503` busy, `401` not signed in.

## Use it from the command line

The same system, without the playground. You need **Docker** (with Compose v2), **Python 3** and **curl**.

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

> Port 8080 already taken? Start with `scripts/playground.sh`, which picks a free port and prints the API address, or use `GATEWAY_HOST_PORT=8088 docker compose up -d` and `localhost:8088`. See [Getting started](docs/getting-started.md#port-8080-is-already-in-use).

## The book

[**Selling the last ticket**](docs/book/index.html) is a long illustrated guide to the whole system. It starts with the problem in plain words and goes down to the code, one layer per chapter: the front door, the gateway, rate limiting, the Redis script, Kafka, concurrency limits, failure, and measurement. Each chapter ends with the files and functions that do the work, and Appendix D is an index of the code.

- Open `docs/book/index.html` in a browser (it works offline), or
- Read the PDF: [`docs/book/selling-the-last-ticket.pdf`](docs/book/selling-the-last-ticket.pdf)

## Documentation

Shorter, focused guides. Read them in this order if you're new:

| Document | What you'll learn |
| :--- | :--- |
| [**Getting started**](docs/getting-started.md) | Install, run, use the API, open the dashboards, fix common problems |
| [**Architecture**](docs/architecture.md) | Every component, the path of a request, how double-booking is prevented |
| [**Load balancing**](docs/load-balancing.md) | How Traefik spreads traffic, Power of Two Choices, health checks, retries, self-healing |
| [**Rate limiting**](docs/rate-limiting.md) | The token bucket, why it lives in Redis, and the code line by line |
| [**Concurrency limiting**](docs/concurrency-limiting.md) | A 200-request ceiling in Traefik plus a fixed limit per replica, Little's Law, and what the measurements showed |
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
│   ├── inventory-service/         # reserves tickets in Redis, publishes Kafka events
│   └── playground/                # the interactive web page on port 4000 (Go server + HTML/JS)
├── build/monitoring/              # Prometheus config, Grafana data source and dashboard
├── pkg/events/                    # event formats shared between services
├── pkg/metrics/                   # shared Prometheus metrics for every service
├── pkg/limiter/                   # concurrency limiter middleware (fixed limit, 503 when full)
├── tools/lbtest/                  # load-testing tool (Go)
├── scripts/                       # playground.sh (start/stop everything), seed stock, make tokens, tests
├── docs/                          # the documentation linked above
│   └── book/                      # the book: index.html and the PDF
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
| Concurrency limits: Traefik ceiling + per-replica limit | ✅ | [Concurrency limiting](docs/concurrency-limiting.md) |
| Interactive playground and book | ✅ | [Try it](#try-it-in-your-browser), [Book](#the-book) |
| Kubernetes, payment service, notifications, tracing | ⏳ | [Roadmap](docs/roadmap.md) |
