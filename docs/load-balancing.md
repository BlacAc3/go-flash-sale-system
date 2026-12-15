# Load balancing with Traefik

[← Back to README](../README.md)

How several copies of a service share the traffic, and what happens when one of them is slow or crashes.

- [The idea](#the-idea)
- [What Traefik is and how it finds containers](#what-traefik-is-and-how-it-finds-containers)
- [Reading the labels](#reading-the-labels)
- [Choosing a replica: round-robin vs Power of Two Choices](#choosing-a-replica-round-robin-vs-power-of-two-choices)
- [Health checks](#health-checks)
- [Self-healing](#self-healing)
- [Retries](#retries)
- [Connection reuse (a performance trap)](#connection-reuse-a-performance-trap)
- [Results](#results)

---

## The idea

```
Before:  client → api-gateway → inventory-service           (1 copy: a crash means an outage)
After:   client → Traefik → api-gateway × 3 → Traefik → inventory-service × 3
```

A **load balancer** sits in front of several identical copies (**replicas**) of a service. Callers talk only to the load balancer, and it picks a replica for each request. Callers don't need to know how many replicas exist or which ones are alive.

## What Traefik is and how it finds containers

[Traefik](https://traefik.io/traefik/) is a free, open-source reverse proxy. It's configured in `build/docker-compose.yml`:

```yaml
traefik:
  image: traefik:v3.6
  command:
    - --providers.docker=true                   # find services by asking Docker
    - --providers.docker.exposedbydefault=false # ...but only containers that opt in
    - --entrypoints.web.address=:80             # internal port (gateway → inventory)
    - --entrypoints.public.address=:8000        # public port (you → gateways)
    - --api.dashboard=true                      # dashboard on :8080 inside, :8090 on your machine
  volumes:
    - /var/run/docker.sock:/var/run/docker.sock:ro   # read-only access to Docker
```

Traefik watches Docker. When a container with the label `traefik.enable=true` starts or stops, Traefik adds or removes it within seconds. This is **service discovery**: no list of servers to maintain by hand.

The gateway needed **no code change** to use it, only config: `INVENTORY_SERVICE_URL=http://traefik:80`.

## Reading the labels

Each service tells Traefik how to route to it with labels. The pattern is:

```
traefik . <protocol> . <kind> . <name> . <option> = <value>
           http        routers    inventory  rule
                       services
                       middlewares
```

The inventory service's labels, explained:

```yaml
labels:
  - traefik.enable=true                                                    # opt in
  # ROUTER: which requests go here?
  - traefik.http.routers.inventory.rule=PathPrefix(`/api/v1/tickets`)      #   paths starting with /api/v1/tickets
  - traefik.http.routers.inventory.entrypoints=web                         #   arriving on the internal port only
  - traefik.http.routers.inventory.middlewares=inventory-inflight,inventory-retry  # through the in-flight ceiling, then retry
  # MIDDLEWARE: what happens on the way?
  - traefik.http.middlewares.inventory-retry.retry.attempts=3
  - traefik.http.middlewares.inventory-retry.retry.initialinterval=50ms
  # (inventory-inflight, the 200-request ceiling, is explained in concurrency-limiting.md)
  # SERVICE: how to reach the replicas?
  - traefik.http.services.inventory.loadbalancer.server.port=8081          #   the port the Go app listens on
  - traefik.http.services.inventory.loadbalancer.strategy=${INVENTORY_LB_STRATEGY:-p2c}
  - traefik.http.services.inventory.loadbalancer.healthcheck.path=/healthz
  - traefik.http.services.inventory.loadbalancer.healthcheck.interval=5s
```

- A **router** matches requests (by path, host, header…) and on which entrypoint they arrive.
- A **service** is the group of replicas plus how to balance across them.
- A **middleware** changes or guards the request in between (retry, auth, rate limit…).

All 3 inventory containers carry the same labels, so Traefik puts them in **one** service named `inventory`. The gateway uses the same pattern with router `gateway` on entrypoint `public`.

To allow several copies, the inventory service also lost its `container_name` (names must be unique) and its host port (3 containers can't all bind port 8081 on your machine). It now has `deploy.replicas: 3`.

## Choosing a replica: round-robin vs Power of Two Choices

**Round-robin (`wrr`, Traefik's default)** sends requests in turn: 1, 2, 3, 1, 2, 3… Each replica gets an equal share **whether or not it's coping**. A replica that has slowed down keeps getting its full share, and those users wait.

**Power of Two Choices (`p2c`, what this project uses)**: for each request,
1. pick **two** replicas at random,
2. send the request to the one with **fewer requests in progress**.

A slow replica finishes requests slowly, so it builds up more requests in progress and loses most comparisons. Traffic drifts away from it automatically. Looking at only two random replicas (instead of all of them) is cheap, and it avoids every load balancer piling onto the single "least busy" replica at once.

When all replicas are equally fast, P2C splits traffic evenly, like the 33.4 / 33.3 / 33.3% in the README screenshot.

You can switch strategy to compare them:
```bash
INVENTORY_LB_STRATEGY=wrr docker compose up -d     # round-robin
docker compose up -d                               # back to p2c
```

## Health checks

There are two kinds, and they do different jobs:

| | Who checks | What happens when it fails |
| :--- | :--- | :--- |
| **Traefik health check** (`healthcheck.path=/healthz`, every 5 s) | Traefik | Replica is **removed from rotation** until it passes again |
| **Docker health check** (`healthcheck:` in compose) | Docker | Container is marked `unhealthy` in `docker compose ps` |

Both call `GET /healthz`, which answers `200 ok`.

## Self-healing

`restart: unless-stopped` tells Docker to restart a container whose process exits unexpectedly.

Docker treats `docker stop` **and** `docker kill` as deliberate, so it won't restart a container you killed by hand. To simulate a real crash, the inventory service has a chaos endpoint, `POST /debug/crash`, which makes the process exit with an error. It only exists when `CHAOS_ENABLED=true`, and Traefik never routes to it.

```bash
scripts/crash-replica.sh             # crash the first inventory replica
docker compose -f build/docker-compose.yml ps inventory-service   # watch it restart
```

## Retries

When a replica crashes, requests that were already on their way to it fail. The `inventory-retry` middleware tries those again (up to 3 attempts), and P2C will usually pick a different replica.

It only retries **connection errors** (no answer at all). A replica that *answers* `503`, e.g. because its concurrency limit is full, is not retried: that response goes back to the client with `Retry-After`. See [Concurrency limiting](concurrency-limiting.md#reject-dont-queue).

**Retrying a purchase is normally dangerous**: could it buy two tickets? Here it's safe because reservations are **idempotent per user**: the Lua script allows one active reservation per user per event, so a duplicate attempt gets `409` and never a second ticket. See [Architecture](architecture.md#how-double-booking-is-prevented).

## Connection reuse (a performance trap)

Opening a TCP connection costs time, and every closed connection keeps a local port busy for about a minute (`TIME_WAIT`). Under load, a client that opens a new connection per request runs out of ports: `connect: cannot assign requested address`.

Two fixes, both in this project:
1. **Keep enough idle connections.** Go's default HTTP client keeps only **2** idle connections per host. The gateway's proxy raises this to 512 (`MaxIdleConnsPerHost` in `services/api-gateway/cmd/main.go`). The load tester raises it to its concurrency.
2. **Read every response body to the end before closing it.** Go only reuses a connection if the previous response was fully read: `io.Copy(io.Discard, resp.Body)` and then `resp.Body.Close()`.

## Results

Measured with `scripts/lb-test.sh` on one laptop, 3 inventory replicas.

| Experiment | Result |
| :--- | :--- |
| 3 healthy replicas, P2C, 800k requests | 33.4 / 33.3 / 33.3%, **8,148 req/s**, p95 7 ms |
| + 1 slow replica (+200 ms), round-robin | slow replica still gets **25%** of traffic |
| + 1 slow replica (+200 ms), P2C | slow replica gets **1.5%** of traffic |
| Crash a replica mid-load, no retries | 99.7% success, 282 × `502` |
| Crash a replica mid-load, with retries | 99.993% success, 7 × `502` |
| Load tester without connection reuse | ran out of ports after ~28k requests, 2,059 req/s |
| Load tester with connection reuse | zero errors, 8,454 req/s |

How to run each of these yourself: [Testing](testing.md#system-tests).
