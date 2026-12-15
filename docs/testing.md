# Testing

[← Back to README](../README.md)

- [Two kinds of tests](#two-kinds-of-tests)
- [Unit tests](#unit-tests)
- [System tests](#system-tests)
  - [Load balancing and overselling](#load-balancing-and-overselling)
  - [Rate limiting](#rate-limiting)
  - [A slow replica: P2C vs round-robin](#a-slow-replica-p2c-vs-round-robin)
  - [A crash under load](#a-crash-under-load)
  - [Redis outage](#redis-outage)
- [Results so far](#results-so-far)

---

## Two kinds of tests

| | Unit tests | System tests |
| :--- | :--- | :--- |
| What they test | One piece of Go code | The whole running system |
| Needs | Go, and Redis for some tests | The full stack running (`docker compose up -d`) |
| Run with | `go test` | scripts in `scripts/` |
| Speed | Seconds | Seconds to minutes |

## Unit tests

Each service is its own Go module, so run tests **from inside the service folder**:

```bash
cd services/api-gateway        && go test -race -count=1 ./...
cd services/inventory-service  && go test -race -count=1 ./...
```

- **`-race`** turns on Go's race detector, which catches two goroutines touching the same memory unsafely. Always use it for concurrent code.
- **`-count=1`** stops Go from reusing cached results, so the tests really run.
- Add **`-v`** to see each test by name. Add **`-run TestName`** to run one test.

The Redis tests talk to a **real Redis on `localhost:6379`**. Start it with `cd build && docker compose up -d redis`. If Redis isn't running, these tests **skip** rather than fail.

| Test | File | What it proves |
| :--- | :--- | :--- |
| Concurrent reservations | `services/inventory-service/internal/repository/redis_inventory_test.go` | Many goroutines buying at once never oversell |
| `TestBurstThenDeny` | `services/api-gateway/internal/middleware/rate_limiter_test.go` | A bucket allows exactly `burst` requests, then denies |
| `TestRefillOverTime` | same | Tokens come back at the configured rate |
| `TestSharedAcrossReplicas` | same | 3 limiter instances × 50 goroutines still allow exactly 20 in total |
| `TestClientIP` | same | The rightmost `X-Forwarded-For` entry is used; spoofed entries are ignored |
| `TestNextLimit` | `pkg/limiter/limiter_test.go` | The AIMD rules: back off on queueing, grow when the limit is used, clamp to MIN/MAX, hold on an empty window |
| `TestMiddlewareShedsOverLimit` | same | With limit 2 and 2 requests in progress, a 3rd gets `503` + `Retry-After` |
| `TestOffModeNeverSheds`, `TestAdaptiveBacksOffUnderQueueing` | same | `off` lets everything through; a latency jump lowers the adaptive limit |

## System tests

Start the stack first (see [Getting started](getting-started.md)) and set `PORT`:
```bash
export PORT=8080      # or whatever GATEWAY_HOST_PORT you used
```

### Load balancing and overselling

`scripts/lb-test.sh` runs the Go load tester in `tools/lbtest` **inside the Docker network**. It talks straight to Traefik's internal entrypoint, which skips the gateway and its rate limit, so it can push hundreds of thousands of requests. Each request uses a different user, so each success takes one ticket.

```bash
scripts/seed-stock.sh evt-1 600000
scripts/lb-test.sh -n 800000 -c 30
```

| Flag | Default | Meaning |
| :--- | :--- | :--- |
| `-n` | 600 | Total requests |
| `-c` | 30 | Requests in flight at the same time |
| `-event` | `evt-1` | Event to buy tickets for |
| `-url` | `http://traefik:80/api/v1/tickets/reserve` | Target |

![lb-test output: 800,000 requests, 8,148 req/s, even split across 3 replicas, 600,000 × 202 and 200,000 × 410](images/lb-test-800k.png)

**How to read this:**
- **REQUESTS / SHARE**: how many requests each replica handled. An even split means the replicas are equally healthy.
- **AVG / P95 LATENCY**: average time per request, and the time 95% of requests stayed under.
- **status codes**: `202` = ticket sold, `410` = sold out. **`202` must equal the stock you seeded**: more would mean overselling. Here 600,000 seeded → exactly 600,000 sold.
- **goodput / OK / P95 OK** (added with the concurrency limits): successful responses per second and their latency. Once requests get rejected (`503` from a replica's limiter, `429` from Traefik's ceiling), plain req/s also counts those fast rejections, so goodput is the honest number. Traefik's `429`s have no `X-Served-By`, so they're listed under `(traefik)`.

Check the stock afterwards. It must be exactly 0, never negative:
```bash
docker exec flashsale-redis redis-cli GET ticket:evt-1:stock
```

> If you see **only `410`s**, the stock ran out in an earlier run. Seed again. A sold-out run still measures load balancing, but it only exercises the cheapest path (no write, no Kafka event): 9,708 req/s sold out vs 8,148 req/s when actually selling.

Each sale leaves a Redis key for 10 minutes and a Kafka message, so very large runs use real memory and disk.

### Concurrency sweep

Same tool, increasing the number of concurrent workers to find where throughput peaks and latency takes off:

```bash
scripts/seed-stock.sh evt-1 3000000
for c in 1 5 10 25 50 100 200 400 800; do scripts/lb-test.sh -n 60000 -c $c | grep -E 'concurrent|goodput|status'; done
```

Run it with the limits off, fixed and adaptive to compare. See [Concurrency limiting](concurrency-limiting.md#results) for the commands and the measured tables.

### Rate limiting

```bash
scripts/ratelimit-test.sh 60 $PORT
```
Sends 60 requests at once from your machine through the public port. Expect **~20–25 × `202`** and the rest **`429`**, spread across several gateway replicas. See [Rate limiting](rate-limiting.md#try-it) for how to read it.

### A slow replica: P2C vs round-robin

The `lb-demo` profile adds a 4th inventory replica that waits 200 ms before every answer.

```bash
cd build
docker compose --profile lb-demo up -d                                # P2C (the default)
cd .. && scripts/lb-test.sh -n 600 -c 30 && cd build

INVENTORY_LB_STRATEGY=wrr docker compose --profile lb-demo up -d      # round-robin
cd .. && scripts/lb-test.sh -n 600 -c 30 && cd build

docker compose --profile lb-demo rm -sf inventory-slow                # remove the slow replica
docker compose up -d                                                  # back to P2C
```
Expect: round-robin gives the slow replica ~25%, P2C only ~1–2%.

### A crash under load

```bash
(sleep 4; scripts/crash-replica.sh) & scripts/lb-test.sh -n 100000 -c 20
docker inspect -f '{{.Name}} restarts={{.RestartCount}}' \
  $(docker compose -f build/docker-compose.yml ps -q inventory-service)
```
Four seconds into the load test, one replica crashes. Expect a handful of `502`s at most (the retry middleware covers the rest), and `restarts=1` on the crashed replica.

### Redis outage

```bash
docker pause flashsale-redis
curl -s -o /dev/null -w 'healthz %{http_code} %{time_total}s\n' localhost:$PORT/healthz
docker unpause flashsale-redis
```
Expect `healthz 200` in a few milliseconds: health checks don't depend on Redis. **Always run `docker unpause`**, or everything stays stuck.

## Results so far

| Test | Result |
| :--- | :--- |
| 800k requests, 600k tickets, 3 replicas | exactly **600,000** sold, 33.4 / 33.3 / 33.3%, 8,148 req/s, p95 7 ms |
| 1M requests, sold out | 9,708 req/s, p95 6 ms |
| Slow replica, round-robin vs P2C | 25% vs **1.5%** of traffic to the slow replica |
| Crash under load, without / with retries | 282 vs **7** failed requests out of 100k |
| Rate limit, 60 requests through 3 gateways | ~23 allowed (burst 20 + refill) |
| Spoofed `X-Forwarded-For` × 40 | 20 allowed: spoofing doesn't help |
| Redis paused | `/healthz` 200 in ~3 ms |
| Concurrency sweep, no limits | peak ~8–9.5k ok/s at 200 workers; p95 181 ms at 800 |
| Same, Traefik ceiling 200 + fixed 67/replica | no rejections up to 200 workers; at 800, 20% rejected (`429`), p95 140 ms |
| `/healthz` during an 800-worker run | 15/15 `200`, all replicas stayed up in Traefik |

All numbers come from one laptop running everything in Docker, so the absolute speeds depend on your machine. The **shares, counts and "never oversold"** results should match on any machine.
