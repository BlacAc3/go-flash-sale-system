# Concurrency limiting

[← Back to README](../README.md)

How the inventory service caps the number of requests it works on at the same time, why it rejects extra requests instead of queueing them, and what the measurements actually showed (including where the limiter *didn't* help).

- [The problem: a measured throughput peak](#the-problem-a-measured-throughput-peak)
- [Little's Law](#littles-law)
- [Reject, don't queue](#reject-dont-queue)
- [Two layers](#two-layers)
- [AIMD, step by step](#aimd-step-by-step)
- [The code](#the-code)
- [Why /healthz is not limited](#why-healthz-is-not-limited)
- [Modes and settings](#modes-and-settings)
- [Results](#results)
- [What the results teach](#what-the-results-teach)
- [Experiments to try](#experiments-to-try)

---

## The problem: a measured throughput peak

A rate limit (see [Rate limiting](rate-limiting.md)) counts requests **per second** from one client. A concurrency limit counts requests **in progress right now**, from everyone together. They protect against different things: the rate limit stops one client from hogging the system; the concurrency limit stops the system as a whole from taking on more work than it can finish quickly.

The starting point was a load sweep: 60,000 reservations per run, sent straight to Traefik with `scripts/lb-test.sh`, varying only the number of concurrent workers (`-c`). Before any limiter existed:

| workers | 1 | 5 | 10 | 25 | 50 | 100 | 200 | 400 | 800 |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| req/s | 959 | 4,818 | 5,937 | 7,234 | 8,387 | 8,582 | **9,562** | 7,925 | 7,535 |
| p95 | 2 ms | 2 ms | 3 ms | 6 ms | 11 ms | 21 ms | 37 ms | 88 ms | 169 ms |

It has three zones:

1. **Under-used (1–50).** Adding workers adds throughput almost for free. The system is waiting on round trips, not on work.
2. **Saturated (50–200).** Throughput still creeps up, but latency rises much faster. Every extra request mostly waits.
3. **Overloaded (400+).** Throughput *drops* and latency doubles with each doubling of workers. Requests only add waiting.

So the plan was: never let more than 200 requests be in flight, and turn the rest away.

## Little's Law

One equation explains the table:

```
in flight = throughput × latency          (L = λ × W)
```

At c=200: 9,562 req/s × ~21 ms average ≈ 200. Once throughput stops growing, the only way to have more requests in flight is for each to take longer. Past the peak, **extra concurrency turns directly into latency**. Capping concurrency at the peak caps latency at the peak's latency too.

## Reject, don't queue

When the limit is reached there are two choices: make the request wait for a slot, or reject it at once.

A queue looks friendlier, but it's just the overloaded zone with extra steps: requests at the back wait for everyone in front, and by the time they're served the user may have given up (and their retry is now also in the queue). Rejecting at once:

- keeps latency low for the requests that *are* accepted;
- costs almost nothing (no Redis call, no Kafka message);
- tells the client clearly what happened, so it can back off and retry.

The inventory replicas answer **`503 Service Unavailable` with `Retry-After: 1`**. Traefik's ceiling answers **`429 Too Many Requests`**, *without* a `Retry-After` header (Traefik's `inFlightReq` middleware doesn't set one).

> **Retries:** Traefik's `inventory-retry` middleware only retries **connection errors** (a replica that crashed or isn't answering). It does **not** retry a `503` or `429` response. A shed request goes straight back to the client, which should wait `Retry-After` seconds and try again.

## Two layers

```
client → gateway → Traefik [inFlightReq: ≤ 200 total → 429] → replica [adaptive limit 10..67 → 503] → handler
```

**Layer 1: hard ceiling in Traefik.** At most 200 requests in flight to the whole inventory service, whatever the number of replicas. It's a fixed safety net set from the measured peak. Defined with labels in `build/docker-compose.yml`:

```yaml
- traefik.http.middlewares.inventory-inflight.inflightreq.amount=${INVENTORY_MAX_INFLIGHT:-200}
- traefik.http.middlewares.inventory-inflight.inflightreq.sourcecriterion.requesthost=true
- traefik.http.routers.inventory.middlewares=inventory-inflight,inventory-retry
```

- `inFlightReq` counts per **source**. The default source is the client IP, which would give *each gateway replica* its own 200. `requesthost=true` groups by the `Host` header instead. For that to be one shared counter, every request must carry the same Host, so the gateway's reverse proxy now sends `Host: traefik:80` (the upstream's host) instead of passing on the client's (`localhost:8080`). That's what a proxy should do anyway.
- The ceiling comes **before** the retry middleware, so retries happen inside it and can't push past 200.

**Layer 2: adaptive limit in each replica (Go).** Each replica has its own limit between `MIN=10` and `MAX=67`. 67 ≈ 200 / 3, so three replicas at their maximum still stay under the ceiling. Below that, each replica looks for its own best limit by watching its latency. A replica that gets slow can lower its own limit without waiting for the ceiling.

## AIMD, step by step

AIMD (Additive Increase, Multiplicative Decrease) is how TCP finds out how fast it can send without a map of the network: speed up gently until something goes wrong, then back off hard. Here "something goes wrong" means latency shows requests are queueing.

Every 250 ms (one **window**) the controller looks at the requests that finished in that window:

1. **Average latency** of the window, e.g. 1.8 ms.
2. **Baseline**: the lowest window average seen. It's the replica's latency with no queueing. Every 10 s the baseline is re-measured (reset to the best window of the last 10 s), so it can follow a real change, like a slower Redis, instead of staying stuck at the best number ever seen.
3. **Peak in flight**: the most requests that were in progress at once during the window.

Then:

| Condition | Action | Why |
| :--- | :--- | :--- |
| No requests finished | keep the limit | nothing to learn from |
| average > `TOLERANCE` × baseline (default 2×) | limit × 0.9, but not below `MIN` | requests are queueing, so back off quickly |
| peak ≥ 80% of the limit | limit + 2, but not above `MAX` | the limit is actually being used and latency is fine, so try a bit more |
| otherwise | keep the limit | the limit isn't what's holding things back, and growing it untested would let a burst in |

Additive increase, multiplicative decrease: it climbs slowly and drops fast. Under steady load the limit saws up and down around the point where latency starts to climb.

## The code

Everything is in `pkg/limiter/limiter.go`, its own module in the Go workspace, like `pkg/metrics`.

**The middleware** (the hot path, no locks):

```go
n := l.inflight.Add(1)            // claim a slot first...
if n > l.allowed.Load() {         // ...then check. Check-then-add would let two
    l.inflight.Add(-1)            // requests both see one free slot and both get in.
    l.shed.Add(1)
    w.Header().Set("Retry-After", "1")
    w.WriteHeader(http.StatusServiceUnavailable)
    return
}
storeMax(&l.winPeak, n)           // remember the window's peak in-flight
start := time.Now()
defer func() {                    // after the handler: release the slot and record latency
    l.inflight.Add(-1)
    l.winNanos.Add(int64(time.Since(start)))
    l.winCount.Add(1)
}()
next.ServeHTTP(w, r)
```

All counters are atomics, so thousands of concurrent requests never wait on a mutex. `allowed` is the limit rounded down to an integer. The controller keeps the real (fractional) limit so that `×0.9` and `+2` add up correctly over time.

**The controller** is a goroutine with a 250 ms ticker. On each tick it `Swap`s the window counters back to 0 (read and reset in one step), updates the baseline, and calls:

```go
func nextLimit(limit, avg, baseline, peak float64, cfg Config) float64
```

`nextLimit` is a pure function (no clock, no state), so the AIMD rules are tested with a plain table in `limiter_test.go`, without timers.

**Wiring** in `services/inventory-service/cmd/main.go`:

```go
metrics.Instrument("reserve")(lim.Middleware(withDelay(delay, handler)))
```

- `metrics.Instrument` is outermost, so shed `503`s are counted in `http_requests_total`.
- `withDelay` (the slow-replica demo) is inside the limiter, so that delay counts against the replica's own limit, as real slowness would.

**Metrics** (registered through `pkg/metrics`, so they carry the `replica` label):

| Metric | Type | Meaning |
| :--- | :--- | :--- |
| `concurrency_limit` | gauge | current limit of this replica |
| `concurrency_limit_shed_total` | counter | requests this replica rejected with 503 |
| `http_requests_in_flight` | gauge | (already existed) requests in progress |

They're drawn in the "Concurrency limiter" row of the Grafana dashboard (see [Observability](observability.md)).

## Why /healthz is not limited

`/healthz` is registered on the same server but **outside** the limiter. If health checks went through it, a busy replica would answer its own health check with `503`. Traefik would mark it down and send its traffic to the other replicas. They'd get busier, fail their own checks, and the whole service would go down one replica at a time: a **cascading failure**, caused by the protection itself.

Busy is not unhealthy. Health checks answer "is this process alive and able to work?", and the limiter answers "can it take one more request right now?".

(Traefik's own health checks call each replica's `/healthz` directly, not through the router, so the Traefik ceiling never blocks them either.)

## Modes and settings

| Variable | Default | Meaning |
| :--- | :--- | :--- |
| `CONCURRENCY_LIMIT_MODE` | `adaptive` | `adaptive`: AIMD between MIN and MAX. `fixed`: always MAX. `off`: no limit. |
| `CONCURRENCY_LIMIT_MIN` | `10` | lowest adaptive limit |
| `CONCURRENCY_LIMIT_MAX` | `67` | highest adaptive limit, and the limit in `fixed` mode |
| `CONCURRENCY_LIMIT_INITIAL` | `20` | adaptive starting point |
| `CONCURRENCY_LIMIT_TOLERANCE` | `2.0` | back off when the window average is more than this × baseline |
| `INVENTORY_MAX_INFLIGHT` | `200` | Traefik ceiling for the whole inventory service |

All of them can be set from your shell when starting the stack, e.g.:

```bash
cd build
CONCURRENCY_LIMIT_MODE=fixed docker compose up -d
CONCURRENCY_LIMIT_MODE=off INVENTORY_MAX_INFLIGHT=100000 docker compose up -d   # no limits at all
```

## Results

The same sweep, re-run with each mode (60,000 requests per run, 3M tickets in stock). Now lbtest also reports **goodput**: successful (`2xx`) responses per second, and p95 over successful responses only. Once requests get rejected, plain req/s is misleading: a fast `503` counts as much as a sold ticket.

**off** (`CONCURRENCY_LIMIT_MODE=off INVENTORY_MAX_INFLIGHT=100000`): the baseline, no rejections:

| workers | 1 | 5 | 10 | 25 | 50 | 100 | 200 | 400 | 800 |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| ok/s | 965 | 4,126 | 4,933 | 6,374 | 7,692 | 7,086 | 8,058 | 7,940 | 7,677 |
| p95 ok | 2 ms | 2 ms | 4 ms | 7 ms | 11 ms | 27 ms | 45 ms | 90 ms | 181 ms |

**fixed** (67 per replica, ceiling 200):

| workers | 1 | 5 | 10 | 25 | 50 | 100 | 200 | 400 | 800 |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| ok/s | 927 | 4,255 | 5,693 | 6,690 | 7,121 | 8,054 | 9,259 | 7,741 | 7,724 |
| p95 ok | 2 ms | 2 ms | 3 ms | 7 ms | 13 ms | 23 ms | 37 ms | 83 ms | 140 ms |
| rejected | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 12% (429) | 20% (429) |

**adaptive** (defaults):

| workers | 1 | 5 | 10 | 25 | 50 | 100 | 200 | 400 | 800 |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| ok/s | 978 | 4,751 | 5,754 | 6,686 | 7,584 | 7,460 | 7,610 | 7,641 | 6,296 |
| p95 ok | 1 ms | 2 ms | 3 ms | 7 ms | 12 ms | 21 ms | 40 ms | 75 ms | 148 ms |
| rejected | 0 | 0 | 0 | 0 | 5% | 18% | 17% | 20% | 29% |

Run-to-run noise on this laptop is around ±10%, so differences smaller than that don't mean much.

Also checked during c=800 runs:
- `/healthz` on every replica kept answering `200`, and `traefik_service_server_up` stayed at 1 for all replicas.
- Total in-flight across replicas peaked at 135 (as sampled by Prometheus), under the 200 ceiling.

## What the results teach

**1. The limiters work, but on this setup they didn't fix the latency.** At c=800, accepted requests still waited 140–150 ms (p95), close to the no-limit run. The replicas weren't where the waiting happened. During a c=800 run:

- replica-side p95 (measured by the replicas' own histogram) was only **~8.5 ms**;
- each inventory replica used ~32% of a CPU, while Traefik used 170%, Redis 160% and Kafka 130%;
- the host CPU was **3–15% idle** with ~55 runnable threads queued.

So the queue was in the operating system's run queue, in front of the replicas: the load generator, Traefik, Redis, Kafka and the replicas all share one 12-core laptop. A limiter inside a replica can only shorten queues it can see. The "overloaded zone" in the first table is mostly the whole machine being saturated, not the replicas getting too many requests.

**2. Rejections aren't free when clients retry instantly.** lbtest workers send their next request as soon as they get a `503` or `429`, with no wait. 800 workers hammering fast rejections still keep Traefik and the network stack busy, which is exactly the shared CPU the real requests need. Real clients that honour `Retry-After` would back off and take that pressure away. In a test, it would mean adding a backoff to lbtest.

**3. With a sub-millisecond baseline, adaptive mode is twitchy.** A replica's no-load latency is under 1 ms, so `TOLERANCE=2` triggers a back-off as soon as average latency passes ~2 ms. That happens at only ~50 total workers. The limit swung between 10 and ~37 and averaged ~18 per replica, so the adaptive run shed 17–20% of traffic at loads the fixed run served completely, and lost up to ~18% goodput (c=200: 7,610 vs 9,259 ok/s). `TOLERANCE=4` shed less at c≤100 (1% at c=100) but changed nothing at c=400/800, for the reason in point 1. Production adaptive limiters (e.g. Netflix's `concurrency-limits` gradient algorithm) deal with this by smoothing latency over longer windows and adding a minimum absolute threshold, so a 1 ms → 2 ms change doesn't count as queueing.

**4. AIMD detects queueing, not slowness.** With the `lb-demo` slow replica (a 200 ms `sleep` per request), that replica's limit did **not** drop: it climbed from 20 to 67. A sleep adds fixed latency without contention, so the slow replica's baseline becomes ~200 ms and its latency never reaches 2× that. It looks healthy, just slow. Keeping traffic away from a slow replica is the load balancer's job (P2C sends it ~1–2% of requests); the limiter's job is to protect a replica that's being *overloaded*. (While its limit was still ramping up from 20, the slow replica did shed most of what it received: 3,398 of 4,573 requests in a c=400 run.)

**When the limiter does pay off:** when the replicas themselves are the bottleneck. Examples: a CPU-heavy handler, replicas on their own machines, a dependency that slows down under load and makes requests queue inside the replica. Then the queue is inside the replica, the latency signal is real, and shedding there keeps it short. The Traefik ceiling stays useful regardless: it's a hard cap on how much work can reach the service at once, however many replicas or gateways there are.

## Experiments to try

```bash
scripts/seed-stock.sh evt-1 3000000

# Compare modes at high concurrency
cd build && CONCURRENCY_LIMIT_MODE=off INVENTORY_MAX_INFLIGHT=100000 docker compose up -d && cd ..
scripts/lb-test.sh -n 60000 -c 800
cd build && CONCURRENCY_LIMIT_MODE=fixed docker compose up -d && cd ..
scripts/lb-test.sh -n 60000 -c 800
cd build && docker compose up -d && cd ..          # adaptive, the default
scripts/lb-test.sh -n 60000 -c 800
```

Watch the "Concurrency limiter" row in Grafana while they run: the dashed limit lines saw-tooth in adaptive mode, and the shed/429 panels show where requests were rejected.

More to try:
- `CONCURRENCY_LIMIT_TOLERANCE=4` (or `1.5`): how much does shedding change at c=50–200?
- `INVENTORY_MAX_INFLIGHT=50`: the ceiling becomes the bottleneck. Watch the 429 panel.
- `docker compose --profile lb-demo up -d`, then a c=400 run: the slow replica's limit climbs instead of dropping (see point 4 above).
- Check that health checks survive load: during a c=800 run, `docker exec build-inventory-service-1 wget -qO- localhost:8081/healthz`.
