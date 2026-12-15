# Concurrency limiting

[← Back to README](../README.md)

How the inventory service caps the number of requests it works on at the same time, why it rejects extra requests instead of queueing them, and what the measurements actually showed (including where the limits *didn't* help).

- [The problem: a measured throughput peak](#the-problem-a-measured-throughput-peak)
- [Little's Law](#littles-law)
- [Reject, don't queue](#reject-dont-queue)
- [Two layers](#two-layers)
- [The code](#the-code)
- [Why /healthz is not limited](#why-healthz-is-not-limited)
- [Settings](#settings)
- [Results](#results)
- [What the results teach](#what-the-results-teach)
- [Why the limit is fixed](#why-the-limit-is-fixed)
- [Experiments to try](#experiments-to-try)

---

## The problem: a measured throughput peak

A rate limit (see [Rate limiting](rate-limiting.md)) counts requests **per second** from one client. A concurrency limit counts requests **in progress right now**, from everyone together. They protect against different things: the rate limit stops one client from hogging the system; the concurrency limit stops the system as a whole from taking on more work than it can finish quickly.

The starting point was a load sweep: 60,000 reservations per run, sent straight to Traefik with `scripts/lb-test.sh`, varying only the number of concurrent workers (`-c`). Before any limit existed:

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

At c=200: 9,562 req/s × ~21 ms average ≈ 200. Once throughput stops growing, the only way to have more requests in flight is for each to take longer. Past the peak, **extra concurrency turns directly into latency**. Capping concurrency at the peak caps latency at the peak's latency too, *if* the cap sits where the queue forms (see [what the results teach](#what-the-results-teach)).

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
client → gateway → Traefik [inFlightReq: ≤ 200 total → 429] → replica [≤ 67 each → 503] → handler
```

**Layer 1: ceiling in Traefik.** At most 200 requests in flight to the whole inventory service, whatever the number of replicas. Set from the measured peak. Defined with labels in `build/docker-compose.yml`:

```yaml
- traefik.http.middlewares.inventory-inflight.inflightreq.amount=${INVENTORY_MAX_INFLIGHT:-200}
- traefik.http.middlewares.inventory-inflight.inflightreq.sourcecriterion.requesthost=true
- traefik.http.routers.inventory.middlewares=inventory-inflight,inventory-retry
```

- `inFlightReq` counts per **source**. The default source is the client IP, which would give *each gateway replica* its own 200. `requesthost=true` groups by the `Host` header instead. For that to be one shared counter, every request must carry the same Host, so the gateway's reverse proxy now sends `Host: traefik:80` (the upstream's host) instead of passing on the client's (`localhost:8080`). That's what a proxy should do anyway.
- The ceiling comes **before** the retry middleware, so retries happen inside it and can't push past 200.

**Layer 2: a limit in each replica (Go).** Each replica accepts at most `CONCURRENCY_LIMIT=67` reservations at once. 67 ≈ 200 / 3, so three replicas at their limit still stay under the ceiling. Why have both?

- The ceiling protects the **service**: it doesn't care how many replicas there are, or how evenly P2C spreads the load.
- The replica limit protects **each replica**: even if the balancer sends one replica more than its share (or there's no Traefik in front of it at all, e.g. in a test or another deployment), that replica never takes on more than 67.

## The code

Everything is in `pkg/limiter/limiter.go`, its own module in the Go workspace, like `pkg/metrics`. The whole middleware:

```go
func (l *Limiter) Middleware(next http.Handler) http.Handler {
    if !l.Enabled() {                          // CONCURRENCY_LIMIT=0: no wrapper at all
        return next
    }
    return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
        if l.inflight.Add(1) > l.limit {       // claim a slot first, then check
            l.inflight.Add(-1)                 // over the limit: give it back
            l.shed.Add(1)
            w.Header().Set("Retry-After", "1")
            w.WriteHeader(http.StatusServiceUnavailable)
            return
        }
        defer l.inflight.Add(-1)               // release the slot when the handler returns
        next.ServeHTTP(w, r)
    })
}
```

- **Add first, then check.** "Check, then add" would let two requests both see one free slot and both get in. `Add` returns the new value atomically, so exactly one of them sees the over-the-limit number.
- **Atomics, not a mutex.** Thousands of concurrent requests never wait on a lock just to be counted.
- **No queue, no timer, no goroutine.** A request is either in or out, immediately.

**Wiring** in `services/inventory-service/cmd/main.go`:

```go
lim := limiter.New(getEnvInt("CONCURRENCY_LIMIT", 67))
mux.Handle("/api/v1/tickets/reserve",
    metrics.Instrument("reserve")(lim.Middleware(withDelay(delay, handler))))
```

- `metrics.Instrument` is outermost, so shed `503`s are counted in `http_requests_total`.
- `withDelay` (the slow-replica demo) is inside the limiter, so a slow request holds its slot for as long as it takes, as real slowness would.

**Metrics** (registered through `pkg/metrics`, so they carry the `replica` label):

| Metric | Type | Meaning |
| :--- | :--- | :--- |
| `concurrency_limit` | gauge | this replica's limit (0 = disabled) |
| `concurrency_limit_shed_total` | counter | requests this replica rejected with 503 |
| `http_requests_in_flight` | gauge | (already existed) requests in progress |

They're drawn in the "Concurrency limiter" row of the Grafana dashboard (see [Observability](observability.md)).

## Why /healthz is not limited

`/healthz` is registered on the same server but **outside** the limiter. If health checks went through it, a busy replica would answer its own health check with `503`. Traefik would mark it down and send its traffic to the other replicas. They'd get busier, fail their own checks, and the whole service would go down one replica at a time: a **cascading failure**, caused by the protection itself.

Busy is not unhealthy. Health checks answer "is this process alive and able to work?", and the limiter answers "can it take one more request right now?".

(Traefik's own health checks call each replica's `/healthz` directly, not through the router, so the Traefik ceiling never blocks them either.)

## Settings

| Variable | Default | Meaning |
| :--- | :--- | :--- |
| `CONCURRENCY_LIMIT` | `67` | Most reservations one replica handles at once. `0` disables the replica limit. |
| `INVENTORY_MAX_INFLIGHT` | `200` | Traefik ceiling for the whole inventory service |

Both can be set from your shell when starting the stack:

```bash
cd build
CONCURRENCY_LIMIT=0 INVENTORY_MAX_INFLIGHT=100000 docker compose up -d   # no limits at all
docker compose up -d                                                     # back to the defaults
```

## Results

The same sweep, re-run with and without the limits (60,000 requests per run, 3M tickets in stock). lbtest now also reports **goodput**: successful (`2xx`) responses per second, and p95 over successful responses only. Once requests get rejected, plain req/s is misleading: a fast `503` counts as much as a sold ticket.

**No limits** (`CONCURRENCY_LIMIT=0 INVENTORY_MAX_INFLIGHT=100000`):

| workers | 1 | 5 | 10 | 25 | 50 | 100 | 200 | 400 | 800 |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| ok/s | 965 | 4,126 | 4,933 | 6,374 | 7,692 | 7,086 | 8,058 | 7,940 | 7,677 |
| p95 ok | 2 ms | 2 ms | 4 ms | 7 ms | 11 ms | 27 ms | 45 ms | 90 ms | 181 ms |

**With limits** (defaults: 67 per replica, ceiling 200):

| workers | 1 | 5 | 10 | 25 | 50 | 100 | 200 | 400 | 800 |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| ok/s | 927 | 4,255 | 5,693 | 6,690 | 7,121 | 8,054 | 9,259 | 7,741 | 7,724 |
| p95 ok | 2 ms | 2 ms | 3 ms | 7 ms | 13 ms | 23 ms | 37 ms | 83 ms | 140 ms |
| rejected | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 12% (429) | 20% (429) |

Run-to-run noise on this laptop is around ±10%, so differences smaller than that don't mean much.

Up to 200 workers the limits cost nothing: no request was rejected. Beyond that, the Traefik ceiling did the rejecting (a handful of `503`s from the replicas, the rest `429`).

Also checked during 800-worker runs:
- `/healthz` on every replica kept answering `200`, and `traefik_service_server_up` stayed at 1 for all replicas.
- Total in-flight across replicas peaked at 135 (as sampled by Prometheus), under the 200 ceiling.

## What the results teach

**1. The limits work, but on this setup they didn't fix the latency.** At c=800, accepted requests still waited ~140 ms (p95), not far from the no-limit run. The replicas weren't where the waiting happened. During a c=800 run:

- replica-side p95 (measured by the replicas' own histogram) was only **~8.5 ms**;
- each inventory replica used ~32% of a CPU, while Traefik used 170%, Redis 160% and Kafka 130%;
- the host CPU was **3–15% idle** with ~55 runnable threads queued.

So the queue was in the operating system's run queue, in front of the replicas: the load generator, Traefik, Redis, Kafka and the replicas all share one 12-core laptop. A limit can only shorten queues behind it. The "overloaded zone" in the first table is mostly the whole machine being saturated, not the replicas getting too many requests.

**2. Rejections aren't free when clients retry instantly.** lbtest workers send their next request as soon as they get a `503` or `429`, with no wait. 800 workers hammering fast rejections still keep Traefik and the network stack busy, which is exactly the shared CPU the real requests need. Real clients that honour `Retry-After` would back off and take that pressure away.

**3. A limit protects against overload, not slowness.** With the `lb-demo` slow replica (a 200 ms `sleep` per request), the slow replica fills its slots and sheds, but the fix for a slow replica is sending it less traffic, which is the load balancer's job (P2C sends it ~1–2% of requests).

**When the limits pay off more:** when the replicas themselves are the bottleneck: a CPU-heavy handler, replicas on their own machines, a dependency that slows down under load and makes requests queue inside the replica. Then the queue is behind the limit and shedding keeps it short. The Traefik ceiling stays useful regardless: it's a hard cap on how much work can reach the service at once, however many replicas or gateways there are.

## Why the limit is fixed

A first version also had an **adaptive** mode (AIMD, like TCP congestion control): every 250 ms each replica compared its average latency with its best recent latency, cut its limit by 10% when latency more than doubled, and raised it by 2 while the limit was being used and latency was fine. It was measured on the same sweep and removed:

| workers | 50 | 100 | 200 | 400 | 800 |
| :--- | ---: | ---: | ---: | ---: | ---: |
| adaptive ok/s | 7,584 | 7,460 | 7,610 | 7,641 | 6,296 |
| adaptive rejected | 5% | 18% | 17% | 20% | 29% |
| fixed ok/s | 7,121 | 8,054 | 9,259 | 7,741 | 7,724 |
| fixed rejected | 0 | 0 | 0 | 12% | 20% |

- **It was too jumpy.** A replica's no-load latency is under 1 ms, so "twice the baseline" was reached at ~2 ms, which happens at only ~50 total workers. The limit swung between 10 and ~37 and averaged ~18 per replica, so it rejected 17–20% of requests at loads the fixed limit served completely, and lost up to ~18% goodput (c=200: 7,610 vs 9,259 ok/s). A looser tolerance (4×) rejected less but didn't change the high-concurrency results.
- **Its signal was the wrong one here.** It reacts to latency *inside* the replica, and on this setup the queue was outside it (point 1 above), so it had nothing useful to react to.
- **It reacted to queueing, not slowness.** The slow demo replica's limit *climbed* from 20 to 67: a 200 ms sleep raises latency without any queueing, so its baseline just became 200 ms.

A fixed limit set from a measurement is simpler, predictable, and measured better. Adaptive limits are worth revisiting once the replicas are the real bottleneck, with the fixes production libraries use (e.g. Netflix's `concurrency-limits`): latency smoothed over longer windows and an absolute threshold, so a 1 ms → 2 ms change doesn't count as queueing. It's on the [roadmap](roadmap.md).

## Experiments to try

```bash
scripts/seed-stock.sh evt-1 3000000

# No limits vs the defaults, at high concurrency
cd build && CONCURRENCY_LIMIT=0 INVENTORY_MAX_INFLIGHT=100000 docker compose up -d && cd ..
scripts/lb-test.sh -n 60000 -c 800
cd build && docker compose up -d && cd ..
scripts/lb-test.sh -n 60000 -c 800
```

Watch the "Concurrency limiter" row in Grafana while they run: in-flight against each replica's limit, total in-flight against the 200 line, and where requests were rejected.

More to try:
- `INVENTORY_MAX_INFLIGHT=100000` with the default replica limit: now the replicas do the rejecting (`503` instead of `429`). Measured at c=800: 2% `503`, 8,024 ok/s, p95 182 ms: the replica limits alone don't touch the queue in front of them.
- `INVENTORY_MAX_INFLIGHT=50`: the ceiling becomes the bottleneck. Watch the 429 panel.
- `CONCURRENCY_LIMIT=10`: too low. Measured: 8% rejected at c=50 and 29% at c=200, with goodput down to 5,826 ok/s (vs ~9,000 at the default), all requests the system could have served.
- Check that health checks survive load: during a c=800 run, `docker exec build-inventory-service-1 wget -qO- localhost:8081/healthz`.
