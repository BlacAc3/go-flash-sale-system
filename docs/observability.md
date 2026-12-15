# Observability: Prometheus and Grafana

[← Back to README](../README.md)

How to **see** what the system is doing: how many requests each replica handles, how fast it answers, how many tickets are left, and which replicas are healthy.

- [Open it](#open-it)
- [The big picture](#the-big-picture)
- [Step 1: services expose metrics](#step-1-services-expose-metrics)
- [Step 2: Traefik and Redis expose metrics](#step-2-traefik-and-redis-expose-metrics)
- [Step 3: Prometheus collects them](#step-3-prometheus-collects-them)
- [Step 4: Grafana draws them](#step-4-grafana-draws-them)
- [PromQL in five minutes](#promql-in-five-minutes)
- [Experiments to try](#experiments-to-try)
- [All metrics](#all-metrics)
- [Troubleshooting](#troubleshooting)

---

## Open it

```bash
cd build && docker compose up -d --build
```

| What | URL |
| :--- | :--- |
| **Grafana**, Flash Sale dashboard | http://localhost:3000 (no login) |
| **Prometheus** | http://localhost:9090 → **Status → Targets** |

Both listen on `127.0.0.1` only, so other machines on your network can't reach them.

Graphs stay flat until there is traffic. Generate some:

```bash
scripts/seed-stock.sh evt-1 100000
scripts/lb-test.sh -n 50000 -c 50       # inventory traffic, through internal Traefik
scripts/ratelimit-test.sh 60 8088       # public traffic, including 429s (use your port)
```

## The big picture

```
 api-gateway ×3 ──┐  :9091/metrics
 inventory   ×3 ──┤  :9091/metrics
 traefik        ──┤  :8080/metrics        every 5 s        ┌────────────┐   PromQL   ┌─────────┐
 redis-exporter ──┘  :9121/metrics  ◄──── Prometheus ────► │ time-series│ ◄───────── │ Grafana │ ◄── you
                                          pulls ("scrapes") │  database  │            └─────────┘
                                                            └────────────┘
```

Four steps, one per section below:

1. Each **service** keeps counters in memory and shows them as text at `/metrics`.
2. **Traefik** and **Redis** do the same. Redis needs a small translator (an *exporter*).
3. **Prometheus** fetches every `/metrics` every 5 seconds and stores the numbers with a timestamp.
4. **Grafana** asks Prometheus questions in **PromQL** and draws the answers.

Prometheus *pulls*: services don't send anything anywhere. They only answer `GET /metrics`. A service doesn't need to know Prometheus exists, and Prometheus notices at once when a service stops answering.

## Step 1: services expose metrics

### What a metric looks like

Run this inside the network to see what one inventory replica exposes:

```bash
docker compose exec inventory-service wget -qO- localhost:9091/metrics | grep -E '^(http|inventory)_'
```

```
http_requests_total{code="202",method="post",replica="9f1c2ab3d4e5",route="reserve"} 33412
http_requests_total{code="410",method="post",replica="9f1c2ab3d4e5",route="reserve"} 11203
inventory_reservations_total{replica="9f1c2ab3d4e5",result="reserved"} 33412
http_request_duration_seconds_bucket{le="0.005",method="post",replica="9f1c2ab3d4e5",route="reserve"} 40120
...
```

Each line is **name{labels} value**. The labels split one metric into several **series**: one per combination of label values.

The three kinds used here:

| Kind | Behaviour | Example |
| :--- | :--- | :--- |
| **Counter** | Only goes up (back to 0 when the process restarts) | `http_requests_total` |
| **Gauge** | Goes up and down | `http_requests_in_flight`, `redis_key_value` |
| **Histogram** | Counts observations into buckets (`le` = "less than or equal") | `http_request_duration_seconds` |

You almost never look at a counter's raw value. You ask "how fast is it growing?" with `rate()` (see [PromQL](#promql-in-five-minutes)).

### The shared package: `pkg/metrics`

Both services need the same HTTP metrics, so the code lives once in [`pkg/metrics/metrics.go`](../pkg/metrics/metrics.go), a new module in the Go workspace (`go.work`). It uses the official client library, `github.com/prometheus/client_golang`.

It does four things:

**1. A private registry with a `replica` label.**

```go
registry = prometheus.NewRegistry()
host, _ := os.Hostname()
reg = prometheus.WrapRegistererWith(prometheus.Labels{"replica": host}, registry)
```

A *registry* is the list of metrics that `/metrics` prints. We use our own, not the library's global one, so nothing shows up by accident.

`WrapRegistererWith` adds `replica="<container hostname>"` to **every** metric registered through `reg`. That's the same id as the `X-Served-By` and `X-Gateway-Instance` headers, and it's how Grafana can draw one line per replica.

It also registers the Go runtime collector (goroutines, GC, heap) and the process collector (CPU, memory), for free.

**2. `Instrument(route)`: HTTP middleware.**

```go
func Instrument(route string) func(http.Handler) http.Handler {
    l := prometheus.Labels{"route": route}
    counter  := httpRequests.MustCurryWith(l)
    duration := httpDuration.MustCurryWith(l)
    inFlight := httpInFlight.With(l)
    return func(next http.Handler) http.Handler {
        return promhttp.InstrumentHandlerInFlight(inFlight,
            promhttp.InstrumentHandlerDuration(duration,
                promhttp.InstrumentHandlerCounter(counter, next)))
    }
}
```

- `promhttp.InstrumentHandler*` are ready-made wrappers. They watch the response and fill in the `code` and `method` labels themselves.
- *Currying* (`MustCurryWith`) fixes the `route` label in advance, so the wrappers only have to fill in the rest.
- The result has the same shape as any middleware (`func(http.Handler) http.Handler`), so it works with the standard library and with chi.

`route` is a **fixed name** we choose (`"reserve"`, `"tickets"`), never the raw URL. Every distinct label value creates a new series. User ids or full paths in labels can create millions of them and overwhelm Prometheus. This problem is called **high cardinality**.

**3. `NewCounterVec`: business counters.**

Status codes tell you *what HTTP said*, not *what happened*. So each service also counts its own outcomes. `NewCounterVec` registers the counter with the replica label and **pre-creates** the known label values at 0. Without that, a series appears only on its first increment, and `rate()` can't see that first jump.

**4. `Serve(addr)`: a separate port.**

```go
mux.Handle("/metrics", promhttp.HandlerFor(registry, promhttp.HandlerOpts{Registry: registry}))
go http.ListenAndServe(addr, mux)   // addr = ":9091"
```

Why not add `/metrics` to the existing server? The public Traefik router is `PathPrefix(`/`)` → gateway port 8080, so **anything** on port 8080 is reachable from the internet. Traefik never routes to port 9091, so only containers on the Docker network (Prometheus) can reach it.

### Where each service uses it

**Inventory service**

| File | Change |
| :--- | :--- |
| [`cmd/main.go`](../services/inventory-service/cmd/main.go) | `metrics.Instrument("reserve")` wraps the reserve handler, *outside* `withDelay`, so the slow replica's delay shows in the latency graphs. `metrics.Serve(":9091")`. |
| [`internal/handler/inventory_handler.go`](../services/inventory-service/internal/handler/inventory_handler.go) | `inventory_reservations_total{result}`: `reserved`, `sold_out`, `already_reserved`, `error`, incremented in each branch of `ReserveTicket`. |
| [`internal/kafka/producer.go`](../services/inventory-service/internal/kafka/producer.go) | `inventory_kafka_messages_total{result}`: `delivered`, `failed`. |

The Kafka counter teaches something. The writer is **asynchronous** (`Async: true`): `WriteMessages` only puts the message in a queue and returns `nil` immediately, so its error tells you nothing. Kafka's answer comes later, in batches, to the writer's `Completion` callback. That's where we count:

```go
Completion: func(messages []kafka.Message, err error) {
    if err != nil {
        kafkaMessages.WithLabelValues("failed").Add(float64(len(messages)))
        slog.Error("kafka delivery failed", "messages", len(messages), "error", err)
        return
    }
    kafkaMessages.WithLabelValues("delivered").Add(float64(len(messages)))
},
```

Before this, a Kafka outage was invisible: tickets were sold and their events silently lost.

**API gateway**

| File | Change |
| :--- | :--- |
| [`cmd/main.go`](../services/api-gateway/cmd/main.go) | `r.Use(metrics.Instrument("tickets"))` is the **first** middleware of the ticket routes, so it also counts the requests the rate limiter (`429`) and JWT check (`401`) reject. `/healthz` is outside the group and isn't counted, so health checks don't drown real traffic. `metrics.Serve(":9091")`. |
| [`internal/middleware/rate_limiter.go`](../services/api-gateway/internal/middleware/rate_limiter.go) | `gateway_rate_limit_decisions_total{result}`: `allowed`, `denied`, `error`. `error` means Redis was unreachable and the limiter **failed open** (let the request through). Without a metric, that would go unnoticed. |

## Step 2: Traefik and Redis expose metrics

**Traefik** has Prometheus support built in. Four flags in `docker-compose.yml` turn it on:

```yaml
- --metrics.prometheus=true
- --metrics.prometheus.addEntryPointsLabels=true
- --metrics.prometheus.addRoutersLabels=true
- --metrics.prometheus.addServicesLabels=true
```

They're served at `traefik:8080/metrics`, next to the dashboard. What Traefik adds that the services can't:

- `traefik_entrypoint_requests_total{entrypoint="public",code}`: **everything** clients got back, including Traefik's own `502`s when no replica answers.
- `traefik_service_server_up{service,url}`: `1` or `0` for each replica, from the `/healthz` checks. This is the same "UP/DOWN" as the Traefik dashboard, now with history.
- `traefik_service_request_duration_seconds`: latency as Traefik measures it, including the network hop and retries.

**Redis** doesn't speak Prometheus, so a small extra container, [`redis_exporter`](https://github.com/oliver006/redis_exporter), runs Redis's `INFO` command on every scrape and translates the result. `REDIS_EXPORTER_CHECK_KEYS=ticket:*:stock` also exports the value of every stock key:

```
redis_key_value{db="db0",key="ticket:evt-1:stock"} 41200
```

That's the **Tickets left** panel. We got it without writing any code.

## Step 3: Prometheus collects them

[`build/monitoring/prometheus/prometheus.yml`](../build/monitoring/prometheus/prometheus.yml) lists the **targets**.

The tricky part: the services run as several replicas with no fixed address, and replicas come and go (crash, `--scale`). Listing IPs by hand wouldn't work. Instead:

```yaml
- job_name: inventory-service
  dns_sd_configs:
    - names: [inventory-service, inventory-slow]
      type: A
      port: 9091
      refresh_interval: 5s
```

This is **DNS service discovery**. Docker's internal DNS answers the name `inventory-service` with the IPs of **all** its replicas. Prometheus repeats that lookup every 5 seconds and scrapes each IP separately. Scale to 5 replicas and, within 5 seconds, there are 5 targets.

Prometheus adds two labels itself: `job` (the job name) and `instance` (the `ip:port` scraped). It also records `up{job,instance}`: `1` if the scrape worked, `0` if not.

Traefik and the Redis exporter have one fixed name each, so they use `static_configs`.

`scrape_interval: 5s` is short, so graphs react quickly during experiments. (A common production value is 15–60 s.) Data is kept for 2 days in the `prometheus-data` volume.

Check it: http://localhost:9090/targets should show every replica **UP**. Or from the command line:

```bash
curl -s localhost:9090/api/v1/targets | python3 -c 'import json,sys; [print(t["labels"]["job"], t["scrapeUrl"], t["health"]) for t in json.load(sys.stdin)["data"]["activeTargets"]]'
```

## Step 4: Grafana draws them

Grafana is configured entirely from files (**provisioning**), so a fresh `docker compose up` gives you a working dashboard with no clicking:

| File | Role |
| :--- | :--- |
| [`provisioning/datasources/prometheus.yml`](../build/monitoring/grafana/provisioning/datasources/prometheus.yml) | "There is a Prometheus at `http://prometheus:9090`", with the fixed uid `prometheus` |
| [`provisioning/dashboards/dashboards.yml`](../build/monitoring/grafana/provisioning/dashboards/dashboards.yml) | "Load every JSON file in `/var/lib/grafana/dashboards`" |
| [`dashboards/flash-sale.json`](../build/monitoring/grafana/dashboards/flash-sale.json) | The dashboard: each panel is a PromQL query and how to draw it. Every panel points at the data source by the uid `prometheus`. |
| [`generate_dashboard.py`](../build/monitoring/grafana/generate_dashboard.py) | Writes `flash-sale.json`. Hand-editing hundreds of lines of JSON is error-prone, so the panels are described in a short Python script instead. |

Login is disabled (anonymous admin) and the port is bound to `127.0.0.1`. That's fine for learning on your own machine, and not OK anywhere else.

To change the dashboard, edit `generate_dashboard.py` and run it (standard library only, no installs):

```bash
python3 build/monitoring/grafana/generate_dashboard.py
# Grafana re-reads the folder every 10 s, so just refresh the browser
```

You can also edit in the Grafana UI, but those changes live only in the `grafana-data` volume and the next regeneration overwrites `flash-sale.json`. Copy anything you want to keep into the script.

### The panels

| Row | Panel | What it answers |
| :--- | :--- | :--- |
| Overview | Public requests / s | How busy is the front door? |
| | Tickets sold / s, Tickets sold | How fast is stock going? Exact total since the replicas started |
| | Tickets left | Straight from Redis |
| | 5xx error rate | Is anything broken? (green < 0.1%, red > 1%) |
| | Healthy replicas | Per Traefik service |
| Traffic | Requests / s per inventory replica | **Is load balancing even?** One line per replica |
| | Requests / s per gateway replica | Same for gateways |
| | Public responses by status code | 202 / 409 / 410 / 401 / 429 / 5xx, stacked |
| | Reservation outcomes / s | reserved, sold_out, already_reserved, error |
| | Rate limiter decisions / s | allowed, denied, error (failed open) |
| Latency | Inventory p50 / p95 / p99 | How slow are the slowest requests? |
| | Inventory p95 per replica | Which replica is slow? |
| | p95 through Traefik, per service | What users feel, including retries |
| | In-flight requests per replica | What P2C uses to choose |
| Concurrency limiter | Concurrency limit vs in-flight per replica | Dashed: each replica's limit. Solid: its in-flight requests. Touching = shedding |
| | Total in-flight vs Traefik ceiling | All replicas together against the red 200 line |
| | Shed by replica limiter / s (503) | Which replica is turning requests away |
| | Rejected by Traefik ceiling / s (429) | Requests stopped before reaching any replica |
| Health & resources | Replica health | `traefik_service_server_up` over time |
| | Scrape status (`up`) | Can Prometheus reach every target? |
| | Kafka messages / s | Delivered vs failed |
| | Redis commands / s, Redis memory | |
| | Goroutines, Memory per replica | Leaks show up as lines that only go up |

## PromQL in five minutes

Try these at http://localhost:9090 → **Graph** (or Grafana → **Explore**).

```promql
http_requests_total
```
Every series of that metric. Raw counter values: big, always growing, not very useful.

```promql
rate(http_requests_total[1m])
```
**Per-second rate** over the last minute, for each series. `rate()` also handles counters resetting to 0 when a replica restarts.

```promql
sum by (replica) (rate(http_requests_total{job="inventory-service"}[1m]))
```
Filter with `{job="..."}`, then add the series together, keeping one result per `replica`. This is the load-balancing panel.

```promql
sum(rate(traefik_service_requests_total{code=~"5.."}[1m]))
  / sum(rate(traefik_service_requests_total[1m]))
```
`=~` is a regular expression match. Errors divided by everything gives the error ratio. (In the dashboard, the top half is wrapped in `(... or vector(0))`: if there has never been a 5xx, the series doesn't exist and the division would return nothing instead of 0.)

```promql
histogram_quantile(0.95,
  sum by (le) (rate(http_request_duration_seconds_bucket{job="inventory-service"}[1m])))
```
**p95 latency**: 95% of requests were faster than this. Prometheus estimates it from the bucket counts (`le`), so it's approximate. You must keep `le` in the `by (...)`. Add `replica` to get one line per replica.

In the dashboard, `[1m]` is written `[$__rate_interval]`. Grafana replaces it with a window that suits the zoom level and is always at least 4 scrape intervals.

## Experiments to try

| Do this | Watch this panel |
| :--- | :--- |
| `scripts/lb-test.sh -n 100000 -c 50` | **Requests / s per inventory replica**: 3 lines on top of each other (P2C) |
| `docker compose --profile lb-demo up -d`, then the load test again | **Inventory p95 per replica**: one line at ~200 ms. **Requests per replica**: P2C sends it less traffic. |
| `scripts/crash-replica.sh` | **Replica health** drops to 0 for ~5–10 s. **5xx error rate** should stay at or near 0, because Traefik retries on another replica. |
| `docker compose up -d --scale inventory-service=5` | New lines appear within ~5 s (DNS discovery) |
| `scripts/ratelimit-test.sh 60 8088` | **Rate limiter decisions**: `denied` appears. **Status codes**: `429`. |
| Seed 1,000 tickets, run 5,000 requests | **Tickets left** goes to 0, then **Reservation outcomes** switches to `sold_out` |
| `docker compose pause kafka` during a load test, then `unpause` | **Kafka messages / s**: `failed` appears after the writer's timeout |
| `docker compose pause redis` (then `unpause`) | **Rate limiter decisions**: `error` (fail open). **5xx error rate** rises, because inventory needs Redis. |

## All metrics

| Metric | Type | Labels | Source |
| :--- | :--- | :--- | :--- |
| `http_requests_total` | counter | `route`, `method`, `code`, `replica` | both services |
| `http_request_duration_seconds` | histogram | `route`, `method`, `replica` | both services |
| `http_requests_in_flight` | gauge | `route`, `replica` | both services |
| `inventory_reservations_total` | counter | `result`, `replica` | inventory |
| `inventory_kafka_messages_total` | counter | `result`, `replica` | inventory |
| `gateway_rate_limit_decisions_total` | counter | `result`, `replica` | gateway |
| `concurrency_limit` | gauge | `replica` | inventory ([Concurrency limiting](concurrency-limiting.md)) |
| `concurrency_limit_shed_total` | counter | `replica` | inventory |
| `go_*`, `process_*` | various | `replica` | both services |
| `traefik_entrypoint_requests_total`, `traefik_service_requests_total`, `traefik_service_request_duration_seconds`, `traefik_service_server_up` | | `entrypoint` / `service`, `code`, `url` | Traefik |
| `redis_key_value`, `redis_commands_processed_total`, `redis_memory_used_bytes`, … | | | redis-exporter |
| `up` | gauge | `job`, `instance` | Prometheus itself |

## Troubleshooting

| Symptom | Cause / fix |
| :--- | :--- |
| Panels say **No data** | There's no traffic yet, or the time range is wrong. Run a load test and look at "Last 15 minutes". |
| A target is **DOWN** in Prometheus | `docker compose ps`. Is that container running? Gateways and inventory must be rebuilt (`--build`) to get `/metrics`. |
| **Tickets left** is empty | No `ticket:*:stock` key yet: `scripts/seed-stock.sh`. |
| Changed `prometheus.yml` | `curl -X POST localhost:9090/-/reload` (or `docker compose restart prometheus`) |
| Changed the dashboard JSON | Grafana rereads it within ~10 s. Refresh the page. |
| A short burst (e.g. 60 requests) doesn't show in a `rate()` panel | A labelled series is created by its first request, so Prometheus never saw it at 0 and `rate()` has no increase to measure. With steady traffic this disappears. That's why `NewCounterVec` pre-creates the known values. |
| Old replica lines linger after scaling down | Normal: a series stops but stays in history. It disappears from `rate()` panels after the window passes. |
