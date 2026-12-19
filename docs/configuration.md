# Configuration reference

[← Back to README](../README.md)

Everything you can change, in one place. All of it is set in `build/docker-compose.yml`.

- [Ports](#ports)
- [Compose variables](#compose-variables)
- [API Gateway settings](#api-gateway-settings)
- [Inventory Service settings](#inventory-service-settings)
- [Redis keys](#redis-keys)
- [Monitoring](#monitoring)
- [Scripts](#scripts)
- [HTTP headers](#http-headers)

---

## Ports

| On your machine | Goes to | What |
| :--- | :--- | :--- |
| `8080` (`GATEWAY_HOST_PORT`) | Traefik `public` :8000 → gateways | **The API.** The only way in. |
| `8090` | Traefik :8080 | Traefik dashboard: http://localhost:8090/dashboard/ |
| `8082` | Kafka UI | http://localhost:8082 |
| `127.0.0.1:3000` | Grafana | http://localhost:3000 (this machine only) |
| `127.0.0.1:9090` | Prometheus | http://localhost:9090 (this machine only) |
| `6379` | Redis | For `redis-cli` and unit tests |
| `29092` | Kafka | For Kafka clients running on your machine |

Inside the Docker network only (not reachable from your machine):

| Address | What |
| :--- | :--- |
| `traefik:80` | Traefik `web` entrypoint → inventory replicas |
| `api-gateway:8080` | Each gateway replica |
| `inventory-service:8081` | Each inventory replica |
| `kafka:9092` | Kafka, for containers |
| `api-gateway:9091`, `inventory-service:9091` | `/metrics` of each replica (`METRICS_PORT`). Not routed by Traefik. |
| `traefik:8080/metrics` | Traefik's metrics |
| `redis-exporter:9121` | Redis metrics |

> ⚠️ Most of these ports are published on all network interfaces (`0.0.0.0`), and the dashboards, Redis and Kafka have no password. On a shared network, other people can reach them. To keep them private to your machine, prefix them with `127.0.0.1:` in the compose file, e.g. `"127.0.0.1:8090:8080"`.

## Compose variables

Set them in your shell or in `build/.env` (not committed).

| Variable | Default | Effect |
| :--- | :--- | :--- |
| `GATEWAY_HOST_PORT` | `8080` | Port on your machine for the API |
| `PLAYGROUND_HOST_PORT` | `4000` | Port on your machine for the playground (bound to 127.0.0.1 only) |
| `TRAEFIK_DASHBOARD_HOST_PORT` | `8090` | Traefik dashboard |
| `KAFKA_UI_HOST_PORT` | `8082` | Kafka UI |
| `GRAFANA_HOST_PORT` / `PROMETHEUS_HOST_PORT` | `3000` / `9090` | Grafana and Prometheus (127.0.0.1 only) |
| `REDIS_HOST_PORT` | `6379` | Redis, for tools on your machine |
| `KAFKA_HOST_PORT` / `KAFKA_BROKER_HOST_PORT` | `29092` / `9092` | Kafka for clients on your machine (use `localhost:$KAFKA_HOST_PORT`) / the in-network listener |
| `INVENTORY_LB_STRATEGY` | `p2c` | How Traefik picks an inventory replica: `p2c`, `wrr` (round-robin), `hrw`, `leasttime` |
| `INVENTORY_MAX_INFLIGHT` | `200` | Traefik ceiling: most requests in flight to all inventory replicas together. Over it: `429`. See [Concurrency limiting](concurrency-limiting.md) |
| `CONCURRENCY_LIMIT` | `67` | Per-replica limit, passed through to every inventory replica (see below) |

## API Gateway settings

| Variable | Compose value | Meaning |
| :--- | :--- | :--- |
| `PORT` | `8080` | Port the gateway listens on inside its container |
| `JWT_SECRET` | `super-secret-flash-sale-key` | Secret used to verify login tokens. **Dev only.** Use a real secret store in production. |
| `INVENTORY_SERVICE_URL` | `http://traefik:80` | Where to forward ticket requests |
| `REDIS_ADDR` | `redis:6379` | Redis for rate-limit buckets |
| `RATE_LIMIT_RPS` | `10` | Tokens added per second |
| `RATE_LIMIT_BURST` | `20` | Bucket size |
| `TRUST_PROXY_HEADERS` | `true` | Take the client IP from `X-Forwarded-For` (only safe behind Traefik) |
| `METRICS_PORT` | `9091` | Port of the internal `/metrics` endpoint |

Replicas: `deploy.replicas: 3`.

## Inventory Service settings

| Variable | Compose value | Meaning |
| :--- | :--- | :--- |
| `PORT` | `8081` | Listen port |
| `REDIS_ADDR` | `redis:6379` | Stock and reservations |
| `KAFKA_BROKERS` | `kafka:9092` | Kafka address |
| `KAFKA_TOPIC` | `ticket.reserved` | Topic for reservation events |
| `CHAOS_ENABLED` | `true` | Enables `POST /debug/crash`. **Never enable in production.** |
| `METRICS_PORT` | `9091` | Port of the internal `/metrics` endpoint |
| `ARTIFICIAL_DELAY_MS` | `0` (`200` on `inventory-slow`) | Adds a delay to every reservation, for load-balancing demos |
| `CONCURRENCY_LIMIT` | `67` | Most reservations one replica handles at once; over it: `503` + `Retry-After`. 67 × 3 replicas ≈ the 200 ceiling. `0` disables it |

Replicas: `deploy.replicas: 3`. Reservations are held for 10 minutes (set in `inventory_handler.go`).

## Redis keys

| Key | Type | Written by | Meaning |
| :--- | :--- | :--- | :--- |
| `ticket:<event>:stock` | string (number) | `seed-stock.sh`, inventory | Tickets left |
| `ticket:<event>:lock:<user>` | string, 10-min expiry | inventory | This user's order id: one reservation per user |
| `ratelimit:ip:<ip>` | hash `{tokens, ts}`, ~3 s expiry | gateway | That client's token bucket |

## Monitoring

| File | What |
| :--- | :--- |
| `build/monitoring/prometheus/prometheus.yml` | What Prometheus scrapes, and how often (5 s) |
| `build/monitoring/grafana/provisioning/datasources/prometheus.yml` | Connects Grafana to Prometheus |
| `build/monitoring/grafana/provisioning/dashboards/dashboards.yml` | Tells Grafana to load the dashboard folder |
| `build/monitoring/grafana/dashboards/flash-sale.json` | The Flash Sale dashboard (generated, don't edit by hand) |
| `build/monitoring/grafana/generate_dashboard.py` | Generates the dashboard JSON: `python3 build/monitoring/grafana/generate_dashboard.py` |

Prometheus keeps 2 days of data in the `prometheus-data` volume. `docker compose down -v` deletes it.

## Scripts

Run from the repository root.

| Script | What it does | Usage |
| :--- | :--- | :--- |
| `scripts/playground.sh` | Starts everything (moving any port that another program holds to the next free one, saved in `build/.env`), waits for the playground and prints the addresses | `playground.sh` to start, `playground.sh stop` to stop |
| `scripts/seed-stock.sh` | Sets ticket stock in Redis | `seed-stock.sh [event=evt-1] [stock=100]` |
| `scripts/make-token.py` | Prints a signed JWT for a user | `make-token.py [user=user-1] [ttl_seconds=3600]` (uses `$JWT_SECRET` if set) |
| `scripts/ratelimit-test.sh` | N concurrent requests through the public port; counts status codes and gateway replicas | `ratelimit-test.sh [n=60] [port=$GATEWAY_HOST_PORT or 8080]` |
| `scripts/lb-test.sh` | Runs `tools/lbtest` inside the Docker network against Traefik | `lb-test.sh [-n 600] [-c 30] [-event evt-1] [-url …]` |
| `scripts/crash-replica.sh` | Crashes an inventory replica through `/debug/crash` | `crash-replica.sh [container]` (default: the first replica) |

## HTTP headers

| Header | Set by | Meaning |
| :--- | :--- | :--- |
| `Authorization: Bearer <jwt>` | you | Login token (required) |
| `X-Forwarded-For` | Traefik | Client IP chain; the gateway trusts the rightmost entry |
| `X-User-ID` | gateway | User from the JWT, passed to inventory. Clients can't set it, because inventory is unreachable from outside. |
| `X-Gateway-Instance` | gateway | Which gateway replica answered |
| `X-Served-By` | inventory | Which inventory replica answered |
| `X-RateLimit-Limit` / `X-RateLimit-Remaining` | gateway | Burst size / tokens left |
| `Retry-After` | gateway, inventory | Seconds to wait after the gateway's rate-limit `429`, or after an inventory replica's concurrency-limit `503`. Traefik's in-flight ceiling `429` has **no** `Retry-After`. |
