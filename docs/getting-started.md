# Getting started

[← Back to README](../README.md)

This guide takes you from nothing to buying a ticket, then shows you where to look to see what happened.

- [1. Install the tools](#1-install-the-tools)
- [2. Start the system](#2-start-the-system)
- [3. Buy a ticket](#3-buy-a-ticket)
- [4. Look inside](#4-look-inside)
- [5. Change things while it runs](#5-change-things-while-it-runs)
- [6. Stop the system](#6-stop-the-system)
- [7. Troubleshooting](#7-troubleshooting)

---

## 1. Install the tools

| Tool | Needed for | Check it's installed |
| :--- | :--- | :--- |
| **Docker** with Compose v2 | running everything | `docker compose version` |
| **Python 3** | `scripts/make-token.py` (no extra packages) | `python3 --version` |
| **curl** | sending requests | `curl --version` |
| **Go 1.26+** *(optional)* | unit tests, building without Docker | `go version` |

You don't need Go to *run* the system. Docker builds the Go code inside containers.

## 2. Start the system

All `docker compose` commands run from the `build/` folder, where `docker-compose.yml` lives.

```bash
cd build
docker compose up -d --build
```

- `up` creates and starts the containers.
- `-d` (detached) runs them in the background and gives you your terminal back.
- `--build` builds the Go services into images first. Add it whenever you change Go code.

The first build downloads base images and Go modules, so it takes a few minutes. Then check that everything is healthy:

```bash
docker compose ps
```

You should see 3 `api-gateway` and 3 `inventory-service` containers marked **healthy**, plus `flashsale-traefik`, `flashsale-redis`, `flashsale-kafka` and `flashsale-kafka-ui`.

### Port 8080 is already in use

If startup fails with `Bind for 0.0.0.0:8080 failed: port is already allocated`, another program on your machine uses port 8080. Pick a different port:

```bash
GATEWAY_HOST_PORT=8088 docker compose up -d           # just this time
echo "GATEWAY_HOST_PORT=8088" > .env                  # remember it (build/.env, don't commit it)
```

How this works: `docker-compose.yml` contains `"${GATEWAY_HOST_PORT:-8080}:8000"`. Compose fills in `GATEWAY_HOST_PORT` from your shell, then from `build/.env`, and uses `8080` if neither sets it.

The rest of this guide uses `$PORT`, so set it once:

```bash
export PORT=8080      # or 8088, whatever you chose
```

## 3. Buy a ticket

Run these from the repository root (`cd ..` if you're still in `build/`).

**Step 1: put tickets on sale.** Stock lives in Redis under the key `ticket:<event>:stock`.
```bash
scripts/seed-stock.sh evt-1 100
```

**Step 2: log in.** The gateway only accepts requests carrying a **JWT**, a signed token that says who you are. This script makes one for a user name:
```bash
TOKEN=$(scripts/make-token.py alice)
```

**Step 3: reserve a ticket.**
```bash
curl -i -X POST localhost:$PORT/api/v1/tickets/reserve \
  -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"event_id":"evt-1","ticket_count":1,"amount_cents":5000}'
```

You'll see something like:
```
HTTP/1.1 202 Accepted
X-Gateway-Instance: a74bafb65256      ← which gateway copy handled it
X-Ratelimit-Limit: 20                 ← your burst allowance
X-Ratelimit-Remaining: 19             ← how many you have left right now
X-Served-By: eb63f126a5d0             ← which inventory copy reserved it

{"order_id":"...","status":"PENDING_PAYMENT","expires_at":...}
```

### What every answer means

| Status | Meaning | What to do |
| :--- | :--- | :--- |
| `202 Accepted` | You got a ticket. It's held for 10 minutes, waiting for payment. | Nothing. It worked. |
| `409 Conflict` | This user already holds a ticket for this event. | Use a different user name. |
| `410 Gone` | Sold out, or the event never had stock. | `scripts/seed-stock.sh evt-1 100` |
| `401 Unauthorized` | Missing, wrong or expired token. | Make a new one with `make-token.py`. |
| `429 Too Many Requests` | You're sending requests too fast. | Wait the number of seconds in `Retry-After`. |
| `502 Bad Gateway` | No healthy inventory copy could answer. | `docker compose ps`, see [troubleshooting](#7-troubleshooting). |

Try it: run the same `curl` twice and you get `409`. Make tokens for `bob` and `carol` and watch the stock go down:
```bash
docker exec flashsale-redis redis-cli GET ticket:evt-1:stock
```

## 4. Look inside

### Dashboards

Open these in your browser:

| Dashboard | URL | What to look at |
| :--- | :--- | :--- |
| **Traefik** | http://localhost:8090/dashboard/ (keep the final `/`) | **HTTP → Services → `inventory@docker`**: every replica, its health, and the strategy (`p2c`). Same for `gateway@docker`. |
| **Kafka UI** | http://localhost:8082 | **Topics → `ticket.reserved` → Messages**: one event per ticket sold. |
| **Grafana** | http://localhost:3000 | Opens on the **Flash Sale** dashboard: requests/s per replica, latency, tickets left, replica health. No login. |
| **Prometheus** | http://localhost:9090 | **Status → Targets**: every replica being scraped. **Graph**: try your own queries. |

Tip: keep the Traefik inventory service page open and run `scripts/crash-replica.sh`. One replica disappears, then comes back a few seconds later. In Grafana, the **Replica health** panel dips to 0 for that replica at the same time.

What each Grafana panel means, and how it's built: [Observability](observability.md).

### Logs

```bash
cd build
docker compose logs -f api-gateway           # all 3 gateway copies, live
docker compose logs -f inventory-service     # all 3 inventory copies
docker compose logs --tail 50 traefik        # Traefik's access log
```

### Redis

```bash
docker exec flashsale-redis redis-cli GET ticket:evt-1:stock             # tickets left
docker exec flashsale-redis redis-cli GET ticket:evt-1:lock:alice        # alice's order id
docker exec flashsale-redis redis-cli --scan --pattern 'ratelimit:*'     # who is being rate limited
```

### Traefik's API (JSON)

```bash
curl -s localhost:8090/api/http/services/inventory@docker
curl -s localhost:8090/api/http/services/gateway@docker
```

## 5. Change things while it runs

```bash
cd build
docker compose up -d --scale inventory-service=5      # 5 inventory copies instead of 3
docker compose up -d --scale api-gateway=2            # 2 gateway copies
docker compose up -d --build api-gateway              # rebuild one service after a code change
```

Traefik notices new or removed containers within seconds. You don't need to restart it.

To change a setting (for example the rate limit), edit `build/docker-compose.yml` and run `docker compose up -d` again. Compose recreates only the containers whose settings changed. All settings are listed in [Configuration](configuration.md).

## 6. Stop the system

```bash
cd build
docker compose down          # stop and remove containers; data volumes are kept
docker compose down -v       # also delete volumes (Redis stock, Kafka topics)
```

## 7. Troubleshooting

| Symptom | Cause | Fix |
| :--- | :--- | :--- |
| `port is already allocated` | Another program uses that port | [Use another port](#port-8080-is-already-in-use) |
| Every request is `410` | Stock is 0 or was never loaded | `scripts/seed-stock.sh evt-1 100` |
| Every request is `429` | You used up your burst of 20 | Wait 2 seconds, or raise `RATE_LIMIT_BURST` |
| Every request is `401` | Token expired (1 hour) or made with another secret | `TOKEN=$(scripts/make-token.py alice)` |
| `502` from Traefik | No healthy replica | `docker compose ps`, then the Traefik dashboard |
| Container stuck in `starting` | It depends on Redis or Kafka, which aren't ready yet | Wait 30 s; check `docker compose logs kafka` |
| `no space left on device` while building | Disk is full | `docker system df` shows how much Docker uses |
| `connect: cannot assign requested address` in a Go client | Connections aren't reused, so ports run out | Read response bodies to the end; raise `MaxIdleConnsPerHost` |

Next: [Architecture](architecture.md) explains what each of these components does.
