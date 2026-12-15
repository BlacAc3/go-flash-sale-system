# Roadmap

[← Back to README](../README.md)

Where the project is and where it's going. The full original plan, including why Go was chosen over Node.js and Python, is in [original-design.md](original-design.md).

## Done ✅

| Step | What was built | Read more |
| :--- | :--- | :--- |
| 1. Workspace & shared events | Go workspace (`go.work`), CloudEvents event format in `pkg/events` | [Walkthrough](walkthrough-phase-1-3.md) |
| 2. Inventory service | Atomic Redis Lua reservation, Kafka `ticket.reserved` producer, concurrency test | [Walkthrough](walkthrough-phase-1-3.md), [Architecture](architecture.md) |
| 3. API gateway | JWT check, reverse proxy, rate limiting | [Architecture](architecture.md) |
| 4. Load balancing | Traefik, 3 inventory replicas, P2C, health checks, retries, self-healing, load tester | [Load balancing](load-balancing.md) |
| 5. Scaled gateway | Rate limiter moved to Redis, 3 gateway replicas behind Traefik's public entrypoint | [Rate limiting](rate-limiting.md) |
| 6. Metrics and dashboards | Prometheus metrics in every service (`pkg/metrics`), Traefik and Redis metrics, provisioned Grafana dashboard | [Observability](observability.md) |
| 7. Concurrency limits | Traefik in-flight ceiling (200) + fixed limit per inventory replica (`pkg/limiter`), goodput in lbtest | [Concurrency limiting](concurrency-limiting.md) |

## Next ⏳

### Kubernetes (learning step 2)
Run the same services on a local Kubernetes cluster ([kind](https://kind.sigs.k8s.io/) or [k3d](https://k3d.io/)), one concept at a time:
- **Deployment**: "keep 3 copies of this container running" (replaces `deploy.replicas`)
- **Service**: one stable name in front of the copies (replaces Traefik's internal balancing)
- **Readiness and liveness probes**: Kubernetes' version of the health checks
- **ConfigMap and Secret**: settings and `JWT_SECRET` outside the image
- **Ingress**: the public front door (replaces Traefik's public entrypoint)
- **HorizontalPodAutoscaler**: add copies automatically under load
- Reaching dashboards with `kubectl port-forward` instead of publishing ports

### Canary releases (learning step 3)
Send e.g. 10% of traffic to a new version and 90% to the old one, compare error rates, then shift gradually. Traefik weighted services first, then Kubernetes tools such as Argo Rollouts.

### Observability, part 2 (learning step 4)
Metrics and dashboards are done ([Observability](observability.md)). Still to do:
- **Alerts**: Prometheus rules such as "5xx above 1% for 2 minutes" or "fewer than 2 healthy replicas"
- Kafka consumer lag, once there are consumers
- Structured logs with request IDs that follow a request across services
- Tracing with OpenTelemetry

### Remaining services (from the original design)
- **Kafka topics**: more partitions for `ticket.reserved`, retry and dead-letter topics
- **Payment service**: consumes `ticket.reserved`, idempotent by `order_id`, stores orders in PostgreSQL, emits `payment.completed` / `payment.failed`
- **Compensation**: inventory listens for `payment.failed` and puts the ticket back
- **Notification service**: worker pool sending mock emails on `payment.completed`
- **CI/CD**: GitHub Actions running lint, `go test -race`, `govulncheck`, image builds
- **Infrastructure as code**: Terraform on the AWS free tier
- **Final load test**: 10,000 users competing for 100 tickets; exactly 100 paid orders

### Concurrency limiting, part 2
- **Client backoff in lbtest**: honour `Retry-After` so rejected workers stop hammering, and measure again
- **An adaptive limit, done properly**: a first AIMD version was tried and removed (see [why the limit is fixed](concurrency-limiting.md#why-the-limit-is-fixed)). Worth revisiting once the replicas are the bottleneck, with latency smoothed over longer windows and an absolute threshold
- **Run the load generator on another machine**, so the measured peak is the service's, not the laptop's
- A concurrency limit in the gateway, so overload is turned away before the proxy hop

### Known gaps
- Traefik, Redis and Kafka are single copies. If one stops, the system stops.
- Dashboards, Redis and Kafka have no authentication and are published on all network interfaces.
- `JWT_SECRET` is in the compose file in plain text.
