#!/usr/bin/env python3
"""Generate the Grafana dashboard JSON for the flash-sale stack.

Grafana loads build/monitoring/grafana/dashboards/flash-sale.json at startup
(see provisioning/). Edit this script, not the JSON, then regenerate:

    python3 build/monitoring/grafana/generate_dashboard.py

Standard library only. Layout: Grafana's grid is 24 columns wide; every panel
gets an (x, y, w, h) position, and rows are full-width headers.
"""
import json
import os
import sys

OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "dashboards", "flash-sale.json")
DS = {"type": "prometheus", "uid": "prometheus"}
panels, pid = [], [0]
def nid():
    pid[0] += 1; return pid[0]
def targets(qs):
    return [{"datasource": DS, "expr": e, "legendFormat": l, "refId": chr(65+i)} for i,(e,l) in enumerate(qs)]
def row(title, y):
    panels.append({"type":"row","title":title,"id":nid(),"collapsed":False,"gridPos":{"x":0,"y":y,"w":24,"h":1},"panels":[]})
def ts(title, qs, x, y, w, h=8, unit="short", desc="", stack=False, extra=None, overrides=None, custom=None):
    p = {"type":"timeseries","title":title,"description":desc,"id":nid(),"datasource":DS,
         "gridPos":{"x":x,"y":y,"w":w,"h":h},"targets":targets(qs),
         "fieldConfig":{"defaults":{"unit":unit,"custom":{"fillOpacity":15,"lineWidth":2,"showPoints":"never",
              "stacking":{"mode":"normal" if stack else "none"}}},"overrides":[]},
         "options":{"legend":{"displayMode":"table","placement":"bottom","calcs":["lastNotNull","max"]},
                    "tooltip":{"mode":"multi","sort":"desc"}}}
    if extra: p["fieldConfig"]["defaults"].update(extra)
    if custom: p["fieldConfig"]["defaults"]["custom"].update(custom)
    if overrides: p["fieldConfig"]["overrides"] = overrides
    panels.append(p)
def stat(title, qs, x, y, w=4, h=4, unit="short", desc="", decimals=None, thresholds=None):
    d = {"unit":unit}
    if decimals is not None: d["decimals"]=decimals
    d["thresholds"] = {"mode":"absolute","steps": thresholds or [{"color":"blue","value":None}]}
    panels.append({"type":"stat","title":title,"description":desc,"id":nid(),"datasource":DS,
        "gridPos":{"x":x,"y":y,"w":w,"h":h},"targets":targets(qs),
        "fieldConfig":{"defaults":d,"overrides":[]},
        "options":{"reduceOptions":{"calcs":["lastNotNull"],"fields":"","values":False},
                   "colorMode":"background","graphMode":"area","textMode":"value_and_name","justifyMode":"center"}})
R = "[$__rate_interval]"

row("Overview", 0)
stat("Public requests / s", [(f'sum(rate(traefik_entrypoint_requests_total{{entrypoint="public"}}{R}))', "req/s")], 0, 1,
     unit="reqps", desc="Requests arriving at the public port (Traefik :8000), whatever their outcome.")
stat("Tickets sold / s", [(f'sum(rate(inventory_reservations_total{{result="reserved"}}{R}))', "sold/s")], 4, 1,
     desc="Successful reservations per second, summed over all inventory replicas.", decimals=1)
stat("Tickets sold", [('sum(inventory_reservations_total{result="reserved"})', "sold")], 8, 1,
     desc="Exact count of successful reservations since the inventory replicas started (a replica's counter restarts at 0 when it restarts).", decimals=0)
stat("Tickets left", [('redis_key_value{key=~"ticket:.*:stock"}', "{{key}}")], 12, 1,
     desc="Current value of each ticket:<event>:stock key in Redis (via redis-exporter).", decimals=0)
stat("5xx error rate", [(f'(sum(rate(traefik_service_requests_total{{code=~"5.."}}{R})) or vector(0)) / sum(rate(traefik_service_requests_total{R}))', "5xx")], 16, 1,
     unit="percentunit", decimals=2, desc="Share of responses that were server errors (500-599), across all Traefik services.",
     thresholds=[{"color":"green","value":None},{"color":"orange","value":0.001},{"color":"red","value":0.01}])
stat("Healthy replicas", [('sum by (service) (traefik_service_server_up)', "{{service}}")], 20, 1,
     desc="Replicas currently passing Traefik's /healthz check, per service.", decimals=0,
     thresholds=[{"color":"red","value":None},{"color":"orange","value":1},{"color":"green","value":3}])

row("Traffic", 5)
ts("Requests / s per inventory replica (load balancing)", [(f'sum by (replica) (rate(http_requests_total{{job="inventory-service"}}{R}))', "{{replica}}")], 0, 6, 12,
   unit="reqps", desc="One line per inventory replica (the X-Served-By id). With P2C and healthy replicas the lines sit on top of each other.")
ts("Requests / s per gateway replica", [(f'sum by (replica) (rate(http_requests_total{{job="api-gateway"}}{R}))', "{{replica}}")], 12, 6, 12,
   unit="reqps", desc="One line per gateway replica (the X-Gateway-Instance id). Counts 401s and 429s too.")
ts("Public responses by status code", [(f'sum by (code) (rate(traefik_entrypoint_requests_total{{entrypoint="public"}}{R}))', "{{code}}")], 0, 14, 8,
   unit="reqps", stack=True, desc="Everything the outside world got back: 202 sold, 409 already reserved, 410 sold out, 401 bad token, 429 rate limited, 5xx errors.")
ts("Reservation outcomes / s", [(f'sum by (result) (rate(inventory_reservations_total{R}))', "{{result}}")], 8, 14, 8,
   unit="short", stack=True, desc="What the inventory service decided: reserved, sold_out, already_reserved, error.")
ts("Rate limiter decisions / s", [(f'sum by (result) (rate(gateway_rate_limit_decisions_total{R}))', "{{result}}")], 16, 14, 8,
   unit="short", stack=True, desc="allowed, denied (429) or error (Redis unavailable: the limiter failed open and let the request through).")

row("Latency", 22)
ts("Inventory latency: p50 / p95 / p99", [
    (f'histogram_quantile(0.50, sum by (le) (rate(http_request_duration_seconds_bucket{{job="inventory-service"}}{R})))', "p50"),
    (f'histogram_quantile(0.95, sum by (le) (rate(http_request_duration_seconds_bucket{{job="inventory-service"}}{R})))', "p95"),
    (f'histogram_quantile(0.99, sum by (le) (rate(http_request_duration_seconds_bucket{{job="inventory-service"}}{R})))', "p99")],
   0, 23, 12, unit="s", desc="p95 = 95% of requests finished faster than this. Estimated from histogram buckets, so it's approximate.")
ts("Inventory p95 latency per replica", [(f'histogram_quantile(0.95, sum by (le, replica) (rate(http_request_duration_seconds_bucket{{job="inventory-service"}}{R})))', "{{replica}}")],
   12, 23, 12, unit="s", desc="A slow replica stands out here (try the lb-demo profile).")
ts("p95 latency through Traefik, per service", [(f'histogram_quantile(0.95, sum by (le, service) (rate(traefik_service_request_duration_seconds_bucket{R})))', "{{service}}")],
   0, 31, 12, unit="s", desc="Measured by Traefik: includes the network hop and retries. gateway@docker is roughly what users experience.")
ts("In-flight requests per replica", [('sum by (job, replica) (http_requests_in_flight)', "{{job}} {{replica}}")],
   12, 31, 12, desc="Requests being handled right now. P2C sends new requests to the replica with fewer of these.")

row("Concurrency limiter", 39)
ts("Concurrency limit vs in-flight per replica", [
    ('concurrency_limit{job="inventory-service"}', "limit {{replica}}"),
    ('sum by (replica) (http_requests_in_flight{job="inventory-service"})', "in flight {{replica}}")],
   0, 40, 12, desc="Dashed: each replica's current concurrency limit (adaptive mode moves it between MIN and MAX). "
   "Solid: requests it is handling right now. When in-flight touches the limit, new requests are shed with 503. "
   "In-flight is sampled at each scrape, so short spikes can be missed.",
   overrides=[{"matcher":{"id":"byRegexp","options":"^limit .*"},
               "properties":[{"id":"custom.lineStyle","value":{"fill":"dash","dash":[10,10]}},
                             {"id":"custom.fillOpacity","value":0}]}])
ts("Total in-flight vs Traefik ceiling", [
    ('sum(http_requests_in_flight{job="inventory-service"})', "in flight (all replicas)")],
   12, 40, 12, desc="All inventory replicas together. The red line is the Traefik inFlightReq ceiling "
   "(INVENTORY_MAX_INFLIGHT, default 200): the measured throughput peak.",
   extra={"min":0,"thresholds":{"mode":"absolute","steps":[{"color":"green","value":None},{"color":"red","value":200}]}},
   custom={"thresholdsStyle":{"mode":"line"}})
ts("Shed by replica limiter / s (503)", [(f'sum by (replica) (rate(concurrency_limit_shed_total{R}))', "{{replica}}")],
   0, 48, 12, unit="reqps", desc="Requests a replica rejected with 503 + Retry-After because it was at its concurrency limit.")
ts("Rejected by Traefik ceiling / s (429)", [(f'sum(rate(traefik_service_requests_total{{service="inventory@docker",code="429"}}{R})) or vector(0)', "429/s")],
   12, 48, 12, unit="reqps", desc="Requests Traefik turned away because 200 were already in flight across the inventory service. "
   "These never reach a replica, and carry no Retry-After header.")

row("Health & resources", 56)
ts("Replica health (Traefik health checks)", [('traefik_service_server_up', "{{service}} {{url}}")], 0, 57, 12,
   desc="1 = passing /healthz and receiving traffic, 0 = removed from rotation. Run scripts/crash-replica.sh to see a dip.",
   extra={"min":0,"max":1,"decimals":0})
ts("Scrape status (up)", [('up', "{{job}} {{instance}}")], 12, 57, 12,
   desc="1 = Prometheus could fetch /metrics from this target, 0 = it couldn't.", extra={"min":0,"max":1,"decimals":0})
ts("Kafka messages / s", [(f'sum by (result) (rate(inventory_kafka_messages_total{R}))', "{{result}}")], 0, 65, 8,
   desc="Messages Kafka confirmed (delivered) or rejected (failed), reported by the async writer's completion callback.")
ts("Redis commands / s", [(f'rate(redis_commands_processed_total{R})', "commands/s")], 8, 65, 8, unit="ops")
ts("Redis memory", [('redis_memory_used_bytes', "used")], 16, 65, 8, unit="bytes",
   desc="Grows with reservations (10-minute keys) and active rate-limit buckets.")
ts("Goroutines per replica", [('go_goroutines{job=~"api-gateway|inventory-service"}', "{{job}} {{replica}}")], 0, 73, 12)
ts("Memory per replica (RSS)", [('process_resident_memory_bytes{job=~"api-gateway|inventory-service"}', "{{job}} {{replica}}")], 12, 73, 12, unit="bytes")

dash = {"uid":"flash-sale","title":"Flash Sale","tags":["flash-sale"],"timezone":"browser","schemaVersion":39,
        "refresh":"5s","time":{"from":"now-15m","to":"now"},"editable":True,"graphTooltip":1,"panels":panels,
        "description":"Traffic, load balancing, latency and health of the flash-sale stack."}
out = sys.argv[1] if len(sys.argv) > 1 else OUT
with open(out, "w") as f:
    json.dump(dash, f, indent=2)
    f.write("\n")
print(f"{len(panels)} panels -> {out}")
