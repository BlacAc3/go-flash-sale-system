#!/usr/bin/env bash
# Load ticket stock for an event into Redis.
# Usage: scripts/seed-stock.sh [event_id] [stock]     (defaults: evt-1 100)
# Key format must match the inventory service: ticket:<event_id>:stock
set -euo pipefail

EVENT_ID="${1:-evt-1}"
STOCK="${2:-100}"

docker exec flashsale-redis redis-cli SET "ticket:${EVENT_ID}:stock" "${STOCK}" >/dev/null
echo "ticket:${EVENT_ID}:stock = $(docker exec flashsale-redis redis-cli GET "ticket:${EVENT_ID}:stock")"
