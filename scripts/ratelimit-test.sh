#!/usr/bin/env bash
# Fire N requests at the gateway as fast as possible from one client IP and
# tally the status codes and which gateway replica answered each one.
# With RATE_LIMIT_BURST=20 you should see ~20 allowed in total, no matter
# how many gateway replicas there are.
# Usage: scripts/ratelimit-test.sh [requests] [port]   (defaults: 60 8080)
set -euo pipefail

N="${1:-60}"
PORT="${2:-${GATEWAY_HOST_PORT:-8080}}"
DIR="$(cd "$(dirname "$0")" && pwd)"
TMP="$(mktemp -d)"; trap 'rm -rf "$TMP"' EXIT

for i in $(seq 1 "$N"); do
  (
    TOKEN="$(python3 "$DIR/make-token.py" "rl-$$-$i")"
    curl -s -o /dev/null -D - -X POST "http://localhost:${PORT}/api/v1/tickets/reserve" \
      -H "Authorization: Bearer ${TOKEN}" -H 'Content-Type: application/json' \
      -d '{"event_id":"evt-1","ticket_count":1,"amount_cents":5000}' > "$TMP/$i"
  ) &
done
wait

echo "Status codes:"
grep -h '^HTTP' "$TMP"/* | awk '{print "  " $2}' | sort | uniq -c
echo "Answered by gateway replica:"
grep -hi '^X-Gateway-Instance' "$TMP"/* | tr -d '\r' | awk '{print "  " $2}' | sort | uniq -c
