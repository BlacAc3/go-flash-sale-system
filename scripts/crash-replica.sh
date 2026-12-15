#!/usr/bin/env bash
# Crash one running inventory replica from the inside (exit code 2), the way a
# real panic or OOM would. Unlike `docker stop` / `docker kill`, which Docker
# treats as deliberate, this lets the restart policy bring the replica back.
# Requires CHAOS_ENABLED=true on the service (set in build/docker-compose.yml).
# Usage: scripts/crash-replica.sh [container]   (default: first running replica)
set -euo pipefail

cd "$(dirname "$0")/../build"
TARGET="${1:-$(docker compose ps -q --status running inventory-service | head -1)}"
echo ">>> $(date +%T) crashing ${TARGET:0:12}"
docker exec "$TARGET" wget -qO- --post-data= http://localhost:8081/debug/crash >/dev/null 2>&1 || true
