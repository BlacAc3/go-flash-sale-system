#!/usr/bin/env bash
# Start the whole flash-sale system and open the playground.
#
#   scripts/playground.sh          start (or restart) everything, then print the address
#   scripts/playground.sh stop     stop everything
#
# If a port this project needs is already used by another program, the script
# picks the next free one and saves the choice in build/.env, so plain
# `docker compose` commands in build/ keep using the same ports afterwards.
set -euo pipefail

cd "$(dirname "$0")/../build"
ENV_FILE=.env

if ! docker info >/dev/null 2>&1; then
  echo "Docker isn't running. Start Docker, then run this again." >&2
  exit 1
fi

if [[ "${1:-}" == "stop" ]]; then
  docker compose down
  exit 0
fi

# Variable name, default port, what it is for.
PORTS=(
  "PLAYGROUND_HOST_PORT 4000 playground"
  "GATEWAY_HOST_PORT 8080 public API"
  "TRAEFIK_DASHBOARD_HOST_PORT 8090 Traefik dashboard"
  "KAFKA_UI_HOST_PORT 8082 Kafka UI"
  "GRAFANA_HOST_PORT 3000 Grafana"
  "PROMETHEUS_HOST_PORT 9090 Prometheus"
  "REDIS_HOST_PORT 6379 Redis"
  "KAFKA_BROKER_HOST_PORT 9092 Kafka (internal listener)"
  "KAFKA_HOST_PORT 29092 Kafka"
)

# Ports already published by this project's own containers count as free:
# compose reuses them when it recreates the containers.
OURS=" "
for id in $(docker compose ps -q 2>/dev/null); do
  OURS+="$(docker port "$id" | sed -n 's/.*:\([0-9]*\)$/\1/p' | tr '\n' ' ')"
done

in_use() {
  local p=$1
  [[ "$OURS" == *" $p "* ]] && return 1
  # Something answers on this port, so another program holds it.
  (exec 3<>"/dev/tcp/127.0.0.1/$p") 2>/dev/null && return 0
  # Docker can reserve a port without anything answering yet.
  docker ps --format '{{.Ports}}' | grep -Eq "(:|^)$p->" && return 0
  return 1
}

current() { # value saved in .env, if any
  if [[ -f $ENV_FILE ]]; then sed -n "s/^$1=//p" "$ENV_FILE" | tail -1; fi
}

save() { # set NAME=value in .env, keeping every other line
  local name=$1 value=$2
  touch "$ENV_FILE"
  grep -v "^$name=" "$ENV_FILE" > "$ENV_FILE.tmp" || true
  echo "$name=$value" >> "$ENV_FILE.tmp"
  mv "$ENV_FILE.tmp" "$ENV_FILE"
}

TAKEN=" "
for entry in "${PORTS[@]}"; do
  read -r name default label <<< "$entry"
  port=${!name:-$(current "$name")}
  port=${port:-$default}
  start=$port
  while in_use "$port" || [[ "$TAKEN" == *" $port "* ]]; do
    port=$((port + 1))
  done
  if [[ $port != "$start" ]]; then
    echo "Port $start ($label) is used by another program, using $port instead."
  fi
  [[ $port != "$default" || -n "$(current "$name")" ]] && save "$name" "$port"
  export "$name=$port"
  TAKEN+="$port "
done

echo "Building and starting the system. The first run takes a few minutes."
docker compose up -d --build

url="http://localhost:$PLAYGROUND_HOST_PORT"
printf "Waiting for the playground"
for _ in $(seq 1 120); do
  if curl -fs "$url/healthz" >/dev/null 2>&1; then
    printf "\n\nReady. Open %s\n\n" "$url"
    echo "  API:              http://localhost:$GATEWAY_HOST_PORT"
    echo "  Grafana:          http://localhost:$GRAFANA_HOST_PORT"
    echo "  Kafka UI:         http://localhost:$KAFKA_UI_HOST_PORT"
    echo "  Traefik:          http://localhost:$TRAEFIK_DASHBOARD_HOST_PORT"
    echo
    echo "Stop everything with: scripts/playground.sh stop"
    if command -v xdg-open >/dev/null; then xdg-open "$url" >/dev/null 2>&1 &
    elif command -v open >/dev/null; then open "$url" >/dev/null 2>&1 &
    fi
    exit 0
  fi
  printf "."
  sleep 2
done

printf "\n\nThe playground didn't answer within 4 minutes. See what's wrong with:\n"
echo "  cd build && docker compose ps && docker compose logs playground"
exit 1
