#!/usr/bin/env bash
# Run tools/lbtest inside the compose network, against Traefik directly.
# Usage: scripts/lb-test.sh [lbtest flags]     e.g. scripts/lb-test.sh -n 1000 -c 50
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
# The network name is prefixed with the compose project name (e.g. build_flashsale-net),
# so read it from the running Traefik container instead of hard-coding it.
NETWORK="$(docker inspect -f '{{range $name, $_ := .NetworkSettings.Networks}}{{$name}}{{end}}' flashsale-traefik)"

docker run --rm --network "$NETWORK" \
  -v "$ROOT/tools/lbtest:/src:ro" -w /src \
  -v flashsale-lbtest-gocache:/root/.cache/go-build \
  -e GOWORK=off -e GOFLAGS=-buildvcs=false \
  golang:1.26-alpine go run . "$@"
