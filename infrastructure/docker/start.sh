#!/usr/bin/env sh
set -eu

repo_root="$(CDPATH= cd -- "$(dirname -- "$0")/../.." && pwd)"
cd "$repo_root"

if [ ! -f .env ]; then
  echo "Missing .env. Copy .env.example to .env and set local passwords first." >&2
  exit 1
fi

if [ "${1:-}" = "benchmark" ]; then
  docker compose --env-file .env -f compose.yaml -f compose.benchmark.yaml \
    --profile benchmark up -d --build --wait --wait-timeout 900
elif [ "$#" -eq 0 ] || [ "${1:-}" = "dev" ]; then
  docker compose --env-file .env -f compose.yaml --profile dev \
    up -d --build --wait --wait-timeout 900
else
  echo "Usage: $0 [dev|benchmark]" >&2
  exit 2
fi
