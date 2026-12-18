#!/usr/bin/env sh
set -eu

repo_root="$(CDPATH= cd -- "$(dirname -- "$0")/../.." && pwd)"
cd "$repo_root"

if [ "${1:-}" = "benchmark" ]; then
  docker compose --env-file .env -f compose.yaml -f compose.benchmark.yaml \
    --profile benchmark down
elif [ "$#" -eq 0 ] || [ "${1:-}" = "dev" ]; then
  docker compose --env-file .env -f compose.yaml --profile dev down
else
  echo "Usage: $0 [dev|benchmark]" >&2
  exit 2
fi
