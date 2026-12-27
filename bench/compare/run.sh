#!/usr/bin/env bash
# Runs the comparison for one system on a fresh stack, then removes the stack.
#   bench/compare/run.sh lightkeel|temporal|hatchet [driver flags...]
# Results go to bench/compare/results/<system>.json. See README.md.
set -euo pipefail
cd "$(dirname "$0")"
system="$1"
shift
compose() { docker compose -f ../../docker/compose.compare.yml -p lightkeel-compare --profile "$system" "$@"; }

compose down -v >/dev/null 2>&1 || true
compose up -d >/dev/null
finish() {
  # Say whether a container was killed for memory or restarted during the run.
  for c in $(compose ps -aq); do
    docker inspect -f '{{.Name}} oom_killed={{.State.OOMKilled}} restarts={{.RestartCount}} status={{.State.Status}}' "$c"
  done
  compose down -v >/dev/null 2>&1 || true
}
trap finish EXIT

ready() {
  case "$system" in
    lightkeel) curl -sf -o /dev/null http://127.0.0.1:18080/readyz ;;
    temporal) docker exec lightkeel-compare-temporal-1 tctl --address temporal:7233 cluster health 2>/dev/null | grep -q SERVING \
      && docker exec lightkeel-compare-temporal-1 tctl --address temporal:7233 --namespace default namespace describe >/dev/null 2>&1 ;;
    hatchet) curl -sf -o /dev/null http://127.0.0.1:8888/api/ready ;;
  esac
}
for _ in $(seq 180); do ready && break; sleep 1; done
ready || { echo "$system did not get ready"; compose logs --tail 50; exit 1; }

if [ "$system" = hatchet ]; then
  HATCHET_CLIENT_TOKEN=$(docker exec lightkeel-compare-hatchet-1 sh -c \
    'cd / && ./hatchet-admin token create --config ./config --tenant-id 707d0855-80ab-4e1f-a156-f1c4546cbf52 --name bench' | tail -1)
  export HATCHET_CLIENT_TOKEN
fi

mkdir -p results
go run . -system "$system" -out "results/$system.json" "$@"
