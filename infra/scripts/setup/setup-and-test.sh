#!/usr/bin/env bash
# One command from a fresh clone: install the locked runtimes, then run every test in the repository.
#
#   bash infra/scripts/setup/setup-and-test.sh
#
# Needs uv, Node.js 24 with npm, jq, and Docker. The database tests always get a throwaway
# Postgres container, never one from the environment: they drop schemas and change server roles.
# Every test file runs even after a failure; the exit code is 1 when any of them failed.
# Tests that need something a clone does not have (a product repository, Windows) skip. Skips do not
# fail the command, but each one is printed with its reason and counted in the last line.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../../.."

# Same image as the x-lakehouse job in .github/workflows/ci.yml.
POSTGRES_IMAGE="postgres:17-alpine@sha256:266d3c257594e195b309ae9d1805e54c788f1d7b375f56bf6c367aac6c917e7b"

need() {
  command -v "$1" >/dev/null 2>&1 || { echo "ERROR: $1 is required ($2)" >&2; exit 2; }
}
need uv "https://docs.astral.sh/uv/"
need npm "Node.js 24, for workers/meta-capture"
need jq "the hf-trending workflow tests skip without it"
need docker "throwaway Postgres for the database tests"

echo "== Install"
uv sync --frozen --all-extras --python 3.12
npm --prefix workers/meta-capture ci --no-audit --no-fund

log="$(mktemp)"
container=""
cleanup() {
  rm -f "$log"
  if [[ -n "$container" ]]; then docker rm -fv "$container" >/dev/null; fi
}
trap cleanup EXIT

container="$(docker run -d -e POSTGRES_PASSWORD=t -p 127.0.0.1::5432 "$POSTGRES_IMAGE")"
# -h: the image's first start listens on the socket only, so TCP means the real server is up.
for _ in $(seq 60); do
  if docker exec "$container" pg_isready -q -h 127.0.0.1 -U postgres; then break; fi
  sleep 1
done
docker exec "$container" pg_isready -h 127.0.0.1 -U postgres
X_LAKE_TEST_DB_URL="postgresql://postgres:t@$(docker port "$container" 5432/tcp)/postgres"
export X_LAKE_TEST_DB_URL
# libpq takes what a URL leaves out from PG* variables: PGHOSTADDR alone would send the tests to another server.
unset "${!PG@}"
# UV_ENV_FILE would make `uv run` load a .env file that can put those settings back.
export UV_NO_ENV_FILE=1
# The multi-engine test starts its own container when this is unset.
unset LAKE_LAB_POSTGRES_DSN
# Runtime-dependent tests fail instead of skip, as in CI.
export SOLO_EMPIRE_CI=1

failed=()
count=0
skipped=0
run() {
  local name="$1" status=0 skips
  shift
  count=$((count + 1))
  "$@" >"$log" 2>&1 || status=$?
  # unittest ends with a line such as "OK (skipped=2)" or "FAILED (failures=1, skipped=2)"; its -v output has the reasons.
  skips="$(sed -nE 's/^(OK|FAILED) \(.*skipped=([0-9]+).*/\2/p' "$log" | tail -n 1)"
  skipped=$((skipped + ${skips:-0}))
  if ((status == 0)); then
    if [[ -n "$skips" ]]; then
      echo "SKIP $name ($skips skipped)"
      sed -nE "s/^.*(skipped ['\"].*)/\1/p" "$log" | sort | uniq -c
    else
      echo "ok   $name"
    fi
  else
    echo "FAIL $name"
    cat "$log"
    failed+=("$name")
  fi
}

echo "== Test"
for t in infra/tests/*/*_test.py; do
  run "$t" uv run --no-sync --python 3.12 python "$t" -v
done
run "workers/meta-capture typecheck" npm --prefix workers/meta-capture run typecheck
run "workers/meta-capture test" npm --prefix workers/meta-capture test

if ((${#failed[@]})); then
  echo "== ${#failed[@]} of $count failed:"
  printf '  %s\n' "${failed[@]}"
elif ((skipped)); then
  echo "== None of $count failed"
else
  echo "== All $count passed"
fi
if ((skipped)); then
  echo "== Tests that were skipped and did not run: $skipped (reasons above)"
fi
((${#failed[@]} == 0))
