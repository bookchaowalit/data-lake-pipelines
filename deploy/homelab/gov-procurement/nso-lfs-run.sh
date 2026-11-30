#!/usr/bin/env bash
# Daily NSO Labour Force Survey refresh on the homelab (spec: docs/specs/jobs-thai-pay-growth.md, Capture).
# The NSO answers GitHub-hosted runners with errors, so the jobs marts workflow only reads the Bronze copies this
# writes. Same checkout and env file as gov-procurement (README.md); counts, keys and error classes only.
# Heartbeat nso-lfs (uptime Worker, 26 h): ok only when both tables are fresh or a good copy is under a day old.
set -uo pipefail

REPO_DIR="${GOV_PROC_REPO:-$HOME/jobs/data-lake-pipelines}"
ENV_FILE="${GOV_PROC_ENV_FILE:-$HOME/.config/gov-procurement/env}"
EXPECTED_ORIGIN="https://github.com/bookchaowalit/data-lake-pipelines.git"
HEARTBEAT_URL="https://monitor.bookchaowalit.com/heartbeat/nso-lfs"
log() { printf '%s %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*"; }

heartbeat() {
  if [ -z "${HEARTBEAT_TOKEN:-}" ]; then log "heartbeat skipped: no token"; return 1; fi
  # The token goes to curl on stdin (printf is a builtin), never in argv where `ps` would show it.
  printf 'header = "Authorization: Bearer %s"\n' "$HEARTBEAT_TOKEN" \
    | curl -fsS -m 30 -X POST "$HEARTBEAT_URL" --config - \
      -H "Content-Type: application/json" -d "$1" >/dev/null || { log "heartbeat post failed"; return 1; }
}

fail() {
  log "failed: $1"
  heartbeat '{"ok":false,"failed":["nso-lfs"]}'
  exit 1
}

# No env file means no token either: these two cannot report, so the heartbeat goes stale and alerts.
[ -f "$ENV_FILE" ] || { log "failed: env file missing"; exit 1; }
[ "$(stat -c %a "$ENV_FILE")" = "600" ] || { log "failed: env file must be mode 600"; exit 1; }
set -a
# shellcheck source=/dev/null
. "$ENV_FILE"
set +a

[ -d "$REPO_DIR/.git" ] || fail "checkout missing at $REPO_DIR"
[ "$(git -C "$REPO_DIR" remote get-url origin)" = "$EXPECTED_ORIGIN" ] || fail "unexpected origin"
[ -z "$(git -C "$REPO_DIR" status --porcelain)" ] || fail "checkout has local changes"
git -C "$REPO_DIR" fetch --quiet origin main || fail "git fetch"
git -C "$REPO_DIR" checkout --quiet --detach origin/main || fail "git checkout"
log "code $(git -C "$REPO_DIR" rev-parse --short HEAD)"
command -v aws >/dev/null || fail "aws CLI missing (uv tool install awscli)"
cd "$REPO_DIR" || fail "cd"
uv sync --quiet --frozen --no-dev || fail "uv sync"

out="$(.venv/bin/python infra/scripts/data_lake/nso_labour.py 2>/dev/null)"
code=$?
log "nso-lfs ${out:-none} exit $code"
# exit 0: both tables fresh or cached; 1: degraded (fallback copy or none); 2: setup error.
[ "$code" -eq 0 ] || fail "nso_labour exit $code"
heartbeat '{"ok":true,"failed":[]}' || exit 1
