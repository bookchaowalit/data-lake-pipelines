#!/usr/bin/env bash
# Weekly Thai digest of e-GP contracts on Telegram (spec: docs/specs/gov-procurement.md, section
# Digest). Runs from the checkout the daily capture keeps on the latest main (no fetch here), reads
# the committed Bronze batches on R2 and sends through the notification bot. Reports heartbeat
# gov-procurement-digest (8 days). Installed as ~/.local/bin/gov-procurement-digest-run.sh.
set -uo pipefail

REPO_DIR="${GOV_PROC_REPO:-$HOME/jobs/data-lake-pipelines}"
ENV_FILE="${GOV_PROC_ENV_FILE:-$HOME/.config/gov-procurement/env}"
HEARTBEAT_URL="https://monitor.bookchaowalit.com/heartbeat/gov-procurement-digest"
log() { printf '%s %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*"; }

heartbeat() {
  if [ -z "${HEARTBEAT_TOKEN:-}" ]; then log "heartbeat skipped: no token"; return 1; fi
  # The token goes to curl on stdin (printf is a builtin), never in argv where `ps` would show it.
  printf 'header = "Authorization: Bearer %s"\n' "$HEARTBEAT_TOKEN" \
    | curl -fsS -m 30 -X POST "$HEARTBEAT_URL" --config - \
      -H "Content-Type: application/json" -d "$1" >/dev/null || { log "heartbeat post failed"; return 1; }
}

[ -f "$ENV_FILE" ] || { log "failed: env file missing"; exit 1; }
[ "$(stat -c %a "$ENV_FILE")" = "600" ] || { log "failed: env file must be mode 600"; exit 1; }
set -a
# shellcheck source=/dev/null
. "$ENV_FILE"
set +a

cd "$REPO_DIR" || { log "failed: checkout missing"; heartbeat '{"ok":false,"failed":["gov-procurement-digest"]}'; exit 1; }
command -v aws >/dev/null || { log "failed: aws CLI missing"; heartbeat '{"ok":false,"failed":["gov-procurement-digest"]}'; exit 1; }
summary="$(.venv/bin/python infra/scripts/data_lake/gov_procurement_digest.py 2>/dev/null)"
code=$?
log "code $(git rev-parse --short HEAD) summary ${summary:-none} exit $code"
if [ "$code" -eq 0 ]; then
  heartbeat '{"ok":true,"failed":[]}' || exit 1
else
  heartbeat '{"ok":false,"failed":["gov-procurement-digest"]}'
  exit 1
fi
