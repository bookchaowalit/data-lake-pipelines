#!/usr/bin/env bash
# Daily e-GP capture on the homelab (spec: docs/specs/gov-procurement.md, section Runner).
# opend.data.go.th answers 403 to GitHub-hosted runners, and a public repository must not reach a
# self-hosted Actions runner, so this runs as a systemd user timer instead: no workflow or fork PR
# can execute code here. It runs the latest main of the repository (only the owner pushes to main),
# writes Bronze to R2, builds Silver/Gold marts and reports heartbeat gov-procurement (26 h).
#
# Installed copy: ~/.local/bin/gov-procurement-run.sh (outside the checkout, so updating the
# checkout never rewrites the running script). Env file: ~/.config/gov-procurement/env (0600),
# written from Infisical; it is never printed.
set -uo pipefail

REPO_DIR="${GOV_PROC_REPO:-$HOME/jobs/data-lake-pipelines}"
ENV_FILE="${GOV_PROC_ENV_FILE:-$HOME/.config/gov-procurement/env}"
EXPECTED_ORIGIN="https://github.com/bookchaowalit/data-lake-pipelines.git"
HEARTBEAT_URL="https://monitor.bookchaowalit.com/heartbeat/gov-procurement"
log() { printf '%s %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*"; }

heartbeat() {
  local body=$1
  if [ -z "${HEARTBEAT_TOKEN:-}" ]; then log "heartbeat skipped: no token"; return 1; fi
  # The token goes to curl on stdin (printf is a builtin), never in argv where `ps` would show it.
  printf 'header = "Authorization: Bearer %s"\n' "$HEARTBEAT_TOKEN" \
    | curl -fsS -m 30 -X POST "$HEARTBEAT_URL" --config - \
      -H "Content-Type: application/json" -d "$body" >/dev/null || { log "heartbeat post failed"; return 1; }
}

fail() {
  log "failed: $1"
  heartbeat '{"ok":false,"failed":["gov-procurement"]}'
  exit 1
}

# Secrets: refuse a file other users can read.
[ -f "$ENV_FILE" ] || { log "failed: env file missing"; exit 1; }
[ "$(stat -c %a "$ENV_FILE")" = "600" ] || { log "failed: env file must be mode 600"; exit 1; }
set -a
# shellcheck source=/dev/null
. "$ENV_FILE"
set +a

# Code: the latest main of the expected repository, from a clean checkout only.
[ -d "$REPO_DIR/.git" ] || fail "checkout missing at $REPO_DIR"
[ "$(git -C "$REPO_DIR" remote get-url origin)" = "$EXPECTED_ORIGIN" ] || fail "unexpected origin"
[ -z "$(git -C "$REPO_DIR" status --porcelain)" ] || fail "checkout has local changes"
git -C "$REPO_DIR" fetch --quiet origin main || fail "git fetch"
git -C "$REPO_DIR" checkout --quiet --detach origin/main || fail "git checkout"
log "code $(git -C "$REPO_DIR" rev-parse --short HEAD)"

# The lake writes to R2 through the AWS CLI (GitHub-hosted runners ship it; the homelab needs
# `uv tool install awscli`).
command -v aws >/dev/null || fail "aws CLI missing (uv tool install awscli)"
cd "$REPO_DIR" || fail "cd"
uv sync --quiet --frozen --no-dev || fail "uv sync"

out="$(mktemp)"
trap 'rm -f "$out"' EXIT
.venv/bin/python infra/scripts/data_lake/gov_procurement.py --require-cloud >"$out" 2>/dev/null
code=$?
# Status, counts and manifest keys only.
summary="$(jq -c '{status, error, detail, years, requests, truncated, incomplete_slices, rejected, records, datasets}' "$out" 2>/dev/null)"
missing_summary="none (capture printed no JSON)"
log "summary ${summary:-$missing_summary}"
log "capture exit $code"

[ "$code" -eq 0 ] || fail "capture exit $code"

# Silver → dbt marts → Gold (docs/specs/gov-procurement.md, Silver and Gold); a rerun over
# unchanged inputs writes nothing. Counts and the run id only; dbt output stays out of the log.
marts="$(.venv/bin/python infra/scripts/data_lake/gov_procurement_marts.py 2>/dev/null)"
marts_code=$?
log "marts ${marts:-none} exit $marts_code"
[ "$marts_code" -eq 0 ] || fail "marts exit $marts_code"

heartbeat '{"ok":true,"failed":[]}' || exit 1
