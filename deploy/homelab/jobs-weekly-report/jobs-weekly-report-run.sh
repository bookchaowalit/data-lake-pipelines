#!/usr/bin/env bash
# Weekly Thai remote-jobs report on Telegram (spec: docs/specs/jobs-weekly-report.md). Runs from the
# checkout the gov-procurement capture keeps on the latest main (no fetch here) with the same env file
# (/job-data, /telegram, /monitoring), reads the newest jobs Gold, keeps report.json + post.md write-once in
# the lake and sends through the notification bot. Reports heartbeat jobs-weekly-report (8 days).
# Installed as ~/.local/bin/jobs-weekly-report-run.sh.
set -uo pipefail

REPO_DIR="${JOBS_REPORT_REPO:-$HOME/jobs/data-lake-pipelines}"
ENV_FILE="${JOBS_REPORT_ENV_FILE:-$HOME/.config/gov-procurement/env}"
HEARTBEAT_URL="https://monitor.bookchaowalit.com/heartbeat/jobs-weekly-report"
log() { printf '%s %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*"; }

heartbeat() {
  if [ -z "${HEARTBEAT_TOKEN:-}" ]; then log "heartbeat skipped: no token"; return 1; fi
  curl -fsS -m 30 -X POST "$HEARTBEAT_URL" \
    -H "Authorization: Bearer $HEARTBEAT_TOKEN" -H "Content-Type: application/json" \
    -d "$1" >/dev/null || { log "heartbeat post failed"; return 1; }
}

[ -f "$ENV_FILE" ] || { log "failed: env file missing"; exit 1; }
[ "$(stat -c %a "$ENV_FILE")" = "600" ] || { log "failed: env file must be mode 600"; exit 1; }
set -a
# shellcheck source=/dev/null
. "$ENV_FILE"
set +a
# The skills profile has its own file, outside the env file rebuilt from Infisical: it is used whenever it
# exists (docs/specs/jobs-skill-gap.md), unless the env file names another one.
SKILLS_PROFILE="$HOME/.config/jobs-weekly-report/skills.json"
if [ -z "${JOBS_SKILLS_PROFILE:-}" ] && [ -f "$SKILLS_PROFILE" ]; then export JOBS_SKILLS_PROFILE="$SKILLS_PROFILE"; fi

EXPECTED_ORIGIN="https://github.com/bookchaowalit/data-lake-pipelines.git"
fail() { log "failed: $1"; heartbeat '{"ok":false,"failed":["jobs-weekly-report"]}'; exit 1; }
cd "$REPO_DIR" || fail "checkout missing"
# Same rules as the gov-procurement run that keeps this checkout: our origin, no local changes.
[ "$(git -C "$REPO_DIR" remote get-url origin)" = "$EXPECTED_ORIGIN" ] || fail "unexpected origin"
[ -z "$(git -C "$REPO_DIR" status --porcelain)" ] || fail "checkout has local changes"
command -v aws >/dev/null || fail "aws CLI missing"
summary="$(.venv/bin/python infra/scripts/data_lake/jobs_weekly_report.py 2>/dev/null)"
code=$?
log "code $(git rev-parse --short HEAD) summary ${summary:-none} exit $code"
if [ "$code" -eq 0 ]; then
  heartbeat '{"ok":true,"failed":[]}' || exit 1
else
  heartbeat '{"ok":false,"failed":["jobs-weekly-report"]}'
  exit 1
fi
