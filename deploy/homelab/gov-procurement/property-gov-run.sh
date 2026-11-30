#!/usr/bin/env bash
# Daily check, weekly-at-most refresh of official property datasets on the homelab (spec: docs/specs/property-gov.md).
# Thai government hosts often refuse GitHub-hosted runners, so this runs beside the NSO and e-GP captures and
# writes Bronze only. Same checkout and env file as gov-procurement (README.md); counts, keys and error classes only.
# Heartbeat property-gov (uptime Worker, 26 h), scheduled runs on the default lake only: ok unless a dataset has no
# copy at all, the marts failed or setup failed. A source that answered badly while a good copy exists (fallback)
# is retried the next day and does not alert.
set -uo pipefail

# Its own checkout and venv, so the e-GP and NSO jobs (which share ~/jobs/data-lake-pipelines) never see this one
# move the revision under them, even when systemd starts missed runs together.
REPO_DIR="${PROPERTY_GOV_REPO:-$HOME/jobs/data-lake-pipelines-property}"
ENV_FILE="${GOV_PROC_ENV_FILE:-$HOME/.config/gov-procurement/env}"
EXPECTED_ORIGIN="https://github.com/bookchaowalit/data-lake-pipelines.git"
HEARTBEAT_URL="https://monitor.bookchaowalit.com/heartbeat/property-gov"
log() { printf '%s %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*"; }

# A run aimed at another lake (--data-lake-uri) is a test: it never reports.
# Only the systemd unit reports (PROPERTY_GOV_HEARTBEAT=1 in property-gov.service): a run by hand never does.
report="${PROPERTY_GOV_HEARTBEAT:-0}"
for arg in "$@"; do case "$arg" in --data-lake-uri|--data-lake-uri=*|-h|--help) report=0 ;; esac; done

heartbeat() {
  [ "$report" -eq 1 ] || return 0
  if [ -z "${HEARTBEAT_TOKEN:-}" ]; then log "heartbeat skipped: no token"; return 1; fi
  # The token goes to curl on stdin (printf is a builtin), never in argv where `ps` would show it.
  printf 'header = "Authorization: Bearer %s"\n' "$HEARTBEAT_TOKEN" \
    | curl -fsS -m 30 -X POST "$HEARTBEAT_URL" --config - \
      -H "Content-Type: application/json" -d "$1" >/dev/null || { log "heartbeat post failed"; return 1; }
}

fail() {
  log "failed: $1"
  heartbeat "{\"ok\":false,\"failed\":[\"${2:-property-gov}\"]}"
  exit 1
}

# No env file means no token either: these two cannot report, so the heartbeat goes stale and alerts.
[ -f "$ENV_FILE" ] || { log "failed: env file missing"; exit 1; }
[ "$(stat -c %a "$ENV_FILE")" = "600" ] || { log "failed: env file must be mode 600"; exit 1; }
set -a
# shellcheck source=/dev/null
. "$ENV_FILE"
set +a

# One run at a time: a second run (a catch-up after downtime, or a manual start) waits for the first.
# A fixed path, not $XDG_RUNTIME_DIR: an SSH shell and the systemd user service must share one lock file.
LOCK_DIR="$HOME/.cache"
mkdir -p "$LOCK_DIR"
exec 9>"$LOCK_DIR/property-gov.lock"
flock -w 1200 9 || fail "another property-gov run holds the lock"

[ -d "$REPO_DIR/.git" ] || fail "checkout missing at $REPO_DIR"
[ "$(git -C "$REPO_DIR" remote get-url origin)" = "$EXPECTED_ORIGIN" ] || fail "unexpected origin"
[ -z "$(git -C "$REPO_DIR" status --porcelain)" ] || fail "checkout has local changes"
git -C "$REPO_DIR" fetch --quiet origin main || fail "git fetch"
git -C "$REPO_DIR" checkout --quiet --detach origin/main || fail "git checkout"
log "code $(git -C "$REPO_DIR" rev-parse --short HEAD)"
command -v aws >/dev/null || fail "aws CLI missing (uv tool install awscli)"
cd "$REPO_DIR" || fail "cd"
uv sync --quiet --frozen --no-dev || fail "uv sync"

# Extra arguments (for example --force for a manual refresh) go to the collector, inside the lock.
out="$(.venv/bin/python infra/scripts/data_lake/property_gov.py "$@" 2>/dev/null)"
code=$?
log "property-gov ${out:-none} exit $code"

# Bronze → dbt marts → Gold (docs/specs/property-marts.md). It runs after a degraded capture too: the marts use
# the newest good copy of each dataset, and a replay of unchanged copies writes nothing.
# Only the lake URI is shared with the collector (a test run on another lake must build Gold there too);
# collector flags such as --force are not passed on.
lake_args=()
prev=""
for arg in "$@"; do
  case "$arg" in
    --data-lake-uri=*) lake_args=("$arg") ;;
  esac
  [ "$prev" = "--data-lake-uri" ] && lake_args=(--data-lake-uri "$arg")
  prev="$arg"
done
# Only after a real collector run (status ok or degraded): --help or a CLI error publishes nothing.
case "$out" in
  *'"status": "ok"'*|*'"status": "degraded"'*) ;;
  *) [ "$report" -eq 1 ] && fail "collector did not run (exit $code)" property-gov
     log "property-marts skipped: collector did not run"; exit "$code" ;;
esac
marts="$(.venv/bin/python infra/scripts/data_lake/property_marts.py "${lake_args[@]}" 2>/dev/null)"
marts_code=$?
log "property-marts ${marts:-none} exit $marts_code"
[ "$marts_code" -eq 0 ] || fail "property_marts exit $marts_code" property-marts
# A dataset with no copy at all is a real gap; a fallback copy is retried tomorrow.
case "$out" in *'"status": "missing"'*) fail "a dataset has no copy" property-gov ;; esac
heartbeat '{"ok":true,"failed":[]}' || exit 1
exit 0
