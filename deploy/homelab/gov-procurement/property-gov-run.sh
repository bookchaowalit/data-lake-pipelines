#!/usr/bin/env bash
# Daily check, weekly-at-most refresh of official property datasets on the homelab (spec: docs/specs/property-gov.md).
# Thai government hosts often refuse GitHub-hosted runners, so this runs beside the NSO and e-GP captures and
# writes Bronze only. Same checkout and env file as gov-procurement (README.md); counts, keys and error classes only.
set -uo pipefail

# Its own checkout and venv, so the e-GP and NSO jobs (which share ~/jobs/data-lake-pipelines) never see this one
# move the revision under them, even when systemd starts missed runs together.
REPO_DIR="${PROPERTY_GOV_REPO:-$HOME/jobs/data-lake-pipelines-property}"
ENV_FILE="${GOV_PROC_ENV_FILE:-$HOME/.config/gov-procurement/env}"
EXPECTED_ORIGIN="https://github.com/bookchaowalit/data-lake-pipelines.git"
# Each run reports heartbeat `property-gov` (uptime Worker, 26 h): ok:false names the step that failed
# (property-gov:setup, property-gov:degraded, property-gov:exit-<n>, property-marts). A test run on another lake
# (--data-lake-uri) reports nothing.
HEARTBEAT_URL="https://monitor.bookchaowalit.com/heartbeat/property-gov"
REPORT=1
for arg in "$@"; do case "$arg" in --data-lake-uri|--data-lake-uri=*) REPORT=0 ;; esac; done
log() { printf '%s %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*"; }

heartbeat() {
  [ "$REPORT" = 1 ] || return 0
  if [ -z "${HEARTBEAT_TOKEN:-}" ]; then log "heartbeat skipped: no token"; return 1; fi
  # The token goes to curl on stdin (printf is a builtin), never in argv where `ps` would show it.
  printf 'header = "Authorization: Bearer %s"\n' "$HEARTBEAT_TOKEN" \
    | curl -fsS -m 30 -X POST "$HEARTBEAT_URL" --config - \
      -H "Content-Type: application/json" -d "$1" >/dev/null || { log "heartbeat post failed"; return 1; }
}

# finish <exit code> <failed token or empty>: report, then exit with the code.
finish() {
  if [ -z "$2" ]; then heartbeat '{"ok":true,"failed":[]}'; else heartbeat "{\"ok\":false,\"failed\":[\"$2\"]}"; fi
  exit "$1"
}

# Before the env file is read there is no token: those failures cannot report, so the heartbeat goes stale and
# alerts.
fail() { log "failed: $1"; finish 1 property-gov:setup; }

[ -f "$ENV_FILE" ] || fail "env file missing"
[ "$(stat -c %a "$ENV_FILE")" = "600" ] || fail "env file must be mode 600"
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
  *)
    log "property-marts skipped: collector did not run"
    # --help exits 0 and reports nothing; a CLI or setup error (exit 2) is a failed run.
    [ "$code" -eq 0 ] && exit 0
    finish "$code" "property-gov:exit-$code" ;;
esac
marts="$(.venv/bin/python infra/scripts/data_lake/property_marts.py "${lake_args[@]}" 2>/dev/null)"
marts_code=$?
log "property-marts ${marts:-none} exit $marts_code"
case "$code" in
  0) failed="" ;;
  1) failed="property-gov:degraded" ;;
  *) failed="property-gov:exit-$code" ;;
esac
if [ "$marts_code" -ne 0 ]; then
  # Same exit code as before: a marts failure wins.
  finish "$marts_code" "${failed:+$failed\",\"}property-marts"
fi
finish "$code" "$failed"
