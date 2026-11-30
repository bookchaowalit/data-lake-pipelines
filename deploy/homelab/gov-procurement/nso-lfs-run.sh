#!/usr/bin/env bash
# Daily NSO Labour Force Survey refresh on the homelab (spec: docs/specs/jobs-thai-pay-growth.md, Capture).
# The NSO answers GitHub-hosted runners with errors, so the jobs marts workflow only reads the Bronze copies this
# writes. Same checkout and env file as gov-procurement (README.md); counts, keys and error classes only.
set -uo pipefail

REPO_DIR="${GOV_PROC_REPO:-$HOME/jobs/data-lake-pipelines}"
ENV_FILE="${GOV_PROC_ENV_FILE:-$HOME/.config/gov-procurement/env}"
EXPECTED_ORIGIN="https://github.com/bookchaowalit/data-lake-pipelines.git"
log() { printf '%s %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*"; }
fail() { log "failed: $1"; exit 1; }

[ -f "$ENV_FILE" ] || fail "env file missing"
[ "$(stat -c %a "$ENV_FILE")" = "600" ] || fail "env file must be mode 600"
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
exit "$code"
