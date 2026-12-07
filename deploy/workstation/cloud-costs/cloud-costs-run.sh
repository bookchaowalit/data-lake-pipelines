#!/usr/bin/env bash
# Land the daily cloud cost check results in Bronze on R2 (spec: docs/specs/cloud-costs.md).
# WSL workstation, systemd user timer cloud-costs-capture.timer (08:45, after cloud-cost-check at 08:30).
# Its own checkout, detached at origin/main on every run, so the owner's working clones never move.
# A failed run leaves the unit failed; the hourly workstation heartbeat (`workstation-cron`, ai-stack)
# reports it as unit:cloud-costs-capture. Counts, keys and error classes only; no secret is printed.
set -euo pipefail

REPO_DIR="${CLOUD_COSTS_REPO:-$HOME/jobs/data-lake-pipelines-cloud-costs}"
EXPECTED_ORIGIN="git@github.com:bookchaowalit/data-lake-pipelines.git"
log() { printf '%s cloud-costs %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*"; }
fail() { log "failed: $1"; exit 1; }

# INFISICAL_PROJECT_ID for `infisical run` under systemd.
[ -r "$HOME/.config/solo-empire/environment.sh" ] && . "$HOME/.config/solo-empire/environment.sh"
export PATH="$HOME/.local/bin:$PATH"
command -v infisical >/dev/null || fail "infisical CLI missing"
command -v aws >/dev/null || fail "aws CLI missing (uv tool install awscli)"
command -v uv >/dev/null || fail "uv missing"

[ -d "$REPO_DIR/.git" ] || fail "checkout missing at $REPO_DIR (git clone $EXPECTED_ORIGIN $REPO_DIR)"
[ "$(git -C "$REPO_DIR" remote get-url origin)" = "$EXPECTED_ORIGIN" ] || fail "unexpected origin"
[ -z "$(git -C "$REPO_DIR" status --porcelain)" ] || fail "checkout has local changes"
git -C "$REPO_DIR" fetch --quiet origin main || fail "git fetch"
git -C "$REPO_DIR" checkout --quiet --detach origin/main || fail "git checkout"
log "code $(git -C "$REPO_DIR" rev-parse --short HEAD)"
cd "$REPO_DIR"
uv sync --quiet --frozen --no-dev || fail "uv sync"

# R2 credentials and the lake URI come from Infisical /job-data (same as the homelab captures), mapped to
# the names the AWS CLI and storage.py read. They stay in this process tree's environment.
# shellcheck disable=SC2016  # expanded by the inner shell, inside `infisical run`
infisical run --silent --path /job-data -- bash -c '
  export AWS_ACCESS_KEY_ID="${JOB_DATA_R2_ACCESS_KEY_ID:-}" AWS_SECRET_ACCESS_KEY="${JOB_DATA_R2_SECRET_ACCESS_KEY:-}"
  export AWS_ENDPOINT_URL="${JOB_DATA_S3_ENDPOINT:-}" SOLO_EMPIRE_DATA_LAKE_URI="${JOB_DATA_LAKE_URI:-}"
  export AWS_DEFAULT_REGION=auto DATA_LAKE_CLOUD_WRITE_ENABLED=true
  exec .venv/bin/python infra/scripts/data_lake/cloud_costs.py --require-cloud "$@"
' _ "$@"
