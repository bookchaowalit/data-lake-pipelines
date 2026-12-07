# Cloud costs into Bronze (WSL workstation)

Lands the daily result of the cloud cost check (platform-cloud-api `adapters/cloud_cost_check.py`,
`~/.local/state/cloud-cost-check/<date>.json`) in Bronze, `domain=finops`, `source=cloud-cost-check`.
Spec: `docs/specs/cloud-costs.md`. It runs on the WSL workstation because the result files live there.

## Install (WSL, as the owner)

```bash
uv tool install awscli                       # storage.py writes to R2 with the AWS CLI
git clone git@github.com:bookchaowalit/data-lake-pipelines.git ~/jobs/data-lake-pipelines-cloud-costs
install -m 755 deploy/workstation/cloud-costs/cloud-costs-run.sh ~/.local/bin/
install -m 644 deploy/workstation/cloud-costs/cloud-costs-capture.{service,timer} ~/.config/systemd/user/
systemctl --user daemon-reload && systemctl --user enable --now cloud-costs-capture.timer
```

Credentials: Infisical `/job-data` (`JOB_DATA_R2_*`, `JOB_DATA_S3_ENDPOINT`, `JOB_DATA_LAKE_URI`), read
inside `infisical run` with the workstation login. Nothing is stored on disk.

## Run by hand

```bash
systemctl --user start cloud-costs-capture.service; journalctl --user -u cloud-costs-capture -n 20
cloud-costs-run.sh --days 30      # backfill: every result file of the last 30 days
```

A failed run leaves the unit failed; the hourly `workstation-cron` heartbeat (ai-stack) names it as
`unit:cloud-costs-capture`, and the uptime Worker alerts.
