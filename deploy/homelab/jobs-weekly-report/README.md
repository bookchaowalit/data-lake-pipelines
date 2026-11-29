# jobs-weekly-report on the homelab (systemd user timer)

Spec: `docs/specs/jobs-weekly-report.md`. It rides on the gov-procurement install
(`deploy/homelab/gov-procurement/README.md`): same Fedora homelab user, same clean checkout
`~/jobs/data-lake-pipelines` (the daily gov-procurement run keeps it on the latest `main` and its venv
synced), same env file `~/.config/gov-procurement/env` (it already holds the `/job-data` lake keys with
write enabled, the `/telegram` notification bot and the `/monitoring` heartbeat token). Nothing new to
store.

| File | Installed as |
|---|---|
| `jobs-weekly-report-run.sh` | `~/.local/bin/` (0755) |
| `jobs-weekly-report.service`, `jobs-weekly-report.timer` | `~/.config/systemd/user/` |

## Install or update (from the workstation)

```bash
eval "$(ssh-agent -s)"; ssh-add ~/.ssh/homelab_ed25519
H=bookchaowalit@192.168.152.12
D=deploy/homelab/jobs-weekly-report
scp -q $D/jobs-weekly-report-run.sh $H:.local/bin/ && ssh $H 'chmod 755 ~/.local/bin/jobs-weekly-report-run.sh'
scp -q $D/jobs-weekly-report.service $D/jobs-weekly-report.timer $H:.config/systemd/user/
ssh $H 'systemctl --user daemon-reload && systemctl --user enable --now jobs-weekly-report.timer'
```

Preview without sending or saving:
`ssh $H 'cd ~/jobs/data-lake-pipelines && set -a && . ~/.config/gov-procurement/env && .venv/bin/python infra/scripts/data_lake/jobs_weekly_report.py --dry-run'`.

## Operate

- Logs: `ssh $H 'journalctl --user -u jobs-weekly-report -n 20 --no-pager'` (counts and keys only).
- Heartbeat `jobs-weekly-report` (uptime Worker, 192 h): a failed run (no Gold, a Gold without
  `jobs_remote_access_weekly`, no postings in the week, lake write or Telegram failure) posts `ok:false`
  and alerts at once; a week already sent is a no-op that still reports ok.
- Send again in the same week: run the script with `--force` (the saved objects are write-once; a rerun
  with the same Gold is a no-op, with newer Gold it fails on the conflict rather than replace a sent week).
