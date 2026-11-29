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

First, the heartbeat receiver must know the job, or every run is recorded as failed and a failed run raises no
alert: deploy `platform-uptime-worker` with the `jobs-weekly-report` target (`src/targets.ts`; branch
`feat/jobs-weekly-report-heartbeat` until merged) and confirm the deploy with `npx wrangler deployments list`
there. Only then enable the timer below. The public `/status` does not list job names and an unknown name
also answers 401 without a token, so the check of the receiver is the first run's log: it must not say
`heartbeat post failed` (`journalctl --user -u jobs-weekly-report -n 5`).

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

## Skills profile (monthly skill-gap block)

Spec: `docs/specs/jobs-skill-gap.md`. The first report of each month adds a skill-gap message that marks the
tags asked for in jobs open to Thailand against the owner's skills profile. The profile is personal, so it lives
only on the homelab, never in this public repository:

```bash
# jobs_weekly_report.py itself uses ~/.config/jobs-weekly-report/skills.json whenever it exists, for the timer and a
# --dry-run alike (nothing goes into the env file rebuilt from Infisical, and the installed wrapper needs no update). Upload to a 600 temp file, check it with the runner's own loader, and only then rename it
# into place: a failed copy or a bad file never reaches the timer.
ssh $H 'mkdir -p -m 700 ~/.config/jobs-weekly-report && install -m 600 /dev/null ~/.config/jobs-weekly-report/skills.json.new'
scp -q <local profile.json> $H:.config/jobs-weekly-report/skills.json.new
ssh $H 'cd ~/jobs/data-lake-pipelines && .venv/bin/python -c "import sys; sys.path[:0] = [\"infra/scripts\", \"infra/scripts/data_lake\"]; import jobs_weekly_report as r; r.load_profile(sys.argv[1])" ~/.config/jobs-weekly-report/skills.json.new && chmod 600 ~/.config/jobs-weekly-report/skills.json.new && mv -f ~/.config/jobs-weekly-report/skills.json.new ~/.config/jobs-weekly-report/skills.json'
```

Format: `{"have": ["python", "node.js|nodejs"], "some": ["aws"]}`. Without the file the block lists demand unmarked;
`JOBS_SKILLS_PROFILE` in the env file overrides the path. A broken file fails the run (`BadSkillsProfile`, heartbeat
`ok:false`) before anything is sent.

## Operate

- Logs: `ssh $H 'journalctl --user -u jobs-weekly-report -n 20 --no-pager'` (counts and keys only).
- Heartbeat `jobs-weekly-report` (uptime Worker, 192 h): a failed run (no Gold, a Gold without
  `jobs_remote_access_weekly`, no postings in the week, lake write or Telegram failure) posts `ok:false`
  and alerts at once; a week already sent is a no-op that still reports ok.
- Send again in the same week: run the script with `--force` (the saved objects are write-once; a rerun
  with the same Gold is a no-op, with newer Gold it fails on the conflict rather than replace a sent week).
