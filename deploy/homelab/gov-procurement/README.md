# gov-procurement on the homelab (systemd user timer)

Why here: opend.data.go.th answers HTTP 403 to GitHub-hosted runners, and this public repository
must not reach a self-hosted Actions runner (a fork PR job could run on it). So the capture runs as a
systemd **user** timer on the Fedora homelab (192.168.152.12, user `bookchaowalit`), outside GitHub
Actions. Owner decision 2026-11-29. Spec: `docs/specs/gov-procurement.md`.

| File | Installed as |
|---|---|
| `gov-procurement-run.sh`, `gov-procurement-digest-run.sh`, `nso-lfs-run.sh`, `property-gov-run.sh` | `~/.local/bin/` (0755) |
| `gov-procurement{,-digest}.service`, `gov-procurement{,-digest}.timer`, `nso-lfs.{service,timer}`, `property-gov.{service,timer}` | `~/.config/systemd/user/` |
| env file (from Infisical) | `~/.config/gov-procurement/env` (0600) |
| checkout | `~/jobs/data-lake-pipelines` (clean, `origin` = this repository, detached at `origin/main`) |

The script refuses an env file that is not mode 600, a checkout with local changes or another
origin, then fetches `main`, runs `uv sync --frozen --no-dev` and the capture with
`--require-cloud`, then the Silver/Gold marts (`gov_procurement_marts.py`, dbt in the same venv),
logs counts only and posts heartbeat `gov-procurement` (uptime Worker, 26 h). 

## NSO Labour Force Survey tables (jobs Thai pay × growth)

`nso-lfs.timer` (daily 05:10 Asia/Bangkok) runs `nso-lfs-run.sh`: the same checkout and env file, then
`nso_labour.py`, which refreshes the two NSO tables in Bronze (at most one request a day each; the NSO refuses
GitHub-hosted runners too, so the jobs marts workflow only reads these copies). Its own unit and 10-minute timeout
keep it apart from the e-GP run. It posts heartbeat `nso-lfs` (uptime Worker, 26 h): ok:false when the NSO
answered badly and the old Bronze copy was used, or when there is no copy. Spec: `docs/specs/jobs-thai-pay-growth.md`. Install with the files below, then
`systemctl --user enable --now nso-lfs.timer`; a manual refresh inside 24 h:
`ssh $H 'cd ~/jobs/data-lake-pipelines && set -a && . ~/.config/gov-procurement/env && .venv/bin/python infra/scripts/data_lake/nso_labour.py --force'`.

## Official property datasets (property agency)

`property-gov.timer` (daily 05:40 Asia/Bangkok; each source is asked at most once a week) runs `property-gov-run.sh`: the same checkout and env
file, then `property_gov.py`, which refreshes the Treasury Department condo and building appraisal
files and the NHIC housing transfer table in Bronze, then `property_marts.py`, which builds the Gold marts
(`docs/specs/property-marts.md`). It asks each dataset at most once a week, reads
robots.txt first and keeps its Crawl-Delay. It has its own checkout and venv
(`~/jobs/data-lake-pipelines-property`) so it never moves the revision under the e-GP and NSO jobs, and a
`flock` so two runs never overlap. It posts heartbeat `property-gov` (uptime Worker, 26 h, alerts after two
failed runs in a row): ok:false names the step (`property-gov:degraded`, `property-gov:exit-<n>`,
`property-gov:setup`, `property-marts`); a test run with `--data-lake-uri` reports nothing.
Spec: `docs/specs/property-gov.md`. Install with the commands below.
For a manual refresh inside the week, go through the wrapper so the lock applies:
`ssh $H '~/.local/bin/property-gov-run.sh --force'`.

```bash
ssh $H '[ -d ~/jobs/data-lake-pipelines-property/.git ] || git clone -q https://github.com/bookchaowalit/data-lake-pipelines.git ~/jobs/data-lake-pipelines-property'
scp -q $D/property-gov-run.sh $H:.local/bin/ && ssh $H 'chmod 755 ~/.local/bin/property-gov-run.sh'
scp -q $D/property-gov.service $D/property-gov.timer $H:.config/systemd/user/
ssh $H 'systemctl --user daemon-reload && systemctl --user enable --now property-gov.timer'
```

## Install or update (from the workstation)

```bash
eval "$(ssh-agent -s)"; ssh-add ~/.ssh/homelab_ed25519
H=bookchaowalit@192.168.152.12
ssh $H 'command -v aws || uv tool install awscli'   # the lake writes to R2 with the AWS CLI
ssh $H 'mkdir -p ~/jobs ~/.local/bin ~/.config/systemd/user && install -d -m 700 ~/.config/gov-procurement
  [ -d ~/jobs/data-lake-pipelines/.git ] || git clone -q https://github.com/bookchaowalit/data-lake-pipelines.git ~/jobs/data-lake-pipelines'
D=deploy/homelab/gov-procurement
scp -q $D/gov-procurement-run.sh $D/gov-procurement-digest-run.sh $H:.local/bin/ && ssh $H 'chmod 755 ~/.local/bin/gov-procurement*-run.sh'
scp -q $D/gov-procurement*.service $D/gov-procurement*.timer $H:.config/systemd/user/
```

Env file, written straight from Infisical over SSH (values never printed). Run from the workstation
after `source ~/.config/solo-empire/environment.sh`; the folders are `/data-go-th`, `/job-data`,
`/monitoring` and `/telegram`:

```bash
P=(--projectId "$INFISICAL_PROJECT_ID" --env dev --silent)
infisical run "${P[@]}" --path /data-go-th -- infisical run "${P[@]}" --path /job-data -- \
  infisical run "${P[@]}" --path /monitoring -- infisical run "${P[@]}" --path /telegram -- \
  python3 deploy/homelab/gov-procurement/write_env.py \
  | ssh $H 'umask 077; cat > ~/.config/gov-procurement/env'
```

Enable (the user manager must keep running when nobody is logged in):

```bash
ssh $H 'loginctl enable-linger && systemctl --user daemon-reload && systemctl --user enable --now gov-procurement.timer gov-procurement-digest.timer'
ssh $H 'systemctl --user start gov-procurement.service; journalctl --user -u gov-procurement -n 20 --no-pager'
```

## Weekly digest

`gov-procurement-digest.timer` (Mondays 08:30 Asia/Bangkok) runs `gov_procurement_digest.py` from the
same checkout and sends the Thai digest through the notification bot (`book_noti_bot`), then posts
heartbeat `gov-procurement-digest` (8 days). Preview without sending:
`ssh $H 'cd ~/jobs/data-lake-pipelines && set -a && . ~/.config/gov-procurement/env && .venv/bin/python infra/scripts/data_lake/gov_procurement_digest.py --dry-run'`.

## Operate

- Status: `systemctl --user list-timers gov-procurement.timer`, logs: `journalctl --user -u gov-procurement`.
- A failed or missed run reaches Telegram through the uptime Worker heartbeat `gov-procurement`.
- Rotate a secret: update Infisical, then rewrite the env file with the command above.
