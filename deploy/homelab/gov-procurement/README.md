# gov-procurement on the homelab (systemd user timer)

Why here: opend.data.go.th answers HTTP 403 to GitHub-hosted runners, and this public repository
must not reach a self-hosted Actions runner (a fork PR job could run on it). So the capture runs as a
systemd **user** timer on the Fedora homelab (192.168.152.12, user `bookchaowalit`), outside GitHub
Actions. Owner decision 2026-11-29. Spec: `docs/specs/gov-procurement.md`.

| File | Installed as |
|---|---|
| `gov-procurement-run.sh` | `~/.local/bin/gov-procurement-run.sh` (0755) |
| `gov-procurement.service`, `gov-procurement.timer` | `~/.config/systemd/user/` |
| env file (from Infisical) | `~/.config/gov-procurement/env` (0600) |
| checkout | `~/jobs/data-lake-pipelines` (clean, `origin` = this repository, detached at `origin/main`) |

The script refuses an env file that is not mode 600, a checkout with local changes or another
origin, then fetches `main`, runs `uv sync --frozen --no-dev` and the capture with
`--require-cloud`, logs counts only and posts heartbeat `gov-procurement` (uptime Worker, 26 h).

## Install or update (from the workstation)

```bash
eval "$(ssh-agent -s)"; ssh-add ~/.ssh/homelab_ed25519
H=bookchaowalit@192.168.152.12
ssh $H 'command -v aws || uv tool install awscli'   # the lake writes to R2 with the AWS CLI
ssh $H 'mkdir -p ~/jobs ~/.local/bin ~/.config/systemd/user && install -d -m 700 ~/.config/gov-procurement
  [ -d ~/jobs/data-lake-pipelines/.git ] || git clone -q https://github.com/bookchaowalit/data-lake-pipelines.git ~/jobs/data-lake-pipelines'
D=deploy/homelab/gov-procurement
scp -q $D/gov-procurement-run.sh $H:.local/bin/ && ssh $H 'chmod 755 ~/.local/bin/gov-procurement-run.sh'
scp -q $D/gov-procurement.service $D/gov-procurement.timer $H:.config/systemd/user/
```

Env file, written straight from Infisical over SSH (values never printed). Run from the workstation
after `source ~/.config/solo-empire/environment.sh`; the folders are `/data-go-th`, `/job-data` and
`/monitoring`:

```bash
P=(--projectId "$INFISICAL_PROJECT_ID" --env dev --silent)
infisical run "${P[@]}" --path /data-go-th -- infisical run "${P[@]}" --path /job-data -- \
  infisical run "${P[@]}" --path /monitoring -- python3 deploy/homelab/gov-procurement/write_env.py \
  | ssh $H 'umask 077; cat > ~/.config/gov-procurement/env'
```

Enable (the user manager must keep running when nobody is logged in):

```bash
ssh $H 'loginctl enable-linger && systemctl --user daemon-reload && systemctl --user enable --now gov-procurement.timer'
ssh $H 'systemctl --user start gov-procurement.service; journalctl --user -u gov-procurement -n 20 --no-pager'
```

## Operate

- Status: `systemctl --user list-timers gov-procurement.timer`, logs: `journalctl --user -u gov-procurement`.
- A failed or missed run reaches Telegram through the uptime Worker heartbeat `gov-procurement`.
- Rotate a secret: update Infisical, then rewrite the env file with the command above.
