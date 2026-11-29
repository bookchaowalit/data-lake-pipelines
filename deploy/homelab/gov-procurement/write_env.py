#!/usr/bin/env python3
"""Print the gov-procurement env file to stdout from variables Infisical injected (README.md).

Meant to be piped straight into ``ssh ... 'umask 077; cat > ~/.config/gov-procurement/env'``; it
maps the Infisical names to the names the capture reads and fails without printing anything when
a value is missing. Never run it into a terminal.
"""

from __future__ import annotations

import os
import shlex
import sys

# env file name -> Infisical name (folder in the comment)
MAPPING = {
    "DATA_GO_TH_API_KEY": "DATA_GO_TH_API_KEY",  # /data-go-th
    "AWS_ACCESS_KEY_ID": "JOB_DATA_R2_ACCESS_KEY_ID",  # /job-data
    "AWS_SECRET_ACCESS_KEY": "JOB_DATA_R2_SECRET_ACCESS_KEY",  # /job-data
    "DATA_LAKE_S3_ENDPOINT": "JOB_DATA_S3_ENDPOINT",  # /job-data
    "AWS_ENDPOINT_URL": "JOB_DATA_S3_ENDPOINT",  # /job-data
    "SOLO_EMPIRE_DATA_LAKE_URI": "JOB_DATA_LAKE_URI",  # /job-data
    "HEARTBEAT_TOKEN": "HEARTBEAT_TOKEN",  # /monitoring
    "TELEGRAM_BOT_TOKEN": "TELEGRAM_NOTI_BOT_TOKEN",  # /telegram (book_noti_bot)
    "TELEGRAM_CHAT_ID": "TELEGRAM_NOTI_CHAT_ID",  # /telegram
}
FIXED = {"AWS_DEFAULT_REGION": "auto", "DATA_LAKE_CLOUD_WRITE_ENABLED": "true"}


def main() -> int:
    if sys.stdout.isatty():
        print("refusing to print secrets to a terminal; pipe into ssh", file=sys.stderr)
        return 2
    missing = sorted({src for src in MAPPING.values() if not os.environ.get(src, "").strip()})
    if missing:
        print("missing: " + ", ".join(missing), file=sys.stderr)  # names only
        return 2
    lines = [f"{name}={shlex.quote(os.environ[src].strip())}" for name, src in MAPPING.items()]
    lines += [f"{name}={value}" for name, value in FIXED.items()]
    sys.stdout.write("\n".join(lines) + "\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
