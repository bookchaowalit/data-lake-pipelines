#!/usr/bin/env python3
"""Hosted run of registry_lake_export (Railway cron `registry-export` in `data-schedules`).

Reads the three registries at one GitHub commit (default ref `main` of
bookchaowalit-empire) with a read-only token, and two stable metadata-catalog versions from the hosted
knowledge store, space architecture-docs (the source of the architecture documents since the
architecture-docs SPEC-001 phase 3 cutover; the Git repository is archived). It writes them to a
temporary directory and exports them to SOLO_EMPIRE_DATA_LAKE_URI. Prints input versions and
checksums with dataset counts and manifest keys,
reports a failed run to Sentry (opt-in) and posts the `registry-export` heartbeat to the
uptime Worker. After the export it renders the system landscape page (system_landscape.py) and,
when it differs from the store's copy, writes it there as a new version (``if_version``: a page
someone else changed since the read is refused and the run fails). Exit code 0 = exported (or
nothing new), 1 = failed.

Environment: GITHUB_APP_ID + GITHUB_APP_PRIVATE_KEY (github_app.py: an installation token per run,
down-scoped to contents:read on bookchaowalit-empire), or, while those are unset, GITHUB_TOKEN (a
fine-grained PAT, contents:read on bookchaowalit-empire); SOLO_EMPIRE_DATA_LAKE_URI,
EMPIRE_KNOWLEDGE_API + SOLO_WEB_PUBLIC_ORIGIN + KNOWLEDGE_STORE_KEY + KNOWLEDGE_STORE_SUBJECT
(knowledge_store.py; the store-sync key in Infisical /knowledge-sync),
REGISTRY_REF (default main), HEARTBEAT_TOKEN (optional), plus the R2 variables that
data_lake/storage.py needs for s3:// URIs. With EMPIRE_TASKS_API and CATALOG_EXPORT_TOKEN (the platform-empire
`catalog-export` automation, renewed by token-rotate) it also exports the SPEC-002 catalog (catalog_lake_export.py);
with neither set that step reports "skipped", with only one set the run fails.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
import tempfile
import urllib.parse
from collections.abc import Callable, Mapping, Sequence
from hashlib import sha256
from pathlib import Path
from typing import Any

import httpx

ROOT = Path(__file__).resolve().parents[3]
SCRIPTS = ROOT / "infra" / "scripts"
if str(SCRIPTS) not in sys.path:
    sys.path.insert(0, str(SCRIPTS))

from data_lake import catalog_lake_export  # noqa: E402
from data_lake.github_app import GitHubApp, GitHubAppError, app_configured  # noqa: E402
from data_lake.knowledge_store import Document, KnowledgeStore, StoreError, configured  # noqa: E402
from data_lake.observability import run_with_reporting  # noqa: E402
from data_lake.registry_lake_export import export, load_records  # noqa: E402
from data_lake.system_landscape import build, render  # noqa: E402

OWNER = "bookchaowalit"
# name -> (source, directory, files); names match the export() arguments. The source is a GitHub
# repository, or STORE for store space architecture-docs.
STORE = "store:architecture-docs"
STORE_SPACE = "architecture-docs"
REGISTRY_REPO = "bookchaowalit-empire"
SOURCES = {
    "registries": (REGISTRY_REPO, "repository-catalog/registries", ("data-sources.yaml", "online-systems.yaml", "business-capabilities.yaml")),
    "catalog": (STORE, "systems/ai-data/metadata-catalog", ("catalog.yaml", "lineage.yaml")),
}
LANDSCAPE_PATH = "operations/platform/SYSTEM-LANDSCAPE-GENERATED.md"
MIRROR_PATH = ".github/workflows/store-mirror.yml"
HEARTBEAT_URL = "https://monitor.bookchaowalit.com/heartbeat/registry-export"
# Cloudflare answers 403 to default client User-Agents on workers.dev.
USER_AGENT = "registry-export/1"
# What the App installation token may do: read the registry files, nothing else.
READ_PERMISSIONS = {"contents": "read"}
READ_REPOSITORIES = tuple(sorted({repo for repo, _directory, _files in SOURCES.values() if repo != STORE}))

Fetch = Callable[[str, str, str, str], bytes]
ResolveRef = Callable[[str, str, str], str]
StoreRead = Callable[[str], Document]
# publish(text, ref, env) -> "unchanged" | "written"; raises FetchError on failure
Publish = Callable[[str, str, Mapping[str, str]], str]


class FetchError(RuntimeError):
    pass


def app_read_token(env: Mapping[str, str]) -> str:
    """A one-hour installation token limited to contents:read on the registry repositories."""
    app = GitHubApp(env, user_agent=USER_AGENT)
    return app.token(OWNER, permissions=READ_PERMISSIONS, repositories=READ_REPOSITORIES)


def _github_read(repo: str, path: str, token: str, *, media_type: str, params: dict[str, str] | None = None) -> bytes:
    url = f"https://api.github.com/repos/{OWNER}/{repo}/{path}"
    headers = {
        "Accept": media_type,
        "Authorization": f"Bearer {token}",
        "User-Agent": USER_AGENT,
        "X-GitHub-Api-Version": "2022-11-28",
    }
    try:
        response = httpx.get(url, params=params, headers=headers, timeout=30)
    except httpx.HTTPError as error:
        raise FetchError(f"{repo}:{path} {type(error).__name__}") from None
    if response.status_code != 200:
        raise FetchError(f"{repo}:{path} HTTP {response.status_code}")
    return response.content


def github_revision(repo: str, ref: str, token: str) -> str:
    """Resolve the ref once so all registry downloads use the same commit."""
    uri = f"commits/{urllib.parse.quote(ref, safe='')}"
    revision = _github_read(repo, uri, token, media_type="application/vnd.github.sha").strip()
    if not re.fullmatch(rb"[0-9a-f]{40}", revision):
        raise FetchError(f"{repo}: invalid commit SHA")
    return revision.decode("ascii")


def github_fetch(repo: str, path: str, ref: str, token: str) -> bytes:
    uri = f"contents/{urllib.parse.quote(path)}"
    return _github_read(repo, uri, token, media_type="application/vnd.github.raw", params={"ref": ref})


def store_fetch(env: Mapping[str, str]) -> StoreRead:
    """Read a versioned document from space architecture-docs."""
    store = KnowledgeStore(env)

    def fetch(path: str) -> Document:
        try:
            document = store.get(STORE_SPACE, path)
        except StoreError as error:
            raise FetchError(str(error)) from None
        if document is None:
            raise FetchError(f"{STORE}:{path} not found")
        return document

    return fetch


def store_publish(text: str, ref: str, env: Mapping[str, str]) -> str:
    """Write the landscape page to store space architecture-docs when it changed. The store has
    one copy (no branches), so only a run from the registries' main branch may write it."""
    if ref != "main":
        return "skipped"
    try:
        store = KnowledgeStore(env)
        # Until the cutover Git is the source and store-mirror (--prune) would undo this write;
        # the cutover removes that workflow from the store.
        if store.get(STORE_SPACE, MIRROR_PATH) is not None:
            return "skipped-before-cutover"
        current = store.get(STORE_SPACE, LANDSCAPE_PATH)
        content = text.encode("utf-8")
        if current is not None and current.content == content:
            return "unchanged"
        store.put(STORE_SPACE, LANDSCAPE_PATH, content, if_version=current.version if current else 0)
    except StoreError as error:
        raise FetchError(str(error)) from None
    return "written"


def post_heartbeat(ok: bool) -> None:
    token = os.environ.get("HEARTBEAT_TOKEN", "").strip()
    if not token:
        return
    try:
        httpx.post(HEARTBEAT_URL, timeout=15, json={"ok": ok, "failed": [] if ok else ["registry-export"]},
                   headers={"Authorization": f"Bearer {token}", "User-Agent": USER_AGENT})
    except httpx.HTTPError:
        print(json.dumps({"event": "heartbeat", "status": "error"}))


def _download(target: Path, fetch: Fetch, commit: str, token: str, read_store: StoreRead) -> tuple[dict[str, Path], dict[str, Any]]:
    dirs: dict[str, Path] = {}
    documents: dict[str, Document] = {}
    for name, (repo, directory, files) in SOURCES.items():
        dirs[name] = target / name
        dirs[name].mkdir()
        for file_name in files:
            path = f"{directory}/{file_name}"
            if repo == STORE:
                document = read_store(path)
                if document.version < 1 or sha256(document.content).hexdigest() != document.sha256:
                    raise FetchError(f"{STORE}:{path} invalid version or checksum")
                documents[path] = document
                data = document.content
            else:
                data = fetch(repo, path, commit, token)
            (dirs[name] / file_name).write_bytes(data)
    # Overlapping observations prove the two hosted versions coexisted.
    for path, document in documents.items():
        if read_store(path) != document:
            raise FetchError(f"{STORE}:{path} changed while collecting the source snapshot")
    return dirs, {
        "registry_commit": commit,
        "catalog": {
            Path(path).name: {"version": document.version, "sha256": document.sha256}
            for path, document in documents.items()
        },
    }


def run(
    argv: Sequence[str],
    *,
    env: Mapping[str, str],
    fetch: Fetch = github_fetch,
    heartbeat: Callable[[bool], None] = post_heartbeat,
    publish: Publish = store_publish,
    catalog_get: catalog_lake_export.Get = catalog_lake_export.http_get,
    fetch_store: Callable[[Mapping[str, str]], StoreRead] = store_fetch,
    mint_token: Callable[[Mapping[str, str]], str] = app_read_token,
    resolve_ref: ResolveRef = github_revision,
) -> int:
    parser = argparse.ArgumentParser(description="Hosted registry export into the lake.")
    parser.add_argument("--dry-run", action="store_true", help="fetch and count; write nothing, no heartbeat")
    parser.add_argument("--registries", type=Path, help="local registries directory instead of GitHub")
    parser.add_argument("--catalog", type=Path, help="local metadata-catalog directory instead of GitHub")
    args = parser.parse_args(list(argv))
    beat = (lambda ok: None) if args.dry_run else heartbeat

    lake_uri = env.get("SOLO_EMPIRE_DATA_LAKE_URI", "").strip()
    local = args.registries is not None and args.catalog is not None
    try:
        # The App vars win over GITHUB_TOKEN; half set fails. Local files need no GitHub at all.
        use_app = not local and app_configured(env)
    except GitHubAppError as error:
        print(json.dumps({"status": "failed", "error": "GitHubAppError", "detail": str(error)[:200]}))
        beat(False)
        return 1
    token = "" if use_app else env.get("GITHUB_TOKEN", "").strip()
    missing = [name for name, value in (("GITHUB_TOKEN", token or use_app or local), ("SOLO_EMPIRE_DATA_LAKE_URI", lake_uri or args.dry_run)) if not value]
    if not local:
        missing += configured(env)  # the catalog source and the landscape page live in the store
    if missing:
        print(json.dumps({"status": "failed", "error": f"missing {', '.join(missing)}"}))
        beat(False)
        return 1

    try:
        with tempfile.TemporaryDirectory(prefix="registry-export-") as temp_dir:
            dirs: dict[str, Path]
            inputs = None
            ref = env.get("REGISTRY_REF", "main")
            if args.registries is not None and args.catalog is not None:
                dirs = {"registries": args.registries, "catalog": args.catalog}
            else:
                if use_app:
                    token = mint_token(env)
                commit = resolve_ref(REGISTRY_REPO, ref, token)
                dirs, inputs = _download(Path(temp_dir), fetch, commit, token, fetch_store(env))
            report = export(dirs["registries"], dirs["catalog"], lake_uri, dry_run=args.dry_run)
            page = render(build(load_records(dirs["registries"], dirs["catalog"])))
            landscape = "dry-run" if args.dry_run else "local" if local else publish(page, ref, env)
            catalog = catalog_lake_export.export(env, lake_uri, dry_run=args.dry_run, get=catalog_get)
    except (FetchError, StoreError, GitHubAppError, catalog_lake_export.CatalogError, ValueError, OSError) as error:
        print(json.dumps({"status": "failed", "error": type(error).__name__, "detail": str(error)[:200]}))
        beat(False)
        return 1

    datasets = {
        name: {key: result[key] for key in ("records", "new", "manifest_key") if key in result}
        for name, result in {**report["datasets"], **catalog.get("datasets", {})}.items()
    }
    print(json.dumps({
        "status": report["status"], "datasets": datasets, "inputs": inputs,
        "landscape": landscape, "landscape_sha256": sha256(page.encode("utf-8")).hexdigest(),
        "catalog": catalog["status"],
    }, sort_keys=True))
    beat(True)
    return 0


# Credentials only this process uses (GitHub reads, store JWTs, the catalog export). main() keeps
# them in a private copy and removes them from os.environ, so the `aws` subprocess of
# data_lake/storage.py and any other child process never inherits them.
CHILD_DENYLIST = ("GITHUB_APP_ID", "GITHUB_APP_PRIVATE_KEY", "GITHUB_TOKEN", "KNOWLEDGE_STORE_KEY",
                  "CATALOG_EXPORT_TOKEN")


def private_env(environ: os._Environ[str] | dict[str, str]) -> dict[str, str]:
    """A copy of ``environ`` for run(); the secrets in CHILD_DENYLIST are removed from ``environ``."""
    env = dict(environ)
    for key in CHILD_DENYLIST:
        environ.pop(key, None)
    return env


def main() -> int:
    return run(sys.argv[1:], env=private_env(os.environ))


if __name__ == "__main__":
    sys.exit(run_with_reporting("registry-export", main))
