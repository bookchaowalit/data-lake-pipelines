# Crawl gateway (SPEC-001 v2)

The source of truth is in the hosted knowledge store:

- Spec: `plans/scrape-gateway/SPEC-001-provider-scraping.md` (space `knowledge-base`)
- Decision: `docs/architecture/decisions/ADR-0017-rent-scrapers-own-the-gateway.md` (space `architecture-docs`)
- Legal packet template: `plans/scrape-gateway/LEGAL-PACKET-TEMPLATE.md`

## In this repository

- Code: `infra/scripts/crawl_gateway/`
- Tests (AC1–AC12, no network): `infra/tests/data_lake/crawl_gateway_test.py`
- Legal packets, one per lane: `systems/ai-data/crawl-legal-packets/<lane>.yaml`

## Rules the code enforces

The gateway refuses to fetch until the lane's legal packet is `approved`, within its review
date and every check is `pass`, and until the lane's coverage product is `approved` or `bounded`.

T2 requests send the honest user agent and no cookies or credentials. They obey `robots.txt`
(the gateway fails closed when robots cannot be read) and wait at least 2 s per host.

A 401, 403, 407 or 451, a CAPTCHA or challenge page, a login redirect, or a second 429 suspends
the lane until a human clears it. There is no proxy, no user-agent rotation and no CAPTCHA
solving, and none will be added (ADR-0017).

Phase 0 status: both packets are `draft`, so every lane is refused. No collection runs yet.

## Known gaps (Phase 0)

These come from the Codex review of 2026-11-29. They are left open on purpose, and none of
them matters while every packet is `draft`.

- **robots results are not kept across runs.** Each new `Gateway` fetches `robots.txt` again
  before it serves a cached page. This means more requests, never fewer checks, so it is the
  conservative direction. Revisit in Phase 2, when state moves to R2.
- **DNS check before connect.** The gateway refuses non-public addresses at resolve time, but
  the socket connects to whatever httpx resolves afterwards. A DNS-rebinding host could still
  slip past. A packet only allows hosts the owner has named, which bounds the risk. Pin the
  resolved address in Phase 1 if a lane needs untrusted hosts.
- **State locking is local.** `fcntl` serialises writers that share a local state directory.
  The R2 state in Phase 2 needs conditional writes (ETag) instead.
