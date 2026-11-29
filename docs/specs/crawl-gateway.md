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
