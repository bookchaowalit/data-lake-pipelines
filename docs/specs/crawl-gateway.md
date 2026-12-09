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

## T1: official and partner APIs (Phase 1)

`Gateway.call_api()` POSTs a JSON body under the API's contract. Robots does not apply to T1.
Everything else does:

- the packet must have tier T1, and its coverage product must be approved
- the URL host must be in scope, and the denylist and suspension checks apply
- a `daily_call_quota` from the packet is reserved before each call and kept in `state/quota.json`
- the rate limit (1 s floor), run cap, IP pinning and cookie clearing apply as for T2
- 401/403/407/451 suspend the lane; one 429 backs off and retries, a second suspends it
- block checks read the status code only; the body is not scanned for challenge markers,
  because a product title may contain "captcha"

The signer runs after the throttle wait, so the signed timestamp is fresh.

Adapter: `adapters/shopee_affiliate.py` covers the Shopee Affiliate Open API (TH), GraphQL
`productOfferV2`. It signs with `SHA256 Credential=<AppId>, Timestamp=<s>,
Signature=sha256(AppId+Timestamp+Payload+Secret)`. Records are mapped to the packet's fields
and minimised. `shopName` is never requested.

The signing scheme and error codes come from third-party descriptions, because the official
document sits behind the affiliate login. Confirm both in the first live trial.

Trial runner (credentials from Infisical `/crawl-gateway/shopee`):

```bash
infisical run --projectId "$INFISICAL_PROJECT_ID" --env dev --path /crawl-gateway/shopee --silent -- \
  uv run python infra/scripts/crawl_gateway/run_marketplace_prices.py --keyword "watch" --out /tmp/prices.jsonl
```

## Raw response copies (SPEC-001 v2.1 R6, R10)

The owner chose option A for ADR-0017 D-3 on 2026-12-08: a T1 lane may keep API bodies as
received, before the field filter, so a parser fix can re-parse them. `load_packet` enforces the
packet side:

- every packet has the check `raw_copy_declared`
- `raw_retention.keep_raw: true` is refused unless the tier is T1, the prefix is
  `landing/raw/crawl/<lane>/` and `expire_days` is 30
- an approved packet with `keep_raw: true` also needs `lifecycle_rule`, the id of the R2 rule
  that deletes the objects after 30 days

T2 page HTML and T3 responses are never kept raw. `marketplace-th-prices` declares
`keep_raw: true`.

The writer is `crawl_gateway/raw.py` (`RawStore`), used by `Gateway.call_api` when the gateway
is given a raw store (`run_marketplace_prices.py --raw-lake-uri`, or `CRAWL_RAW_LAKE_URI`):

- before the first call of a run it reads the bucket lifecycle configuration and needs an
  enabled rule with the packet's `lifecycle_rule` ID, a plain prefix filter inside
  `landing/raw/` that covers the lane, and expiry within 30 days; otherwise the call is refused
  (`raw_lifecycle_unverified`) and no quota is spent
- every 2xx JSON body is written once, gzip, to
  `landing/raw/crawl/<lane>/dt=YYYY-MM-DD/<run-id>/<request-hash>.json.gz`, before the
  adapter's filter, so a body the parser rejected can be re-parsed too; error statuses and
  cache hits write nothing
- a failed write is audited (`raw.write_failed`) and the run goes on
- the runner writes `control/manifests/source=crawl-raw/lane=<lane>/run_id=<run>.json` with each
  key, its sha256 and the request hash; no body, query or credential
- `erase_raw.py --lane <lane>` deletes every raw object of the lane at once and audits
  `raw.erased` (R12)

Create the R2 rule before the first run, for example ID `raw-crawl-30d`, prefix `landing/raw/`,
delete after 30 days, and put that ID in the packet. The bucket must be private; the code cannot
check that.


## Status

Every packet is `draft`, and the `marketplace` and `property` coverage products are
`conditional`, so every lane is refused. No collection runs yet.

Property lanes (drafted 2026-11-30, no adapters yet):

- `property-listings-th`: listing facts only, no contacts, from zmyhome, ENNXO and TG Condo.
  PropertyHub is left out because its terms forbid automated collection. DDproperty is left out
  by owner decision. LivingInsider and Hipflat wait until the owner reads their terms.
- `property-coagent-th`: agents' published co-agent contacts (personal data). It needs its own
  LIA and has no hosts until the owner picks them. Facebook groups stay with the Meta intake.
- `property-auction-led`: Legal Execution Department auction lots, without party, case or deed
  numbers. Asking LED for an official dataset comes first.

## Known gaps (Phase 0)

These come from the Codex and security reviews of 2026-11-29 (two rounds). DNS rebinding was
closed in round 2: each request connects to the vetted address, and the certificate is still
verified for the host name. They are left open on purpose, and none of
them matters while every packet is `draft`.

- **robots results are not kept across runs.** Each new `Gateway` fetches `robots.txt` again
  before it serves a cached page. This means more requests, never fewer checks, so it is the
  conservative direction. Revisit in Phase 2, when state moves to R2.
- **State locking is local.** `fcntl` serialises writers that share a local state directory.
  The R2 state in Phase 2 needs conditional writes (ETag) instead.
- **Multi-page T1 results are cached page by page.** With `--max-pages` > 1, page 1 may be
  fresh while page 2 comes from an older cache entry, so products can repeat or be missed if
  the ranking changed. The runner defaults to 1 page. Cache a whole search as one unit before
  multi-page runs go on a schedule (Phase 2).
