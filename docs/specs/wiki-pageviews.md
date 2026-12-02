---
title: "SPEC — Wikipedia top articles into Bronze"
status: approved
created: 2026-11-12
owner: bookchaowalit
related: [../../repository-catalog/registries/source-coverage.yaml, hf-trending.md]
---

# SPEC — Wikipedia top articles into Bronze

This is the `ingest-now` source of source coverage batch 4 (`wikimedia-pageviews` row). It is a daily
signal of what Thai and English readers look up.

## Scope

- Wikimedia Analytics API `pageviews/top/{project}/all-access/{yyyy}/{mm}/{dd}` for `th.wikipedia`
  and `en.wikipedia`.
- The data is CC0 1.0 and needs no credential. The access policy asks for a descriptive User-Agent
  and one request at a time; the job sends 2 requests, 1 s apart.
- Each run keeps the top 200 articles per project in one Bronze dataset, `wiki_top_articles`,
  under `domain=market-intelligence`, `source=wikimedia`. The collector checks the API response's
  project, access category and UTC date against the request before preserving the ranking.
- A day's ranking is published the next day, so the default date is two days back (UTC).
- The run is daily at 03:50 UTC from the jobs queue (`platform-jobs-worker` job `wiki-pageviews`).
  `workflow_dispatch` also works.

## Contract

| Field | Meaning |
|---|---|
| `id` | `<project>:<article>@<view_date>` (the `source_record_id`) |
| `project`, `article` | the wiki and the page title (underscores, as Wikimedia returns them) |
| `namespace_page` | true for titles with a colon (`Special:Search` and similar); they are kept but flagged so Silver can drop them |
| `rank`, `views` | the position and the all-access views that day |
| `view_date` | the day being ranked (`event_time`) |

- Counts are aggregates, so there is no personal data. Titles of articles about living people are
  public encyclopaedia titles. `privacy_class=public`, and the licence `CC0-1.0` is stored in the
  metadata.
- **Idempotence**: there is one ranking per `view_date`. The collector checkpoints the fetched
  ranking at `control/state/source=wikimedia/dataset=wiki_top_articles/view_date=D.snapshot.json`.
  It writes the day's marker `view_date=D.json` after comparing that snapshot with the committed
  manifest and Parquet. A retry reuses the stored snapshot. When the marker already exists, the
  capture is read-only and checks the same manifest and Parquet. Older markers without a snapshot
  use the manifest-named JSONL in Landing after checking its size and SHA-256.
- **Cost**: a new capture creates six R2 objects (ranking snapshot, ingest checkpoint, Landing,
  Parquet, manifest and dated marker). Verification adds one GET for the manifest and one GET for
  the Parquet. An existing marker reads the marker, snapshot, manifest and Parquet. A legacy
  marker adds one Landing GET after the snapshot lookup returns missing.

## Failure and heartbeat

- Exit `0` means the requested capture passed. Exit `2` covers an API or storage error, an
  unexpected response or ranking entry, an empty ranking, a bad `--date`, an invalid cloud
  configuration, or missing or conflicting Bronze evidence. The public log shows the exception type.
- Heartbeat `wiki-pageviews` goes to `monitor.bookchaowalit.com`, which alerts after 26 h without a run.
- Successful scheduled captures and read-only retries report the UTC start time in
  `bronze_snapshot.observed_at`, the ranked day in `snapshot_date`, and the verified row count
  in `datasets.wiki_top_articles`. Both the workflow and the registry require the ranked day to
  be two UTC days before the observation. Explicit `--date` replays can verify older ranks locally.

## Tests

`infra/tests/data_lake/wiki_pageviews_test.py` checks these offline:
- the top-N per project and the URL shape
- project and UTC date mismatch in a Wikimedia response
- the namespace flag
- the error on an empty ranking or a bad response shape
- the error on a malformed entry or a missing or malformed `rank`/`views`
- the host pin
- that a same-day re-run writes nothing
- that a retry after a failed marker write reuses the snapshot and writes no second batch
- that missing Parquet stops a new marker and invalidates an existing marker's verification
- read-only verification of a legacy marker and rejection of damaged Landing or a wrong-date snapshot
- the exit codes
