---
title: "SPEC — Hugging Face trending into Bronze"
status: approved
created: 2026-11-12
owner: bookchaowalit
related: [../../repository-catalog/registries/source-coverage.yaml, github-activity.md]
---

# SPEC — Hugging Face trending into Bronze

This is the `ingest-now` source of source coverage batch 3 (`huggingface` row). It is an AI-market
signal: what the open model ecosystem is building and using each day. No credential is needed.

## Scope

- Public Hub API (`https://huggingface.co/api/{models,datasets,spaces}?sort=trendingScore&limit=100`).
  It runs without a token. The anonymous tier allows 500 calls per 5 minutes per IP, and a run makes 3.
  robots.txt is `Allow: /`.
- Three Bronze datasets under `domain=market-intelligence`, `source=huggingface`:
  `hf_trending_models`, `hf_trending_datasets` and `hf_trending_spaces`.
- The run is daily at 03:40 UTC from the jobs queue (`platform-jobs-worker` job `hf-trending`).
  `workflow_dispatch` also works.

## Contract

| Field | Meaning |
|---|---|
| `id` | `<kind>:<repo_id>@<snapshot_date>` (the `source_record_id`) |
| `repo_id`, `kind`, `author` | repository identity (`kind` is `model`, `dataset` or `space`) |
| `rank` | position in that day's trending list, starting at 1 |
| `snapshot_date` | the UTC date of the run (`event_time`) |
| `trending_score`, `likes`, `downloads` | numbers at snapshot time (`downloads` is empty for spaces) |
| `pipeline_tag`, `library_name`, `sdk`, `gated` | descriptive metadata when the Hub returns it |
| `tags` | the first 20 tags |
| `created_at`, `last_modified` | Hub timestamps |

- Free text such as dataset descriptions and card data is dropped. Private items are dropped.
  Usernames and organisation names are public. `privacy_class=public`.
- Malformed entries, invalid projected field types, and duplicate public repository IDs fail
  validation before any dataset is written. Each kind requires a nonempty list of at most 100 entries.
- **Idempotence**: every day is its own snapshot. A same-day re-run with the same numbers writes
  nothing, because the batch is content-addressed.
- **Readback**: after each commit the job reads its manifest and Bronze Parquet part. It verifies
  the declared dataset and count, the part checksum and size, and the stored snapshot date,
  record IDs, and canonical public payloads. This adds six object reads per successful run,
  also on an unchanged same-day capture.

## Failure and heartbeat

- The workflow pins the UTC date at capture start. It publishes the verified snapshot date and
  row counts for all three datasets with a successful `hf-trending` heartbeat. The monitor alerts
  after 26 h without a run.
- Exit `2` covers API, capture, and readback failures, an empty or local lake URI with
  `--require-cloud`, and an invalid date. The public failure output carries only the exception type.
  Datasets commit individually. A retry reuses each committed part, and a missing or damaged part
  under a committed manifest requires storage recovery.

## Tests

`infra/tests/data_lake/hf_trending_test.py` runs the checks offline:
- trimming and ranking
- the host pin
- same-day replay and new snapshots
- rejection of malformed entries, missing parts, and mismatched Bronze dates
- capture exit codes and the workflow heartbeat payload
