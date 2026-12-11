"""Read a committed public Bronze batch back and reconcile its source records."""

from __future__ import annotations

import hashlib
import io
import json
import re
from collections import Counter
from typing import Any

from data_lake.ingest import canonical_json
from data_lake.storage import ObjectStore, StorageError


class BronzeVerificationError(RuntimeError):
    """The committed Bronze batch does not match this observation."""


def _read_part(store: ObjectStore, part: Any, *, prefix: str, suffix: str) -> bytes:
    key = part.get("key") if isinstance(part, dict) else None
    if (
        not isinstance(key, str)
        or not key.startswith(prefix)
        or not key.endswith(suffix)
    ):
        raise BronzeVerificationError("manifest names an unexpected part")
    body = store.get_bytes(key)
    size = part.get("bytes")
    if (
        type(size) is not int
        or size != len(body)
        or part.get("sha256") != hashlib.sha256(body).hexdigest()
    ):
        raise BronzeVerificationError("part does not match manifest bytes and checksum")
    return body


def verify_public_batch(
    store: ObjectStore,
    result: dict[str, Any],
    rows: list[dict[str, Any]] | None,
    *,
    source: str,
    domain: str,
    dataset: str,
    event_time_field: str,
) -> list[dict[str, Any]]:
    """Verify against known rows, or recover them from committed JSONL landing."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    expected = {
        "source": source,
        "domain": domain,
        "dataset": dataset,
        "privacy_class": "public",
    }
    try:
        manifest_key = result["manifest_key"]
        match = re.fullmatch(
            rf"control/manifests/source={re.escape(source)}/batch_id=([a-f0-9]{{24}})\.json",
            manifest_key,
        )
        if not match:
            raise BronzeVerificationError("unexpected manifest key")
        batch_id = match[1]
        manifest = json.loads(store.get_bytes(manifest_key))
        if (
            not isinstance(manifest, dict)
            or manifest.get("manifest_version") != "1"
            or manifest.get("batch_id") != batch_id
            or any(manifest.get(key) != value for key, value in expected.items())
        ):
            raise BronzeVerificationError("manifest dataset does not match")
        if rows is None:
            raw = _read_part(
                store,
                manifest.get("raw"),
                prefix=f"landing/source={source}/",
                suffix=f"/batch_id={batch_id}/payload.jsonl",
            )
            rows = [json.loads(line) for line in raw.splitlines()]
            if any(not isinstance(row, dict) for row in rows):
                raise BronzeVerificationError("landing contains an invalid record")
        count = manifest.get("record_count")
        if type(count) is not int or count <= 0 or count != len(rows):
            raise BronzeVerificationError("manifest record count does not match")
        part = manifest.get("bronze")
        if "bronze_key" in result and (
            not isinstance(part, dict) or part.get("key") != result["bronze_key"]
        ):
            raise BronzeVerificationError(
                "manifest does not name the committed Bronze part"
            )
        body = _read_part(
            store,
            part,
            prefix=f"bronze/domain={domain}/dataset={dataset}/",
            suffix=f"/source={source}/part-{batch_id}.parquet",
        )

        observed = Counter(
            (
                str(row["id"]),
                None if row[event_time_field] is None else str(row[event_time_field]),
                canonical_json(row),
            )
            for row in rows
        )
        record_fields = ("source_record_id", "event_time", "payload_json")
        read_count = 0
        with pq.ParquetFile(io.BytesIO(body)) as parquet:
            if parquet.metadata.num_rows != count:
                raise BronzeVerificationError(
                    "Bronze row count does not match manifest"
                )
            # Bound decoded rows and Python strings while verifying large feed batches.
            for batch in parquet.iter_batches(
                batch_size=1024, columns=[*expected, *record_fields], use_threads=False
            ):
                if any(
                    set(batch[key].to_pylist()) != {value}
                    for key, value in expected.items()
                ):
                    raise BronzeVerificationError("Bronze rows do not match manifest")
                observed.subtract(
                    zip(*(batch[key].to_pylist() for key in record_fields), strict=True)
                )
                read_count += batch.num_rows
        if read_count != count or any(observed.values()):
            raise BronzeVerificationError(
                "Bronze record identities, event times or payloads do not match"
            )
        return rows
    except (
        StorageError,
        OSError,
        ValueError,
        KeyError,
        TypeError,
        pa.ArrowException,
    ) as exc:
        raise BronzeVerificationError(
            "could not verify committed Bronze batch"
        ) from exc
