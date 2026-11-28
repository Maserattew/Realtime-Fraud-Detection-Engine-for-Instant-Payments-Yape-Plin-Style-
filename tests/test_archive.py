from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path

import duckdb
import pytest

from src.dashboard.app import load_decisions
from src.storage import DuckDBParquetArchive


@pytest.fixture
def archive(tmp_path: Path):
    instance = DuckDBParquetArchive(
        database_path=tmp_path / "audit.duckdb",
        parquet_path=tmp_path / "parquet",
    )
    yield instance
    instance.close()


def decision_envelope(tx_id: str = "tx-archive") -> dict[str, object]:
    return {
        "transaction": {
            "tx_id": tx_id,
            "timestamp_utc": "2026-11-28T15:00:00Z",
            "sender_id": "sender",
            "receiver_id": "receiver",
            "amount_pen": "12.50",
            "currency": "PEN",
            "tx_type": "P2P",
            "lat": -12.0,
            "lon": -77.0,
        },
        "decision": {
            "tx_id": tx_id,
            "evaluated_at_utc": "2026-11-28T15:00:00Z",
            "risk_score": 82,
            "decision": "BLOCK",
            "reason_codes": ["NEW_DEVICE", "AMOUNT_ANOMALY"],
        },
        "processing_time_utc": datetime.now(UTC).isoformat(),
        "processing_latency_ms": 3.25,
    }


def test_archive_writes_queryable_duckdb_and_partitioned_parquet(archive) -> None:
    partition = archive.store_decision(decision_envelope())
    archive.store_ground_truth(
        {
            "tx_id": "tx-archive",
            "is_fraud": True,
            "fraud_pattern": "ACCOUNT_TAKEOVER",
        }
    )
    archive.export_buckets({partition})

    rows = archive.query_recent()
    assert len(rows) == 1
    assert json.loads(rows[0]["decision_json"])["decision"] == "BLOCK"
    assert rows[0]["is_fraud"] is True
    parquet_files = list(
        archive.parquet_path.glob("event_date=2026-11-28/*.parquet")
    )
    assert len(parquet_files) == 1
    connection = duckdb.connect(":memory:")
    try:
        parquet_rows = connection.execute(
            "SELECT tx_id, is_fraud, fraud_pattern FROM read_parquet(?)",
            [[str(parquet_files[0])]],
        ).fetchall()
    finally:
        connection.close()
    assert parquet_rows == [("tx-archive", True, "ACCOUNT_TAKEOVER")]
    dashboard_rows = load_decisions(archive.parquet_path)
    assert dashboard_rows is not None
    assert dashboard_rows.iloc[0]["decision"] == "BLOCK"
    assert dashboard_rows.iloc[0]["risk_score"] == 82


def test_archive_upserts_replayed_decisions_without_duplicate_parquet_rows(
    archive,
) -> None:
    envelope = decision_envelope()
    partition = archive.store_decision(envelope)
    archive.export_buckets({partition})
    archive.store_decision(envelope)
    archive.export_buckets({partition})

    rows = archive.query_recent()
    assert len(rows) == 1
    parquet_file = next(archive.parquet_path.glob("event_date=*/bucket-*.parquet"))
    connection = duckdb.connect(":memory:")
    try:
        count = connection.execute(
            "SELECT COUNT(*) FROM read_parquet(?)", [[str(parquet_file)]]
        ).fetchone()[0]
    finally:
        connection.close()
    assert count == 1


def test_archive_rejects_mismatched_event_and_decision_ids(archive) -> None:
    envelope = decision_envelope("event-id")
    envelope["decision"] = {
        "tx_id": "decision-id",
        "evaluated_at_utc": "2026-11-28T15:00:00Z",
        "risk_score": 10,
        "decision": "APPROVE",
        "reason_codes": [],
    }

    with pytest.raises(ValueError, match="do not match"):
        archive.store_decision(envelope)
