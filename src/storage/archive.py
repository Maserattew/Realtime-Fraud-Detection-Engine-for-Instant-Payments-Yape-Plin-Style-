from __future__ import annotations

import hashlib
import json
import os
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any
from uuid import uuid4

import duckdb
from pyarrow import parquet
from pydantic import ValidationError

from src.schemas import FraudDecision, TransactionEvent

DEFAULT_DATABASE_PATH = Path("data/warehouse/fraud.duckdb")
DEFAULT_PARQUET_PATH = Path("data/warehouse/decisions")
PARQUET_BUCKETS = 32


class DuckDBParquetArchive:
    def __init__(
        self,
        database_path: Path = DEFAULT_DATABASE_PATH,
        parquet_path: Path = DEFAULT_PARQUET_PATH,
    ) -> None:
        self.database_path = database_path
        self.parquet_path = parquet_path
        self.database_path.parent.mkdir(parents=True, exist_ok=True)
        self.parquet_path.mkdir(parents=True, exist_ok=True)
        self.connection = duckdb.connect(str(self.database_path))
        self.connection.execute(
            """
            CREATE TABLE IF NOT EXISTS decisions (
                tx_id VARCHAR PRIMARY KEY,
                event_date DATE NOT NULL,
                bucket INTEGER NOT NULL,
                event_json JSON NOT NULL,
                decision_json JSON NOT NULL,
                processing_time_utc VARCHAR NOT NULL,
                processing_latency_ms DOUBLE NOT NULL
            )
            """
        )
        self.connection.execute(
            """
            CREATE TABLE IF NOT EXISTS ground_truth (
                tx_id VARCHAR PRIMARY KEY,
                is_fraud BOOLEAN NOT NULL,
                fraud_pattern VARCHAR
            )
            """
        )
        self.connection.execute(
            """
            CREATE VIEW IF NOT EXISTS audited_decisions AS
            SELECT d.tx_id, d.event_date, d.event_json, d.decision_json,
                   d.processing_time_utc, d.processing_latency_ms,
                   g.is_fraud, g.fraud_pattern
            FROM decisions d
            LEFT JOIN ground_truth g USING (tx_id)
            """
        )

    @staticmethod
    def _bucket(tx_id: str) -> int:
        digest_prefix = hashlib.sha256(tx_id.encode("utf-8")).hexdigest()[:8]
        return int(digest_prefix, 16) % PARQUET_BUCKETS

    def store_decision(self, envelope: dict[str, Any]) -> tuple[date, int]:
        try:
            event = TransactionEvent.model_validate(envelope["transaction"])
            decision = FraudDecision.model_validate(envelope["decision"])
            processing_time = envelope["processing_time_utc"]
            processing_latency_ms = float(envelope["processing_latency_ms"])
        except (KeyError, TypeError, ValueError, ValidationError) as exc:
            raise ValueError("Invalid decision envelope received by archive") from exc
        if event.tx_id != decision.tx_id:
            raise ValueError("Transaction and decision tx_id values do not match")
        try:
            processing_datetime = datetime.fromisoformat(processing_time)
        except (AttributeError, ValueError) as exc:
            raise ValueError("processing_time_utc must be an ISO timestamp") from exc
        if processing_datetime.tzinfo is None or processing_datetime.utcoffset() is None:
            raise ValueError("processing_time_utc must include a timezone")
        processing_time = processing_datetime.astimezone(UTC).isoformat()
        if processing_latency_ms < 0:
            raise ValueError("processing_latency_ms cannot be negative")

        event_date = event.timestamp_utc.date()
        bucket = self._bucket(event.tx_id)
        self.connection.execute(
            """
            INSERT INTO decisions
            VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (tx_id) DO UPDATE SET
                event_date = excluded.event_date,
                bucket = excluded.bucket,
                event_json = excluded.event_json,
                decision_json = excluded.decision_json,
                processing_time_utc = excluded.processing_time_utc,
                processing_latency_ms = excluded.processing_latency_ms
            """,
            [
                event.tx_id,
                event_date,
                bucket,
                json.dumps(event.model_dump(mode="json"), separators=(",", ":")),
                json.dumps(decision.model_dump(mode="json"), separators=(",", ":")),
                processing_time,
                processing_latency_ms,
            ],
        )
        return event_date, bucket

    def store_ground_truth(self, record: dict[str, Any]) -> tuple[date, int] | None:
        try:
            tx_id = str(record["tx_id"])
            is_fraud = record["is_fraud"]
            fraud_pattern = record.get("fraud_pattern")
        except (KeyError, TypeError) as exc:
            raise ValueError("Invalid ground-truth record received by archive") from exc
        if not tx_id or not isinstance(is_fraud, bool):
            raise ValueError("Ground-truth record requires tx_id and boolean is_fraud")
        if fraud_pattern is not None and not isinstance(fraud_pattern, str):
            raise ValueError("fraud_pattern must be a string or null")

        self.connection.execute(
            """
            INSERT INTO ground_truth VALUES (?, ?, ?)
            ON CONFLICT (tx_id) DO UPDATE SET
                is_fraud = excluded.is_fraud,
                fraud_pattern = excluded.fraud_pattern
            """,
            [tx_id, is_fraud, fraud_pattern],
        )
        row = self.connection.execute(
            "SELECT event_date, bucket FROM decisions WHERE tx_id = ?", [tx_id]
        ).fetchone()
        return None if row is None else (row[0], row[1])

    def export_buckets(self, buckets: set[tuple[date, int]]) -> None:
        for event_date, bucket in buckets:
            self._export_bucket(event_date, bucket)

    def export_all(self) -> None:
        rows = self.connection.execute(
            "SELECT DISTINCT event_date, bucket FROM decisions"
        ).fetchall()
        self.export_buckets({(row[0], row[1]) for row in rows})

    def query_recent(self, limit: int = 100) -> list[dict[str, Any]]:
        rows = self.connection.execute(
            """
            SELECT tx_id, event_date, event_json::VARCHAR, decision_json::VARCHAR,
                   processing_time_utc, processing_latency_ms, is_fraud,
                   fraud_pattern
            FROM audited_decisions
            ORDER BY processing_time_utc DESC
            LIMIT ?
            """,
            [limit],
        ).fetchall()
        return [
            {
                "tx_id": row[0],
                "event_date": row[1].isoformat(),
                "event_json": row[2],
                "decision_json": row[3],
                "processing_time_utc": row[4],
                "processing_latency_ms": row[5],
                "is_fraud": row[6],
                "fraud_pattern": row[7],
            }
            for row in rows
        ]

    def close(self) -> None:
        self.connection.close()

    def _export_bucket(self, event_date: date, bucket: int) -> None:
        partition = self.parquet_path / f"event_date={event_date.isoformat()}"
        partition.mkdir(parents=True, exist_ok=True)
        target = partition / f"bucket-{bucket:02d}.parquet"
        temporary = partition / f".{target.stem}-{uuid4().hex}.tmp"
        table = self.connection.execute(
            """
            SELECT d.tx_id,
                   d.event_json::VARCHAR AS event_json,
                   d.decision_json::VARCHAR AS decision_json,
                   d.processing_time_utc,
                   d.processing_latency_ms,
                   g.is_fraud,
                   g.fraud_pattern
            FROM decisions d
            LEFT JOIN ground_truth g USING (tx_id)
            WHERE d.event_date = ? AND d.bucket = ?
            ORDER BY d.tx_id
            """,
            [event_date, bucket],
        ).to_arrow_table()
        try:
            parquet.write_table(table, temporary, compression="zstd")
            os.replace(temporary, target)
        finally:
            if temporary.exists():
                temporary.unlink()
