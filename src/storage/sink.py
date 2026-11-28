from __future__ import annotations

import argparse
import json
import logging
import os
import signal
import threading
from pathlib import Path
from typing import Any

from kafka import KafkaConsumer
from prometheus_client import start_http_server

from src.storage.archive import (
    DEFAULT_DATABASE_PATH,
    DEFAULT_PARQUET_PATH,
    DuckDBParquetArchive,
)

LOGGER = logging.getLogger("fraud.storage")


class KafkaArchiveSink:
    def __init__(
        self,
        bootstrap_servers: str,
        database_path: Path = DEFAULT_DATABASE_PATH,
        parquet_path: Path = DEFAULT_PARQUET_PATH,
        decisions_topic: str = "transactions.decisions",
        ground_truth_topic: str = "transactions.ground_truth",
        consumer_group: str = "fraud-archive",
        consumer: Any | None = None,
        archive: DuckDBParquetArchive | None = None,
    ) -> None:
        self.decisions_topic = decisions_topic
        self.ground_truth_topic = ground_truth_topic
        self.consumer = consumer or KafkaConsumer(
            decisions_topic,
            ground_truth_topic,
            bootstrap_servers=bootstrap_servers.split(","),
            group_id=consumer_group,
            enable_auto_commit=False,
            auto_offset_reset="earliest",
            max_poll_records=200,
        )
        self.archive = archive or DuckDBParquetArchive(database_path, parquet_path)
        self._stopping = threading.Event()

    def process_record(self, topic: str, value: bytes) -> tuple[Any, int] | None:
        try:
            payload = json.loads(value.decode("utf-8"))
            if not isinstance(payload, dict):
                raise TypeError("Kafka record must be a JSON object")
            if topic == self.decisions_topic:
                return self.archive.store_decision(payload)
            if topic == self.ground_truth_topic:
                return self.archive.store_ground_truth(payload)
            raise ValueError(f"Unexpected archive topic: {topic}")
        except (
            UnicodeDecodeError,
            json.JSONDecodeError,
            TypeError,
            ValueError,
        ):
            LOGGER.exception(
                "Could not archive message from %s; the Kafka offset will not be committed",
                topic,
            )
            raise

    def run(self) -> None:
        LOGGER.info(
            "Archiving %s and %s into DuckDB and partitioned Parquet",
            self.decisions_topic,
            self.ground_truth_topic,
        )
        try:
            while not self._stopping.is_set():
                batches = self.consumer.poll(timeout_ms=1000, max_records=200)
                affected: set[tuple[Any, int]] = set()
                for messages in batches.values():
                    for message in messages:
                        partition = self.process_record(message.topic, message.value)
                        if partition is not None:
                            affected.add(partition)
                if batches:
                    self.archive.export_buckets(affected)
                    self.consumer.commit()
        finally:
            self.archive.close()
            self.consumer.close()

    def stop(self, *_: object) -> None:
        self._stopping.set()


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Archive decisions and simulator labels in DuckDB and Parquet."
    )
    parser.add_argument(
        "--bootstrap-servers",
        default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092"),
    )
    parser.add_argument(
        "--decisions-topic",
        default=os.getenv("DECISIONS_TOPIC", "transactions.decisions"),
    )
    parser.add_argument(
        "--ground-truth-topic",
        default=os.getenv("GROUND_TRUTH_TOPIC", "transactions.ground_truth"),
    )
    parser.add_argument(
        "--consumer-group", default=os.getenv("ARCHIVE_CONSUMER_GROUP", "fraud-archive")
    )
    parser.add_argument(
        "--database-path",
        type=Path,
        default=Path(os.getenv("DUCKDB_PATH", str(DEFAULT_DATABASE_PATH))),
    )
    parser.add_argument(
        "--parquet-path",
        type=Path,
        default=Path(os.getenv("PARQUET_PATH", str(DEFAULT_PARQUET_PATH))),
    )
    parser.add_argument("--metrics-port", type=int, default=8001)
    args = parser.parse_args()

    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    start_http_server(args.metrics_port)
    sink = KafkaArchiveSink(
        bootstrap_servers=args.bootstrap_servers,
        database_path=args.database_path,
        parquet_path=args.parquet_path,
        decisions_topic=args.decisions_topic,
        ground_truth_topic=args.ground_truth_topic,
        consumer_group=args.consumer_group,
    )
    signal.signal(signal.SIGINT, sink.stop)
    signal.signal(signal.SIGTERM, sink.stop)
    sink.run()


if __name__ == "__main__":
    main()
