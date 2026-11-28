from __future__ import annotations

import argparse
import json
import os
import time
from pathlib import Path
from typing import Any

from kafka import KafkaProducer
from kafka.errors import KafkaError

from src.simulator.generator import DEFAULT_CONFIG, SyntheticTransactionGenerator


def publish_records(
    records: list[Any],
    bootstrap_servers: str,
    transactions_topic: str = "transactions.raw",
    ground_truth_topic: str = "transactions.ground_truth",
    batch_size: int = 500,
) -> float:
    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers.split(","),
        key_serializer=lambda value: value.encode("utf-8"),
        value_serializer=lambda value: json.dumps(
            value, separators=(",", ":"), ensure_ascii=False
        ).encode("utf-8"),
        acks="all",
        retries=10,
        linger_ms=5,
        batch_size=32768,
        compression_type="gzip",
        max_in_flight_requests_per_connection=1,
    )
    transaction_futures = []
    truth_futures = []
    started = time.perf_counter()
    try:
        for record in records:
            event = record.event
            transaction_futures.append(
                producer.send(
                    transactions_topic,
                    key=event.sender_id,
                    value=event.model_dump(mode="json"),
                )
            )
            truth_futures.append(
                producer.send(
                    ground_truth_topic,
                    key=event.tx_id,
                    value={
                        "tx_id": event.tx_id,
                        "is_fraud": record.is_fraud,
                        "fraud_pattern": record.fraud_pattern,
                    },
                )
            )
            if len(transaction_futures) >= batch_size:
                _confirm_batch(transaction_futures, truth_futures)
                transaction_futures.clear()
                truth_futures.clear()
        _confirm_batch(transaction_futures, truth_futures)
        producer.flush(timeout=60)
    except Exception:
        producer.close(timeout=10)
        raise
    producer.close(timeout=10)
    elapsed = time.perf_counter() - started
    return len(records) / elapsed if elapsed else float("inf")


def _confirm_batch(transaction_futures: list[Any], truth_futures: list[Any]) -> None:
    for future in transaction_futures + truth_futures:
        try:
            future.get(timeout=60)
        except KafkaError as exc:
            raise RuntimeError("Failed to publish simulator record to Kafka") from exc


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Generate synthetic transactions and publish them to Redpanda."
    )
    parser.add_argument("--count", type=int, default=1000, help="Normal events to generate")
    parser.add_argument("--fraud-rate", type=float, default=None)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument(
        "--bootstrap-servers",
        default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092"),
    )
    parser.add_argument("--config", type=Path, default=DEFAULT_CONFIG)
    parser.add_argument(
        "--topic", default=os.getenv("TRANSACTIONS_TOPIC", "transactions.raw")
    )
    parser.add_argument(
        "--ground-truth-topic",
        default=os.getenv("GROUND_TRUTH_TOPIC", "transactions.ground_truth"),
    )
    args = parser.parse_args()

    generator = SyntheticTransactionGenerator(seed=args.seed, config_path=args.config)
    records = generator.generate(args.count, fraud_rate=args.fraud_rate)
    rate = publish_records(
        records,
        bootstrap_servers=args.bootstrap_servers,
        transactions_topic=args.topic,
        ground_truth_topic=args.ground_truth_topic,
    )
    print(f"Published {len(records)} transactions ({rate:.0f} events/second).")


if __name__ == "__main__":
    main()
