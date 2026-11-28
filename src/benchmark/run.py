from __future__ import annotations

import argparse
import json
import math
import os
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Event, Lock
from time import perf_counter
from typing import Any

from kafka import KafkaConsumer, KafkaProducer

from src.simulator import SimulationRecord, SyntheticTransactionGenerator


def percentile(values: list[float], value: float) -> float:
    if not values:
        raise ValueError("cannot calculate a percentile from an empty sample")
    ordered = sorted(values)
    return ordered[max(0, math.ceil(value * len(ordered)) - 1)]


def _prepare_benchmark_records(
    records: list[SimulationRecord], run_id: str
) -> list[SimulationRecord]:
    prefix = f"benchmark-{run_id}-"
    namespaced: list[SimulationRecord] = []
    for record in records:
        event = record.event
        namespaced.append(
            SimulationRecord(
                event=event.model_copy(
                    update={
                        "tx_id": f"{prefix}{event.tx_id}",
                        "sender_id": f"{prefix}{event.sender_id}",
                        "receiver_id": f"{prefix}{event.receiver_id}",
                        "device_id": (
                            None
                            if event.device_id is None
                            else f"{prefix}{event.device_id}"
                        ),
                        "ip_hash": (
                            None
                            if event.ip_hash is None
                            else f"{prefix}{event.ip_hash}"
                        ),
                    }
                ),
                is_fraud=record.is_fraud,
                fraud_pattern=record.fraud_pattern,
            )
        )
    return sorted(namespaced, key=lambda record: record.event.timestamp_utc)


def run_benchmark(
    bootstrap_servers: str = "localhost:19092",
    count: int = 1000,
    fraud_rate: float = 0.02,
    seed: int = 42,
    timeout_seconds: int = 120,
    output_path: Path = Path("data/benchmarks/latest.json"),
    decisions_topic: str = "transactions.decisions",
    transactions_topic: str = "transactions.raw",
    ground_truth_topic: str = "transactions.ground_truth",
) -> dict[str, Any]:
    if count <= 0:
        raise ValueError("count must be positive")
    run_id = uuid.uuid4().hex
    group_id = f"fraud-benchmark-{run_id}"
    consumer = KafkaConsumer(
        decisions_topic,
        bootstrap_servers=bootstrap_servers.split(","),
        group_id=group_id,
        enable_auto_commit=False,
        auto_offset_reset="latest",
    )
    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers.split(","),
        acks="all",
        retries=10,
        max_in_flight_requests_per_connection=1,
    )
    try:
        consumer.poll(timeout_ms=1000, max_records=1)
        generator = SyntheticTransactionGenerator(seed=seed)
        records = _prepare_benchmark_records(
            generator.generate(
                count,
                fraud_rate=fraud_rate,
                include_perturbations=False,
            ),
            run_id,
        )
        labels = {record.event.tx_id: record for record in records}
        sent_at: dict[str, float] = {}
        received: dict[str, dict[str, Any]] = {}
        latencies_ms: list[float] = []
        received_lock = Lock()
        reader_stop = Event()

        def received_count() -> int:
            with received_lock:
                return len(received)

        def collect_decisions() -> None:
            while not reader_stop.is_set() and received_count() < len(labels):
                for batch in consumer.poll(
                    timeout_ms=100, max_records=500
                ).values():
                    received_at = perf_counter()
                    for message in batch:
                        envelope = json.loads(message.value.decode("utf-8"))
                        tx_id = envelope["decision"]["tx_id"]
                        with received_lock:
                            if tx_id not in labels or tx_id in received:
                                continue
                            received[tx_id] = envelope
                            latencies_ms.append(
                                (received_at - sent_at[tx_id]) * 1000
                            )

        start = perf_counter()
        with ThreadPoolExecutor(max_workers=1) as executor:
            reader = executor.submit(collect_decisions)
            try:
                for record in records:
                    event = record.event
                    with received_lock:
                        sent_at[event.tx_id] = perf_counter()
                    producer.send(
                        transactions_topic,
                        key=event.sender_id.encode("utf-8"),
                        value=json.dumps(
                            event.model_dump(mode="json"), separators=(",", ":")
                        ).encode("utf-8"),
                    ).get(timeout=30)
                    producer.send(
                        ground_truth_topic,
                        key=event.tx_id.encode("utf-8"),
                        value=json.dumps(
                            {
                                "tx_id": event.tx_id,
                                "is_fraud": record.is_fraud,
                                "fraud_pattern": record.fraud_pattern,
                            },
                            separators=(",", ":"),
                        ).encode("utf-8"),
                    ).get(timeout=30)
                producer.flush(timeout=30)

                deadline = time.monotonic() + timeout_seconds
                while (
                    received_count() < len(labels)
                    and time.monotonic() < deadline
                ):
                    if reader.done():
                        reader.result()
                    time.sleep(0.01)
            finally:
                reader_stop.set()
                reader.result(timeout=5)

        elapsed_seconds = perf_counter() - start
        missing = sorted(set(labels) - set(received))
        if missing:
            raise TimeoutError(
                f"Received {len(received)}/{len(labels)} decisions; "
                f"{len(missing)} transactions are missing"
            )

        false_positives = 0
        false_negatives = 0
        fraud_count = 0
        normal_count = 0
        for tx_id, record in labels.items():
            is_fraud = record.is_fraud
            predicted_fraud = (
                received[tx_id]["decision"]["decision"] != "APPROVE"
            )
            if is_fraud:
                fraud_count += 1
                false_negatives += int(not predicted_fraud)
            else:
                normal_count += 1
                false_positives += int(predicted_fraud)

        report: dict[str, Any] = {
            "run_id": run_id,
            "seed": seed,
            "normal_events_requested": count,
            "events_published": len(records),
            "fraud_rate_requested": fraud_rate,
            "fraud_events": fraud_count,
            "normal_events": normal_count,
            "elapsed_seconds": round(elapsed_seconds, 6),
            "throughput_events_per_second": round(
                len(received) / elapsed_seconds, 2
            ),
            "latency_ms": {
                "p50": round(percentile(latencies_ms, 0.50), 3),
                "p95": round(percentile(latencies_ms, 0.95), 3),
                "p99": round(percentile(latencies_ms, 0.99), 3),
                "max": round(max(latencies_ms), 3),
            },
            "false_positives": false_positives,
            "false_negatives": false_negatives,
            "false_positive_rate": (
                round(false_positives / normal_count, 6) if normal_count else 0
            ),
            "false_negative_rate": (
                round(false_negatives / fraud_count, 6) if fraud_count else 0
            ),
            "decisions": {
                decision: sum(
                    envelope["decision"]["decision"] == decision
                    for envelope in received.values()
                )
                for decision in ("APPROVE", "CHALLENGE", "BLOCK")
            },
        }
        output_path.parent.mkdir(parents=True, exist_ok=True)
        output_path.write_text(
            json.dumps(report, indent=2, ensure_ascii=False) + "\n",
            encoding="utf-8",
        )
        return report
    finally:
        consumer.close()
        producer.close()


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Measure decision latency and fraud detection metrics end to end."
    )
    parser.add_argument("--count", type=int, default=1000)
    parser.add_argument("--fraud-rate", type=float, default=0.02)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--timeout-seconds", type=int, default=120)
    parser.add_argument(
        "--bootstrap-servers",
        default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092"),
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=Path("data/benchmarks/latest.json"),
    )
    args = parser.parse_args()
    report = run_benchmark(
        bootstrap_servers=args.bootstrap_servers,
        count=args.count,
        fraud_rate=args.fraud_rate,
        seed=args.seed,
        timeout_seconds=args.timeout_seconds,
        output_path=args.output,
    )
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
