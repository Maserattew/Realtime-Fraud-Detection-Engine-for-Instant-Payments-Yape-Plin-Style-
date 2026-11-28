from __future__ import annotations

from src.benchmark.run import _prepare_benchmark_records
from src.simulator import SyntheticTransactionGenerator


def test_benchmark_records_are_ordered_and_isolated_between_runs() -> None:
    generator = SyntheticTransactionGenerator(seed=42)
    records = generator.generate_fraud_scenario("IMPOSSIBLE_TRAVEL")
    records.extend(
        generator.generate(3, fraud_rate=0, include_perturbations=False)
    )
    timestamps = [record.event.timestamp_utc for record in records]
    assert timestamps != sorted(timestamps)

    first_run = _prepare_benchmark_records(records, "first")
    second_run = _prepare_benchmark_records(records, "second")

    assert first_run[0].event.tx_id != second_run[0].event.tx_id
    assert first_run[0].event.sender_id != second_run[0].event.sender_id
    assert first_run[0].event.receiver_id != second_run[0].event.receiver_id
    assert first_run[0].event.device_id != second_run[0].event.device_id
    assert first_run[0].event.ip_hash != second_run[0].event.ip_hash
    assert [record.event.timestamp_utc for record in first_run] == sorted(
        record.event.timestamp_utc for record in first_run
    )
    expected_labels = [
        (record.is_fraud, record.fraud_pattern)
        for record in sorted(records, key=lambda record: record.event.timestamp_utc)
    ]
    assert [
        (record.is_fraud, record.fraud_pattern) for record in first_run
    ] == expected_labels
