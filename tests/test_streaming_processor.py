from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any

from src.schemas import TransactionEvent
from src.state import ApplyStatus
from src.streaming.processor import KafkaTransactionProcessor


class FakeDelivery:
    def get(self, timeout: int) -> object:
        assert timeout > 0
        return object()


class FakeProducer:
    def __init__(self) -> None:
        self.messages: list[dict[str, Any]] = []

    def send(self, topic: str, key: bytes | None, value: bytes) -> FakeDelivery:
        self.messages.append(
            {"topic": topic, "key": key, "value": json.loads(value.decode("utf-8"))}
        )
        return FakeDelivery()


class FakeState:
    def __init__(self, status: ApplyStatus) -> None:
        self.status = status

    def apply_event(self, event: TransactionEvent) -> Any:
        assert event.tx_id
        return type("Result", (), {"status": self.status, "sender_metrics": None})()


def processor_with_state(status: ApplyStatus) -> KafkaTransactionProcessor:
    processor = KafkaTransactionProcessor.__new__(KafkaTransactionProcessor)
    processor.state = FakeState(status)
    processor.producer = FakeProducer()
    processor.error_topic = "transactions.errors"
    return processor


def valid_payload() -> bytes:
    return json.dumps(
        {
            "tx_id": "tx-valid",
            "timestamp_utc": datetime(2026, 11, 27, tzinfo=UTC).isoformat(),
            "sender_id": "sender",
            "receiver_id": "receiver",
            "amount_pen": "12.50",
            "currency": "PEN",
            "tx_type": "P2P",
        }
    ).encode("utf-8")


def test_invalid_event_is_sent_to_error_topic_with_source_metadata() -> None:
    processor = processor_with_state(ApplyStatus.APPLIED)

    result = processor.process_message(
        key=b"sender",
        value=b'{"amount_pen": 0}',
        topic="transactions.raw",
        partition=2,
        offset=17,
    )

    assert result is None
    assert len(processor.producer.messages) == 1
    error = processor.producer.messages[0]
    assert error["topic"] == "transactions.errors"
    assert error["value"]["error_type"] == "invalid_transaction"
    assert error["value"]["source_partition"] == 2
    assert error["value"]["source_offset"] == 17


def test_valid_duplicate_is_reported_as_idempotent_without_dlq() -> None:
    processor = processor_with_state(ApplyStatus.DUPLICATE)

    result = processor.process_message(
        key=b"sender",
        value=valid_payload(),
        topic="transactions.raw",
        partition=0,
        offset=5,
    )

    assert result is ApplyStatus.DUPLICATE
    assert processor.producer.messages == []


def test_late_event_is_sent_to_error_topic() -> None:
    processor = processor_with_state(ApplyStatus.TOO_LATE)

    result = processor.process_message(
        key=b"sender",
        value=valid_payload(),
        topic="transactions.raw",
        partition=0,
        offset=6,
    )

    assert result is ApplyStatus.TOO_LATE
    assert processor.producer.messages[0]["value"]["error_type"] == "event_too_late"
