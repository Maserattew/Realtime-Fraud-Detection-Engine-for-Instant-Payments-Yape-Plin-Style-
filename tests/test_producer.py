from datetime import UTC, datetime
from typing import ClassVar

import pytest
from kafka.errors import KafkaError

from src.schemas import TransactionEvent
from src.simulator import SimulationRecord
from src.simulator import producer as producer_module


class FakeFuture:
    def __init__(self, fail: bool = False) -> None:
        self.fail = fail

    def get(self, timeout: int) -> object:
        assert timeout > 0
        if self.fail:
            raise KafkaError("broker unavailable")
        return object()


class FakeKafkaProducer:
    fail: ClassVar[bool] = False
    messages: ClassVar[list[tuple[str, str, dict[str, object]]]] = []
    closed: ClassVar[bool] = False

    def __init__(self, **kwargs: object) -> None:
        assert kwargs.get("acks") == "all"
        self.messages = []
        type(self).messages = self.messages
        type(self).closed = False

    def send(self, topic: str, key: str, value: dict[str, object]) -> FakeFuture:
        self.messages.append((topic, key, value))
        return FakeFuture(fail=type(self).fail)

    def flush(self, timeout: int) -> None:
        assert timeout > 0

    def close(self, timeout: int) -> None:
        assert timeout > 0
        type(self).closed = True


def sample_record() -> SimulationRecord:
    event = TransactionEvent(
        tx_id="tx-1",
        timestamp_utc=datetime(2026, 11, 27, tzinfo=UTC),
        sender_id="sender-1",
        receiver_id="receiver-1",
        amount_pen="20",
        tx_type="P2P",
    )
    return SimulationRecord(event=event, is_fraud=True, fraud_pattern="SMURFING")


def test_publisher_partitions_by_sender_and_keeps_ground_truth_separate(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    FakeKafkaProducer.fail = False
    monkeypatch.setattr(producer_module, "KafkaProducer", FakeKafkaProducer)

    published_rate = producer_module.publish_records([sample_record()], "broker:9092")

    transaction, ground_truth = FakeKafkaProducer.messages
    assert transaction[0] == "transactions.raw"
    assert transaction[1] == "sender-1"
    assert "fraud_pattern" not in transaction[2]
    assert ground_truth[0] == "transactions.ground_truth"
    assert ground_truth[1] == "tx-1"
    assert ground_truth[2]["fraud_pattern"] == "SMURFING"
    assert published_rate > 0
    assert FakeKafkaProducer.closed


def test_publisher_surfaces_broker_failures(monkeypatch: pytest.MonkeyPatch) -> None:
    FakeKafkaProducer.fail = True
    monkeypatch.setattr(producer_module, "KafkaProducer", FakeKafkaProducer)

    with pytest.raises(RuntimeError, match="Failed to publish"):
        producer_module.publish_records([sample_record()], "broker:9092")

    assert FakeKafkaProducer.closed
    FakeKafkaProducer.fail = False
