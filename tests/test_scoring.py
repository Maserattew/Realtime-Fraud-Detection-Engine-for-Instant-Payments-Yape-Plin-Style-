from __future__ import annotations

import uuid
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest
from redis import Redis
from redis.exceptions import RedisError

from src.schemas import DecisionType, TransactionEvent
from src.scoring import FraudScorer
from src.simulator import FRAUD_PATTERNS, SyntheticTransactionGenerator
from src.state import ApplyStatus, RedisSlidingWindowState


@pytest.fixture
def fraud_state() -> Iterator[RedisSlidingWindowState]:
    client = Redis.from_url("redis://localhost:6379/0", decode_responses=True)
    try:
        client.ping()
    except RedisError:
        pytest.skip("Redis is required for scoring integration tests")
    prefix = f"test-scoring-{uuid.uuid4().hex}"
    state = RedisSlidingWindowState(client, key_prefix=prefix)
    yield state
    for key in client.scan_iter(match=f"{prefix}:*"):
        client.delete(key)
    client.close()


@pytest.fixture
def scorer() -> FraudScorer:
    return FraudScorer()


def event(
    tx_id: str,
    at: datetime,
    sender: str,
    receiver: str,
    amount: str = "10.00",
    device: str = "usual-device",
    lat: float = -12.0464,
    lon: float = -77.0428,
) -> TransactionEvent:
    return TransactionEvent(
        tx_id=tx_id,
        timestamp_utc=at,
        sender_id=sender,
        receiver_id=receiver,
        amount_pen=Decimal(amount),
        tx_type="P2P",
        device_id=device,
        lat=lat,
        lon=lon,
    )


def evaluate_and_apply(
    state: RedisSlidingWindowState, scorer: FraudScorer, transaction: TransactionEvent
):
    sender_snapshot = state.get_user_snapshot(
        transaction.sender_id, transaction.timestamp_utc
    )
    receiver_snapshot = state.get_user_snapshot(
        transaction.receiver_id, transaction.timestamp_utc
    )
    sender_metrics = state.preview_metrics(
        transaction.sender_id,
        transaction.timestamp_utc,
        "outgoing",
        transaction.amount_pen,
        transaction.receiver_id,
    )
    receiver_metrics = state.preview_metrics(
        transaction.receiver_id,
        transaction.timestamp_utc,
        "incoming",
        transaction.amount_pen,
        transaction.sender_id,
    )
    result = scorer.evaluate(
        transaction,
        state,
        sender_snapshot,
        receiver_snapshot,
        sender_metrics,
        receiver_metrics,
    )
    assert state.apply_event(transaction).status is ApplyStatus.APPLIED
    return result


def seed_events(
    state: RedisSlidingWindowState, transactions: list[TransactionEvent]
) -> None:
    for transaction in transactions:
        assert state.apply_event(transaction).status is ApplyStatus.APPLIED


def test_normal_transaction_is_approved_without_risk_signals(
    fraud_state: RedisSlidingWindowState, scorer: FraudScorer
) -> None:
    at = datetime(2026, 11, 27, 12, 0, tzinfo=UTC)

    result = evaluate_and_apply(
        fraud_state, scorer, event("normal", at, "user-a", "user-b", "15.00")
    )

    assert result.decision.decision is DecisionType.APPROVE
    assert result.decision.risk_score == 0
    assert result.decision.reason_codes == []


def test_ten_small_transfers_trigger_velocity_smurfing(
    fraud_state: RedisSlidingWindowState, scorer: FraudScorer
) -> None:
    at = datetime(2026, 11, 27, 12, 0, tzinfo=UTC)
    seed_events(
        fraud_state,
        [
            event(f"velocity-{i}", at + timedelta(seconds=i), "sender", f"r-{i}")
            for i in range(9)
        ],
    )

    result = evaluate_and_apply(
        fraud_state,
        scorer,
        event("velocity-trigger", at + timedelta(seconds=9), "sender", "r-9"),
    )

    assert result.signals["VELOCITY_SMURFING"]
    assert result.decision.risk_score >= 60
    assert result.decision.decision is DecisionType.BLOCK


def test_impossible_travel_uses_latest_location_and_event_time(
    fraud_state: RedisSlidingWindowState, scorer: FraudScorer
) -> None:
    at = datetime(2026, 11, 27, 12, 0, tzinfo=UTC)
    seed_events(
        fraud_state,
        [event("location-first", at, "traveler", "r-1", lat=-12.0464, lon=-77.0428)],
    )

    result = evaluate_and_apply(
        fraud_state,
        scorer,
        event(
            "location-far",
            at + timedelta(minutes=8),
            "traveler",
            "r-2",
            lat=-13.5320,
            lon=-71.9675,
        ),
    )

    assert result.signals["IMPOSSIBLE_TRAVEL"]
    assert result.decision.decision is DecisionType.BLOCK


def test_robust_amount_anomaly_and_new_device_are_explained(
    fraud_state: RedisSlidingWindowState, scorer: FraudScorer
) -> None:
    at = datetime(2026, 11, 27, 12, 0, tzinfo=UTC)
    seed_events(
        fraud_state,
        [
            event(f"history-{i}", at + timedelta(seconds=i), "user", f"r-{i}")
            for i in range(8)
        ],
    )

    result = evaluate_and_apply(
        fraud_state,
        scorer,
        event(
            "ato",
            at + timedelta(seconds=5),
            "user",
            "new-recipient",
            "5000",
            device="unknown-device",
        ),
    )

    assert result.signals["AMOUNT_ANOMALY"]
    assert result.signals["NEW_DEVICE"]
    assert result.decision.risk_score == 100
    assert result.decision.decision is DecisionType.BLOCK
    assert set(result.decision.reason_codes) == {"AMOUNT_ANOMALY", "NEW_DEVICE"}


def test_mule_fan_in_and_fast_drain_are_distinct_signals(
    fraud_state: RedisSlidingWindowState, scorer: FraudScorer
) -> None:
    at = datetime(2026, 11, 27, 12, 0, tzinfo=UTC)
    seed_events(
        fraud_state,
        [
            event(
                f"deposit-{i}",
                at + timedelta(seconds=i),
                f"source-{i}",
                "mule",
                "50",
            )
            for i in range(4)
        ],
    )
    below_threshold = evaluate_and_apply(
        fraud_state,
        scorer,
        event("deposit-4", at + timedelta(seconds=4), "source-4", "mule", "50"),
    )
    fan_in = evaluate_and_apply(
        fraud_state,
        scorer,
        event("deposit-5", at + timedelta(seconds=5), "source-5", "mule", "50"),
    )
    drain = evaluate_and_apply(
        fraud_state,
        scorer,
        event("drain", at + timedelta(seconds=6), "mule", "destination", "240"),
    )

    assert not below_threshold.signals["MULE_FAN_IN"]
    assert fan_in.signals["MULE_FAN_IN"]
    assert fan_in.decision.decision is DecisionType.BLOCK
    assert drain.signals["MULE_FAST_DRAIN"]
    assert drain.decision.decision is DecisionType.BLOCK


def test_velocity_smurfing_requires_multiple_recipients(
    fraud_state: RedisSlidingWindowState, scorer: FraudScorer
) -> None:
    at = datetime(2026, 11, 27, 12, 0, tzinfo=UTC)
    seed_events(
        fraud_state,
        [
            event(
                f"same-recipient-{i}",
                at + timedelta(seconds=i),
                "sender",
                f"recipient-{i % 2}",
                "8.50",
            )
            for i in range(4)
        ],
    )

    result = evaluate_and_apply(
        fraud_state,
        scorer,
        event(
            "same-recipient-trigger",
            at + timedelta(seconds=4),
            "sender",
            "recipient-0",
            "8.50",
        ),
    )

    assert not result.signals["VELOCITY_SMURFING"]


def test_three_edge_rebound_cycle_is_detected(
    fraud_state: RedisSlidingWindowState, scorer: FraudScorer
) -> None:
    at = datetime(2026, 11, 27, 12, 0, tzinfo=UTC)
    seed_events(
        fraud_state,
        [
            event("edge-1", at, "a", "b"),
            event("edge-2", at + timedelta(seconds=1), "b", "c"),
            event("edge-3", at + timedelta(seconds=2), "c", "a"),
        ],
    )

    result = evaluate_and_apply(
        fraud_state,
        scorer,
        event("edge-close", at + timedelta(seconds=3), "a", "b"),
    )

    assert result.signals["GRAPH_REBOUND"]
    assert "GRAPH_REBOUND" in result.decision.reason_codes
    assert result.decision.decision is DecisionType.BLOCK


@pytest.mark.parametrize("pattern", FRAUD_PATTERNS)
def test_synthetic_scenario_predictions_match_actionable_ground_truth(
    fraud_state: RedisSlidingWindowState,
    scorer: FraudScorer,
    pattern: str,
) -> None:
    start = datetime(2026, 11, 27, 12, 0, tzinfo=UTC)
    records = SyntheticTransactionGenerator(seed=42, start_time=start).generate_fraud_scenario(
        pattern
    )

    for record in records:
        result = evaluate_and_apply(fraud_state, scorer, record.event)
        assert (result.decision.decision is not DecisionType.APPROVE) is record.is_fraud
