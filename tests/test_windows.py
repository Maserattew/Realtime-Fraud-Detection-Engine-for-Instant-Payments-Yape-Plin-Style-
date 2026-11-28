from __future__ import annotations

import uuid
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest
from redis import Redis
from redis.exceptions import RedisError

from src.schemas import TransactionEvent
from src.state import ApplyStatus, RedisSlidingWindowState


@pytest.fixture
def redis_state() -> Iterator[RedisSlidingWindowState]:
    client = Redis.from_url("redis://localhost:6379/0", decode_responses=True)
    try:
        client.ping()
    except RedisError:
        pytest.skip("Redis is required for sliding-window integration tests")
    prefix = f"test-fraud-{uuid.uuid4().hex}"
    state = RedisSlidingWindowState(client, key_prefix=prefix)
    yield state
    for key in client.scan_iter(match=f"{prefix}:*"):
        client.delete(key)
    client.close()


def make_event(
    tx_id: str,
    timestamp: datetime,
    sender_id: str = "sender",
    receiver_id: str = "receiver",
    amount: str = "10.00",
    device_id: str = "device-1",
    lat: float | None = -12.0,
    lon: float | None = -77.0,
) -> TransactionEvent:
    return TransactionEvent(
        tx_id=tx_id,
        timestamp_utc=timestamp,
        sender_id=sender_id,
        receiver_id=receiver_id,
        amount_pen=Decimal(amount),
        tx_type="P2P",
        device_id=device_id,
        lat=lat,
        lon=lon,
    )


def test_windows_use_inclusive_event_time_boundaries(redis_state: RedisSlidingWindowState) -> None:
    at = datetime(2026, 11, 27, 12, 0, tzinfo=UTC)
    events = [
        make_event("older-than-day", at - timedelta(days=1, milliseconds=1)),
        make_event("at-day-boundary", at - timedelta(days=1)),
        make_event("hour-boundary", at - timedelta(hours=1)),
        make_event("five-minute-boundary", at - timedelta(minutes=5)),
        make_event("minute-boundary", at - timedelta(minutes=1)),
        make_event("just-before-minute", at - timedelta(minutes=1, milliseconds=1)),
        make_event("current", at),
    ]
    for event in events:
        assert redis_state.apply_event(event).status is ApplyStatus.APPLIED

    metrics = redis_state.get_user_metrics("sender", at)
    assert metrics.windows[60].outgoing_count == 2
    assert metrics.windows[60].outgoing_amount_pen == Decimal("20.00")
    assert metrics.windows[300].outgoing_count == 4
    assert metrics.windows[3600].outgoing_count == 5
    assert metrics.windows[86400].outgoing_count == 6


def test_duplicate_is_idempotent_and_does_not_change_window_metrics(
    redis_state: RedisSlidingWindowState,
) -> None:
    at = datetime(2026, 11, 27, 12, 0, tzinfo=UTC)
    event = make_event("same-id", at)

    assert redis_state.apply_event(event).status is ApplyStatus.APPLIED
    assert redis_state.apply_event(event).status is ApplyStatus.DUPLICATE
    metrics = redis_state.get_user_metrics("sender", at).windows[60]
    assert metrics.outgoing_count == 1
    assert metrics.incoming_count == 0


def test_decision_outbox_is_atomic_and_reused_on_duplicate(
    redis_state: RedisSlidingWindowState,
) -> None:
    at = datetime(2026, 11, 27, 12, 0, tzinfo=UTC)
    event = make_event("outbox-tx", at)
    original_decision = '{"tx_id":"outbox-tx","risk_score":75}'

    first = redis_state.apply_event(event, decision_payload=original_decision)
    duplicate = redis_state.apply_event(event, decision_payload='{"risk_score":0}')

    assert first.status is ApplyStatus.APPLIED
    assert first.decision_payload == original_decision
    assert duplicate.status is ApplyStatus.DUPLICATE
    assert duplicate.decision_payload == original_decision
    assert redis_state.get_decision_payload(event.tx_id) == original_decision


def test_out_of_order_events_within_lateness_are_indexed_by_event_time(
    redis_state: RedisSlidingWindowState,
) -> None:
    at = datetime(2026, 11, 27, 12, 0, tzinfo=UTC)
    later = make_event("later", at)
    earlier = make_event(
        "earlier", at - timedelta(minutes=5), receiver_id="earlier-recipient"
    )

    assert redis_state.apply_event(later).status is ApplyStatus.APPLIED
    assert redis_state.apply_event(earlier).status is ApplyStatus.APPLIED
    metrics = redis_state.get_user_metrics("sender", at).windows[300]
    assert metrics.outgoing_count == 2
    assert metrics.distinct_recipients == 2


def test_event_beyond_account_watermark_is_rejected_without_state_mutation(
    redis_state: RedisSlidingWindowState,
) -> None:
    at = datetime(2026, 11, 27, 12, 0, tzinfo=UTC)
    latest = make_event("latest", at)
    too_late = make_event(
        "too-late",
        at - timedelta(minutes=5, milliseconds=1),
        receiver_id="new-recipient",
    )

    assert redis_state.apply_event(latest).status is ApplyStatus.APPLIED
    assert redis_state.apply_event(too_late).status is ApplyStatus.TOO_LATE
    assert redis_state.get_user_metrics("sender", at).windows[86400].outgoing_count == 1


def test_profile_uses_latest_event_time_and_tracks_usual_device(
    redis_state: RedisSlidingWindowState,
) -> None:
    at = datetime(2026, 11, 27, 12, 0, tzinfo=UTC)
    assert redis_state.apply_event(make_event("latest", at, device_id="usual")).status is ApplyStatus.APPLIED
    assert redis_state.apply_event(
        make_event(
            "older",
            at - timedelta(minutes=1),
            device_id="older-device",
            lat=-13.0,
            lon=-71.0,
        )
    ).status is ApplyStatus.APPLIED

    profile = redis_state.get_profile("sender")
    assert profile["last_tx_id"] == "latest"
    assert profile["last_lat"] == "-12.0"
    assert profile["usual_device_id"] == "usual"
