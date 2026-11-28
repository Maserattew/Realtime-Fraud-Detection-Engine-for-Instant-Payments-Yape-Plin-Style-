from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal

import pytest
from pydantic import ValidationError

from src.schemas import DecisionType, FraudDecision, TransactionEvent, TransactionType


def valid_transaction(**overrides: object) -> dict[str, object]:
    transaction: dict[str, object] = {
        "tx_id": "tx-001",
        "timestamp_utc": "2026-01-15T12:00:00Z",
        "sender_id": "user-001",
        "receiver_id": "user-002",
        "amount_pen": "12.50",
        "tx_type": "P2P",
        "currency": "PEN",
    }
    transaction.update(overrides)
    return transaction


def test_transaction_event_parses_amount_and_normalizes_timestamp() -> None:
    event = TransactionEvent.model_validate(
        valid_transaction(
            timestamp_utc=datetime(
                2026, 1, 15, 7, 0, tzinfo=timezone(timedelta(hours=-5))
            )
        )
    )

    assert event.amount_pen == Decimal("12.50")
    assert event.tx_type is TransactionType.P2P
    assert event.currency == "PEN"
    assert event.timestamp_utc == datetime(2026, 1, 15, 12, 0, tzinfo=UTC)


@pytest.mark.parametrize(
    "overrides",
    [
        {"amount_pen": "0"},
        {"timestamp_utc": "2026-01-15T12:00:00"},
        {"lat": 10},
        {"lat": 91, "lon": -77},
        {"currency": "USD"},
        {"tx_type": "QR"},
        {"unexpected": "field"},
    ],
)
def test_transaction_event_rejects_invalid_values(
    overrides: dict[str, object],
) -> None:
    with pytest.raises(ValidationError):
        TransactionEvent.model_validate(valid_transaction(**overrides))


def test_fraud_decision_accepts_explained_score() -> None:
    decision = FraudDecision(
        tx_id="tx-001",
        evaluated_at_utc="2026-01-15T12:00:00Z",
        risk_score=82.5,
        decision=DecisionType.CHALLENGE,
        reason_codes=["NEW_DEVICE", "VELOCITY"],
    )

    assert decision.risk_score == 82.5
    assert decision.reason_codes == ["NEW_DEVICE", "VELOCITY"]


@pytest.mark.parametrize(
    "risk_score,reason_codes",
    [
        (-0.1, []),
        (100.1, []),
        (float("nan"), []),
        (50, ["", "VELOCITY"]),
        (50, ["VELOCITY", "VELOCITY"]),
    ],
)
def test_fraud_decision_rejects_invalid_values(
    risk_score: float, reason_codes: list[str]
) -> None:
    with pytest.raises(ValidationError):
        FraudDecision(
            tx_id="tx-001",
            evaluated_at_utc="2026-01-15T12:00:00Z",
            risk_score=risk_score,
            decision="APPROVE",
            reason_codes=reason_codes,
        )
