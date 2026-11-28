from __future__ import annotations

import math
import statistics
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import yaml

from src.schemas import DecisionType, FraudDecision, TransactionEvent
from src.state import RedisSlidingWindowState, UserStateSnapshot, UserWindowMetrics

DEFAULT_SCORING_CONFIG = (
    Path(__file__).resolve().parents[2] / "config" / "scoring_thresholds.yaml"
)
EARTH_RADIUS_KM = 6371.0088
MODIFIED_Z_FACTOR = 0.6745


@dataclass(frozen=True)
class ScoringResult:
    decision: FraudDecision
    signals: dict[str, bool]


class FraudScorer:
    def __init__(self, config_path: Path = DEFAULT_SCORING_CONFIG) -> None:
        with config_path.open("r", encoding="utf-8") as config_file:
            config = yaml.safe_load(config_file)
        self.config: dict[str, Any] = config["scoring"]
        self._validate_config()

    def evaluate(
        self,
        event: TransactionEvent,
        state: RedisSlidingWindowState,
        sender_snapshot: UserStateSnapshot,
        receiver_snapshot: UserStateSnapshot,
        sender_metrics: UserWindowMetrics,
        receiver_metrics: UserWindowMetrics,
        evaluated_at_utc: datetime | None = None,
    ) -> ScoringResult:
        signals = {
            "VELOCITY_SMURFING": self._velocity_smurfing(event, sender_metrics),
            "IMPOSSIBLE_TRAVEL": self._impossible_travel(
                event, sender_snapshot.profile
            ),
            "AMOUNT_ANOMALY": self._amount_anomaly(
                event, sender_snapshot.outgoing
            ),
            "NEW_DEVICE": self._new_device(event, sender_snapshot.profile),
            "MULE_FAN_IN": self._mule_fan_in(
                event, receiver_snapshot.incoming, receiver_metrics
            ),
            "MULE_FAST_DRAIN": self._mule_fast_drain(
                event, sender_snapshot.incoming
            ),
            "GRAPH_REBOUND": state.has_recent_path(
                event.receiver_id,
                event.sender_id,
                event.timestamp_utc,
                lookback_seconds=int(self.config["graph"]["lookback_seconds"]),
                max_edges=int(self.config["graph"]["max_path_edges"]),
                max_neighbors_per_node=int(
                    self.config["graph"]["max_neighbors_per_node"]
                ),
            ),
        }
        weights = self.config["weights"]
        score = min(
            100.0,
            float(
                sum(
                    int(weights[self._weight_key(reason_code)])
                    for reason_code, triggered in signals.items()
                    if triggered
                )
            ),
        )
        if score <= float(self.config["approve_max"]):
            decision = DecisionType.APPROVE
        elif score <= float(self.config["challenge_max"]):
            decision = DecisionType.CHALLENGE
        else:
            decision = DecisionType.BLOCK
        result = FraudDecision(
            tx_id=event.tx_id,
            evaluated_at_utc=evaluated_at_utc or datetime.now(UTC),
            risk_score=score,
            decision=decision,
            reason_codes=[
                reason_code
                for reason_code, triggered in signals.items()
                if triggered
            ],
        )
        return ScoringResult(result, signals)

    def _velocity_smurfing(
        self, event: TransactionEvent, metrics: UserWindowMetrics
    ) -> bool:
        velocity = self.config["velocity"]
        return (
            metrics.windows[60].outgoing_count
            >= int(velocity["max_count_60s"])
            and metrics.windows[60].distinct_recipients
            >= int(velocity["min_distinct_recipients_60s"])
            and float(event.amount_pen) <= float(velocity["small_amount_pen"])
        )

    def _impossible_travel(
        self, event: TransactionEvent, profile: dict[str, str]
    ) -> bool:
        required = (
            "last_lat",
            "last_lon",
            "last_location_event_time_ms",
        )
        if event.lat is None or event.lon is None or any(key not in profile for key in required):
            return False
        previous_time = int(profile["last_location_event_time_ms"])
        elapsed_seconds = event.timestamp_utc.timestamp() - previous_time / 1000
        if elapsed_seconds <= 0:
            return False
        distance = self._haversine_km(
            float(profile["last_lat"]),
            float(profile["last_lon"]),
            event.lat,
            event.lon,
        )
        speed_kmh = distance / (elapsed_seconds / 3600)
        return speed_kmh > float(self.config["location"]["max_speed_kmh"])

    def _amount_anomaly(
        self, event: TransactionEvent, history: tuple[dict[str, Any], ...]
    ) -> bool:
        amounts = [float(entry["amount_pen"]) for entry in history]
        amount = float(event.amount_pen)
        amount_config = self.config["amount"]
        min_history = int(amount_config["min_history"])
        if len(amounts) < min_history:
            return amount >= float(amount_config["fallback_amount_pen"])

        median = statistics.median(amounts)
        mad = statistics.median(abs(value - median) for value in amounts)
        if mad == 0:
            return amount >= median * float(amount_config["zero_mad_multiplier"])
        modified_z = MODIFIED_Z_FACTOR * (amount - median) / mad
        return modified_z >= float(amount_config["modified_z_threshold"])

    def _new_device(self, event: TransactionEvent, profile: dict[str, str]) -> bool:
        device_config = self.config["device"]
        usual_device = profile.get("usual_device_id")
        usual_count = int(profile.get("usual_device_count", "0"))
        return (
            event.device_id is not None
            and usual_device is not None
            and usual_count >= int(device_config["min_observations"])
            and event.device_id != usual_device
        )

    def _mule_fan_in(
        self,
        event: TransactionEvent,
        receiver_history: tuple[dict[str, Any], ...],
        receiver_metrics: UserWindowMetrics,
    ) -> bool:
        if event.tx_type.value != "P2P":
            return False
        window_seconds = int(self.config["mule"]["rapid_transfer_seconds"])
        threshold = int(self.config["mule"]["min_distinct_senders_5m"])
        cutoff = event.timestamp_utc.timestamp() - window_seconds
        distinct_senders = {
            entry["counterparty_id"]
            for entry in receiver_history
            if datetime.fromisoformat(entry["timestamp_utc"]).timestamp() >= cutoff
        }
        distinct_senders.add(event.sender_id)
        incoming_count = receiver_metrics.windows[window_seconds].incoming_count
        return incoming_count >= threshold and len(distinct_senders) >= threshold

    def _mule_fast_drain(
        self, event: TransactionEvent, incoming_history: tuple[dict[str, Any], ...]
    ) -> bool:
        mule_config = self.config["mule"]
        cutoff = (
            event.timestamp_utc.timestamp()
            - int(mule_config["rapid_transfer_seconds"])
        )
        recent_incoming = [
            entry
            for entry in incoming_history
            if datetime.fromisoformat(entry["timestamp_utc"]).timestamp() >= cutoff
        ]
        received_amount = sum(float(entry["amount_pen"]) for entry in recent_incoming)
        return (
            len({entry["counterparty_id"] for entry in recent_incoming}) >= int(
                mule_config["min_distinct_senders_5m"]
            )
            and received_amount
            >= float(mule_config["fast_drain_min_received_pen"])
            and float(event.amount_pen)
            >= received_amount * float(mule_config["fast_drain_ratio"])
        )

    @staticmethod
    def _weight_key(reason_code: str) -> str:
        return reason_code.lower()

    def _validate_config(self) -> None:
        if not 0 <= float(self.config["approve_max"]) < float(
            self.config["challenge_max"]
        ) <= 100:
            raise ValueError("scoring decision thresholds must be ordered in 0..100")
        if set(self.config["weights"]) != {
            "velocity_smurfing",
            "impossible_travel",
            "amount_anomaly",
            "new_device",
            "mule_fan_in",
            "mule_fast_drain",
            "graph_rebound",
        }:
            raise ValueError("scoring weights must define every supported signal")
        if any(not 0 <= int(weight) <= 100 for weight in self.config["weights"].values()):
            raise ValueError("each scoring weight must be between 0 and 100")

    @staticmethod
    def _haversine_km(
        latitude_a: float, longitude_a: float, latitude_b: float, longitude_b: float
    ) -> float:
        lat_a, lat_b = math.radians(latitude_a), math.radians(latitude_b)
        delta_lat = math.radians(latitude_b - latitude_a)
        delta_lon = math.radians(longitude_b - longitude_a)
        value = (
            math.sin(delta_lat / 2) ** 2
            + math.cos(lat_a)
            * math.cos(lat_b)
            * math.sin(delta_lon / 2) ** 2
        )
        return 2 * EARTH_RADIUS_KM * math.asin(math.sqrt(min(1.0, value)))
