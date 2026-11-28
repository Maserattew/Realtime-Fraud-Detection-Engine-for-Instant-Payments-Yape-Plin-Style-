from __future__ import annotations

import json
from dataclasses import dataclass, replace
from datetime import datetime
from decimal import Decimal
from enum import Enum
from typing import Any

from redis import Redis

from src.schemas import TransactionEvent

WINDOWS_SECONDS = (60, 300, 3600, 86400)

_APPLY_EVENT_SCRIPT = """
if redis.call("EXISTS", KEYS[1]) == 1 then
    return {0, "duplicate", redis.call("GET", KEYS[9]) or ""}
end

local event_time = tonumber(ARGV[1])
local allowed_lateness = tonumber(ARGV[2])
local retention_ms = tonumber(ARGV[3])
local sender_max = tonumber(redis.call("HGET", KEYS[7], "max_event_time_ms") or "-1")
local receiver_max = tonumber(redis.call("HGET", KEYS[8], "max_event_time_ms") or "-1")

if (sender_max >= 0 and event_time < sender_max - allowed_lateness)
    or (receiver_max >= 0 and event_time < receiver_max - allowed_lateness) then
    return {-1, "late"}
end

local ttl_seconds = math.ceil(retention_ms / 1000)
redis.call("SET", KEYS[1], "1", "EX", ttl_seconds)

local next_sender_max = math.max(sender_max, event_time)
local next_receiver_max = math.max(receiver_max, event_time)
redis.call("HSET", KEYS[7], "max_event_time_ms", next_sender_max)
redis.call("HSET", KEYS[8], "max_event_time_ms", next_receiver_max)
redis.call("EXPIRE", KEYS[7], ttl_seconds)
redis.call("EXPIRE", KEYS[8], ttl_seconds)

redis.call("ZADD", KEYS[2], event_time, ARGV[4])
redis.call("ZADD", KEYS[5], event_time, ARGV[5])

local device_id = ARGV[6]
if device_id ~= "" then
    local device_count = redis.call("HINCRBY", KEYS[6], "device_count:" .. device_id, 1)
    local current_max = tonumber(redis.call("HGET", KEYS[6], "usual_device_count") or "0")
    if device_count > current_max then
        redis.call("HSET", KEYS[6], "usual_device_id", device_id)
        redis.call("HSET", KEYS[6], "usual_device_count", device_count)
    end
end

local last_event_time = tonumber(redis.call("HGET", KEYS[6], "last_event_time_ms") or "-1")
if event_time >= last_event_time then
    redis.call("HSET", KEYS[6], "last_event_time_ms", event_time)
    redis.call("HSET", KEYS[6], "last_tx_id", ARGV[7])
end
if ARGV[8] ~= "" and ARGV[9] ~= "" then
    local last_location_time = tonumber(
        redis.call("HGET", KEYS[6], "last_location_event_time_ms") or "-1")
    if event_time >= last_location_time then
        redis.call("HSET", KEYS[6],
            "last_lat", ARGV[8],
            "last_lon", ARGV[9],
            "last_location_event_time_ms", event_time)
    end
end
redis.call("EXPIRE", KEYS[6], ttl_seconds)

local sender_cutoff = next_sender_max - retention_ms
local receiver_cutoff = next_receiver_max - retention_ms
redis.call("ZREMRANGEBYSCORE", KEYS[2], "-inf", "(" .. sender_cutoff)
redis.call("ZREMRANGEBYSCORE", KEYS[3], "-inf", "(" .. sender_cutoff)
redis.call("ZREMRANGEBYSCORE", KEYS[4], "-inf", "(" .. receiver_cutoff)
redis.call("ZREMRANGEBYSCORE", KEYS[5], "-inf", "(" .. receiver_cutoff)
redis.call("EXPIRE", KEYS[2], ttl_seconds)
redis.call("EXPIRE", KEYS[3], ttl_seconds)
redis.call("EXPIRE", KEYS[4], ttl_seconds)
redis.call("EXPIRE", KEYS[5], ttl_seconds)

if ARGV[10] ~= "" then
    redis.call("SET", KEYS[9], ARGV[10], "EX", ttl_seconds)
end
return {1, tostring(next_sender_max), tostring(next_receiver_max), ARGV[10]}
"""


class ApplyStatus(str, Enum):
    APPLIED = "applied"
    DUPLICATE = "duplicate"
    TOO_LATE = "too_late"


@dataclass(frozen=True)
class WindowMetrics:
    window_seconds: int
    outgoing_count: int
    outgoing_amount_pen: Decimal
    incoming_count: int
    incoming_amount_pen: Decimal
    distinct_recipients: int


@dataclass(frozen=True)
class UserWindowMetrics:
    user_id: str
    event_time_utc: datetime
    windows: dict[int, WindowMetrics]


@dataclass(frozen=True)
class StateUpdateResult:
    status: ApplyStatus
    sender_metrics: UserWindowMetrics | None = None
    receiver_metrics: UserWindowMetrics | None = None
    decision_payload: str | None = None


@dataclass(frozen=True)
class UserStateSnapshot:
    profile: dict[str, str]
    outgoing: tuple[dict[str, Any], ...]
    incoming: tuple[dict[str, Any], ...]


class RedisSlidingWindowState:
    def __init__(
        self,
        redis_client: Redis,
        key_prefix: str = "fraud",
        allowed_lateness_seconds: int = 300,
        windows_seconds: tuple[int, ...] = WINDOWS_SECONDS,
    ) -> None:
        if allowed_lateness_seconds < 0:
            raise ValueError("allowed_lateness_seconds must not be negative")
        if not windows_seconds or any(window <= 0 for window in windows_seconds):
            raise ValueError("windows_seconds must contain positive durations")
        self.redis = redis_client
        self.key_prefix = key_prefix
        self.allowed_lateness_ms = allowed_lateness_seconds * 1000
        self.windows_seconds = tuple(sorted(set(windows_seconds)))
        self.retention_ms = max(self.windows_seconds) * 1000 + self.allowed_lateness_ms
        self._apply_event = self.redis.register_script(_APPLY_EVENT_SCRIPT)

    @classmethod
    def from_url(
        cls,
        redis_url: str,
        key_prefix: str = "fraud",
        allowed_lateness_seconds: int = 300,
        windows_seconds: tuple[int, ...] = WINDOWS_SECONDS,
    ) -> RedisSlidingWindowState:
        client = Redis.from_url(redis_url, encoding="utf-8", decode_responses=True)
        return cls(
            client,
            key_prefix=key_prefix,
            allowed_lateness_seconds=allowed_lateness_seconds,
            windows_seconds=windows_seconds,
        )

    def apply_event(
        self,
        event: TransactionEvent,
        decision_payload: str | None = None,
        include_metrics: bool = True,
    ) -> StateUpdateResult:
        event_time_ms = int(event.timestamp_utc.timestamp() * 1000)
        sender_outgoing = self._event_entry(
            event, direction="outgoing", counterparty_id=event.receiver_id
        )
        receiver_incoming = self._event_entry(
            event, direction="incoming", counterparty_id=event.sender_id
        )
        keys = [
            self._key("dedupe", event.tx_id),
            self._user_key(event.sender_id, "outgoing"),
            self._user_key(event.sender_id, "incoming"),
            self._user_key(event.receiver_id, "outgoing"),
            self._user_key(event.receiver_id, "incoming"),
            self._user_key(event.sender_id, "profile"),
            self._user_key(event.sender_id, "metadata"),
            self._user_key(event.receiver_id, "metadata"),
            self._key("decision-outbox", event.tx_id),
        ]
        result = self._apply_event(
            keys=keys,
            args=[
                event_time_ms,
                self.allowed_lateness_ms,
                self.retention_ms,
                sender_outgoing,
                receiver_incoming,
                event.device_id or "",
                event.tx_id,
                "" if event.lat is None else event.lat,
                "" if event.lon is None else event.lon,
                decision_payload or "",
            ],
        )
        code = int(result[0])
        if code == 0:
            return StateUpdateResult(
                ApplyStatus.DUPLICATE,
                decision_payload=result[2] or None,
            )
        if code == -1:
            return StateUpdateResult(ApplyStatus.TOO_LATE)
        if not include_metrics:
            return StateUpdateResult(
                ApplyStatus.APPLIED,
                decision_payload=result[3] or None,
            )
        sender_metrics = self.get_user_metrics(event.sender_id, event.timestamp_utc)
        receiver_metrics = self.get_user_metrics(event.receiver_id, event.timestamp_utc)
        return StateUpdateResult(
            ApplyStatus.APPLIED,
            sender_metrics=sender_metrics,
            receiver_metrics=receiver_metrics,
            decision_payload=result[3] or None,
        )

    def preview_metrics(
        self,
        user_id: str,
        event_time_utc: datetime,
        direction: str,
        amount_pen: Decimal,
        counterparty_id: str,
    ) -> UserWindowMetrics:
        if direction not in {"outgoing", "incoming"}:
            raise ValueError("direction must be outgoing or incoming")
        metrics = self.get_user_metrics(user_id, event_time_utc)
        updated_windows: dict[int, WindowMetrics] = {}
        recent_recipients = (
            self._recent_recipients_by_window(user_id, event_time_utc)
            if direction == "outgoing"
            else {}
        )
        for duration, window in metrics.windows.items():
            if direction == "outgoing":
                updated_windows[duration] = replace(
                    window,
                    outgoing_count=window.outgoing_count + 1,
                    outgoing_amount_pen=window.outgoing_amount_pen + amount_pen,
                    distinct_recipients=window.distinct_recipients
                    + int(
                        counterparty_id
                        not in recent_recipients[duration]
                    ),
                )
            else:
                updated_windows[duration] = replace(
                    window,
                    incoming_count=window.incoming_count + 1,
                    incoming_amount_pen=window.incoming_amount_pen + amount_pen,
                )
        return UserWindowMetrics(user_id, event_time_utc, updated_windows)

    def get_user_metrics(self, user_id: str, event_time_utc: datetime) -> UserWindowMetrics:
        event_time_ms = int(event_time_utc.timestamp() * 1000)
        outgoing_key = self._user_key(user_id, "outgoing")
        incoming_key = self._user_key(user_id, "incoming")
        metrics_by_window: dict[int, WindowMetrics] = {}
        pipeline = self.redis.pipeline(transaction=False)

        for duration in self.windows_seconds:
            start_ms = event_time_ms - duration * 1000
            pipeline.zrangebyscore(outgoing_key, start_ms, event_time_ms)
            pipeline.zrangebyscore(incoming_key, start_ms, event_time_ms)

        entries_by_window = pipeline.execute()
        for index, duration in enumerate(self.windows_seconds):
            outgoing = entries_by_window[index * 2]
            incoming = entries_by_window[index * 2 + 1]
            outgoing_entries = [json.loads(entry) for entry in outgoing]
            incoming_entries = [json.loads(entry) for entry in incoming]
            metrics_by_window[duration] = WindowMetrics(
                window_seconds=duration,
                outgoing_count=len(outgoing_entries),
                outgoing_amount_pen=sum(
                    (Decimal(entry["amount_pen"]) for entry in outgoing_entries),
                    start=Decimal(0),
                ),
                incoming_count=len(incoming_entries),
                incoming_amount_pen=sum(
                    (Decimal(entry["amount_pen"]) for entry in incoming_entries),
                    start=Decimal(0),
                ),
                distinct_recipients=len(
                    {entry["counterparty_id"] for entry in outgoing_entries}
                ),
            )
        return UserWindowMetrics(user_id, event_time_utc, metrics_by_window)

    def get_profile(self, user_id: str) -> dict[str, str]:
        return self.redis.hgetall(self._user_key(user_id, "profile"))

    def get_decision_payload(self, transaction_id: str) -> str | None:
        return self.redis.get(self._key("decision-outbox", transaction_id))

    def get_user_snapshot(
        self, user_id: str, event_time_utc: datetime, lookback_seconds: int = 86400
    ) -> UserStateSnapshot:
        event_time_ms = int(event_time_utc.timestamp() * 1000)
        minimum_score = event_time_ms - lookback_seconds * 1000
        pipeline = self.redis.pipeline(transaction=False)
        pipeline.hgetall(self._user_key(user_id, "profile"))
        pipeline.zrangebyscore(
            self._user_key(user_id, "outgoing"), minimum_score, event_time_ms
        )
        pipeline.zrangebyscore(
            self._user_key(user_id, "incoming"), minimum_score, event_time_ms
        )
        profile, outgoing, incoming = pipeline.execute()
        return UserStateSnapshot(
            profile=profile,
            outgoing=tuple(json.loads(entry) for entry in outgoing),
            incoming=tuple(json.loads(entry) for entry in incoming),
        )

    def has_recent_path(
        self,
        start_user_id: str,
        target_user_id: str,
        event_time_utc: datetime,
        lookback_seconds: int,
        max_edges: int,
        max_neighbors_per_node: int,
    ) -> bool:
        if start_user_id == target_user_id:
            return True
        event_time_ms = int(event_time_utc.timestamp() * 1000)
        minimum_score = event_time_ms - lookback_seconds * 1000
        frontier = {start_user_id}
        visited = {start_user_id}

        for _ in range(max_edges):
            next_frontier: set[str] = set()
            for user_id in frontier:
                entries = self.redis.zrangebyscore(
                    self._user_key(user_id, "outgoing"),
                    minimum_score,
                    event_time_ms,
                    start=0,
                    num=max_neighbors_per_node,
                )
                for entry in entries:
                    counterparty = json.loads(entry)["counterparty_id"]
                    if counterparty == target_user_id:
                        return True
                    if counterparty not in visited:
                        visited.add(counterparty)
                        next_frontier.add(counterparty)
            frontier = next_frontier
            if not frontier:
                break
        return False

    def _key(self, namespace: str, value: str) -> str:
        return f"{self.key_prefix}:{namespace}:{value}"

    def _user_key(self, user_id: str, namespace: str) -> str:
        return f"{self.key_prefix}:user:{user_id}:{namespace}"

    def _recent_recipients_by_window(
        self, user_id: str, event_time_utc: datetime
    ) -> dict[int, set[str]]:
        event_time_ms = int(event_time_utc.timestamp() * 1000)
        key = self._user_key(user_id, "outgoing")
        pipeline = self.redis.pipeline(transaction=False)
        for duration in self.windows_seconds:
            pipeline.zrangebyscore(
                key, event_time_ms - duration * 1000, event_time_ms
            )
        return {
            duration: {
                json.loads(entry)["counterparty_id"] for entry in entries
            }
            for duration, entries in zip(self.windows_seconds, pipeline.execute())
        }

    @staticmethod
    def _event_entry(
        event: TransactionEvent, direction: str, counterparty_id: str
    ) -> str:
        return json.dumps(
            {
                "tx_id": event.tx_id,
                "direction": direction,
                "counterparty_id": counterparty_id,
                "amount_pen": str(event.amount_pen),
                "timestamp_utc": event.timestamp_utc.isoformat(),
            },
            separators=(",", ":"),
        )
