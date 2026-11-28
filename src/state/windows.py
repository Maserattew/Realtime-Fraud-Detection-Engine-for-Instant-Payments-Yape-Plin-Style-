from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from enum import Enum

from redis import Redis

from src.schemas import TransactionEvent

WINDOWS_SECONDS = (60, 300, 3600, 86400)

_APPLY_EVENT_SCRIPT = """
if redis.call("EXISTS", KEYS[1]) == 1 then
    return {0, "duplicate"}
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
    if ARGV[8] ~= "" and ARGV[9] ~= "" then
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

return {1, tostring(next_sender_max), tostring(next_receiver_max)}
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

    def apply_event(self, event: TransactionEvent) -> StateUpdateResult:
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
            ],
        )
        code = int(result[0])
        if code == 0:
            return StateUpdateResult(ApplyStatus.DUPLICATE)
        if code == -1:
            return StateUpdateResult(ApplyStatus.TOO_LATE)
        sender_metrics = self.get_user_metrics(event.sender_id, event.timestamp_utc)
        receiver_metrics = self.get_user_metrics(event.receiver_id, event.timestamp_utc)
        return StateUpdateResult(
            ApplyStatus.APPLIED,
            sender_metrics=sender_metrics,
            receiver_metrics=receiver_metrics,
        )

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

    def _key(self, namespace: str, value: str) -> str:
        return f"{self.key_prefix}:{namespace}:{value}"

    def _user_key(self, user_id: str, namespace: str) -> str:
        return f"{self.key_prefix}:user:{user_id}:{namespace}"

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
