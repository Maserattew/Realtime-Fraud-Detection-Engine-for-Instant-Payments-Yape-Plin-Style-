from __future__ import annotations

import hashlib
import random
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

import yaml
from faker import Faker

from src.schemas import TransactionEvent

DEFAULT_CONFIG = Path(__file__).resolve().parents[2] / "config" / "business_profiles.yaml"
FRAUD_PATTERNS = (
    "MULE_ACCOUNT",
    "SMURFING",
    "ACCOUNT_TAKEOVER",
    "IMPOSSIBLE_TRAVEL",
    "GRAPH_REBOUND",
)


@dataclass(frozen=True)
class SimulationRecord:
    event: TransactionEvent
    is_fraud: bool
    fraud_pattern: str | None


class SyntheticTransactionGenerator:
    def __init__(
        self,
        seed: int = 42,
        config_path: Path = DEFAULT_CONFIG,
        start_time: datetime | None = None,
    ) -> None:
        self.random = random.Random(seed)
        self.faker = Faker("es")
        self.faker.seed_instance(seed)
        with config_path.open("r", encoding="utf-8") as config_file:
            config = yaml.safe_load(config_file)
        self.config: dict[str, Any] = config["simulation"]
        self.start_time = self._as_utc(start_time or datetime.now(UTC))
        self.current_time = self.start_time
        self._event_number = 0
        self._scenario_number = 0
        self.locations = self.config["locations"]
        self.accounts = [
            {
                "id": f"user-{number:05d}",
                "display_name": self.faker.name(),
                "location": self.random.choice(self.locations),
                "device_id": f"device-{number:05d}",
                "account_age_days": self.random.randint(7, 3650),
                "daily_limit_pen": self.random.choice([500, 1000, 2500, 5000]),
                "spending_profile": self.random.choice(["low", "medium", "high"]),
            }
            for number in range(int(self.config["accounts"]))
        ]
        self.merchants = [
            {
                "id": f"merchant-{number:05d}",
                "display_name": self.faker.company(),
                "location": self.random.choice(self.locations),
            }
            for number in range(int(self.config["merchants"]))
        ]
        self._frequent_contacts = {
            account["id"]: self.random.sample(
                [other["id"] for other in self.accounts if other["id"] != account["id"]],
                k=min(10, len(self.accounts) - 1),
            )
            for account in self.accounts
        }
        self._accounts_by_id = {account["id"]: account for account in self.accounts}

    @staticmethod
    def _as_utc(value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("start_time must include a timezone")
        return value.astimezone(UTC)

    def _next_time(self) -> datetime:
        seconds = float(self.config["base_interarrival_seconds"])
        hour = self.current_time.hour
        if hour in self.config["peak_hours"]:
            seconds /= float(self.config["peak_multiplier"])
        if self.current_time.day in self.config["payday_days"]:
            seconds /= float(self.config["payday_multiplier"])
        self.current_time += timedelta(seconds=self.random.expovariate(1 / seconds))
        return self.current_time

    def _next_id(self) -> str:
        self._event_number += 1
        return f"tx-{self._event_number:012d}"

    def _ip_hash(self, account_id: str) -> str:
        return hashlib.sha256(account_id.encode("utf-8")).hexdigest()

    def _new_event(
        self,
        sender_id: str,
        receiver_id: str,
        amount: float,
        tx_type: str,
        location: dict[str, Any],
        device_id: str,
        timestamp: datetime | None = None,
    ) -> TransactionEvent:
        return TransactionEvent(
            tx_id=self._next_id(),
            timestamp_utc=timestamp or self._next_time(),
            sender_id=sender_id,
            receiver_id=receiver_id,
            amount_pen=Decimal(f"{amount:.2f}"),
            currency="PEN",
            tx_type=tx_type,
            lat=location["lat"],
            lon=location["lon"],
            device_id=device_id,
            ip_hash=self._ip_hash(sender_id),
        )

    def _normal_record(self) -> SimulationRecord:
        profile = self.random.choices(
            self.config["profiles"],
            weights=[item["weight"] for item in self.config["profiles"]],
            k=1,
        )[0]
        sender = self.random.choice(self.accounts)
        tx_type = self.random.choice(profile["tx_types"])
        if tx_type == "QR_MERCHANT":
            local_merchants = [
                merchant
                for merchant in self.merchants
                if merchant["location"]["name"] == sender["location"]["name"]
            ]
            receiver = (
                self.random.choice(local_merchants)
                if local_merchants
                else self.random.choice(self.merchants)
            )
            location = sender["location"]
        else:
            receiver_id = self.random.choice(self._frequent_contacts[sender["id"]])
            receiver = self._accounts_by_id[receiver_id]
            location = sender["location"]
        amount = min(
            self.random.lognormvariate(
                float(profile["amount_lognormal_mu"]),
                float(profile["amount_lognormal_sigma"]),
            ),
            float(profile["max_amount_pen"]),
        )
        return SimulationRecord(
            event=self._new_event(
                sender["id"],
                receiver["id"],
                amount,
                tx_type,
                location,
                sender["device_id"],
            ),
            is_fraud=False,
            fraud_pattern=None,
        )

    def generate_fraud_scenario(self, pattern: str) -> list[SimulationRecord]:
        pattern = pattern.upper()
        if pattern not in FRAUD_PATTERNS:
            raise ValueError(f"Unknown fraud pattern: {pattern}")

        self._scenario_number += 1
        scenario_prefix = f"fraud-scenario-{self._scenario_number:06d}"
        selected_accounts = self.random.sample(self.accounts, k=12)
        accounts = [
            {
                **account,
                "id": f"{scenario_prefix}-user-{index:02d}",
                "device_id": f"{scenario_prefix}-device-{index:02d}",
            }
            for index, account in enumerate(selected_accounts)
        ]
        first, second, third, fourth, fifth = accounts[:5]
        samples: list[SimulationRecord] = []

        def append(
            sender: dict[str, Any],
            receiver: dict[str, Any],
            amount: float,
            tx_type: str = "P2P",
            location: dict[str, Any] | None = None,
            device_id: str | None = None,
            timestamp: datetime | None = None,
            is_fraud: bool = True,
        ) -> None:
            samples.append(
                SimulationRecord(
                    event=self._new_event(
                        sender["id"],
                        receiver["id"],
                        amount,
                        tx_type,
                        location or sender["location"],
                        device_id or sender["device_id"],
                        timestamp,
                    ),
                    is_fraud=is_fraud,
                    fraud_pattern=pattern,
                )
            )

        if pattern == "SMURFING":
            for index, receiver in enumerate(accounts[1:11]):
                append(
                    first,
                    receiver,
                    8.50,
                    is_fraud=index == 9,
                )
        elif pattern == "IMPOSSIBLE_TRAVEL":
            far_location = next(
                place
                for place in self.locations
                if place["name"] != first["location"]["name"]
            )
            first_time = self._next_time()
            append(
                first,
                second,
                75.00,
                location=first["location"],
                timestamp=first_time,
                is_fraud=False,
            )
            append(
                first,
                third,
                90.00,
                location=far_location,
                timestamp=first_time + timedelta(minutes=8),
            )
        elif pattern == "MULE_ACCOUNT":
            for index, sender in enumerate(accounts[1:7]):
                append(sender, first, 50.00, is_fraud=index == 5)
            append(first, fifth, 240.00)
        elif pattern == "ACCOUNT_TAKEOVER":
            append(
                first,
                second,
                4500.00,
                tx_type="INTERBANK",
                device_id=f"new-device-{self._event_number + 1:08d}",
            )
        elif pattern == "GRAPH_REBOUND":
            append(first, second, 35.00, is_fraud=False)
            append(second, third, 34.00, is_fraud=False)
            append(third, fourth, 33.00, is_fraud=False)
            append(fourth, first, 32.00)
        return samples

    def generate(
        self,
        count: int,
        fraud_rate: float | None = None,
        include_perturbations: bool = True,
    ) -> list[SimulationRecord]:
        if count < 0:
            raise ValueError("count must not be negative")
        rate = float(self.config["fraud_rate"] if fraud_rate is None else fraud_rate)
        if not 0 <= rate <= 1:
            raise ValueError("fraud_rate must be between 0 and 1")

        records: list[SimulationRecord] = []
        for _ in range(count):
            normal = self._normal_record()
            records.append(normal)
            if self.random.random() < rate:
                pattern = self.random.choice(FRAUD_PATTERNS)
                records.extend(self.generate_fraud_scenario(pattern))

        if include_perturbations and records:
            if self.random.random() < float(self.config["duplicate_rate"]):
                duplicate_index = self.random.randrange(len(records))
                records.insert(duplicate_index, records[duplicate_index])
            if (
                len(records) > 1
                and self.random.random() < float(self.config["out_of_order_rate"])
            ):
                index = self.random.randrange(len(records) - 1)
                records[index], records[index + 1] = records[index + 1], records[index]
        return records
