from datetime import UTC, datetime
from decimal import Decimal
from enum import Enum
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator


class TransactionType(str, Enum):
    P2P = "P2P"
    QR_MERCHANT = "QR_MERCHANT"
    INTERBANK = "INTERBANK"


class TransactionEvent(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    tx_id: str = Field(min_length=1)
    timestamp_utc: datetime
    sender_id: str = Field(min_length=1)
    receiver_id: str = Field(min_length=1)
    amount_pen: Decimal = Field(gt=0)
    currency: Literal["PEN"] = "PEN"
    tx_type: TransactionType
    lat: float | None = Field(default=None, ge=-90, le=90)
    lon: float | None = Field(default=None, ge=-180, le=180)
    device_id: str | None = None
    ip_hash: str | None = None

    @field_validator("timestamp_utc")
    @classmethod
    def normalize_timestamp_to_utc(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("timestamp_utc must include a timezone")
        return value.astimezone(UTC)

    @model_validator(mode="after")
    def validate_coordinates(self) -> "TransactionEvent":
        if (self.lat is None) != (self.lon is None):
            raise ValueError("lat and lon must be provided together")
        return self
