from datetime import UTC, datetime
from enum import Enum

from pydantic import BaseModel, ConfigDict, Field, field_validator


class DecisionType(str, Enum):
    APPROVE = "APPROVE"
    CHALLENGE = "CHALLENGE"
    BLOCK = "BLOCK"


class FraudDecision(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    tx_id: str = Field(min_length=1)
    evaluated_at_utc: datetime
    risk_score: float = Field(ge=0, le=100, allow_inf_nan=False)
    decision: DecisionType
    reason_codes: list[str] = Field(default_factory=list)

    @field_validator("evaluated_at_utc")
    @classmethod
    def normalize_timestamp_to_utc(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("evaluated_at_utc must include a timezone")
        return value.astimezone(UTC)

    @field_validator("reason_codes")
    @classmethod
    def validate_reason_codes(cls, values: list[str]) -> list[str]:
        normalized = [value.strip() for value in values]
        if any(not value for value in normalized):
            raise ValueError("reason_codes cannot contain empty values")
        if len(set(normalized)) != len(normalized):
            raise ValueError("reason_codes must be unique")
        return normalized
