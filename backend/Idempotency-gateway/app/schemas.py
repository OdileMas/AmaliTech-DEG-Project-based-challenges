"""Pydantic schemas for payment validation, responses, and audit logs."""

from datetime import datetime
from decimal import Decimal, InvalidOperation

from pydantic import BaseModel, ConfigDict, Field, field_validator

from app.config import settings


class PaymentRequest(BaseModel):
    """Validated payment request payload."""

    amount: Decimal = Field(..., description="Positive payment amount with up to 2 decimal places.")
    currency: str = Field(..., description="3-letter ISO currency code (e.g., GHS, USD).")

    @field_validator("amount", mode="before")
    @classmethod
    def validate_amount(cls, value: object) -> Decimal:
        """Ensure amount is a positive finite Decimal with at most 2 decimal places."""
        if isinstance(value, bool):
            raise ValueError("amount must be a valid number, not a boolean.")

        try:
            decimal_value = value if isinstance(value, Decimal) else Decimal(str(value))
        except (InvalidOperation, ValueError, TypeError) as exc:
            raise ValueError("amount must be a valid decimal number.") from exc

        if not decimal_value.is_finite():
            raise ValueError("amount must be a finite number.")

        if decimal_value <= Decimal("0"):
            raise ValueError("amount must be greater than zero.")

        # Reject sub-cent precision instead of silently rounding monetary values.
        normalized = decimal_value.normalize()
        exponent = normalized.as_tuple().exponent
        if isinstance(exponent, int) and exponent < -2:
            raise ValueError("amount cannot have more than 2 decimal places.")

        return decimal_value.quantize(Decimal("0.01"))

    @field_validator("currency")
    @classmethod
    def validate_currency(cls, value: str) -> str:
        """Normalize and restrict currency to explicitly supported ISO codes."""
        normalized = value.strip().upper()
        if not normalized:
            raise ValueError("currency cannot be blank.")
        if normalized not in settings.supported_currencies:
            supported = ", ".join(sorted(settings.supported_currencies))
            raise ValueError(
                f"Unsupported currency '{normalized}'. Supported currencies: {supported}."
            )
        return normalized


class PaymentResponse(BaseModel):
    """Response returned when a payment succeeds or is replayed from cache."""

    status: str
    message: str
    transaction_id: str
    amount: str
    currency: str
    idempotency_key: str


class ErrorResponse(BaseModel):
    """Standard error payload."""

    detail: str


class AuditLogResponse(BaseModel):
    """Read-only representation of a single payment/idempotency audit event."""

    model_config = ConfigDict(from_attributes=True)

    id: int
    idempotency_key: str
    event_type: str
    request_hash: str | None
    http_status: int
    detail: str
    created_at: datetime


class AuditLogListResponse(BaseModel):
    """Collection response for querying audit log entries."""

    count: int
    logs: list[AuditLogResponse]
