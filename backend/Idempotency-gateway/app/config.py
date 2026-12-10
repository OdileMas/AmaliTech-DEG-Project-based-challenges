"""Application configuration settings loaded from environment variables."""

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    """Immutable configuration settings for the Idempotency Gateway."""

    app_name: str = "FinSafe Idempotency Gateway"
    app_version: str = "1.0.0"
    database_url: str = os.getenv("DATABASE_URL", "sqlite:///./idempotency.db")
    payment_processing_delay_seconds: float = float(
        os.getenv("PAYMENT_PROCESSING_DELAY_SECONDS", "2.0")
    )
    supported_currencies: frozenset[str] = frozenset(
        {"GHS", "USD", "EUR", "GBP", "NGN"}
    )


settings = Settings()
