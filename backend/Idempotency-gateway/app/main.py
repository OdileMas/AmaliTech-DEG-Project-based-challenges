"""FastAPI application entry point for the FinSafe Idempotency Gateway."""

from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.config import settings
from app.database import engine, init_db
from app.routers import payments
from app.services import KeyLockManager


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Initialize database tables and per-process concurrency state on startup."""
    init_db()
    app.state.lock_manager = KeyLockManager()
    try:
        yield
    finally:
        engine.dispose()


def create_app() -> FastAPI:
    """Create and configure the FastAPI application instance."""
    application = FastAPI(
        title=settings.app_name,
        version=settings.app_version,
        description=(
            "Pay-Once Idempotency Gateway for FinSafe Transactions Ltd. "
            "Prevents duplicate payment charges across client retries and concurrent requests."
        ),
        lifespan=lifespan,
    )
    application.include_router(payments.router)

    @application.get("/health", tags=["Health"], summary="Health check")
    def health_check() -> dict[str, str]:
        """Confirm that the service is running."""
        return {"status": "ok"}

    return application


app = create_app()
