"""Pytest fixtures providing an isolated SQLite test database and async HTTP client."""

from collections.abc import AsyncIterator
from pathlib import Path

import httpx
import pytest
from fastapi import FastAPI
from sqlalchemy.orm import Session, sessionmaker

from app import services
from app.config import Settings
from app.database import build_engine, init_db
from app.main import create_app
from app.routers.payments import get_session_factory
from app.services import KeyLockManager


@pytest.fixture()
def test_db_setup(tmp_path: Path):
    """Create an isolated temporary SQLite database and session factory per test."""
    db_file = tmp_path / "test_idempotency.db"
    database_url = f"sqlite:///{db_file}"
    engine = build_engine(database_url)
    init_db(target_engine=engine)
    TestingSessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)
    try:
        yield database_url, engine, TestingSessionLocal
    finally:
        engine.dispose()


@pytest.fixture()
def test_app(test_db_setup, monkeypatch: pytest.MonkeyPatch) -> FastAPI:
    """Create a FastAPI app wired to the isolated test DB and a short test delay."""
    _, _, testing_session_factory = test_db_setup

    monkeypatch.setattr(
        services,
        "settings",
        Settings(payment_processing_delay_seconds=0.2),
    )

    application = create_app()
    application.state.lock_manager = KeyLockManager()
    application.dependency_overrides[get_session_factory] = lambda: testing_session_factory
    return application


@pytest.fixture()
async def async_client(test_app: FastAPI) -> AsyncIterator[httpx.AsyncClient]:
    """Yield an async HTTPX client bound directly to the FastAPI ASGI app."""
    transport = httpx.ASGITransport(app=test_app)
    async with httpx.AsyncClient(
        transport=transport,
        base_url="http://testserver",
    ) as client:
        yield client
