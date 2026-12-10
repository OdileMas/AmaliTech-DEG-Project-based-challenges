"""Automated tests covering idempotency, validation, concurrency, persistence, and audit logs."""

import asyncio
import time
from pathlib import Path

import httpx
import pytest
from sqlalchemy import select
from sqlalchemy.orm import sessionmaker

from app import services
from app.config import Settings
from app.database import build_engine, init_db
from app.main import create_app
from app.models import AuditLog, IdempotencyRecord
from app.routers.payments import get_session_factory
from app.services import KeyLockManager


@pytest.mark.anyio
async def test_first_payment_success(async_client: httpx.AsyncClient, test_db_setup) -> None:
    """Scenario A: Valid first payment request is processed once and persisted."""
    _, _, session_factory = test_db_setup

    response = await async_client.post(
        "/process-payment",
        json={"amount": 100, "currency": "GHS"},
        headers={"Idempotency-Key": "key-happy-001"},
    )

    assert response.status_code == 200
    assert response.headers["X-Cache-Hit"] == "false"

    body = response.json()
    assert body["status"] == "success"
    assert body["message"] == "Charged 100 GHS"
    assert body["amount"] == "100.00"
    assert body["currency"] == "GHS"
    assert body["idempotency_key"] == "key-happy-001"
    assert body["transaction_id"].startswith("txn_")

    with session_factory() as db:
        record = db.scalar(
            select(IdempotencyRecord).where(
                IdempotencyRecord.idempotency_key == "key-happy-001"
            )
        )
        assert record is not None
        assert record.status == "completed"
        assert record.response_status_code == 200


@pytest.mark.anyio
async def test_duplicate_key_same_payload_replays_without_delay(
    async_client: httpx.AsyncClient,
    test_db_setup,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Scenario B: Duplicate key and same payload skips processing delay and returns cached response."""
    _, _, session_factory = test_db_setup
    monkeypatch.setattr(
        services,
        "settings",
        Settings(payment_processing_delay_seconds=0.35),
    )

    first_start = time.monotonic()
    first = await async_client.post(
        "/process-payment",
        json={"amount": 100, "currency": "GHS"},
        headers={"Idempotency-Key": "key-dup-001"},
    )
    first_elapsed = time.monotonic() - first_start

    second_start = time.monotonic()
    second = await async_client.post(
        "/process-payment",
        json={"amount": 100, "currency": "GHS"},
        headers={"Idempotency-Key": "key-dup-001"},
    )
    second_elapsed = time.monotonic() - second_start

    assert first.status_code == 200
    assert first.headers["X-Cache-Hit"] == "false"
    assert first_elapsed >= 0.3

    assert second.status_code == 200
    assert second.headers["X-Cache-Hit"] == "true"
    assert second.json() == first.json()
    assert second_elapsed < 0.15

    with session_factory() as db:
        records = db.scalars(
            select(IdempotencyRecord).where(
                IdempotencyRecord.idempotency_key == "key-dup-001"
            )
        ).all()
        assert len(records) == 1


@pytest.mark.anyio
async def test_duplicate_key_equivalent_payload_normalization(
    async_client: httpx.AsyncClient,
) -> None:
    """Equivalent JSON field ordering, currency case, and 100 vs 100.00 hash identically."""
    first = await async_client.post(
        "/process-payment",
        json={"amount": 100, "currency": "GHS"},
        headers={"Idempotency-Key": "key-norm-001"},
    )
    second = await async_client.post(
        "/process-payment",
        json={"currency": "ghs", "amount": "100.00"},
        headers={"Idempotency-Key": "key-norm-001"},
    )

    assert first.status_code == 200
    assert second.status_code == 200
    assert second.headers["X-Cache-Hit"] == "true"
    assert second.json() == first.json()


@pytest.mark.anyio
async def test_same_key_different_payload_returns_conflict(
    async_client: httpx.AsyncClient,
) -> None:
    """Scenario C: Reusing an Idempotency-Key with a different payload returns 409 Conflict."""
    first = await async_client.post(
        "/process-payment",
        json={"amount": 100, "currency": "GHS"},
        headers={"Idempotency-Key": "key-conflict-001"},
    )
    assert first.status_code == 200

    conflict_amount = await async_client.post(
        "/process-payment",
        json={"amount": 500, "currency": "GHS"},
        headers={"Idempotency-Key": "key-conflict-001"},
    )
    assert conflict_amount.status_code == 409
    assert conflict_amount.json() == {
        "detail": "Idempotency key already used for a different request body."
    }

    conflict_currency = await async_client.post(
        "/process-payment",
        json={"amount": 100, "currency": "USD"},
        headers={"Idempotency-Key": "key-conflict-001"},
    )
    assert conflict_currency.status_code == 409
    assert conflict_currency.json() == {
        "detail": "Idempotency key already used for a different request body."
    }


@pytest.mark.anyio
async def test_concurrent_in_flight_duplicate_requests(
    async_client: httpx.AsyncClient,
    test_db_setup,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Scenario D: Request B arriving mid-flight waits for Request A and replays its result."""
    _, _, session_factory = test_db_setup
    monkeypatch.setattr(
        services,
        "settings",
        Settings(payment_processing_delay_seconds=0.35),
    )

    async def send_first():
        return await async_client.post(
            "/process-payment",
            json={"amount": 250.5, "currency": "GHS"},
            headers={"Idempotency-Key": "key-concurrent-001"},
        )

    async def send_second():
        await asyncio.sleep(0.05)
        return await async_client.post(
            "/process-payment",
            json={"amount": 250.5, "currency": "GHS"},
            headers={"Idempotency-Key": "key-concurrent-001"},
        )

    res_a, res_b = await asyncio.gather(send_first(), send_second())

    assert res_a.status_code == 200
    assert res_b.status_code == 200
    assert res_a.json() == res_b.json()
    assert res_a.json()["message"] == "Charged 250.50 GHS"
    assert res_a.headers["X-Cache-Hit"] == "false"
    assert res_b.headers["X-Cache-Hit"] == "true"

    with session_factory() as db:
        records = db.scalars(
            select(IdempotencyRecord).where(
                IdempotencyRecord.idempotency_key == "key-concurrent-001"
            )
        ).all()
        assert len(records) == 1

        processed_events = db.scalars(
            select(AuditLog).where(
                AuditLog.idempotency_key == "key-concurrent-001",
                AuditLog.event_type == "PAYMENT_PROCESSED",
            )
        ).all()
        assert len(processed_events) == 1


@pytest.mark.anyio
async def test_concurrent_in_flight_different_payload_waits_and_conflicts(
    async_client: httpx.AsyncClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Request B with same key but different payload waits for A, then receives 409 Conflict."""
    monkeypatch.setattr(
        services,
        "settings",
        Settings(payment_processing_delay_seconds=0.3),
    )

    async def send_first():
        return await async_client.post(
            "/process-payment",
            json={"amount": 100, "currency": "GHS"},
            headers={"Idempotency-Key": "key-concurrent-conflict"},
        )

    async def send_second():
        await asyncio.sleep(0.05)
        return await async_client.post(
            "/process-payment",
            json={"amount": 999, "currency": "GHS"},
            headers={"Idempotency-Key": "key-concurrent-conflict"},
        )

    res_a, res_b = await asyncio.gather(send_first(), send_second())

    assert res_a.status_code == 200
    assert res_a.headers["X-Cache-Hit"] == "false"
    assert res_b.status_code == 409
    assert res_b.json() == {
        "detail": "Idempotency key already used for a different request body."
    }


@pytest.mark.anyio
async def test_missing_or_blank_idempotency_key_rejected(
    async_client: httpx.AsyncClient,
) -> None:
    """Missing or whitespace-only Idempotency-Key header returns 400 Bad Request."""
    missing = await async_client.post(
        "/process-payment",
        json={"amount": 100, "currency": "GHS"},
    )
    assert missing.status_code == 400
    assert missing.json() == {
        "detail": "Idempotency-Key header is required and cannot be blank."
    }

    blank = await async_client.post(
        "/process-payment",
        json={"amount": 100, "currency": "GHS"},
        headers={"Idempotency-Key": "   "},
    )
    assert blank.status_code == 400
    assert blank.json() == {
        "detail": "Idempotency-Key header is required and cannot be blank."
    }


@pytest.mark.anyio
@pytest.mark.parametrize(
    "payload",
    [
        {"amount": 0, "currency": "GHS"},
        {"amount": -25, "currency": "GHS"},
        {"amount": 10.123, "currency": "GHS"},
        {"amount": True, "currency": "GHS"},
        {"amount": "not-a-number", "currency": "GHS"},
        {"amount": 100, "currency": "XYZ"},
        {"amount": 100, "currency": "   "},
    ],
)
async def test_invalid_payment_inputs_rejected(
    async_client: httpx.AsyncClient,
    payload: dict,
) -> None:
    """Invalid monetary amounts (including >2 decimal places) and unsupported currencies fail validation."""
    response = await async_client.post(
        "/process-payment",
        json=payload,
        headers={"Idempotency-Key": "key-invalid-input"},
    )
    assert response.status_code == 422


@pytest.mark.anyio
async def test_database_persistence_and_replay_across_restart(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Stored idempotency response persists in SQLite and replays across a fresh app instance."""
    db_file = tmp_path / "persistent.db"
    engine = build_engine(f"sqlite:///{db_file}")
    init_db(target_engine=engine)
    session_factory = sessionmaker(autocommit=False, autoflush=False, bind=engine)

    monkeypatch.setattr(
        services,
        "settings",
        Settings(payment_processing_delay_seconds=0.05),
    )

    try:
        app_one = create_app()
        app_one.state.lock_manager = KeyLockManager()
        app_one.dependency_overrides[get_session_factory] = lambda: session_factory

        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app_one),
            base_url="http://testserver",
        ) as client_one:
            first = await client_one.post(
                "/process-payment",
                json={"amount": 75, "currency": "USD"},
                headers={"Idempotency-Key": "key-restart-001"},
            )

        app_two = create_app()
        app_two.state.lock_manager = KeyLockManager()
        app_two.dependency_overrides[get_session_factory] = lambda: session_factory

        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app_two),
            base_url="http://testserver",
        ) as client_two:
            replayed = await client_two.post(
                "/process-payment",
                json={"amount": 75, "currency": "USD"},
                headers={"Idempotency-Key": "key-restart-001"},
            )

        assert first.status_code == 200
        assert first.headers["X-Cache-Hit"] == "false"
        assert replayed.status_code == 200
        assert replayed.headers["X-Cache-Hit"] == "true"
        assert replayed.json() == first.json()
    finally:
        engine.dispose()


@pytest.mark.anyio
async def test_failed_in_flight_payment_cleans_up_processing_record(
    async_client: httpx.AsyncClient,
    test_db_setup,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Unexpected failure during processing removes the processing row so retries are not stuck."""
    _, _, session_factory = test_db_setup

    async def fail_sleep(_seconds: float) -> None:
        raise RuntimeError("Simulated downstream gateway failure")

    monkeypatch.setattr(asyncio, "sleep", fail_sleep)

    with pytest.raises(RuntimeError, match="Simulated downstream gateway failure"):
        await async_client.post(
            "/process-payment",
            json={"amount": 100, "currency": "GHS"},
            headers={"Idempotency-Key": "key-cleanup-001"},
        )

    with session_factory() as db:
        record = db.scalar(
            select(IdempotencyRecord).where(
                IdempotencyRecord.idempotency_key == "key-cleanup-001"
            )
        )
        assert record is None

    monkeypatch.undo()
    monkeypatch.setattr(
        services,
        "settings",
        Settings(payment_processing_delay_seconds=0.05),
    )

    retry = await async_client.post(
        "/process-payment",
        json={"amount": 100, "currency": "GHS"},
        headers={"Idempotency-Key": "key-cleanup-001"},
    )
    assert retry.status_code == 200
    assert retry.headers["X-Cache-Hit"] == "false"


@pytest.mark.anyio
async def test_audit_logs_record_lifecycle_without_exposing_payment_values(
    async_client: httpx.AsyncClient,
) -> None:
    """Developer's Choice: Append-only audit logs record process, replay, and conflict events safely."""
    await async_client.post(
        "/process-payment",
        json={"amount": 100, "currency": "GHS"},
        headers={"Idempotency-Key": "key-audit-001"},
    )
    await async_client.post(
        "/process-payment",
        json={"amount": 100, "currency": "GHS"},
        headers={"Idempotency-Key": "key-audit-001"},
    )
    await async_client.post(
        "/process-payment",
        json={"amount": 500, "currency": "GHS"},
        headers={"Idempotency-Key": "key-audit-001"},
    )

    audit_response = await async_client.get(
        "/audit-logs",
        params={"idempotency_key": "key-audit-001"},
    )
    assert audit_response.status_code == 200
    data = audit_response.json()
    assert data["count"] == 3

    event_types = [entry["event_type"] for entry in data["logs"]]
    assert event_types == [
        "KEY_PAYLOAD_CONFLICT",
        "CACHE_HIT_REPLAYED",
        "PAYMENT_PROCESSED",
    ]

    for entry in data["logs"]:
        assert "amount" not in entry
        assert "currency" not in entry
        assert entry["idempotency_key"] == "key-audit-001"
        assert entry["request_hash"] is not None
