"""Core payment simulation, payload fingerprinting, locking, and idempotency logic."""

import asyncio
import hashlib
import json
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from decimal import Decimal

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session, sessionmaker

from app.config import settings
from app.models import AuditLog, IdempotencyRecord
from app.schemas import PaymentRequest, PaymentResponse


class IdempotencyConflictError(Exception):
    """Raised when an Idempotency-Key is reused with a different request payload."""

    def __init__(
        self,
        message: str = "Idempotency key already used for a different request body.",
    ) -> None:
        super().__init__(message)
        self.message = message


class PaymentInProgressError(Exception):
    """Raised if a stale processing record is found without an active in-process lock."""

    def __init__(
        self,
        message: str = "A payment with this Idempotency-Key is already in progress.",
    ) -> None:
        super().__init__(message)
        self.message = message


@dataclass
class PaymentExecutionResult:
    """Result returned by the idempotency gateway after processing or replaying."""

    status_code: int
    body: dict
    cache_hit: bool


class _LockEntry:
    """Tracks an asyncio.Lock along with how many coroutines are currently using it."""

    def __init__(self) -> None:
        self.lock = asyncio.Lock()
        self.waiters = 0


class KeyLockManager:
    """Manages per-Idempotency-Key asyncio locks within a single application process.

    Note: This coordinates concurrent requests inside one Python/Uvicorn process.
    Multi-worker or multi-server deployments would require a distributed lock.
    """

    def __init__(self) -> None:
        self._entries: dict[str, _LockEntry] = {}

    @asynccontextmanager
    async def acquire(self, key: str) -> AsyncIterator[None]:
        """Acquire an exclusive async lock for the given key and clean up when idle."""
        entry = self._entries.get(key)
        if entry is None:
            entry = _LockEntry()
            self._entries[key] = entry

        entry.waiters += 1
        try:
            async with entry.lock:
                yield
        finally:
            entry.waiters -= 1
            if entry.waiters == 0 and self._entries.get(key) is entry:
                del self._entries[key]


def format_display_amount(amount: Decimal) -> str:
    """Format whole numbers without trailing decimals (e.g., 100) and fractions with 2 decimals."""
    if amount == amount.to_integral_value():
        return str(int(amount))
    return f"{amount:.2f}"


def compute_request_hash(payload: PaymentRequest) -> str:
    """Generate a deterministic SHA-256 fingerprint from the normalized payment payload."""
    canonical_payload = {
        "amount": f"{payload.amount:.2f}",
        "currency": payload.currency,
    }
    serialized = json.dumps(canonical_payload, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(serialized.encode("utf-8")).hexdigest()


def record_audit_event(
    db: Session,
    *,
    idempotency_key: str,
    event_type: str,
    request_hash: str | None,
    http_status: int,
    detail: str,
) -> None:
    """Insert an append-only audit log entry without modifying existing audit rows."""
    audit_entry = AuditLog(
        idempotency_key=idempotency_key,
        event_type=event_type,
        request_hash=request_hash,
        http_status=http_status,
        detail=detail,
    )
    db.add(audit_entry)


def list_audit_logs(
    db: Session,
    *,
    idempotency_key: str | None = None,
    limit: int = 100,
) -> list[AuditLog]:
    """Query audit events ordered newest-first, optionally filtered by Idempotency-Key."""
    stmt = select(AuditLog).order_by(AuditLog.id.desc()).limit(limit)
    if idempotency_key is not None:
        stmt = (
            select(AuditLog)
            .where(AuditLog.idempotency_key == idempotency_key)
            .order_by(AuditLog.id.desc())
            .limit(limit)
        )
    return list(db.scalars(stmt).all())


async def process_payment_idempotently(
    *,
    idempotency_key: str,
    payload: PaymentRequest,
    session_factory: sessionmaker[Session],
    lock_manager: KeyLockManager,
    processing_delay_seconds: float | None = None,
) -> PaymentExecutionResult:
    """Process a payment once per Idempotency-Key or replay the saved response."""
    delay = (
        settings.payment_processing_delay_seconds
        if processing_delay_seconds is None
        else processing_delay_seconds
    )
    request_hash = compute_request_hash(payload)

    async with lock_manager.acquire(idempotency_key):
        existing_result = _check_existing_record(
            session_factory=session_factory,
            idempotency_key=idempotency_key,
            request_hash=request_hash,
        )
        if existing_result is not None:
            return existing_result

        try:
            await asyncio.sleep(delay)
            response_model = PaymentResponse(
                status="success",
                message=f"Charged {format_display_amount(payload.amount)} {payload.currency}",
                transaction_id=f"txn_{uuid.uuid4().hex[:12]}",
                amount=str(payload.amount),
                currency=payload.currency,
                idempotency_key=idempotency_key,
            )
            response_body = response_model.model_dump()
            _complete_processing_record(
                session_factory=session_factory,
                idempotency_key=idempotency_key,
                request_hash=request_hash,
                status_code=200,
                response_body=response_body,
            )
            return PaymentExecutionResult(
                status_code=200,
                body=response_body,
                cache_hit=False,
            )
        except BaseException:
            _cleanup_incomplete_record(
                session_factory=session_factory,
                idempotency_key=idempotency_key,
            )
            raise


def _check_existing_record(
    *,
    session_factory: sessionmaker[Session],
    idempotency_key: str,
    request_hash: str,
) -> PaymentExecutionResult | None:
    """Return a cached replay, raise on conflict, or insert a new processing record."""
    with session_factory() as db:
        existing = db.scalar(
            select(IdempotencyRecord).where(
                IdempotencyRecord.idempotency_key == idempotency_key
            )
        )

        if existing is not None:
            return _handle_existing_record(
                db=db,
                existing=existing,
                idempotency_key=idempotency_key,
                request_hash=request_hash,
            )

        new_record = IdempotencyRecord(
            idempotency_key=idempotency_key,
            request_hash=request_hash,
            status="processing",
        )
        db.add(new_record)
        try:
            db.commit()
        except IntegrityError:
            # Defense-in-depth if an external writer inserted the same key concurrently.
            db.rollback()
            existing = db.scalar(
                select(IdempotencyRecord).where(
                    IdempotencyRecord.idempotency_key == idempotency_key
                )
            )
            if existing is not None:
                return _handle_existing_record(
                    db=db,
                    existing=existing,
                    idempotency_key=idempotency_key,
                    request_hash=request_hash,
                )
            raise
        return None


def _handle_existing_record(
    *,
    db: Session,
    existing: IdempotencyRecord,
    idempotency_key: str,
    request_hash: str,
) -> PaymentExecutionResult:
    """Evaluate an existing idempotency record for replay or payload conflict."""
    if existing.request_hash != request_hash:
        record_audit_event(
            db,
            idempotency_key=idempotency_key,
            event_type="KEY_PAYLOAD_CONFLICT",
            request_hash=request_hash,
            http_status=409,
            detail="Rejected payment attempt because Idempotency-Key was reused with a different payload.",
        )
        db.commit()
        raise IdempotencyConflictError()

    if existing.status != "completed" or existing.response_body is None:
        record_audit_event(
            db,
            idempotency_key=idempotency_key,
            event_type="PAYMENT_IN_PROGRESS",
            request_hash=request_hash,
            http_status=409,
            detail="Rejected request because an earlier attempt for this key is still marked processing.",
        )
        db.commit()
        raise PaymentInProgressError()

    status_code = existing.response_status_code or 200
    cached_body = json.loads(existing.response_body)
    record_audit_event(
        db,
        idempotency_key=idempotency_key,
        event_type="CACHE_HIT_REPLAYED",
        request_hash=request_hash,
        http_status=status_code,
        detail="Replayed cached payment response without re-charging.",
    )
    db.commit()
    return PaymentExecutionResult(
        status_code=status_code,
        body=cached_body,
        cache_hit=True,
    )


def _complete_processing_record(
    *,
    session_factory: sessionmaker[Session],
    idempotency_key: str,
    request_hash: str,
    status_code: int,
    response_body: dict,
) -> None:
    """Persist the completed payment response and audit event before releasing the lock."""
    with session_factory() as db:
        record = db.scalar(
            select(IdempotencyRecord).where(
                IdempotencyRecord.idempotency_key == idempotency_key
            )
        )
        if record is None:
            raise RuntimeError(
                f"Expected processing record for key '{idempotency_key}' was not found."
            )

        record.status = "completed"
        record.response_status_code = status_code
        record.response_body = json.dumps(response_body)
        record_audit_event(
            db,
            idempotency_key=idempotency_key,
            event_type="PAYMENT_PROCESSED",
            request_hash=request_hash,
            http_status=status_code,
            detail="Processed payment once and stored idempotent response.",
        )
        db.commit()


def _cleanup_incomplete_record(
    *,
    session_factory: sessionmaker[Session],
    idempotency_key: str,
) -> None:
    """Remove an unfinished processing record if payment execution fails or is cancelled."""
    with session_factory() as db:
        record = db.scalar(
            select(IdempotencyRecord).where(
                IdempotencyRecord.idempotency_key == idempotency_key
            )
        )
        if record is not None and record.status == "processing":
            record_audit_event(
                db,
                idempotency_key=idempotency_key,
                event_type="PAYMENT_FAILED_CLEANUP",
                request_hash=record.request_hash,
                http_status=500,
                detail="Cleaned up incomplete processing record after unexpected failure.",
            )
            db.delete(record)
            db.commit()
