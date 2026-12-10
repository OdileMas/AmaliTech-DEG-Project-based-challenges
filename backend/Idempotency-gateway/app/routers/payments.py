"""HTTP route handlers for payment processing and audit log inspection."""

from fastapi import APIRouter, Depends, Header, HTTPException, Query, Request, status
from fastapi.responses import JSONResponse
from sqlalchemy.orm import Session, sessionmaker

from app.database import SessionLocal
from app.schemas import (
    AuditLogListResponse,
    AuditLogResponse,
    ErrorResponse,
    PaymentRequest,
    PaymentResponse,
)
from app.services import (
    IdempotencyConflictError,
    KeyLockManager,
    PaymentInProgressError,
    list_audit_logs,
    process_payment_idempotently,
)

router = APIRouter(tags=["Payments"])


def get_session_factory() -> sessionmaker[Session]:
    """Provide the SQLAlchemy session factory (overridable in tests)."""
    return SessionLocal


def get_lock_manager(request: Request) -> KeyLockManager:
    """Provide the application-scoped per-key async lock manager."""
    return request.app.state.lock_manager


@router.post(
    "/process-payment",
    response_model=PaymentResponse,
    responses={
        400: {"model": ErrorResponse, "description": "Missing or invalid Idempotency-Key header"},
        409: {"model": ErrorResponse, "description": "Idempotency key reused with a different payload"},
        422: {"description": "Invalid payment payload"},
    },
    summary="Process a payment idempotently",
)
async def process_payment(
    payload: PaymentRequest,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    session_factory: sessionmaker[Session] = Depends(get_session_factory),
    lock_manager: KeyLockManager = Depends(get_lock_manager),
) -> JSONResponse:
    """Process a payment once per Idempotency-Key or replay the cached response."""
    if idempotency_key is None or not idempotency_key.strip():
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Idempotency-Key header is required and cannot be blank.",
        )

    cleaned_key = idempotency_key.strip()
    if len(cleaned_key) > 255:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Idempotency-Key header must not exceed 255 characters.",
        )

    try:
        result = await process_payment_idempotently(
            idempotency_key=cleaned_key,
            payload=payload,
            session_factory=session_factory,
            lock_manager=lock_manager,
        )
    except IdempotencyConflictError as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=exc.message,
        ) from exc
    except PaymentInProgressError as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=exc.message,
        ) from exc

    return JSONResponse(
        status_code=result.status_code,
        content=result.body,
        headers={"X-Cache-Hit": "true" if result.cache_hit else "false"},
    )


@router.get(
    "/audit-logs",
    response_model=AuditLogListResponse,
    summary="List application-level payment and idempotency audit events",
)
def get_audit_logs(
    idempotency_key: str | None = Query(
        default=None,
        description="Optional Idempotency-Key filter.",
    ),
    limit: int = Query(
        default=100,
        ge=1,
        le=500,
        description="Maximum number of audit log entries to return.",
    ),
    session_factory: sessionmaker[Session] = Depends(get_session_factory),
) -> AuditLogListResponse:
    """Return append-only audit trail entries ordered from newest to oldest."""
    cleaned_key = idempotency_key.strip() if idempotency_key else None
    with session_factory() as db:
        logs = list_audit_logs(db, idempotency_key=cleaned_key, limit=limit)
    return AuditLogListResponse(
        count=len(logs),
        logs=[AuditLogResponse.model_validate(entry) for entry in logs],
    )
