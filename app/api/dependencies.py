from collections.abc import AsyncIterator
from secrets import compare_digest
from typing import Annotated

from fastapi import Depends, Header, HTTPException, status
from fastapi.security import APIKeyHeader
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.repositories import OutboxRepository, PaymentRepository
from app.db.session import SessionLocal
from app.services.payments import PaymentService
from app.settings import settings

api_key_header = APIKeyHeader(name="X-API-Key", auto_error=False)

IdempotencyKey = Annotated[
    str,
    Header(alias="Idempotency-Key", min_length=1, max_length=255, pattern=r"\S"),
]


async def verify_api_key(api_key: Annotated[str | None, Depends(api_key_header)]) -> None:
    # По ТЗ API-ключ должен быть статическим. Для простоты используем один на всех клиентов.
    expected = settings.API_KEY.get_secret_value()
    if not api_key or not compare_digest(api_key.encode(), expected.encode()):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Неверный или отсутствующий API-ключ",
            headers={"WWW-Authenticate": "APIKey"},
        )


async def get_session() -> AsyncIterator[AsyncSession]:
    async with SessionLocal() as session:
        yield session


SessionDep = Annotated[AsyncSession, Depends(get_session)]


async def get_payment_repository(session: SessionDep) -> PaymentRepository:
    return PaymentRepository(session)


async def get_outbox_repository(session: SessionDep) -> OutboxRepository:
    return OutboxRepository(session)


PaymentRepositoryDep = Annotated[PaymentRepository, Depends(get_payment_repository)]
OutboxRepositoryDep = Annotated[OutboxRepository, Depends(get_outbox_repository)]


async def get_payment_service(
    payments: PaymentRepositoryDep, outbox: OutboxRepositoryDep
) -> PaymentService:
    return PaymentService(payments, outbox)


PaymentServiceDep = Annotated[PaymentService, Depends(get_payment_service)]
