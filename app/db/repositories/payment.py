from datetime import datetime
from decimal import Decimal
from typing import Any
from uuid import UUID

from sqlalchemy import Row, func, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.constants import Currency, PaymentStatus
from app.db.models import Payment


class PaymentRepository:
    """Запись и чтение платежей."""

    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    async def create_if_absent(
        self,
        *,
        amount: Decimal,
        currency: Currency,
        description: str | None,
        metadata: dict[str, Any],
        webhook_url: str,
        idempotency_key: str,
        request_hash: str,
    ) -> Row[tuple[UUID, PaymentStatus, datetime]] | None:
        """Возвращает данные нового платежа или None, если ключ уже занят."""
        stmt = (
            insert(Payment)
            .values(
                amount=amount,
                currency=currency,
                description=description,
                meta=metadata,
                webhook_url=webhook_url,
                idempotency_key=idempotency_key,
                request_hash=request_hash,
            )
            .on_conflict_do_nothing(index_elements=[Payment.idempotency_key])
            .returning(Payment.id, Payment.status, Payment.created_at)
        )
        result = await self.session.execute(stmt)
        return result.one_or_none()

    async def get_by_idempotency_key(self, idempotency_key: str) -> Payment | None:
        stmt = select(Payment).where(Payment.idempotency_key == idempotency_key)
        return await self.session.scalar(stmt)

    async def get_by_id(self, payment_id: UUID, *, for_update: bool = False) -> Payment | None:
        return await self.session.get(Payment, payment_id, with_for_update=for_update)

    async def start_webhook_attempt(self, payment_id: UUID) -> bool:
        """Учитывает попытку, если доставка ещё не подтверждена."""
        stmt = (
            update(Payment)
            .where(Payment.id == payment_id, Payment.webhook_delivered_at.is_(None))
            .values(webhook_attempts=Payment.webhook_attempts + 1)
            .returning(Payment.id)
        )
        return await self.session.scalar(stmt) is not None

    async def mark_webhook_delivered(self, payment_id: UUID) -> None:
        stmt = (
            update(Payment)
            .where(Payment.id == payment_id, Payment.webhook_delivered_at.is_(None))
            .values(webhook_delivered_at=func.now())
        )
        await self.session.execute(stmt)
