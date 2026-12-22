import uuid
from datetime import datetime
from decimal import Decimal
from enum import StrEnum
from typing import Any

from sqlalchemy import DECIMAL, CheckConstraint, DateTime, String, Uuid, func, text
from sqlalchemy import Enum as SAEnum
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.constants import Currency, PaymentStatus
from app.db.models.base import Base


def _enum_values(enum_cls: type[StrEnum]) -> list[str]:
    # В БД храним значения ("pending"), а не имена членов enum ("PENDING").
    return [member.value for member in enum_cls]


class Payment(Base):
    """Платёж и состояние доставки webhook с результатом обработки."""

    __tablename__ = "payments"
    __table_args__ = (CheckConstraint("amount > 0", name="amount_positive"),)

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, default=uuid.uuid4)
    amount: Mapped[Decimal] = mapped_column(DECIMAL(18, 2))
    currency: Mapped[Currency] = mapped_column(
        SAEnum(Currency, name="currency", values_callable=_enum_values)
    )
    description: Mapped[str | None] = mapped_column(String(500))
    meta: Mapped[dict[str, Any]] = mapped_column(
        "metadata", JSONB, server_default=text("'{}'::jsonb")
    )
    status: Mapped[PaymentStatus] = mapped_column(
        SAEnum(PaymentStatus, name="payment_status", values_callable=_enum_values),
        server_default=PaymentStatus.PENDING.value,
    )

    idempotency_key: Mapped[str] = mapped_column(String(255), unique=True)
    # При повторе ключа сравниваем хэш.
    request_hash: Mapped[str] = mapped_column(String(64))

    webhook_url: Mapped[str] = mapped_column(String(2048))
    # Считаем все попытки отправки.
    webhook_attempts: Mapped[int] = mapped_column(server_default="0")
    # После успешного ответа сохраняем время доставки, чтобы пропускать дубли.
    webhook_delivered_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))

    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    # После сбоя consumer другая попытка сможет забрать платёж по истечении этого срока.
    processing_until: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    # Фиксируем вместе со статусом succeeded или failed до отправки webhook.
    processed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))

    def __repr__(self) -> str:
        return f"<Payment id={self.id} status={self.status} amount={self.amount} {self.currency}>"
