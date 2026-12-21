import uuid
from datetime import datetime
from typing import Any

from sqlalchemy import DateTime, Index, String, Text, Uuid, func, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.db.models.base import Base


class OutboxEvent(Base):
    """Событие для RabbitMQ, которое сохраняем в одной транзакции с платежом."""

    __tablename__ = "outbox"
    __table_args__ = (
        # Relay выбирает только неопубликованные события, от старых к новым.
        Index(
            "ix_outbox_unpublished",
            "created_at",
            postgresql_where=text("published_at IS NULL"),
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, default=uuid.uuid4)
    event_type: Mapped[str] = mapped_column(String(100))  # Например, payment.created
    routing_key: Mapped[str] = mapped_column(String(255))  # Например, payments.new
    payload: Mapped[dict[str, Any]] = mapped_column(JSONB)  # {"payment_id": "<uuid>"}

    # Relay учитывает здесь попытки публикации в RabbitMQ.
    attempts: Mapped[int] = mapped_column(server_default="0")
    last_error: Mapped[str | None] = mapped_column(Text)

    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    # Заполняем после подтверждения публикации брокером.
    published_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))

    def __repr__(self) -> str:
        return f"<OutboxEvent id={self.id} type={self.event_type} published={self.published_at}>"
