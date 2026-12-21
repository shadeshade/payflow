# Импорт всех моделей нужен, чтобы они попали в Base.metadata (для Alembic).
from app.db.models.base import Base
from app.db.models.outbox import OutboxEvent
from app.db.models.payment import Payment

__all__ = ["Base", "OutboxEvent", "Payment"]
