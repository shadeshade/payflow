from uuid import UUID

from app.constants import PAYMENTS_NEW
from app.db.models import OutboxEvent
from app.schemas import PaymentCreatedEvent


def build_payment_created_event(payment_id: UUID) -> OutboxEvent:
    """Подготавливает событие для записи в Outbox."""
    return OutboxEvent(
        event_type="payment.created",
        routing_key=PAYMENTS_NEW,
        payload=PaymentCreatedEvent(payment_id=payment_id).model_dump(mode="json"),
    )
