import json
from dataclasses import dataclass
from hashlib import sha256
from uuid import UUID

from app.db.repositories import OutboxRepository, PaymentRepository
from app.events import build_payment_created_event
from app.exceptions import IdempotencyConflictError, NotFoundError
from app.schemas import PaymentCreate, PaymentCreateResponse, PaymentDetails


def _request_hash(data: PaymentCreate) -> str:
    # Схема приводит сумму к двум знакам, sort_keys учитывает и вложенные поля metadata.
    body = json.dumps(data.model_dump(mode="json"), sort_keys=True, separators=(",", ":"))
    return sha256(body.encode()).hexdigest()


@dataclass
class PaymentService:
    """Создание и получение платежей."""

    payments: PaymentRepository
    outbox: OutboxRepository

    async def create(self, data: PaymentCreate, idempotency_key: str) -> PaymentCreateResponse:
        """Создаёт платёж или возвращает существующий при повторе запроса.

        1. Вычисляем хэш нормализованных данных запроса.
        2. Пробуем создать платёж с указанным ключом идемпотентности.
        3. Для нового платежа записываем событие в Outbox в той же транзакции.
        4. Если ключ уже занят, сравниваем хэши. При совпадении возвращаем платёж
           с текущим статусом, при несовпадении выбрасываем IdempotencyConflictError.
        """
        request_hash = _request_hash(data)
        async with self.payments.session.begin():
            row = await self.payments.create_if_absent(
                amount=data.amount,
                currency=data.currency,
                description=data.description,
                metadata=data.metadata,
                webhook_url=str(data.webhook_url),
                idempotency_key=idempotency_key,
                request_hash=request_hash,
            )
            if row is not None:
                await self.outbox.add(build_payment_created_event(row.id))
                return PaymentCreateResponse.model_validate(row)

            existing = await self.payments.get_by_idempotency_key(idempotency_key)
            if existing is None:
                raise RuntimeError("После конфликта ключа идемпотентности платёж не найден")
            if existing.request_hash != request_hash:
                raise IdempotencyConflictError
            return PaymentCreateResponse.model_validate(existing)

    async def get(self, payment_id: UUID) -> PaymentDetails:
        """Возвращает данные платежа по идентификатору."""
        payment = await self.payments.get_by_id(payment_id)
        if payment is None:
            raise NotFoundError
        return PaymentDetails.model_validate(payment)
