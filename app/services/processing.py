import asyncio
import random
from datetime import UTC, datetime
from uuid import UUID

import httpx

from app.constants import (
    PAYMENT_MAX_DELAY,
    PAYMENT_MIN_DELAY,
    PAYMENT_SUCCESS_PROBABILITY,
    PaymentStatus,
)
from app.db.models import Payment
from app.db.repositories import PaymentRepository
from app.db.session import SessionLocal
from app.exceptions import NotFoundError, WebhookDeliveryError
from app.schemas import PaymentWebhook
from app.settings import settings


async def simulate_payment_gateway() -> PaymentStatus:
    """Эмулирует задержку платёжного шлюза и возвращает итоговый статус платежа."""
    await asyncio.sleep(random.uniform(PAYMENT_MIN_DELAY, PAYMENT_MAX_DELAY))
    if random.random() < PAYMENT_SUCCESS_PROBABILITY:
        return PaymentStatus.SUCCEEDED
    return PaymentStatus.FAILED


async def process_if_pending(payment_id: UUID) -> Payment:
    """Обрабатывает платёж в статусе pending или возвращает сохранённый результат.

    1. Блокируем строку платежа, чтобы две доставки не вызвали шлюз одновременно.
    2. Если платёж уже обработан, пропускаем вызов шлюза.
    3. Фиксируем статус и время обработки до отправки webhook.
    """
    async with SessionLocal.begin() as session:
        payment = await PaymentRepository(session).get_by_id(payment_id, for_update=True)
        if payment is None:
            raise NotFoundError

        if payment.status == PaymentStatus.PENDING:
            payment.status = await simulate_payment_gateway()
            payment.processed_at = datetime.now(UTC)

    return payment


async def send_webhook(payment: Payment, client: httpx.AsyncClient) -> None:
    """Отправляет результат платежа за одну попытку.

    1. Готовим уведомление для завершённого платежа.
    2. Фиксируем попытку до HTTP-запроса, чтобы учесть и сетевые ошибки.
    3. После ответа 2xx сохраняем время доставки в отдельной транзакции.
    """
    if payment.webhook_delivered_at is not None:
        return

    webhook = PaymentWebhook.model_validate(payment)
    async with SessionLocal.begin() as session:
        if not await PaymentRepository(session).start_webhook_attempt(payment.id):
            return

    # В проде для защиты от SSRF нужно запретить отправку webhook на внутренние адреса.
    await _post_webhook(client, payment.webhook_url, webhook)

    async with SessionLocal.begin() as session:
        await PaymentRepository(session).mark_webhook_delivered(payment.id)


async def _post_webhook(client: httpx.AsyncClient, url: str, webhook: PaymentWebhook) -> None:
    """Ждём только статус ответа. Один таймаут ограничивает весь запрос."""
    try:
        async with (
            asyncio.timeout(settings.WEBHOOK_TIMEOUT),
            client.stream(
                "POST",
                url,
                json=webhook.model_dump(mode="json"),
                follow_redirects=False,
                timeout=None,
            ) as response,
        ):
            if not response.is_success:
                raise WebhookDeliveryError(f"Получатель вернул HTTP {response.status_code}")
    except (httpx.RequestError, TimeoutError) as error:
        raise WebhookDeliveryError(type(error).__name__) from error
