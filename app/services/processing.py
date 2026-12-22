import asyncio
import random
from datetime import timedelta
from uuid import UUID

import httpx

from app.constants import (
    PAYMENT_MAX_DELAY,
    PAYMENT_MIN_DELAY,
    PAYMENT_POLL_INTERVAL,
    PAYMENT_PROCESSING_TIMEOUT,
    PAYMENT_SUCCESS_PROBABILITY,
    PaymentStatus,
)
from app.db.models import Payment
from app.db.repositories import PaymentRepository
from app.db.session import SessionLocal
from app.exceptions import NotFoundError, WebhookDeliveryError
from app.schemas import PaymentWebhook
from app.settings import settings


async def simulate_payment_gateway(payment_id: UUID) -> PaymentStatus:
    """Эмулирует задержку платёжного шлюза и возвращает итоговый статус платежа."""
    await asyncio.sleep(random.uniform(PAYMENT_MIN_DELAY, PAYMENT_MAX_DELAY))
    # В реальном шлюзе идемпотентность по payment_id должен обеспечить провайдер.
    rng = random.Random(payment_id.int)
    if rng.random() < PAYMENT_SUCCESS_PROBABILITY:
        return PaymentStatus.SUCCEEDED
    return PaymentStatus.FAILED


async def process_if_pending(payment_id: UUID) -> Payment:
    """Обрабатывает платёж в статусе pending или возвращает сохранённый результат.

    1. Резервируем платёж. Если он занят, ждём завершения обработки или истечения резерва.
    2. Вызываем шлюз вне транзакции.
    3. Сохраняем результат, только если платёж всё ещё закреплён за нашей попыткой.
    """
    duration = timedelta(seconds=PAYMENT_PROCESSING_TIMEOUT)
    while True:
        async with SessionLocal.begin() as session:
            payments = PaymentRepository(session)
            processing_until = await payments.claim_processing(payment_id, duration)
            if processing_until is None:
                payment = await payments.get_by_id(payment_id)
                if payment is None:
                    raise NotFoundError
                if payment.status != PaymentStatus.PENDING:
                    return payment

        if processing_until is None:
            await asyncio.sleep(PAYMENT_POLL_INTERVAL)
            continue

        status = None
        try:
            status = await simulate_payment_gateway(payment_id)
        finally:
            async with SessionLocal.begin() as session:
                payment = await PaymentRepository(session).finish_processing(
                    payment_id, processing_until, status
                )
        if payment is not None:
            return payment
        # За время вызова шлюза резерв перешёл к другой попытке. Дождёмся её результата.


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
