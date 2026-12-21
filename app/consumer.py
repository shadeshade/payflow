import asyncio
import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Annotated

import httpx
from faststream import AckPolicy, Context, ContextRepo, FastStream
from faststream.rabbit import RabbitMessage

from app.broker import create_broker, declare_topology, payments_exchange, payments_queue
from app.constants import CONSUMER_PREFETCH_COUNT, MAX_ATTEMPTS
from app.db.session import engine
from app.exceptions import WebhookDeliveryError
from app.schemas import PaymentCreatedEvent
from app.services.processing import process_if_pending, send_webhook

logger = logging.getLogger(__name__)
# FastStream использует для подписки канал, на котором объявили очередь.
broker = create_broker(prefetch_count=CONSUMER_PREFETCH_COUNT)


@asynccontextmanager
async def lifespan(context: ContextRepo) -> AsyncIterator[None]:
    try:
        await broker.connect()
        await declare_topology(broker)
        async with httpx.AsyncClient() as client:
            context.set_global("http_client", client)
            yield
    finally:
        await engine.dispose()


app = FastStream(broker, lifespan=lifespan)


@broker.subscriber(
    payments_queue,
    payments_exchange,
    ack_policy=AckPolicy.MANUAL,
    # Разбираем JSON сами, чтобы при ошибке формата тоже отправить NACK.
    decoder=lambda message: message.body,
    no_reply=True,
)
async def handle_payment(
    body: bytes,
    message: RabbitMessage,
    client: Annotated[httpx.AsyncClient, Context("http_client")],
) -> None:
    """Обрабатывает одну доставку события payments.new.

    1. При повторе используем сохранённый результат платежа и доставки webhook.
    2. После ошибки ждём 1 и 2 секунды. После третьей ошибки RabbitMQ отправит событие в DLQ.
    3. Подтверждаем сообщение после фиксации доставки webhook.
    """
    payment_id = None
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            payment_id = PaymentCreatedEvent.model_validate_json(body).payment_id
            payment = await process_if_pending(payment_id)
            await send_webhook(payment, client)
        except Exception as error:
            # При ручном ACK необработанная ошибка оставит сообщение неподтверждённым.
            logger.warning(
                "Ошибка обработки message_id=%s payment_id=%s попытка=%d/%d причина=%s",
                message.message_id,
                payment_id,
                attempt,
                MAX_ATTEMPTS,
                str(error) if isinstance(error, WebhookDeliveryError) else type(error).__name__,
            )
            if attempt == MAX_ATTEMPTS:
                await message.nack(requeue=False)
                return
            await asyncio.sleep(2 ** (attempt - 1))
        else:
            await message.ack()
            return


if __name__ == "__main__":
    asyncio.run(app.run())
