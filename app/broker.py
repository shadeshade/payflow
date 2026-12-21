import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from faststream.rabbit import Channel, ExchangeType, RabbitBroker, RabbitExchange, RabbitQueue
from faststream.security import SASLPlaintext

from app.constants import PAYMENTS_NEW, RABBITMQ_CONNECT_TIMEOUT
from app.settings import settings

payments_exchange = RabbitExchange("payments", type=ExchangeType.DIRECT, durable=True)
payments_dlx = RabbitExchange("payments.dlx", type=ExchangeType.DIRECT, durable=True)

payments_dlq = RabbitQueue(f"{PAYMENTS_NEW}.dlq", durable=True)
payments_queue = RabbitQueue(
    PAYMENTS_NEW,
    durable=True,
    arguments={
        "x-dead-letter-exchange": payments_dlx.name,
        "x-dead-letter-routing-key": payments_dlq.name,
    },
)


def create_broker(*, prefetch_count: int | None = None) -> RabbitBroker:
    """Создаёт и настраивает клиент RabbitMQ."""
    return RabbitBroker(
        host=settings.RABBITMQ_HOST,
        port=settings.RABBITMQ_PORT,
        timeout=RABBITMQ_CONNECT_TIMEOUT,
        security=SASLPlaintext(
            username=settings.RABBITMQ_USER,
            password=settings.RABBITMQ_PASSWORD.get_secret_value(),
        ),
        default_channel=Channel(
            prefetch_count=prefetch_count,
            publisher_confirms=True,
            on_return_raises=True,  # Если нет маршрута, relay получит исключение.
        ),
    )


@asynccontextmanager
async def broker_connection(broker: RabbitBroker) -> AsyncIterator[None]:
    connecting = asyncio.create_task(broker.connect())
    try:
        await asyncio.wait({connecting})
        connecting.result()
        yield
    finally:
        await asyncio.gather(connecting, return_exceptions=True)
        await broker.stop()


async def declare_topology(broker: RabbitBroker) -> None:
    """Объявляет обменники, очереди и привязки после подключения к RabbitMQ."""
    # Сначала готовим DLQ, чтобы уже первое отклонённое сообщение попало в неё.
    dlx = await broker.declare_exchange(payments_dlx)
    dlq = await broker.declare_queue(payments_dlq)
    await dlq.bind(dlx, routing_key=payments_dlq.name)

    exchange = await broker.declare_exchange(payments_exchange)
    queue = await broker.declare_queue(payments_queue)
    await queue.bind(exchange, routing_key=PAYMENTS_NEW)
