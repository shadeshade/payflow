import asyncio
import logging
from dataclasses import dataclass
from datetime import UTC, datetime

from faststream.rabbit import RabbitBroker
from pamqp.commands import Basic
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.broker import broker_connection, declare_topology, payments_exchange
from app.constants import (
    OUTBOX_INITIAL_RETRY_DELAY,
    OUTBOX_MAX_RETRY_DELAY,
    RABBITMQ_PUBLISH_TIMEOUT,
)
from app.db.models import OutboxEvent
from app.db.repositories import OutboxRepository
from app.settings import settings

logger = logging.getLogger(__name__)


@dataclass
class OutboxRelay:
    """Публикует сохранённые события платежей в RabbitMQ."""

    session_factory: async_sessionmaker[AsyncSession]
    broker: RabbitBroker
    publish_timeout: float = RABBITMQ_PUBLISH_TIMEOUT
    batch_size: int = settings.OUTBOX_BATCH_SIZE
    poll_interval: float = settings.OUTBOX_POLL_INTERVAL

    async def run(self) -> None:
        """Публикует события из Outbox до отмены задачи.

        1. Подключаемся к брокеру и объявляем очереди и обменники.
        2. Отправляем батчи подряд, пока есть доступные события.
        3. После сбоя удваиваем паузу до заданного предела.
        """
        retry_delay = OUTBOX_INITIAL_RETRY_DELAY
        while True:
            try:
                async with broker_connection(self.broker):
                    await declare_topology(self.broker)
                    while True:
                        published = await self.publish_pending()
                        retry_delay = OUTBOX_INITIAL_RETRY_DELAY
                        if not published:
                            await asyncio.sleep(self.poll_interval)
            except Exception as exc:
                logger.warning(
                    "Ошибка OutboxRelay (%s). Повтор через %s с.",
                    type(exc).__name__,
                    retry_delay,
                )
                await asyncio.sleep(retry_delay)
                retry_delay = min(retry_delay * 2, OUTBOX_MAX_RETRY_DELAY)

    async def publish_pending(self) -> bool:
        """Публикует батч событий и возвращает False, если доступных событий нет.

        1. Блокируем доступные события до конца транзакции.
        2. Параллельно отправляем каждое событие отдельным сообщением.
        3. Сохраняем результат каждой попытки и только затем пробрасываем первую ошибку.
        """
        first_error: Exception | None = None
        async with self.session_factory.begin() as session:
            events = await OutboxRepository(session).get_unpublished(limit=self.batch_size)
            if not events:
                return False

            # Параллельно работаем только с брокером. Сессию используем в одной задаче.
            results = await asyncio.gather(
                *(self._publish(event) for event in events), return_exceptions=True
            )
            for event, result in zip(events, results, strict=True):
                event.attempts += 1
                if isinstance(result, Basic.Ack):
                    event.published_at = datetime.now(UTC)
                    event.last_error = None
                    continue

                if isinstance(result, Exception):
                    event.last_error = type(result).__name__
                    first_error = first_error or result
                else:
                    event.last_error = f"Нет подтверждения публикации: {type(result).__name__}"
                    first_error = first_error or RuntimeError(event.last_error)

        if first_error is not None:
            raise first_error
        return True

    async def _publish(self, event: OutboxEvent) -> Basic.Ack | Basic.Nack | Basic.Reject | None:
        async with asyncio.timeout(self.publish_timeout):
            return await self.broker.publish(
                event.payload,
                exchange=payments_exchange,
                routing_key=event.routing_key,
                message_id=event.payload["payment_id"],
                persist=True,
                mandatory=True,
            )
