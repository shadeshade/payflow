from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from faststream.rabbit import RabbitBroker
from pamqp.commands import Basic

from app.broker import payments_exchange
from app.db.models import OutboxEvent
from app.events import build_payment_created_event
from app.services.outbox import OutboxRelay


@pytest.fixture
def broker():
    return AsyncMock(spec=RabbitBroker, publish=AsyncMock(return_value=Basic.Ack()))


@pytest.fixture
def relay(sessions, broker):
    return OutboxRelay(session_factory=sessions, broker=broker)


@pytest.fixture
async def event(sessions):
    event = build_payment_created_event(uuid4())
    async with sessions.begin() as session:
        session.add(event)
    return event


async def load_event(sessions, event):
    async with sessions() as session:
        return await session.get(OutboxEvent, event.id)


async def test_successful_publication_is_not_repeated(event, relay, broker, sessions):
    assert await relay.publish_pending() is True

    saved = await load_event(sessions, event)
    assert saved.published_at is not None
    assert saved.attempts == 1
    assert saved.last_error is None
    broker.publish.assert_awaited_once_with(
        event.payload,
        exchange=payments_exchange,
        routing_key=event.routing_key,
        message_id=event.payload["payment_id"],
        persist=True,
        mandatory=True,
    )
    assert await relay.publish_pending() is False
    assert broker.publish.await_count == 1


async def test_failed_publication_is_retried_after_recovery(event, relay, broker, sessions):
    broker.publish.side_effect = ConnectionError("private-connection-details")
    with pytest.raises(ConnectionError):
        await relay.publish_pending()

    saved = await load_event(sessions, event)
    assert saved.published_at is None
    assert saved.attempts == 1
    assert saved.last_error == "ConnectionError"

    broker.publish.side_effect = None
    assert await relay.publish_pending() is True

    saved = await load_event(sessions, event)
    assert saved.published_at is not None
    assert saved.attempts == 2
    assert saved.last_error is None
    assert broker.publish.await_count == 2


async def test_partial_batch_failure_retries_only_failed_event(event, relay, broker, sessions):
    failed = build_payment_created_event(uuid4())
    async with sessions.begin() as session:
        session.add(failed)

    async def publish(*args, message_id, **kwargs):
        if message_id == failed.payload["payment_id"]:
            raise ConnectionError
        return Basic.Ack()

    broker.publish.side_effect = publish
    with pytest.raises(ConnectionError):
        await relay.publish_pending()

    successful = await load_event(sessions, event)
    unsuccessful = await load_event(sessions, failed)
    assert successful.published_at is not None
    assert successful.attempts == 1
    assert successful.last_error is None
    assert unsuccessful.published_at is None
    assert unsuccessful.attempts == 1
    assert unsuccessful.last_error == "ConnectionError"

    broker.publish.reset_mock()
    broker.publish.side_effect = None
    assert await relay.publish_pending() is True

    broker.publish.assert_awaited_once()
    assert broker.publish.await_args.kwargs["message_id"] == failed.payload["payment_id"]
    successful_after = await load_event(sessions, event)
    recovered = await load_event(sessions, failed)
    assert successful_after.published_at == successful.published_at
    assert successful_after.attempts == 1
    assert recovered.published_at is not None
    assert recovered.attempts == 2
    assert recovered.last_error is None
