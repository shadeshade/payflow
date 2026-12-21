import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, call
from uuid import UUID

import httpx
import pytest
from sqlalchemy import select

from app import consumer
from app.constants import PaymentStatus
from app.db.models import OutboxEvent, Payment
from app.services import processing


@pytest.fixture
async def event(api, sessions, payment_data):
    response = await api.post("payments", json=payment_data)
    assert response.status_code == 202
    async with sessions() as session:
        payload = await session.scalar(select(OutboxEvent.payload))
    return json.dumps(payload).encode()


@pytest.fixture
def gateway(monkeypatch):
    gateway = AsyncMock(return_value=PaymentStatus.SUCCEEDED)
    monkeypatch.setattr(processing, "simulate_payment_gateway", gateway)
    return gateway


@pytest.fixture
def sleep(monkeypatch):
    sleep = AsyncMock()
    monkeypatch.setattr(consumer, "asyncio", SimpleNamespace(sleep=sleep))
    return sleep


async def load_payment(sessions, event):
    async with sessions() as session:
        return await session.get(Payment, UUID(json.loads(event)["payment_id"]))


@pytest.mark.parametrize("status", [PaymentStatus.SUCCEEDED, PaymentStatus.FAILED])
async def test_duplicate_skips_gateway_and_delivered_webhook(event, gateway, sessions, status):
    gateway.return_value = status
    webhook = AsyncMock(return_value=httpx.Response(204))
    first, duplicate = AsyncMock(), AsyncMock()
    async with httpx.AsyncClient(transport=httpx.MockTransport(webhook)) as client:
        await consumer.handle_payment(event, first, client)
        await consumer.handle_payment(event, duplicate, client)

    gateway.assert_awaited_once()
    webhook.assert_awaited_once()
    payload = json.loads(webhook.await_args.args[0].content)
    assert payload["payment_id"] == json.loads(event)["payment_id"]
    assert payload["status"] == status
    for message in (first, duplicate):
        message.ack.assert_awaited_once_with()
        message.nack.assert_not_awaited()
    payment = await load_payment(sessions, event)
    assert payment.webhook_attempts == 1
    assert payment.webhook_delivered_at is not None


@pytest.mark.parametrize("last_status", [200, 503])
async def test_webhook_retries_without_reprocessing(event, gateway, sessions, sleep, last_status):
    webhook = AsyncMock(side_effect=[httpx.Response(code) for code in (503, 503, last_status)])
    message = AsyncMock()
    async with httpx.AsyncClient(transport=httpx.MockTransport(webhook)) as client:
        await consumer.handle_payment(event, message, client)

    gateway.assert_awaited_once()
    assert webhook.await_count == 3
    assert sleep.await_args_list == [call(1), call(2)]
    payment = await load_payment(sessions, event)
    assert payment.status == PaymentStatus.SUCCEEDED
    assert payment.processed_at is not None
    assert payment.webhook_attempts == 3
    if last_status == 200:
        message.ack.assert_awaited_once_with()
        message.nack.assert_not_awaited()
        assert payment.webhook_delivered_at is not None
    else:
        message.ack.assert_not_awaited()
        message.nack.assert_awaited_once_with(requeue=False)
        assert payment.webhook_delivered_at is None
