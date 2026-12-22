import asyncio
import json
import logging
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, call
from uuid import UUID

import httpx
import pytest
from sqlalchemy import select

from app import consumer
from app.constants import PaymentStatus
from app.db.models import OutboxEvent, Payment
from app.db.repositories import PaymentRepository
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


@pytest.mark.parametrize(
    ("payment_id", "expected"),
    [(UUID(int=1), PaymentStatus.SUCCEEDED), (UUID(int=2), PaymentStatus.FAILED)],
)
async def test_gateway_repeats_result_for_same_payment(payment_id, expected, monkeypatch):
    monkeypatch.setattr(processing, "asyncio", SimpleNamespace(sleep=AsyncMock()))

    assert await processing.simulate_payment_gateway(payment_id) == expected
    assert await processing.simulate_payment_gateway(payment_id) == expected


async def test_concurrent_processing_releases_row_during_gateway(
    event, gateway, sessions, monkeypatch
):
    payment_id = UUID(json.loads(event)["payment_id"])
    duplicate_waiting = asyncio.Event()

    async def wait_for_result(_delay):
        duplicate_waiting.set()
        await asyncio.sleep(0.01)

    async def process(payment_id):
        await duplicate_waiting.wait()
        # Пока эмулятор ждёт, другая транзакция должна сразу получить блокировку.
        async with sessions.begin() as session:
            row = await session.get(Payment, payment_id, with_for_update={"nowait": True})
            assert row.status == PaymentStatus.PENDING
            assert row.processing_until is not None
        return PaymentStatus.SUCCEEDED

    monkeypatch.setattr(processing, "asyncio", SimpleNamespace(sleep=wait_for_result))
    gateway.side_effect = process
    async with asyncio.timeout(3):
        first, second = await asyncio.gather(
            processing.process_if_pending(payment_id), processing.process_if_pending(payment_id)
        )
    gateway.assert_awaited_once_with(payment_id)
    assert first.status == second.status == PaymentStatus.SUCCEEDED
    assert first.processed_at == second.processed_at
    assert first.processing_until is second.processing_until is None


async def test_expired_reservation_cannot_overwrite_new_attempt(event, gateway, sessions):
    payment_id = UUID(json.loads(event)["payment_id"])
    expired = datetime.now(UTC) - timedelta(minutes=1)
    async with sessions.begin() as session:
        payment = await session.get(Payment, payment_id)
        payment.processing_until = expired

    async def process(payment_id):
        async with sessions.begin() as session:
            stale = await PaymentRepository(session).finish_processing(
                payment_id, expired, PaymentStatus.FAILED
            )
            assert stale is None
        return PaymentStatus.SUCCEEDED

    gateway.side_effect = process
    async with asyncio.timeout(3):
        payment = await processing.process_if_pending(payment_id)
    gateway.assert_awaited_once_with(payment_id)
    assert payment.status == PaymentStatus.SUCCEEDED
    assert payment.processing_until is None


async def test_gateway_cancellation_releases_reservation(event, gateway, sessions):
    gateway.side_effect = asyncio.CancelledError
    with pytest.raises(asyncio.CancelledError):
        await processing.process_if_pending(UUID(json.loads(event)["payment_id"]))
    payment = await load_payment(sessions, event)
    assert payment.status == PaymentStatus.PENDING
    assert payment.processing_until is payment.processed_at is None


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
async def test_webhook_retries_without_reprocessing(
    event, gateway, sessions, sleep, last_status, caplog
):
    webhook = AsyncMock(side_effect=[httpx.Response(code) for code in (503, 503, last_status)])
    message = AsyncMock()
    async with httpx.AsyncClient(transport=httpx.MockTransport(webhook)) as client:
        await consumer.handle_payment(event, message, client)

    gateway.assert_awaited_once()
    assert webhook.await_count == 3
    assert sleep.await_args_list == [call(1), call(2)]
    warnings = [record for record in caplog.records if record.name == consumer.__name__]
    assert len(warnings) == (2 if last_status == 200 else 3)
    assert all(record.levelno == logging.WARNING and not record.exc_info for record in warnings)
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


async def test_unexpected_error_logs_traceback_without_details(event, gateway, sleep, caplog):
    gateway.side_effect = RuntimeError("private-api-key")
    message = AsyncMock()
    async with asyncio.timeout(3):
        await consumer.handle_payment(event, message, AsyncMock())

    payment_id = UUID(json.loads(event)["payment_id"])
    assert gateway.await_args_list == [call(payment_id)] * 3
    assert sleep.await_args_list == [call(1), call(2)]
    message.ack.assert_not_awaited()
    message.nack.assert_awaited_once_with(requeue=False)
    errors = [record for record in caplog.records if record.name == consumer.__name__]
    assert len(errors) == 3
    assert all(record.levelno == logging.ERROR and record.exc_info for record in errors)
    assert "process_if_pending" in caplog.text
    assert "RuntimeError" in caplog.text
    assert "private-api-key" not in caplog.text
