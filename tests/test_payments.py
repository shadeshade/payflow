import asyncio

import pytest
from sqlalchemy import select, text
from sqlalchemy.exc import IntegrityError

from app.db.models import OutboxEvent, Payment


async def test_concurrent_requests_create_one_payment_and_event(api, sessions, payment_data):
    first, second = await asyncio.gather(
        api.post("payments", json=payment_data),
        api.post("payments", json={**payment_data, "amount": "125.0"}),
    )

    assert first.status_code == second.status_code == 202
    assert first.json() == second.json()
    async with sessions() as session:
        payment = (await session.scalars(select(Payment))).one()
        event = (await session.scalars(select(OutboxEvent))).one()
    assert first.json()["payment_id"] == str(payment.id)
    assert event.payload == {"payment_id": str(payment.id)}


async def test_same_key_with_different_amount_returns_conflict(api, payment_data):
    created = await api.post("payments", json=payment_data)
    conflict = await api.post("payments", json={**payment_data, "amount": "200.00"})

    assert created.status_code == 202
    assert conflict.status_code == 409
    details = await api.get(f"payments/{created.json()['payment_id']}")
    assert details.json()["amount"] == payment_data["amount"]


async def test_outbox_insert_failure_rolls_back_payment(api, sessions, payment_data):
    # Ограничение действует только в схеме теста и заставляет PostgreSQL отклонить INSERT.
    async with sessions.begin() as session:
        await session.execute(text("ALTER TABLE outbox ADD CONSTRAINT reject_event CHECK (false)"))

    with pytest.raises(IntegrityError, match="reject_event"):
        await api.post("payments", json=payment_data)

    async with sessions() as session:
        assert await session.scalar(select(Payment.id)) is None
        assert await session.scalar(select(OutboxEvent.id)) is None
