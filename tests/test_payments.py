import asyncio
import json
from decimal import Decimal

import pytest
from sqlalchemy import select, text
from sqlalchemy.exc import IntegrityError

from app.db.models import OutboxEvent, Payment


async def test_exact_amount_and_idempotency_for_json_numbers(api, sessions):
    async def create(amount):
        # Отправляем JSON напрямую, чтобы клиент не округлил сумму через float.
        body = (
            f'{{"amount":{amount},"currency":"RUB","webhook_url":"https://example.org/hook",'
            '"metadata":{"rates":[1.25]}}'
        )
        return await api.post(
            "payments", content=body, headers={"Content-Type": "application/json"}
        )

    created = await create("100000000000000.01")
    repeated = await create('"100000000000000.01"')
    conflict = await create("100000000000000.02")

    assert created.status_code == repeated.status_code == 202
    assert repeated.json() == created.json()
    assert conflict.status_code == 409
    details = await api.get(f"payments/{created.json()['payment_id']}")
    assert details.json()["amount"] == "100000000000000.01"
    assert details.json()["metadata"] == {"rates": [1.25]}
    async with sessions() as session:
        assert await session.scalar(select(Payment.amount)) == Decimal("100000000000000.01")


async def test_valid_metadata_keeps_json_types(api, payment_data):
    metadata = {"_sa_label": "NaN", "nested": [{"rate": 1.25, "empty": None}], "note": "Строка\n\t"}
    response = await api.post(
        "payments", json={**payment_data, "description": "Заказ\n42", "metadata": metadata}
    )

    assert response.status_code == 202
    details = await api.get(f"payments/{response.json()['payment_id']}")
    assert details.status_code == 200
    assert details.json()["metadata"] == metadata
    assert details.json()["description"] == "Заказ\n42"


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


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("description", "Заказ\x00"),
        ("metadata", {"order\x00": 42}),
        ("metadata", {"orders": [{"description": "Заказ\x00"}]}),
        *[("amount", value) for value in (float("nan"), float("inf"), float("-inf"))],
        *[
            ("metadata", {"rates": [value]})
            for value in (float("nan"), float("inf"), float("-inf"))
        ],
        *[("amount", value) for value in ("NaN", "Infinity", "-Infinity")],
    ],
)
async def test_invalid_input_returns_422_without_creating_payment(
    api, sessions, payment_data, field, value
):
    # json.dumps позволяет проверить и невалидные JSON-токены NaN/Infinity.
    body = json.dumps({**payment_data, field: value})
    response = await api.post(
        "payments", content=body, headers={"Content-Type": "application/json"}
    )

    assert response.status_code == 422
    assert response.json()["detail"]
    async with sessions() as session:
        assert await session.scalar(select(Payment.id)) is None
        assert await session.scalar(select(OutboxEvent.id)) is None


@pytest.mark.parametrize("field", ["amount", "metadata"])
async def test_out_of_range_number_returns_422(api, sessions, payment_data, field):
    body = json.dumps(payment_data)
    if field == "amount":
        body = body.replace('"125.00"', "1e400")
    else:
        body = body[:-1] + ', "metadata": {"rates": [1e400]}}'
    response = await api.post(
        "payments", content=body, headers={"Content-Type": "application/json"}
    )

    assert response.status_code == 422
    assert response.json()["detail"]
    async with sessions() as session:
        assert await session.scalar(select(Payment.id)) is None
        assert await session.scalar(select(OutboxEvent.id)) is None
