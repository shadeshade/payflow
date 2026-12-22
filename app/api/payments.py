import json
from collections.abc import Callable, Coroutine
from decimal import Decimal
from typing import Any
from uuid import UUID

from fastapi import APIRouter, Request, Response, status
from fastapi.encoders import jsonable_encoder
from fastapi.routing import APIRoute

from app.api.dependencies import IdempotencyKey, PaymentServiceDep
from app.schemas import PaymentCreate, PaymentCreateResponse, PaymentDetails


class PaymentRequest(Request):
    async def json(self) -> Any:
        # Стандартный JSON-декодер может округлить сумму до валидации в Pydantic.
        data = json.loads(await self.body(), parse_float=Decimal)
        if isinstance(data, dict) and "metadata" in data:
            # В произвольных метаданных сохраняем обычные типы JSON.
            data["metadata"] = jsonable_encoder(
                data["metadata"], custom_encoder={Decimal: float}, sqlalchemy_safe=False
            )
        return data


class PaymentRoute(APIRoute):
    def get_route_handler(self) -> Callable[[Request], Coroutine[Any, Any, Response]]:
        handler = super().get_route_handler()

        async def handle(request: Request) -> Response:
            return await handler(PaymentRequest(request.scope, request.receive))

        return handle


router = APIRouter(
    prefix="/payments",
    tags=["payments"],
    route_class=PaymentRoute,
    responses={401: {"description": "Неверный или отсутствующий API-ключ"}},
)


@router.post(
    "",
    status_code=status.HTTP_202_ACCEPTED,
    summary="Создать платёж",
    responses={409: {"description": "Ключ идемпотентности занят запросом с другими данными"}},
)
async def create_payment(
    data: PaymentCreate, idempotency_key: IdempotencyKey, service: PaymentServiceDep
) -> PaymentCreateResponse:
    return await service.create(data, idempotency_key)


@router.get(
    "/{payment_id}",
    summary="Получить платёж",
    responses={404: {"description": "Платёж не найден"}},
)
async def get_payment(payment_id: UUID, service: PaymentServiceDep) -> PaymentDetails:
    return await service.get(payment_id)
