from uuid import UUID

from fastapi import APIRouter, status

from app.api.dependencies import IdempotencyKey, PaymentServiceDep
from app.api.routing import PaymentRoute
from app.schemas import PaymentCreate, PaymentCreateResponse, PaymentDetails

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
