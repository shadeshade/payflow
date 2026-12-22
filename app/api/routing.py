import json
import math
from collections.abc import Callable, Coroutine
from decimal import Decimal
from typing import Any

from fastapi import Request, Response
from fastapi.encoders import jsonable_encoder
from fastapi.routing import APIRoute


def _reject_json_constant(value: str) -> None:
    raise json.JSONDecodeError("Недопустимое числовое значение", value, 0)


def _metadata_number(value: Decimal) -> float:
    number = float(value)
    if not math.isfinite(number):
        raise json.JSONDecodeError("Число в metadata вне допустимого диапазона", str(value), 0)
    return number


class PaymentRequest(Request):
    async def json(self) -> Any:
        # Стандартный JSON-декодер может округлить сумму до валидации в Pydantic.
        data = json.loads(
            await self.body(), parse_float=Decimal, parse_constant=_reject_json_constant
        )
        if isinstance(data, dict) and isinstance(data.get("amount"), Decimal):
            # Строка сохраняет точность суммы и безопасна в JSON-ответе об ошибке валидации.
            data["amount"] = str(data["amount"])
        if isinstance(data, dict) and "metadata" in data:
            # В произвольных метаданных сохраняем обычные типы JSON.
            data["metadata"] = jsonable_encoder(
                data["metadata"], custom_encoder={Decimal: _metadata_number}, sqlalchemy_safe=False
            )
        return data


class PaymentRoute(APIRoute):
    def get_route_handler(self) -> Callable[[Request], Coroutine[Any, Any, Response]]:
        handler = super().get_route_handler()

        async def handle(request: Request) -> Response:
            return await handler(PaymentRequest(request.scope, request.receive))

        return handle
