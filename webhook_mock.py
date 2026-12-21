"""Локальный приёмник webhook для проверки доставки и повторов."""

import logging
from collections import Counter
from typing import Annotated, Literal
from uuid import UUID

from fastapi import Body, FastAPI, Response, status

app = FastAPI(title="Payflow webhook mock")
logger = logging.getLogger("uvicorn.error")
attempts: Counter[tuple[str, UUID]] = Counter()


@app.post("/{scenario}")
async def receive_webhook(
    scenario: Literal["ok", "flaky", "fail"],
    payment_id: Annotated[UUID, Body(embed=True)],
) -> Response:
    """Для /flaky первые два запроса каждого платежа завершаются ошибкой."""
    key = (scenario, payment_id)
    attempts[key] += 1
    attempt = attempts[key]
    failed = scenario == "fail" or (scenario == "flaky" and attempt <= 2)
    code = status.HTTP_503_SERVICE_UNAVAILABLE if failed else status.HTTP_200_OK
    logger.info(
        "webhook /%s payment_id=%s attempt=%d status=%d", scenario, payment_id, attempt, code
    )
    return Response(status_code=code)
