import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import Depends, FastAPI

from app.api.dependencies import verify_api_key
from app.api.exception_handlers import register_exception_handlers
from app.api.payments import router as payments_router
from app.broker import create_broker
from app.db.session import SessionLocal, engine
from app.services.outbox import OutboxRelay
from app.settings import settings


@asynccontextmanager
async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
    relay = OutboxRelay(session_factory=SessionLocal, broker=create_broker())
    try:
        async with asyncio.TaskGroup() as tasks:
            # Для простоты запускаем relay вместе с приложением.
            # При необходимости его можно вынести в отдельный воркер.
            relay_task = tasks.create_task(relay.run(), name="outbox-relay")
            yield
            relay_task.cancel()
    finally:
        await engine.dispose()


def initialize_app() -> FastAPI:
    if not settings.API_KEY.get_secret_value().strip():
        raise RuntimeError("Для запуска API задайте API_KEY в окружении или в .env")

    app = FastAPI(title="Payflow", dependencies=[Depends(verify_api_key)], lifespan=lifespan)
    register_exception_handlers(app)
    app.include_router(payments_router, prefix="/api/v1")
    return app


app = initialize_app()
