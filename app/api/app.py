from fastapi import Depends, FastAPI

from app.api.dependencies import verify_api_key
from app.api.exception_handlers import register_exception_handlers
from app.api.payments import router as payments_router
from app.settings import settings


def initialize_app() -> FastAPI:
    if not settings.API_KEY.get_secret_value().strip():
        raise RuntimeError("Для запуска API задайте API_KEY в окружении или в .env")

    app = FastAPI(title="Payflow", dependencies=[Depends(verify_api_key)])
    register_exception_handlers(app)
    app.include_router(payments_router, prefix="/api/v1")
    return app
