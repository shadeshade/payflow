from uuid import uuid4

import httpx
import pytest
from pydantic import SecretStr
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.schema import CreateSchema, DropSchema

from app.api import dependencies
from app.db.models import Base
from app.services import processing
from app.settings import settings


@pytest.fixture
async def sessions(monkeypatch):
    """Каждый тест работает в своей схеме PostgreSQL, включая конкурентные запросы."""
    schema = f"test_{uuid4().hex}"
    engine = create_async_engine(
        settings.database_url, connect_args={"server_settings": {"search_path": schema}}
    )
    async with engine.begin() as conn:
        await conn.execute(CreateSchema(schema))
        await conn.run_sync(Base.metadata.create_all)

    try:
        factory = async_sessionmaker(engine, expire_on_commit=False)
        monkeypatch.setattr(dependencies, "SessionLocal", factory)
        monkeypatch.setattr(processing, "SessionLocal", factory)
        yield factory
    finally:
        async with engine.begin() as conn:
            await conn.execute(DropSchema(schema, cascade=True))
        await engine.dispose()


@pytest.fixture
async def api(sessions, monkeypatch):
    monkeypatch.setattr(settings, "API_KEY", SecretStr("test-key"))
    from app.main import initialize_app

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=initialize_app()),
        base_url="http://test/api/v1/",
        headers={"X-API-Key": "test-key", "Idempotency-Key": str(uuid4())},
    ) as client:
        yield client


@pytest.fixture
def payment_data():
    return {"amount": "125.00", "currency": "RUB", "webhook_url": "https://example.org/hook"}
