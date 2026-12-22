from pydantic import Field, PositiveFloat, PositiveInt, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict
from sqlalchemy.engine import URL


class DatabaseSettings(BaseSettings):
    POSTGRES_HOST: str = "localhost"
    POSTGRES_PORT: int = 5432
    POSTGRES_USER: str = "payflow"
    POSTGRES_PASSWORD: SecretStr = SecretStr("payflow")
    POSTGRES_DB: str = "payflow"

    @property
    def database_url(self) -> str:
        return URL.create(
            drivername="postgresql+asyncpg",
            username=self.POSTGRES_USER,
            password=self.POSTGRES_PASSWORD.get_secret_value(),
            host=self.POSTGRES_HOST,
            port=self.POSTGRES_PORT,
            database=self.POSTGRES_DB,
        ).render_as_string(hide_password=False)


class APISettings(BaseSettings):
    # Ключ проверяем при создании FastAPI, чтобы он не требовался для миграций.
    API_KEY: SecretStr = SecretStr("")


class RabbitMQSettings(BaseSettings):
    RABBITMQ_HOST: str = "localhost"
    RABBITMQ_PORT: int = 5672
    RABBITMQ_USER: str = "payflow"
    RABBITMQ_PASSWORD: SecretStr = SecretStr("payflow")
    CONSUMER_PREFETCH_COUNT: PositiveInt = Field(default=100, le=65_535)


class OutboxSettings(BaseSettings):
    OUTBOX_BATCH_SIZE: PositiveInt = 10
    OUTBOX_POLL_INTERVAL: PositiveFloat = 0.5


class WebhookSettings(BaseSettings):
    WEBHOOK_TIMEOUT: PositiveFloat = 5.0


class Settings(DatabaseSettings, APISettings, RabbitMQSettings, OutboxSettings, WebhookSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")


settings = Settings()
