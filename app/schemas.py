from decimal import Decimal
from typing import Annotated, Literal
from uuid import UUID

from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    HttpUrl,
    JsonValue,
    PlainSerializer,
)

from app.constants import Currency, PaymentStatus

Amount = Annotated[
    Decimal,
    Field(gt=0, max_digits=18, decimal_places=2),
    PlainSerializer(lambda value: f"{value:.2f}", return_type=str, when_used="json"),
]
WebhookUrl = Annotated[HttpUrl, Field(max_length=2048)]


class PaymentCreate(BaseModel):
    """Тело запроса на создание платежа."""

    model_config = ConfigDict(extra="forbid")

    amount: Amount
    currency: Currency
    description: str | None = Field(default=None, max_length=500)
    metadata: dict[str, JsonValue] = Field(default_factory=dict)
    webhook_url: WebhookUrl


class PaymentCreateResponse(BaseModel):
    """Краткий ответ на создание платежа или повторный запрос."""

    model_config = ConfigDict(from_attributes=True)

    payment_id: UUID = Field(validation_alias="id")
    status: PaymentStatus
    created_at: AwareDatetime


class PaymentDetails(PaymentCreateResponse):
    """Полные данные платежа для клиента."""

    amount: Amount
    currency: Currency
    description: str | None
    # В ORM имя metadata зарезервировано SQLAlchemy.
    metadata: dict[str, JsonValue] = Field(validation_alias="meta")
    webhook_url: WebhookUrl
    processed_at: AwareDatetime | None


class PaymentCreatedEvent(BaseModel):
    """Данные события о создании платежа."""

    payment_id: UUID


class PaymentWebhook(BaseModel):
    """Уведомление о результате обработки платежа."""

    model_config = ConfigDict(from_attributes=True)

    payment_id: UUID = Field(validation_alias="id")
    status: Literal[PaymentStatus.SUCCEEDED, PaymentStatus.FAILED]
    amount: Amount
    currency: Currency
    processed_at: AwareDatetime
