from enum import StrEnum

PAYMENTS_NEW = "payments.new"
RABBITMQ_CONNECT_TIMEOUT = 5.0
RABBITMQ_PUBLISH_TIMEOUT = 5.0
OUTBOX_INITIAL_RETRY_DELAY = 1
OUTBOX_MAX_RETRY_DELAY = 30


class Currency(StrEnum):
    RUB = "RUB"
    USD = "USD"
    EUR = "EUR"


class PaymentStatus(StrEnum):
    PENDING = "pending"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
