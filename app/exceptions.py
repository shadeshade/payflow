class BaseError(Exception):
    """Базовая ошибка бизнес-логики сервиса."""


class NotFoundError(BaseError):
    """Платёж с указанным идентификатором не найден."""


class IdempotencyConflictError(BaseError):
    """Ключ идемпотентности уже использован для платежа с другими параметрами."""
