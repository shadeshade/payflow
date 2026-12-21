# Payflow

Сервис асинхронной обработки платежей на FastAPI, PostgreSQL и RabbitMQ. Платёжный шлюз эмулируется.

## Запуск

Нужны Docker и Docker Compose v2. В корне проекта создайте `.env` из примера.

```bash
cp .env.example .env
```

Задайте `API_KEY` в `.env` и запустите сервисы. Миграции применятся автоматически.

```bash
docker compose up --build -d
docker compose ps -a
```

Когда `api` станет `healthy`, откройте [Swagger UI](http://127.0.0.1:8000/docs). Для `migrate` статус `exited (0)` означает, что миграции прошли успешно. Остановить сервисы с сохранением данных можно командой `docker compose down`.

## Создать платёж

```bash
API_KEY=$(docker compose exec -T api printenv API_KEY)

curl -i http://127.0.0.1:8000/api/v1/payments \
  -H "X-API-Key: $API_KEY" \
  -H "Idempotency-Key: order-1" \
  -H "Content-Type: application/json" \
  -d '{
    "amount": "1250.00",
    "currency": "RUB",
    "description": "Заказ 42",
    "metadata": {"order_id": 42},
    "webhook_url": "http://webhook-mock:8080/ok"
  }'
```

API вернёт `202 Accepted`, `payment_id`, статус и время создания. Повтор с тем же ключом и телом вернёт тот же платёж. Если изменить данные и оставить ключ, API ответит `409 Conflict`.

## Получить платёж

В том же терминале подставьте `payment_id` из ответа.

```bash
PAYMENT_ID=2544dfbc-8be4-4f2c-9a96-6568b0af7919
curl -i "http://127.0.0.1:8000/api/v1/payments/$PAYMENT_ID" -H "X-API-Key: $API_KEY"
```

Начальный статус — `pending`. Обработка занимает 2–5 секунд. В 90% случаев шлюз возвращает `succeeded`, в остальных — `failed`. Для обоих статусов сервис отправляет webhook с результатом.

## Проверить повторы и DLQ

Для каждого сценария повторите POST с **новым `Idempotency-Key`**. В `webhook_url` меняйте только путь после `http://webhook-mock:8080`.

| Путь | Ответы приёмника | Результат |
| --- | --- | --- |
| `/ok` | `200` | Доставка с первой попытки |
| `/flaky` | `503 → 503 → 200` | Доставка с третьей попытки |
| `/fail` | `503 → 503 → 503` | RabbitMQ переносит сообщение в `payments.new.dlq` |

```bash
docker compose logs -f consumer webhook-mock
```

В логах приёмника видны `payment_id`, номер попытки и HTTP-код. Очередь `payments.new.dlq` можно проверить в [RabbitMQ Management](http://127.0.0.1:15672) на вкладке **Queues and Streams**. Логин и пароль из `.env.example` — `payflow` / `payflow`.

## Как устроена обработка

- API сохраняет платёж и событие в одной транзакции. Outbox Relay запускается вместе с FastAPI и публикует событие в `payments.new`. Если RabbitMQ недоступен, relay повторит публикацию после восстановления связи.
- Один consumer FastStream сохраняет результат платежа до отправки webhook. При ошибке доставки он повторяет только уведомление с паузами 1 и 2 секунды. Статус платежа при этом не меняется.
- После ответа `2xx` consumer сохраняет время доставки и подтверждает сообщение. Если клиент принял webhook, а consumer остановился до записи в БД, уведомление может прийти повторно. Дубли можно распознать по `payment_id`.

Для локальной проверки разрешены произвольные HTTP(S)-адреса. Перед публичным запуском нужно ограничить доступ к внутренним адресам для защиты от SSRF.

## Тесты

Нужны `uv` и запущенный PostgreSQL. Каждый тест работает в отдельной временной схеме.

```bash
uv run --locked pytest -q
```
