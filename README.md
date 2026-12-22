# Payflow

Сервис асинхронной обработки платежей на FastAPI, PostgreSQL и RabbitMQ. Платёжный шлюз эмулируется.

## Запуск

Нужны Docker и Docker Compose v2. Все команды ниже выполняйте в терминале из корня проекта, например во вкладке **Terminal** в PyCharm. Примеры рассчитаны на Bash или Zsh.

Создайте `.env` из примера.

```bash
cp .env.example .env
```

Задайте `API_KEY` в `.env` и запустите сервисы. Миграции применятся автоматически.

```bash
docker compose up --build -d
docker compose ps -a
```

Когда `api` станет `healthy`, переходите к примерам запросов ниже. Для `migrate` статус `exited (0)` означает, что миграции прошли успешно.

Документацию API можно посмотреть в браузере через [Swagger UI](http://127.0.0.1:8000/docs). Там же можно отправлять запросы через интерфейс.

Остановить сервисы с сохранением данных можно командой `docker compose down` в терминале.

## Создать платёж

Скопируйте весь блок в тот же терминал и выполните. Первая команда получает API-ключ из контейнера, а `curl` отправляет запрос.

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

Сумму можно передать строкой или числом. Строка поможет сохранить копейки, если клиент округляет дробные числа.

API вернёт `202 Accepted`, `payment_id`, статус и время создания. Повтор с тем же ключом и телом вернёт тот же платёж. Если изменить данные и оставить ключ, API ответит `409 Conflict`.

## Получить платёж

В том же терминале подставьте `payment_id` из ответа.

```bash
PAYMENT_ID=2544dfbc-8be4-4f2c-9a96-6568b0af7919
curl -i "http://127.0.0.1:8000/api/v1/payments/$PAYMENT_ID" -H "X-API-Key: $API_KEY"
```

Начальный статус — `pending`. Обработка занимает 2–5 секунд. В 90% случаев шлюз возвращает `succeeded`, в остальных — `failed`. Для обоих статусов сервис отправляет webhook с результатом.

## Проверить повторы и DLQ

`/fail` — сценарий тестового приёмника webhook, который всегда отвечает `503`. После трёх ошибок доставки сообщение попадает в DLQ, а статус платежа остаётся прежним.

Скопируйте нужный блок целиком в терминал из корня проекта. При повторном запуске меняйте `Idempotency-Key`, например на `order-flaky-2` или `order-fail-2`.

**Повторные попытки — `/flaky`.** Приёмник ответит `503`, `503`, затем `200`. Уведомление будет доставлено с третьей попытки.

```bash
API_KEY=$(docker compose exec -T api printenv API_KEY)

curl -i http://127.0.0.1:8000/api/v1/payments \
  -H "X-API-Key: $API_KEY" \
  -H "Idempotency-Key: order-flaky-1" \
  -H "Content-Type: application/json" \
  -d '{
    "amount": "1250.00",
    "currency": "RUB",
    "description": "Проверка повторных попыток webhook",
    "webhook_url": "http://webhook-mock:8080/flaky"
  }'
```

**Ошибка доставки webhook — `/fail`.** Приёмник трижды ответит `503`, после чего сообщение попадёт в `payments.new.dlq`.

```bash
API_KEY=$(docker compose exec -T api printenv API_KEY)

curl -i http://127.0.0.1:8000/api/v1/payments \
  -H "X-API-Key: $API_KEY" \
  -H "Idempotency-Key: order-fail-1" \
  -H "Content-Type: application/json" \
  -d '{
    "amount": "1250.00",
    "currency": "RUB",
    "description": "Проверка DLQ",
    "webhook_url": "http://webhook-mock:8080/fail"
  }'
```

Оба запроса вернут `202 Accepted`. Результат доставки уведомлений смотрите в логах. После просмотра нажмите `Ctrl+C`, чтобы вернуться к вводу команд.

```bash
docker compose logs -f consumer webhook-mock
```

В логах приёмника видны `payment_id`, номер попытки и HTTP-код. Очередь `payments.new.dlq` можно проверить в [RabbitMQ Management](http://127.0.0.1:15672) на вкладке **Queues and Streams**. Логин и пароль из `.env.example` — `payflow` / `payflow`.

## Как устроена обработка

- API сохраняет платёж и событие в одной транзакции. Outbox Relay запускается вместе с FastAPI и публикует событие в `payments.new`. Если RabbitMQ недоступен, relay повторит публикацию после восстановления связи.
- Один consumer FastStream обрабатывает до 100 сообщений одновременно. Лимит задаёт `CONSUMER_PREFETCH_COUNT` в `.env`.
- Consumer резервирует платёж на 10 секунд и вызывает эмулятор шлюза вне транзакции. Если consumer остановится до записи результата, после истечения резерва обработку можно повторить.
- При недоступности PostgreSQL consumer ждёт восстановления с паузами от 1 до 30 секунд. Ожидание не расходует попытки обработки, сообщение остаётся неподтверждённым.
- Результат платежа сохраняется до отправки webhook. При ошибке доставки consumer повторяет только уведомление с паузами 1 и 2 секунды.
- После ответа `2xx` consumer сохраняет время доставки и подтверждает сообщение. Если клиент принял webhook, а consumer остановился до записи в БД, уведомление может прийти повторно. Дубли можно распознать по `payment_id`.

Для локальной проверки разрешены произвольные HTTP(S)-адреса. Перед публичным запуском нужно ограничить доступ к внутренним адресам для защиты от SSRF.

## Тесты

Нужны `uv` и запущенный PostgreSQL. Каждый тест работает в отдельной временной схеме.

```bash
uv run --locked pytest -q
```
