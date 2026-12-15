# payment-processor

> **Язык / Language:** Русский | [English](i18n/en/README.md)

Backend-сервис на Go: consumer Kafka с идемпотентной обработкой платёжных транзакций (дедупликация по transaction_id), REST API для статуса и истории операций

## Конфигурация

Сервис настраивается переменными окружения.

| Переменная | Обязательна | По умолчанию | Описание |
|---|---|---|---|
| `KAFKA_BROKERS` | да | | Адреса брокеров через запятую, `kafka:9092` |
| `POSTGRES_DSN` | да | | `postgres://user:password@host:5432/db` |
| `REDIS_ADDR` | да | | `host:port` |
| `API_TOKEN` | да | | Bearer-токен REST API |
| `HTTP_ADDR` | нет | `:8080` | Адрес HTTP-сервера |
| `LOG_LEVEL` | нет | `info` | `debug`, `info`, `warn`, `error` |
| `SHUTDOWN_TIMEOUT` | нет | `10s` | Время на корректную остановку |
| `MIGRATE_ON_START` | нет | `true` | Применять миграции Postgres при старте |
| `DEDUP_TTL` | нет | `24h` | Время жизни ключа дедупликации в Redis |
| `MAX_AMOUNT_MINOR` | нет | `10000000` | Лимит платежа в минорных единицах (копейки для RUB): больше значит `failed` с `LIMIT_EXCEEDED`. `0` отключает лимит |
| `MIN_AMOUNT_MINOR` | нет | `0` | Минимальная сумма в минорных единицах. Меньшая сумма даёт `AMOUNT_BELOW_MINIMUM`. `0` отключает минимум |
| `ALLOWED_CURRENCIES` | нет | пусто | Список кодов заглавными буквами через запятую, например `RUB,USD`. Пустой список принимает любую валидную валюту |

## База данных

Источник правды по платежам и истории операций: Postgres. Схема создаётся миграциями из [`internal/storage/migrations`](internal/storage/migrations), они встроены в бинарник и применяются при старте (`MIGRATE_ON_START`). Несколько экземпляров сервиса можно запускать одновременно: golang-migrate берёт advisory lock.

```mermaid
erDiagram
    transactions ||--o| transaction_results : "has result"
    transactions {
        uuid transaction_id PK "UUIDv7 from the terminal"
        text terminal_id
        bigint amount_minor
        char3 currency "ISO 4217"
        bigint seq
        timestamptz created_at "terminal time"
        timestamptz received_at
    }
    transaction_results {
        uuid transaction_id PK, FK
        text status "success or failed"
        text reason "NULL on success"
        timestamptz processed_at
        timestamptz published_at "NULL until the result is published to Kafka"
    }
```

- `transactions`: платёж так, как его прислал терминал. Строка не меняется. Первичный ключ `transaction_id` защищает от дублей.
- `transaction_results`: итог обработки. Не более одного результата на транзакцию.
- `published_at` в `transaction_results`: результат доставлен в `pos.transaction-results.v1` и брокер это подтвердил. Пока `NULL`, повтор записи опубликует результат ещё раз.
- Статус `pending` не хранится: нет строки в `transaction_results`, значит платёж ещё в обработке.
- История терминала отдаётся по индексу `(terminal_id, transaction_id DESC)`: UUIDv7 упорядочен по времени создания.

## Kafka consumer

Сервис читает `pos.transactions.v1` в consumer-группе `payment-processor` с ручным коммитом оффсетов (`enable.auto.commit=false`). Оффсет коммитится только для записей, которые обработчик завершил без ошибки, поэтому при перезапуске ни одно событие не теряется. Временная ошибка обработчика повторяется с растущей паузой, запись не пропускается и не коммитится. Новая группа читает топик с начала.

## Невалидные сообщения (DLQ)

Сообщение, которое повтор не исправит, уходит в `pos.transactions.dlq.v1`, после чего его оффсет коммитится и партиция не блокируется:

| `error` | Когда |
|---|---|
| `invalid_json` | значение не разбирается как JSON |
| `unsupported_schema_version` | `schema_version` не равна `1` (проверяется раньше остальных полей) |
| `validation_failed` | поля не соответствуют [схеме](https://github.com/pos-term/infra/blob/main/schemas/pos.transactions.v1.schema.json): формат, диапазон, лишнее или пропущенное поле |

В DLQ уходят исходные байты без изменений. Ключ: `transaction_id`, если его удалось прочитать, иначе пусто. Заголовки: `error`, `error_detail`, `original_topic`, `original_partition`, `original_offset`, `failed_at` и `trace_id`, если он был. Если сам DLQ недоступен, оффсет не коммитится и сообщение повторяется: оно не теряется.

[Ручной повтор одного исправленного платежа из DLQ](docs/dlq-replay.md)

## Статусы транзакций

Валидная транзакция сохраняется в Postgres как `pending` (строка в `transactions` без строки в `transaction_results`), затем получает итог:

| Статус | `reason` | Когда |
|---|---|---|
| `failed` | `UNSUPPORTED_CURRENCY` | валюта отсутствует в заданном списке `ALLOWED_CURRENCIES` |
| `failed` | `AMOUNT_BELOW_MINIMUM` | сумма меньше включённого `MIN_AMOUNT_MINOR` |
| `failed` | `LIMIT_EXCEEDED` | сумма больше включённого `MAX_AMOUNT_MINOR` |
| `success` | `NULL` | все включённые проверки прошли |

Проверки выполняются в порядке таблицы, границы включительны. Если заданы обе границы, минимум должен быть не выше максимума. Отказ платежа сохраняется в истории и публикуется как обычный итог. Итог пишется один раз: повторная запись не меняет уже сохранённый результат. Если сервис упал между сохранением транзакции и результатом, транзакция остаётся `pending`, повтор той же записи из Kafka доводит её до итога. Результат публикуется в Kafka, см. следующий раздел.

## Дедупликация

Терминал может повторить отправку, и платёж не должен обработаться дважды. Два уровня, оба по `transaction_id`:

1. **Redis** (быстрый фильтр): `SET dedup:tx:<id> NX` с TTL `DEDUP_TTL`. Ключ уже есть значит id уже видели.
2. **Postgres** (источник правды): первичный ключ `transactions.transaction_id` и единственный результат в `transaction_results`.

Redis это подсказка, а не гарантия, поэтому на нём ничего не держится:

- Повтор, который Redis узнал, всё равно проверяется по Postgres. Для транзакции с сохранённым результатом платёж не решается заново, терминалу уходит сохранённый результат. Если результата нет (сервис упал после записи в Redis, но до записи в Postgres, или посередине), повтор доводит платёж до конца.
- Redis сброшен или ключ истёк: id снова «новый», но Postgres уже знает транзакцию и результат, второй раз платёж не решается.
- Redis недоступен: предупреждение в логе и работа только на Postgres.

Сервис стартует и при недоступном Redis.

## Публикация результатов

Итог каждой валидной транзакции (`success` или `failed`) публикуется в `pos.transaction-results.v1`, чтобы терминал показал клиенту результат:

- ключ `terminal_id`, значение по [схеме](https://github.com/pos-term/infra/blob/main/schemas/pos.transaction-results.v1.schema.json): `schema_version`, `transaction_id`, `terminal_id`, `status`, `reason` (`null` при успехе), `processed_at` (UTC, миллисекунды);
- заголовки `event_type = transaction.processed` и тот же `trace_id`, что во входном сообщении;
- публикуется то, что сохранено в Postgres, а не пересчитанное заново, поэтому повторная публикация даёт точно такое же сообщение;
- `pending` не публикуется, в топике только финальные статусы; сообщение из DLQ результата не порождает.

Публикация завершается подтверждением брокера, подробности ниже.

### Гарантия доставки (at-least-once)

Оффсет входного сообщения коммитится только после того, как результат опубликован и это записано в Postgres. Порядок один и тот же для любой записи:

1. результат сохранён в `transaction_results` (решение принимается один раз);
2. результат опубликован, брокер подтвердил (`acks=all`);
3. в Postgres записано `published_at`;
4. оффсет входного сообщения закоммичен.

Что происходит при падении:

| Где упали | Что делает повтор записи |
|---|---|
| до шага 1 | обрабатывает платёж как новый |
| между 1 и 2 | берёт сохранённый результат и публикует его, платёж второй раз не решается |
| между 2 и 3 | публикует тот же сохранённый результат ещё раз: терминал может получить его дважды, но не потеряет |
| между 3 и 4 | видит `published_at`, ничего не публикует, оффсет коммитится |

Повторное сообщение с уже доставленным `transaction_id` поэтому даёт одну строку и один результат. Терминал игнорирует `transaction_id`, который уже обработал, так что редкая повторная доставка из строки «между 2 и 3» безвредна. Transactional outbox для этого не нужен.

## Масштабирование

До трёх экземпляров работают в одной consumer-группе `payment-processor` и делят работу без дублей. Больше трёх не имеет смысла: у `pos.transactions.v1` три партиции, а партиция читается одним экземпляром группы, лишние простаивают.

- Ключ сообщения `terminal_id`: все платежи одного терминала попадают в одну партицию, поэтому обрабатываются по порядку и одним экземпляром.
- Экземпляры подключаются и отключаются на ходу: Kafka перераспределяет партиции, а запись, которую не успели закоммитить, придёт другому экземпляру. Ничего не теряется и не обрабатывается дважды: платёж решается один раз (Postgres), доставленный результат повторно не публикуется (`published_at`).
- У каждого экземпляра свой `HTTP_ADDR`, остальные настройки общие.

Три экземпляра локально (стек из `infra` запущен):

```bash
export KAFKA_BROKERS=localhost:9094 POSTGRES_DSN='postgres://pos:pos@localhost:5432/pos?sslmode=disable' REDIS_ADDR=localhost:6379 API_TOKEN=dev-token
for i in 1 2 3; do HTTP_ADDR=:808$i go run ./cmd/payment-processor & done
```

Сервис `payment-processor` в `infra/docker-compose.yml` запускается в одном экземпляре: у него фиксированные `container_name` и порт, поэтому `docker compose up --scale` не сработает.

## REST API

Только чтение, для приложения кассира. Данные берутся из Postgres, поэтому все экземпляры отвечают одинаково. Контракт **1.1.0**: [openapi.yaml](https://github.com/pos-term/infra/blob/main/api/openapi.yaml).

| Метод и путь | Что отдаёт |
|---|---|
| `GET /healthz` | liveness, токен не нужен |
| `GET /readyz` | готовность по Postgres и Kafka, токен не нужен |
| `GET /v1/transactions/{transaction_id}` | статус одной транзакции; `pending`, пока нет результата |
| `GET /v1/transactions` | история, новые первыми. Фильтры `terminal_id`, `status`, `transaction_id_prefix`, `min_amount_minor`, `max_amount_minor`, `currency`, `reason`, `from`, `to`; страница `limit` (1–200, по умолчанию 50) и `cursor` |
| `GET /v1/transactions/stream` | SSE: изменения статусов, replay и фильтры `terminal_id`, `status` |
| `GET /v1/terminals` | терминалы, приславшие хотя бы одну транзакцию |


- **Токен.** Все пути `/v1/*` требуют `Authorization: Bearer <API_TOKEN>`. Без токена или с неверным: `401` и `WWW-Authenticate: Bearer`, параметры при этом не проверяются.
- **Готовность.** `/readyz` параллельно проверяет Postgres и Kafka с общим тайм-аутом в одну секунду. Если обе проверки успешны, ответ `200 {"status":"ready"}`. При сбое или тайм-ауте ответ `503 {"status":"not_ready"}`. Доступность Redis на готовность не влияет.
- **Ошибки.** `application/problem+json` (RFC 9457) с полем `code`: `invalid_parameter` (400), `unauthorized` (401), `not_found` (404), `internal_error` (500). Подробности внутренней ошибки только в логе, клиенту они не уходят.
- **Фильтры 1.1.0.** Несколько статусов передаются повторением параметра: `status=failed&status=pending`. Значения `pending`, `success`, `failed` без дублей; пустой статус недопустим. `transaction_id_prefix` — буквальный префикс без учёта регистра (1–64 символа), `%`, `_` и `\` не являются шаблонами. `reason` — точное сравнение без учёта регистра (1–64 символа). `terminal_id` сравнивается с учётом регистра; `currency` — ровно три заглавные латинские буквы. Границы `min_amount_minor` и `max_amount_minor` включительны, задаются целыми числами int64 от 0 в минорных единицах; максимум меньше минимума даёт `400 invalid_parameter`. Пустые новые параметры и невалидные значения также дают `400`. Разные фильтры объединяются через AND, статусы внутри `status` — через OR. Неизвестные параметры запроса игнорируются.
- **Пагинация.** Фильтры применяются до ограничения страницы; при переходе по курсору клиент повторяет те же фильтры. Порядок по `transaction_id` по убыванию (UUIDv7, то есть по времени создания). `next_cursor` непрозрачный: клиент передаёт его как `cursor` и получает следующую страницу, на последней странице он `null`. Страница не «съезжает», если приходят новые транзакции: курсор указывает на конкретный id.
- **Время.** UTC с миллисекундами. `from` включительно, `to` не включительно, оба по `created_at` (время терминала).

## Поток событий (SSE)

`GET /v1/transactions/stream` требует тот же Bearer-токен. Событие `transaction.updated` содержит JSON транзакции в формате REST API: сначала `pending`, затем `success` или `failed`. Необязательный `terminal_id` сравнивается точно, `status` принимает одно значение (`pending`, `success`, `failed`); повторять `status` в SSE нельзя. Комментарий `: keep-alive` отправляется каждые 15 секунд. На запись каждого кадра отводится 5 секунд. Если запись не завершилась вовремя, сервер закрывает поток.

Все экземпляры используют Redis Stream `pos:transaction-events:v1`: журнал хранит примерно последние 10 000 событий. Каждый клиент читает собственную позицию, поэтому события получают все подписчики. Сервер проверяет журнал каждые 250 мс. Сохранённый `id` передаётся при переподключении в `Last-Event-ID`; можно подключиться к другому экземпляру. ID непрозрачный: он включает поколение журнала и упорядоченный Redis ID. Без `Last-Event-ID` поток начинается с текущего конца журнала. При начальной загрузке клиент сначала открывает поток и буферизует события, затем загружает историю и применяет накопленные обновления.

Если курсор устарел, неизвестен или журнал потерян, сервер отправляет `resync` с новой позицией. Клиент должен перечитать историю через `GET /v1/transactions` и продолжить поток. `resync` также отправляется после старта экземпляра, при повторной обработке сохранённой транзакции и после восстановления уведомлений. В начале недоступности Redis соединение получает `resync`; после восстановления — ещё один с актуальной позицией.

Уведомления предназначены для обновления интерфейса: они могут повторяться, клиент заменяет состояние по `transaction_id`. Postgres остаётся источником истины. Между записью в Postgres и уведомлением нет общей транзакции: при сбое промежуточные состояния могут отсутствовать в журнале; восстановление выполняется через `resync` и REST. Фоновая задача повторяет неудавшуюся инвалидацию каждую секунду, даже если новых платежей нет. Сбой Redis не останавливает платежи и доставку результатов в Kafka. После переподключения без сохранённого ID клиент также загружает историю.

```bash
curl -N -H 'Authorization: Bearer dev-token' \
  'http://localhost:8080/v1/transactions/stream?terminal_id=term-001'
```

## Метрики

Эндпоинт `GET /metrics` на HTTP-порту процессора отдаёт счётчики Prometheus. Передайте тот же Bearer-токен, что и для REST API. Счётчики отражают результаты и сообщения DLQ, подтверждённые Kafka, а также повторные попытки обработки. Повторная публикация считается отдельным событием. [Контракт метрик](https://github.com/pos-term/infra/blob/main/docs/monitoring/README.md).

## Тесты

```bash
go test ./...   # тесты, которым нужны Kafka, Postgres или Redis, пропускаются без переменных ниже
docker compose -f ../infra/docker-compose.yml up -d kafka kafka-init postgres redis
TEST_KAFKA_BROKERS=localhost:9094 TEST_POSTGRES_DSN='postgres://pos:pos@localhost:5432/pos?sslmode=disable' TEST_REDIS_ADDR=localhost:6379 go test -race ./...
```

Тесты consumer создают свой топик и группу.

[GitHub Actions](.github/workflows/ci.yml) проверяет форматирование, сборку и `go vet`, затем прогоняет все тесты с `-race` на отдельных контейнерах Kafka, Postgres и Redis. Проверки запускаются на PR в `main` и при пуше в `main`. Пропущенный тест делает прогон неуспешным.

## Публикация Docker-образа

После прохождения CI на `main` поставьте тег релиза на проверенный коммит и отправьте его на GitHub. [Workflow публикации](.github/workflows/publish-image.yml) запускается по тегам формата `vX.Y.Z`.

```bash
git switch main
git pull --ff-only origin main
git tag -a v0.1.0 -m "payment-processor v0.1.0"
git push origin v0.1.0
docker buildx imagetools inspect ghcr.io/pos-term/payment-processor:v0.1.0
```

Последнюю команду выполните после успешного запуска workflow. Образ в GHCR содержит версии для `linux/amd64` и `linux/arm64`. Для скачивания приватного пакета требуется вход через `docker login ghcr.io` с токеном GitHub classic с правом `read:packages` и доступом к пакету.

Для обычного запуска [infra](https://github.com/pos-term/infra) скачивает опубликованный образ. Нагрузочный стенд собирает процессор из текущего checkout через отдельный [Compose override](bench/compose.yml).

## Нагрузочная проверка

[Генератор, порядок запуска и результаты для одного и трёх процессоров](bench/README.md).

## Контракты

- [REST API](https://github.com/pos-term/infra/blob/main/api/README.md): OpenAPI-спецификация [openapi.yaml](https://github.com/pos-term/infra/blob/main/api/openapi.yaml)
- [Kafka](https://github.com/pos-term/infra/blob/main/docs/kafka/README.md): JSON Schema в [infra/schemas](https://github.com/pos-term/infra/blob/main/schemas)

> Общая информация по проекту и участниках: https://github.com/pos-term/.github/blob/main/profile/README.md
