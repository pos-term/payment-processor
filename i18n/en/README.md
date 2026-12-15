# payment-processor

> **Language:** English | [Русский](../../README.md)

Go backend service: Kafka consumer with idempotent transaction processing (deduplication by `transaction_id`), REST API for transaction status and history.

## Configuration

The service is configured through environment variables.

| Variable | Required | Default | Description |
|---|---|---|---|
| `KAFKA_BROKERS` | yes | | Comma-separated broker addresses, `kafka:9092` |
| `POSTGRES_DSN` | yes | | `postgres://user:password@host:5432/db` |
| `REDIS_ADDR` | yes | | `host:port` |
| `API_TOKEN` | yes | | Bearer token for the REST API |
| `HTTP_ADDR` | no | `:8080` | HTTP server address |
| `LOG_LEVEL` | no | `info` | `debug`, `info`, `warn`, `error` |
| `SHUTDOWN_TIMEOUT` | no | `10s` | Time allowed for a graceful shutdown |
| `MIGRATE_ON_START` | no | `true` | Apply Postgres migrations on startup |
| `DEDUP_TTL` | no | `24h` | Lifetime of the deduplication key in Redis |
| `MAX_AMOUNT_MINOR` | no | `10000000` | Payment limit in minor units (kopecks for RUB): above it the payment is `failed` with `LIMIT_EXCEEDED`. `0` disables the limit |
| `MIN_AMOUNT_MINOR` | no | `0` | Minimum amount in minor units. Smaller amounts fail with `AMOUNT_BELOW_MINIMUM`. `0` disables the minimum |
| `ALLOWED_CURRENCIES` | no | empty | Comma-separated uppercase codes, for example `RUB,USD`. An empty list accepts any valid currency |

## Database

Postgres is the source of truth for payments and operation history. The schema is created by the migrations in [`internal/storage/migrations`](../../internal/storage/migrations); they are embedded in the binary and applied on startup (`MIGRATE_ON_START`). Several instances can start at the same time: golang-migrate takes an advisory lock.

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

- `transactions`: the payment as the terminal sent it. A row never changes. The primary key `transaction_id` protects against duplicates.
- `transaction_results`: the processing outcome. At most one result per transaction.
- `published_at` in `transaction_results`: the result was delivered to `pos.transaction-results.v1` and the broker acknowledged it. While `NULL`, a replay of the record publishes the result again.
- The `pending` status is not stored: no row in `transaction_results` means the payment is still being processed.
- A terminal's history is served by the `(terminal_id, transaction_id DESC)` index: UUIDv7 is ordered by creation time.

## Kafka consumer

The service reads `pos.transactions.v1` in the `payment-processor` consumer group with manual offset commits (`enable.auto.commit=false`). An offset is committed only for records the handler finished without an error, so no event is lost on restart. A transient handler error is retried with a growing pause; the record is neither skipped nor committed. A new group reads the topic from the beginning.

## Invalid messages (DLQ)

A message that a retry cannot fix goes to `pos.transactions.dlq.v1`; then its offset is committed and the partition keeps moving:

| `error` | When |
|---|---|
| `invalid_json` | the value is not parseable JSON |
| `unsupported_schema_version` | `schema_version` is not `1` (checked before the other fields) |
| `validation_failed` | fields do not match the [schema](https://github.com/pos-term/infra/blob/main/schemas/pos.transactions.v1.schema.json): format, range, an extra or a missing field |

The DLQ gets the original bytes unchanged. Key: `transaction_id` if it could be read, otherwise empty. Headers: `error`, `error_detail`, `original_topic`, `original_partition`, `original_offset`, `failed_at`, and `trace_id` when present. If the DLQ itself is unavailable, the offset is not committed and the message is retried: it is not lost.

[Manual replay of one corrected DLQ payment](../../docs/dlq-replay.md) (Russian)

## Transaction statuses

A valid transaction is stored in Postgres as `pending` (a row in `transactions` without a row in `transaction_results`) and then gets its outcome:

| Status | `reason` | When |
|---|---|---|
| `failed` | `UNSUPPORTED_CURRENCY` | the currency is absent from the configured `ALLOWED_CURRENCIES` list |
| `failed` | `AMOUNT_BELOW_MINIMUM` | the amount is below the enabled `MIN_AMOUNT_MINOR` bound |
| `failed` | `LIMIT_EXCEEDED` | the amount is above the enabled `MAX_AMOUNT_MINOR` bound |
| `success` | `NULL` | all enabled checks passed |

Rules run in table order and bounds are inclusive. When both bounds are enabled, the minimum must be at most the maximum. A declined payment is stored in history and published as an ordinary result. The outcome is written once: a second write does not change a stored result. If the service dies between storing the transaction and the result, the transaction stays `pending` and a replay of the same Kafka record completes it. The result is published to Kafka, see the next section.

## Deduplication

A terminal may retry a send, and a payment must not be processed twice. Two levels, both by `transaction_id`:

1. **Redis** (fast filter): `SET dedup:tx:<id> NX` with the TTL `DEDUP_TTL`. An existing key means the id was seen.
2. **Postgres** (source of truth): the primary key `transactions.transaction_id` and the single result in `transaction_results`.

Redis is a hint, not a guarantee, so nothing depends on it:

- A retry that Redis recognises is still checked against Postgres. For a transaction with a stored result the payment is not decided again and the stored result goes to the terminal. Without a result (the service died after the Redis write but before the Postgres write, or in between), the retry finishes the payment.
- Redis flushed or the key expired: the id looks new again, but Postgres already knows the transaction and its result, so the payment is not decided a second time.
- Redis unavailable: a warning in the log and Postgres alone does the job.

The service also starts when Redis is down.

## Publishing results

The outcome of every valid transaction (`success` or `failed`) is published to `pos.transaction-results.v1`, so the terminal can show it to the customer:

- key `terminal_id`, value per the [schema](https://github.com/pos-term/infra/blob/main/schemas/pos.transaction-results.v1.schema.json): `schema_version`, `transaction_id`, `terminal_id`, `status`, `reason` (`null` on success), `processed_at` (UTC, milliseconds);
- headers `event_type = transaction.processed` and the same `trace_id` as the input message;
- what is published is what Postgres stores, not a fresh recomputation, so a republish gives exactly the same message;
- `pending` is not published, the topic holds final statuses only; a message sent to the DLQ produces no result.

Publishing completes with the broker acknowledgement, details below.

### Delivery guarantee (at-least-once)

The input offset is committed only after the result is published and that is recorded in Postgres. The order is the same for every record:

1. the result is stored in `transaction_results` (the decision is made once);
2. the result is published, the broker acknowledged it (`acks=all`);
3. `published_at` is written to Postgres;
4. the input offset is committed.

What happens on a crash:

| Where it died | What the replay of the record does |
|---|---|
| before step 1 | processes the payment as new |
| between 1 and 2 | takes the stored result and publishes it, the payment is not decided again |
| between 2 and 3 | publishes the same stored result once more: the terminal may get it twice, but never loses it |
| between 3 and 4 | sees `published_at`, publishes nothing, the offset is committed |

A repeated message with an already delivered `transaction_id` therefore gives one row and one result. The terminal ignores a `transaction_id` it has already handled, so the rare second delivery of the "between 2 and 3" row is harmless. No transactional outbox is needed.

## Scaling out

Up to three instances run in the same `payment-processor` consumer group and share the work without duplicates. More than three is pointless: `pos.transactions.v1` has three partitions and a partition is read by one instance of the group, the extra ones stay idle.

- The message key is `terminal_id`: all payments of one terminal land in one partition, so they are processed in order and by one instance.
- Instances join and leave on the fly: Kafka redistributes the partitions, and a record that was not committed in time goes to another instance. Nothing is lost or processed twice: a payment is decided once (Postgres), a delivered result is not published again (`published_at`).
- Each instance needs its own `HTTP_ADDR`, the rest of the settings are shared.

Three instances locally (the `infra` stack is running):

```bash
export KAFKA_BROKERS=localhost:9094 POSTGRES_DSN='postgres://pos:pos@localhost:5432/pos?sslmode=disable' REDIS_ADDR=localhost:6379 API_TOKEN=dev-token
for i in 1 2 3; do HTTP_ADDR=:808$i go run ./cmd/payment-processor & done
```

The `payment-processor` service in `infra/docker-compose.yml` runs as a single instance: it has a fixed `container_name` and port, so `docker compose up --scale` does not work.

## REST API

Read-only, for the cashier app. Data comes from Postgres, so every instance answers the same. Contract **1.1.0**: [openapi.yaml](https://github.com/pos-term/infra/blob/main/api/openapi.yaml).

| Method and path | Returns |
|---|---|
| `GET /healthz` | liveness, no token needed |
| `GET /readyz` | readiness for Postgres and Kafka, no token needed |
| `GET /v1/transactions/{transaction_id}` | status of one transaction; `pending` until a result exists |
| `GET /v1/transactions` | history, newest first. Filters `terminal_id`, `status`, `transaction_id_prefix`, `min_amount_minor`, `max_amount_minor`, `currency`, `reason`, `from`, `to`; paging with `limit` (1–200, default 50) and `cursor` |
| `GET /v1/transactions/stream` | SSE: status changes, replay and `terminal_id`, `status` filters |
| `GET /v1/terminals` | terminals that have sent at least one transaction |


- **Token.** Every `/v1/*` path requires `Authorization: Bearer <API_TOKEN>`. A missing or wrong token gives `401` with `WWW-Authenticate: Bearer`, and parameters are not validated first.
- **Readiness.** `/readyz` checks Postgres and Kafka concurrently with a shared one-second timeout. If both checks pass, it returns `200 {"status":"ready"}`. If either check fails or times out, it returns `503 {"status":"not_ready"}`. Redis availability does not affect readiness.
- **Errors.** `application/problem+json` (RFC 9457) with a `code` field: `invalid_parameter` (400), `unauthorized` (401), `not_found` (404), `internal_error` (500). Details of an internal error go to the log only, never to the client.
- **1.1.0 filters.** Repeat `status` for multiple values: `status=failed&status=pending`. Values must be unique members of `pending`, `success`, `failed`; empty statuses are invalid. `transaction_id_prefix` is a literal, case-insensitive prefix (1–64 characters); `%`, `_` and `\` are not wildcards. `reason` matches exactly, ignoring case (1–64 characters). `terminal_id` is case-sensitive; `currency` must be exactly three uppercase ASCII letters. `min_amount_minor` and `max_amount_minor` are inclusive non-negative int64 bounds in minor units; a maximum below the minimum returns `400 invalid_parameter`. Empty new parameters and invalid values also return `400`. Different filters are combined with AND; statuses within `status` are combined with OR. Unknown query parameters are ignored.
- **Pagination.** Filters apply before the page limit; clients repeat the same filters when following a cursor. Ordered by `transaction_id` descending (UUIDv7, i.e. creation order). `next_cursor` is opaque: the client passes it back as `cursor` to get the next page, and it is `null` on the last page. Pages do not shift when new transactions arrive, because the cursor points at a concrete id.
- **Time.** UTC with milliseconds. `from` is inclusive, `to` is exclusive, both on `created_at` (terminal time).

## Event stream (SSE)

`GET /v1/transactions/stream` requires the same Bearer token. A `transaction.updated` event contains a transaction in the REST JSON format: first `pending`, then `success` or `failed`. Optional `terminal_id` matches exactly; `status` accepts one value (`pending`, `success`, `failed`) and cannot be repeated for SSE. A `: keep-alive` comment is sent every 15 seconds. Each frame has a 5-second write deadline. The server closes the stream if the write times out.

All instances share Redis Stream `pos:transaction-events:v1`, retaining approximately the last 10,000 events. Each subscriber reads its own position, so all subscribers receive events. Servers poll every 250 ms. Reconnect using the saved event `id` in `Last-Event-ID`, including when switching instances. IDs are opaque and include the journal generation and ordered Redis ID. Without `Last-Event-ID`, streaming starts at the current journal tail. On initial load, clients open the stream and buffer events before fetching history, then apply the buffered updates.

An expired or unknown cursor, or a lost journal, produces `resync` with a new position. The client reloads history using `GET /v1/transactions` and continues streaming. Resync is also sent after instance startup, replay of a stored transaction and notification recovery. When Redis becomes unavailable the connection receives `resync`; recovery sends another with the current position.

Notifications update the UI and may repeat; clients replace transaction state by `transaction_id`. Postgres remains the source of truth. Postgres writes and notifications do not share a transaction: failures may omit intermediate snapshots from the journal, recovered through `resync` and REST. A background task retries failed invalidations every second even without new payments. Redis failure does not stop payments or Kafka result delivery. Clients reconnecting without a saved ID also load history.

```bash
curl -N -H 'Authorization: Bearer dev-token' \
  'http://localhost:8080/v1/transactions/stream?terminal_id=term-001'
```

## Metrics

`GET /metrics` on the processor's HTTP port exposes Prometheus counters. Use the same Bearer token as for the REST API. The counters cover results and dead letters acknowledged by Kafka and repeated processing attempts. A republished result increments its counter again. [Metrics contract](https://github.com/pos-term/infra/blob/main/docs/monitoring/i18n/en/README.md).

## Tests

```bash
go test ./...   # tests that need Kafka, Postgres or Redis are skipped without the variables below
docker compose -f ../infra/docker-compose.yml up -d kafka kafka-init postgres redis
TEST_KAFKA_BROKERS=localhost:9094 TEST_POSTGRES_DSN='postgres://pos:pos@localhost:5432/pos?sslmode=disable' TEST_REDIS_ADDR=localhost:6379 go test -race ./...
```

The consumer tests create their own topic and group.

[GitHub Actions](../../.github/workflows/ci.yml) checks formatting, build and `go vet`, then runs the full test suite with `-race` against separate Kafka, Postgres and Redis containers. Checks run for pull requests into `main` and pushes to `main`. A skipped test fails the run.

## Publishing the Docker image

After CI passes on `main`, tag the verified commit and push the tag to GitHub. The [publish workflow](../../.github/workflows/publish-image.yml) runs for tags of the form `vX.Y.Z`.

```bash
git switch main
git pull --ff-only origin main
git tag -a v0.1.0 -m "payment-processor v0.1.0"
git push origin v0.1.0
docker buildx imagetools inspect ghcr.io/pos-term/payment-processor:v0.1.0
```

Run the last command after the workflow succeeds. The GHCR image supports `linux/amd64` and `linux/arm64`. Pulling a private package requires `docker login ghcr.io` with a GitHub classic token that has `read:packages` and access to the package.

[Infra](https://github.com/pos-term/infra) pulls the published image for regular deployments. The benchmark builds the processor from the current checkout through its own [Compose override](../../bench/compose.yml).

## Load testing

[Payment generator, repeatable setup, and results for one and three processors](../../bench/README.md).

## Contracts

- [REST API](https://github.com/pos-term/infra/blob/main/api/i18n/en/README.md): OpenAPI specification [openapi.yaml](https://github.com/pos-term/infra/blob/main/api/openapi.yaml)
- [Kafka](https://github.com/pos-term/infra/blob/main/docs/kafka/i18n/en/README.md): JSON Schema in [infra/schemas](https://github.com/pos-term/infra/blob/main/schemas)

> General project information and participants: https://github.com/pos-term/.github/blob/main/i18n/README_EN.md
