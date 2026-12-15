# Ручной повтор платежа из DLQ

Процедура восстанавливает одну операцию из `pos.transactions.dlq.v1` на локальном стенде POS Term. Выполняйте блоки в одной сессии Bash из каталога `infra` с запущенными Kafka и процессором. Понадобятся Docker Compose, `curl` и `jq`. Укажите в `API_TOKEN` токен этого стенда. Для локального Compose API по умолчанию доступен на `http://localhost:8080`.

## Найти исходное сообщение

В Kafka UI на `http://localhost:8088` откройте сообщения топика `pos.transactions.dlq.v1`. Возьмите партицию и оффсет **самой записи в DLQ**. Заголовки `original_partition` и `original_offset` относятся ко входному топику и нужны для разбора причины.

```bash
# Подставьте координаты выбранной записи.
dlq_partition=0
dlq_offset=0
replay_dir=$(mktemp -d)

dlq_read() {
  docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
    --bootstrap-server kafka:9092 --topic pos.transactions.dlq.v1 \
    --partition "$dlq_partition" --offset "$dlq_offset" \
    --max-messages 1 --timeout-ms 10000 \
    --consumer-property enable.auto.commit=false "$@" </dev/null
}

dlq_read --property print.partition=true --property print.offset=true \
  --property print.key=true --property print.headers=true --property print.value=false
```

Сверьте напечатанные `Partition` и `Offset` с выбранной записью. Если запись уже истекла по retention или её прочитать не удалось, найдите исходный платёж на терминале. При совпадении координат сохраните тело отдельно от метаданных.

```bash
dlq_read > "$replay_dir/original.bin"
```

## Восстановить входное событие

Сверьте значения с подтверждённой записью терминала и подготовьте один объект JSON в `$replay_dir/corrected.json` по [схеме входного сообщения](https://github.com/pos-term/infra/blob/main/schemas/pos.transactions.v1.schema.json). Для разбираемого JSON можно начать с копии `jq . "$replay_dir/original.bin" > "$replay_dir/corrected.json"`.

| Заголовок `error` | Что проверить |
|---|---|
| `invalid_json` | Возьмите сохранённые данные платежа на терминале и восстановите JSON. |
| `unsupported_schema_version` | Сопоставьте поля исходной версии с версией 1 и проверьте, что при преобразовании сохраняется смысл полей. |
| `validation_failed` | Найдите поле из `error_detail` и восстановите его подтверждённое значение. |

Сохраните исходные `transaction_id`, `terminal_id`, `seq` и `created_at`. Испорченные поля восстановите по записи терминала. Сумма и валюта должны соответствовать подтверждённому платежу. Отправляйте событие только для однозначно восстановленной операции.

## Отправить исправленное сообщение

Блок ниже проверяет, что по этому UUID API отвечает `404`. При `200` откройте сохранённую операцию и разберите её текущий статус. Успешный replay добавляет новую запись во входной топик с ключом `terminal_id`. В примере для корреляции используется `trace_id`, равный UUID платежа.

```bash
(
  set -euo pipefail
  : "${API_TOKEN:?Set the API token for this stack}"
  api_base=${API_BASE:-http://localhost:8080}
  payload=$(jq -ces '
    if length == 1 and (.[0] | type == "object") then .[0]
    else error("Expected one payment object") end
  ' "$replay_dir/corrected.json")
  transaction_id=$(jq -er '.transaction_id |
    select(test("^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$"))' <<< "$payload")
  terminal_id=$(jq -er '.terminal_id | select(test("^[A-Za-z0-9_-]{1,64}$"))' <<< "$payload")

  http_status=$(curl -sS --max-time 10 -o "$replay_dir/before.json" -w '%{http_code}' \
    -H "Authorization: Bearer $API_TOKEN" "$api_base/v1/transactions/$transaction_id")
  if [[ "$http_status" != 404 ]]; then
    printf 'Replay stopped. HTTP %s, response in %s\n' "$http_status" "$replay_dir/before.json" >&2
    exit 1
  fi

  printf 'event_type:transaction.submitted,trace_id:%s\t%s\t%s\n' \
    "$transaction_id" "$terminal_id" "$payload" |
    docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
      --bootstrap-server kafka:9092 --topic pos.transactions.v1 \
      --sync --producer-property acks=all --property parse.headers=true --property parse.key=true
)
```

## Проверить итог

```bash
transaction_id=$(jq -er '.transaction_id' "$replay_dir/corrected.json")
curl -fsS --max-time 10 -H "Authorization: Bearer $API_TOKEN" \
  "${API_BASE:-http://localhost:8080}/v1/transactions/$transaction_id" |
  jq '{transaction_id, terminal_id, amount_minor, currency, status, reason}'
```

Если API пока возвращает `404` или `pending`, повторите запрос статуса через несколько секунд. При тайм-ауте публикации сначала проверьте API и Kafka, поскольку подтверждение могло потеряться после записи в брокер. Если результата по-прежнему нет, проверьте DLQ на наличие новой записи с тем же UUID и разберите её `error_detail`. Для завершения найдите в Kafka UI в `pos.transaction-results.v1` запись с тем же `transaction_id`, ключом `terminal_id` и статусом `success` или `failed`. `failed` с бизнес-причиной тоже означает, что повтор дошёл до обработки. Исходная запись DLQ остаётся доступной до истечения срока хранения.
