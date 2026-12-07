# kafka-misc

Утилитарная библиотека для работы с Apache Kafka в сервисах: единая сборка
конфигурации подключения, продюсеры и консьюмеры для синхронного и
асинхронного кода, admin-операции (создание топиков) и тестовые фейки.
Построена на `confluent-kafka` (librdkafka), не зависит от веб-фреймворков.

## Требования

- Python >= 3.13
- confluent-kafka >= 2.13.2,<3 (wheels только `manylinux_2_28`; для образов со
  старым glibc проверьте установку на стенде)

## Установка

```bash
pip install kafka-misc
```

Из локального клона для разработки:

```bash
python -m pip install -e '.[test]'
```

## Быстрый старт

### Конфигурация

Настройки создаются напрямую, из объекта настроек приложения или из
переменных окружения:

```python
from kafka_misc import KafkaConfig

config = KafkaConfig(
    bootstrap_servers='kafka:9092',
    security_protocol='SASL_SSL',
    sasl_username='user',
    sasl_password='secret',
)

config = KafkaConfig.from_object(settings)  # Django settings, pydantic settings
config = KafkaConfig.from_mapping(os.environ)  # переменные окружения
```

Служебный словарь librdkafka собирается функциями `build_base_conf`,
`build_security_conf`, `build_producer_conf`, `build_consumer_conf`,
`build_admin_conf` — единственное место в сервисе, где допустимы «сырые»
ключи вроде `ssl.ca.location`.

### Асинхронный продюсер

Для FastAPI/asyncio-кода:

```python
from kafka_misc import AsyncProducer

producer = AsyncProducer(config)

await producer.send('events', {'event': 'created'}, key='item-1')  # без ожидания
message = await producer.send_and_wait('events', {'event': 'created'})  # с подтверждением

await producer.close()  # при остановке приложения
```

### Синхронный продюсер

Для Django/Celery/синхронного кода; поддерживает `headers`:

```python
from kafka_misc import SyncProducer

producer = SyncProducer(config)

producer.send('events', payload, key=item_id, headers={'request_id': request_id})
producer.send_and_wait('events', payload, key=item_id)  # с подтверждением доставки

producer.close()
```

### Продюсер по умолчанию

Один экземпляр на процесс с модульными хелперами — удобен для интеграции в
lifespan приложения или сигналы Celery:

```python
from kafka_misc import (
    init_default_producer, init_default_sync_producer,
    asend_message, send_message,
    shutdown_default_producer, shutdown_default_sync_producer,
)

init_default_producer(config)  # async-продюсер
init_default_sync_producer(config)  # sync-продюсер

await asend_message('events', payload)  # False, если Kafka выключена
send_message('events', payload)  # False, если Kafka выключена

await shutdown_default_producer()  # при остановке приложения
shutdown_default_sync_producer()
```

### Синхронный консьюмер

Для блокирующего кода (отдельный процесс/воркер). В `config` должны быть
заданы `group_id` и, при необходимости, `dead_letter_topic`:

```python
from kafka_misc import SyncConsumer

consumer = SyncConsumer(config)
consumer.subscribe(['events'])


def handler(message):
    process(message.value())


try:
    consumer.run(handler)  # блокирует поток до stop() или фатальной ошибки
finally:
    consumer.close()
```

Остановка: `stop()` из обработчика SIGINT/SIGTERM — цикл завершится после
текущей итерации (не дольше `poll_timeout`), затем `close()`.

### Асинхронный консьюмер

Для FastAPI/asyncio-кода; `handler` — sync или async:

```python
from kafka_misc import AsyncConsumer

consumer = AsyncConsumer(config)
await consumer.subscribe(['events'])


async def handler(message):
    await process(message.value())


try:
    await consumer.run(handler)
finally:
    await consumer.close()
```

`stop()` вызывается из event loop; из другого потока — через
`loop.call_soon_threadsafe(consumer.stop)`.

### Батч-режим консюмера

`consumer_batch_size` (по умолчанию `1`) задает, сколько сообщений `run()`
читает за одну итерацию `consume()`. Обработка остается поштучной: для каждого
сообщения вызывается `handler`, работают его ретраи и DLQ. Отличается только
коммит: в батч-режиме позиция подтверждается **один раз после обработки всей
пачки** (все сообщения обработаны или отправлены в DLQ), а не после каждого
сообщения:

```python
from kafka_misc import KafkaConfig, SyncConsumer

# consumer_batch_size берется из KAFKA_CONSUMER_BATCH_SIZE
# (исторический алиас KAFKA_CONSUMER_NUM_MESSAGES)
config = KafkaConfig.from_object(settings)
consumer = SyncConsumer(config)
consumer.subscribe(['events'])

try:
    consumer.run(handler)
finally:
    consumer.close()
```

Остановка `stop()` или исключение в середине пачки оставляет пачку
неподтвержденной, а экземпляр — непригодным к переиспользованию: позиция
librdkafka уже сдвинута за необработанные сообщения, поэтому повторные
`run()`/`commit()` на таком экземпляре завершаются `KafkaShutdownError`.
Сообщения доставляются заново новому экземпляру после `close()` (at-least-once
— дубликаты вместо потерь). Батч уменьшает число `commit`-запросов, но время
обработки всей пачки (включая ретраи) должно укладываться в
`max_poll_interval_ms`.

### Admin-операции

Создание топиков и чтение метаданных кластера. Клиент синхронный; из
async-кода вызывайте методы через `asyncio.to_thread`:

```python
from kafka_misc import KafkaAdmin

admin = KafkaAdmin(config)

# создать только отсутствующие топики (существующие не затрагиваются)
created = admin.ensure_topics_exist(['events', 'events-dlq'])

admin.create_topic('audit', num_partitions=3)  # True, если создан
names = admin.list_topics()  # отсортированные имена топиков

admin.close()
```

`ensure_topics_exist` сверяется с метаданными и создает только недостающие
топики с настройками `topic_num_partitions`/`topic_replication_factor` из
конфига (`-1` — значения брокера по умолчанию). Уже существующий топик (`TOPIC_ALREADY_EXISTS`, в том числе при гонке
процессов) не считается
ошибкой. Ожидание результата ограничено `admin_operation_timeout`; прочие
сбои — `KafkaAdminError`.

## Конфигурация

### Подключение

| Поле                                    | Env                                                                | По умолчанию                |
|-----------------------------------------|--------------------------------------------------------------------|-----------------------------|
| `bootstrap_servers`                     | `KAFKA_BOOTSTRAP_SERVERS`                                          | `''` (интеграция выключена) |
| `security_protocol`                     | `KAFKA_SECURITY_PROTOCOL`, `SECURITY_PROTOCOL`                     | `PLAINTEXT`                 |
| `ssl_ca_location`                       | `KAFKA_SSL_CA_LOCATION`, `KAFKA_SSL_CA_FILENAME`                   | `None`                      |
| `ssl_certificate_location`              | `KAFKA_SSL_CERTIFICATE_LOCATION`, `KAFKA_SSL_CERTIFICATE_FILENAME` | `None`                      |
| `ssl_key_location`                      | `KAFKA_SSL_KEY_LOCATION`, `KAFKA_SSL_KEY_FILENAME`                 | `None`                      |
| `ssl_key_password`                      | `KAFKA_SSL_KEY_PASSWORD`                                           | `None`                      |
| `ssl_endpoint_identification_algorithm` | `KAFKA_SSL_ENDPOINT_IDENTIFICATION_ALGORITHM`                      | `None`                      |
| `ssl_enabled_protocols`                 | `KAFKA_SSL_ENABLED_PROTOCOLS`                                      | `None`                      |
| `ssl_cipher_suites`                     | `KAFKA_SSL_CIPHER_SUITES`                                          | `None`                      |
| `certificate_verification`              | `KAFKA_CERTIFICATE_VERIFICATION`                                   | `False`                     |
| `sasl_mechanism`                        | `KAFKA_SASL_MECHANISM`, `SASL_MECHANISM`                           | `PLAIN`                     |
| `sasl_username`                         | `KAFKA_SASL_USERNAME`, `SASL_PLAIN_USERNAME`                       | `None`                      |
| `sasl_password`                         | `KAFKA_SASL_PASSWORD`, `SASL_PLAIN_PASSWORD`                       | `None`                      |

### Продюсер

| Поле                                    | Env                                           | По умолчанию |
|-----------------------------------------|-----------------------------------------------|--------------|
| `client_id`                             | `KAFKA_CLIENT_ID`, `SERVER_ID`                | `''`         |
| `request_timeout_ms`                    | `KAFKA_REQUEST_TIMEOUT_MS`                    | `40000`      |
| `delivery_timeout_ms`                   | `KAFKA_DELIVERY_TIMEOUT_MS`                   | `120000`     |
| `enable_idempotence`                    | `KAFKA_ENABLE_IDEMPOTENCE`                    | `True`       |
| `retries`                               | `KAFKA_RETRIES`                               | `2147483647` |
| `acks`                                  | `KAFKA_ACKS`                                  | `all`        |
| `max_in_flight_requests_per_connection` | `KAFKA_MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION` | `5`          |
| `retry_backoff_ms`                      | `KAFKA_RETRY_BACKOFF_MS`                      | `100`        |
| `compression_type`                      | `KAFKA_COMPRESSION_TYPE`                      | `snappy`     |
| `batch_size`                            | `KAFKA_BATCH_SIZE`                            | `16384`      |
| `linger_ms`                             | `KAFKA_LINGER_MS`                             | `5`          |
| `buffer_memory_bytes`                   | `KAFKA_BUFFER_MEMORY_BYTES`                   | `33554432`   |

### Консьюмер

| Поле                    | Env                                  | По умолчанию                     |
|-------------------------|--------------------------------------|----------------------------------|
| `group_id`              | `KAFKA_GROUP_ID`, `SERVERS_GROUP_ID` | `''` (обязателен для консьюмера) |
| `auto_offset_reset`     | `KAFKA_AUTO_OFFSET_RESET`            | `earliest`                       |
| `poll_timeout`          | `KAFKA_POLL_TIMEOUT`                 | `1.0` (секунды, не миллисекунды) |
| `consumer_batch_size`   | `KAFKA_CONSUMER_BATCH_SIZE`, `KAFKA_CONSUMER_NUM_MESSAGES` | `1` (пачка — одно сообщение) |
| `max_retries`           | `KAFKA_MAX_RETRIES`                  | `3`                              |
| `retry_delay`           | `KAFKA_RETRY_DELAY`                  | `1.0` (секунды)                  |
| `dead_letter_topic`     | `KAFKA_DEAD_LETTER_TOPIC`            | `None` (DLQ выключен)            |
| `heartbeat_interval_ms` | `KAFKA_HEARTBEAT_INTERVAL_MS`        | `3000`                           |
| `session_timeout_ms`    | `KAFKA_SESSION_TIMEOUT_MS`           | `45000`                          |
| `max_poll_interval_ms`  | `KAFKA_MAX_POLL_INTERVAL_MS`         | `300000`                         |

Чтение и обработка идут последовательно в `run()`: за итерацию читается пачка
до `consumer_batch_size` сообщений, они обрабатываются поштучно. librdkafka
следит за интервалом между вызовами `consume()`, поэтому суммарное время
обработки одной пачки (включая ретраи и паузы `retry_delay`) должно быть
меньше `max_poll_interval_ms`, иначе консьюмер покинет группу.

### Админ-клиент

| Поле                       | Env                              | По умолчанию             |
|----------------------------|----------------------------------|--------------------------|
| `topic_num_partitions`     | `KAFKA_TOPIC_NUM_PARTITIONS`     | `-1` (настройка брокера) |
| `topic_replication_factor` | `KAFKA_TOPIC_REPLICATION_FACTOR` | `-1` (настройка брокера) |
| `admin_operation_timeout`  | `KAFKA_ADMIN_OPERATION_TIMEOUT`  | `30.0` (секунды)         |

`-1` у параметров топика означает «использовать настройки брокера по
умолчанию»; допустимы также положительные числа. `admin_operation_timeout`
ограничивает ожидание результата каждой admin-операции.

### Жизненный цикл

| Поле                 | Env                                                         | По умолчанию |
|----------------------|-------------------------------------------------------------|--------------|
| `shutdown_timeout`   | `KAFKA_SHUTDOWN_TIMEOUT`                                    | `30.0`       |
| `max_workers`        | `KAFKA_MAX_WORKERS`, `KAFKA_PRODUCER_MAX_WORKERS`           | `4`          |
| `aio_batch_size`     | `KAFKA_AIO_BATCH_SIZE`, `KAFKA_PRODUCER_BATCH_SIZE`         | `1000`       |
| `aio_buffer_timeout` | `KAFKA_AIO_BUFFER_TIMEOUT`, `KAFKA_PRODUCER_BUFFER_TIMEOUT` | `1.0`        |

Порядок поиска имени настройки: явно переданные `aliases` → каноническое
`KAFKA_<поле>` (и строчный вариант для pydantic) → алиасы совместимости →
«голое» имя поля. Лишние и неизвестные переменные окружения игнорируются.

### Валидация

`config.validate()` вызывается при старте продюсера и проверяет:

- задан `bootstrap_servers` и допустимый `security_protocol`
  (`PLAINTEXT`, `SSL`, `SASL_PLAINTEXT`, `SASL_SSL`);
- для SSL существуют файлы CA, клиентского сертификата и ключа;
- для SASL задан `sasl_mechanism`;
- `enable_idempotence=True` совместим с `acks='all'` и
  `max_in_flight_requests_per_connection<=5`.

`config.validate_consumer()` вызывается при старте консьюмера: те же
проверки подключения плюс обязательный `group_id` и `consumer_batch_size` —
целое от 1 до 1 000 000; продюсерские ограничения идемпотентности к консьюмеру
не применяются.

`config.validate_admin()` вызывается при старте админ-клиента: проверки
подключения плюс `topic_num_partitions`/`topic_replication_factor` равны `-1`
или положительному числу.

Ошибка — `KafkaConfigError`.

## Семантика доставки

- `send()` без ожидания: сообщение принято librdkafka, но еще не доставлено;
  результат приходит в счетчики `health()` по delivery-колбэку.
- `AsyncProducer.send_and_wait()` ждет delivery-future своего сообщения и не
  вызывает глобальный `flush()`, поэтому не блокируется чужими сообщениями.
  `AIOProducer` буферизует отправку: батч уходит по `aio_batch_size` или
  `aio_buffer_timeout`, то есть подтверждение может прийти с задержкой до
  `aio_buffer_timeout` секунд.
- `SyncProducer.send_and_wait()` ждет подтверждения в цикле `poll()` с
  монотонным дедлайном (по умолчанию `delivery_timeout_ms`); таймаут или
  ошибка доставки — `KafkaDeliveryError`.
- `close()` у обоих продюсеров дожидается доставки накопленных сообщений (`flush(timeout=shutdown_timeout)`) и
  идемпотентен.
- Продюсер не перехватывает сигналы и не регистрирует `atexit`: остановку
  вызывает приложение (lifespan, сигналы воркера) через `close()` или
  `shutdown_default_*()`.

## Семантика обработки (консьюмеры)

- At-least-once: `run(handler)` коммитит позицию вручную — в батч-режиме один
  раз после успешной обработки всей пачки (по умолчанию пачка — одно
  сообщение). Дубли возможны при падении до коммита, потерь — нет (в отличие
  от коммита до обработки) при условии, что после аварийного выхода
  используется новый экземпляр консьюмера.
- Ошибку `handler` консьюмер повторяет до `max_retries` раз с паузой
  `retry_delay`; остановка `stop()` во время паузы завершает цикл без коммита.
- `stop()` или исключение в середине пачки оставляет пачку неподтвержденной:
  недочитанные сообщения будут доставлены повторно новому экземпляру после
  `close()`. Переиспользование вышедшего из середины пачки экземпляра запрещено:
  `run()`/`commit()` на нем завершаются `KafkaShutdownError` (позиция уже
  сдвинута за необработанные сообщения, коммит подтвердил бы их молча).
- Ошибки коммита (`KafkaException` или `err` у отдельных `TopicPartition`
  результата) превращаются в `KafkaConsumeError`; счетчик `committed` при этом
  не растет.
- После исчерпания ретраев: с настроенным `dead_letter_topic` сообщение
  отправляется в DLQ **без перекодирования** (исходные `value`/`key`) с
  заголовками `orig_topic`/`orig_partition`/`orig_offset`/`error`; offset
  коммитится только после подтверждения доставки в DLQ. Без DLQ или при
  ошибке отправки — `KafkaProcessError`, offset не коммитится.
- Для DLQ консьюмеры используют `SyncProducer`: `AIOProducer` не поддерживает
  заголовки DLQ, поэтому у `AsyncConsumer` отправка идёт в рабочем потоке (`asyncio.to_thread`).
- Ошибки librdkafka из `error_cb` логируются; фатальные для подключения (`_AUTHENTICATION`, `_ALL_BROKERS_DOWN`)
  прерывают `run()` исключением
  `KafkaConsumeError` — приложение решает, перезапускаться ли. События
  `_PARTITION_EOF` и транзиентная ошибка `UNKNOWN_TOPIC_OR_PART` (топик ещё
  не создан, метаданные обновляются в фоне) пропускаются.
- Консьюмеры не перехватывают сигналы: остановка — `stop()` (из
  signal handler/lifespan) и `close()`.

## Health

```python
producer.health()
```

Синхронный продюсер возвращает: `healthy`, `enabled`, `started`, `sent`,
`delivered`, `failed`, `last_error`; асинхронный дополнительно — `pending`
(размер буфера AIOProducer). Консьюмеры возвращают: `healthy`, `enabled`,
`started`, `consumed`, `processed`, `failed` (неуспешные вызовы handler),
`retried`, `dead_lettered`, `committed` (число подтвержденных позиций: в
батч-режиме один коммит на пачку, поэтому `committed <= processed`),
`last_error`. Админ-клиент возвращает:
`healthy`, `enabled`, `started`, `created`, `failed`, `last_error`. Значения
подходят для health-эндпоинта сервиса.

## Ограничения версии

- `AsyncProducer` не поддерживает `headers`: `AIOProducer` в batch-режиме
  принимает только `key`/`value`. Для заголовков используйте `SyncProducer`
  (по той же причине DLQ у консьюмеров пишет синхронный продюсер).
- `KafkaAdmin` синхронный: асинхронной версии AdminClient у confluent-kafka
  нет. Из async-кода вызывайте методы через `asyncio.to_thread`.

## Тестовые фейки

Модуль `kafka_misc.testing` поставляет фейки клиентов Kafka, чтобы тесты
сервиса работали без брокера. Импортируется явно (в production-код не входит):

```python
from kafka_misc.testing import (
    FakeConsumer, FakeAIOConsumer, FakeAIOProducer, FakeSyncProducer,
    FakeAdminClient, FakeMessage, FakeError, RecordingLogger,
)
```

Фейки записывают вызовы (`subscribe_calls`, `poll_timeouts`, `consume_timeouts`,
`consume_sizes`, `commits`, `produce_calls`, `create_topics_calls` и т.д.) и
управляются через class-атрибуты (`instances`, `next_queue`, `next_error`,
`next_topics`, `next_commit_error`, `next_commit_results`). Консьюмер-фейки
отдают из `consume()` до `num_messages` сообщений. Внимание: с 0.4 `run()`
вызывает `consume()`, поэтому в `poll_timeouts` записей не появляется —
проверяйте `consume_timeouts`/`consume_sizes`. Состояние сбрасывается
фикстурой перед каждым тестом:

```python
@pytest.fixture(autouse=True)
def fake_kafka(mocker):
    FakeConsumer.instances = []
    FakeConsumer.next_queue = []
    mocker.patch('kafka_misc.consumer.Consumer', FakeConsumer)
```

`FakeAdminClient` эмулирует брокер: на уже существующий топик `create_topics`
возвращает future с `TOPIC_ALREADY_EXISTS`; `next_list_error` задает ошибку
метаданных. `FakeMessage`/`FakeError` имитируют сообщение и ошибку librdkafka.

## Тесты

```bash
python -m pytest -q       # unit-тесты

# интеграционные: включаются флагом и требуют брокера
KAFKA_MISC_INTEGRATION=1 \
KAFKA_MISC_TEST_BOOTSTRAP_SERVERS=localhost:9092 \
python -m pytest -q -m integration
```

Без `KAFKA_MISC_INTEGRATION=1` интеграционные тесты пропускаются.

## Релиз

```bash
python -m pip install --upgrade build twine
python -m build
python -m twine check dist/*
python -m twine upload dist/*
```
