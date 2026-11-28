# kafka-misc

Утилитарная библиотека для работы с Apache Kafka в сервисах: единая сборка
конфигурации подключения и продюсеры для синхронного и асинхронного кода.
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

config = KafkaConfig.from_object(settings)      # Django settings, pydantic settings
config = KafkaConfig.from_mapping(os.environ)   # переменные окружения
```

Служебный словарь librdkafka собирается функциями `build_base_conf`,
`build_security_conf`, `build_producer_conf` — единственное место в сервисе,
где допустимы «сырые» ключи вроде `ssl.ca.location`.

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

init_default_producer(config)          # async-продюсер
init_default_sync_producer(config)     # sync-продюсер

await asend_message('events', payload) # False, если Kafka выключена
send_message('events', payload)        # False, если Kafka выключена

await shutdown_default_producer()      # при остановке приложения
shutdown_default_sync_producer()
```

## Конфигурация

### Подключение

| Поле | Env | По умолчанию |
|---|---|---|
| `bootstrap_servers` | `KAFKA_BOOTSTRAP_SERVERS` | `''` (интеграция выключена) |
| `security_protocol` | `KAFKA_SECURITY_PROTOCOL`, `SECURITY_PROTOCOL` | `PLAINTEXT` |
| `ssl_ca_location` | `KAFKA_SSL_CA_LOCATION`, `KAFKA_SSL_CA_FILENAME` | `None` |
| `ssl_certificate_location` | `KAFKA_SSL_CERTIFICATE_LOCATION`, `KAFKA_SSL_CERTIFICATE_FILENAME` | `None` |
| `ssl_key_location` | `KAFKA_SSL_KEY_LOCATION`, `KAFKA_SSL_KEY_FILENAME` | `None` |
| `ssl_key_password` | `KAFKA_SSL_KEY_PASSWORD` | `None` |
| `ssl_endpoint_identification_algorithm` | `KAFKA_SSL_ENDPOINT_IDENTIFICATION_ALGORITHM` | `None` |
| `ssl_enabled_protocols` | `KAFKA_SSL_ENABLED_PROTOCOLS` | `None` |
| `ssl_cipher_suites` | `KAFKA_SSL_CIPHER_SUITES` | `None` |
| `certificate_verification` | `KAFKA_CERTIFICATE_VERIFICATION` | `False` |
| `sasl_mechanism` | `KAFKA_SASL_MECHANISM`, `SASL_MECHANISM` | `PLAIN` |
| `sasl_username` | `KAFKA_SASL_USERNAME`, `SASL_PLAIN_USERNAME` | `None` |
| `sasl_password` | `KAFKA_SASL_PASSWORD`, `SASL_PLAIN_PASSWORD` | `None` |

### Продюсер

| Поле | Env | По умолчанию |
|---|---|---|
| `client_id` | `KAFKA_CLIENT_ID`, `SERVER_ID` | `''` |
| `request_timeout_ms` | `KAFKA_REQUEST_TIMEOUT_MS` | `40000` |
| `delivery_timeout_ms` | `KAFKA_DELIVERY_TIMEOUT_MS` | `120000` |
| `enable_idempotence` | `KAFKA_ENABLE_IDEMPOTENCE` | `True` |
| `retries` | `KAFKA_RETRIES` | `2147483647` |
| `acks` | `KAFKA_ACKS` | `all` |
| `max_in_flight_requests_per_connection` | `KAFKA_MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION` | `5` |
| `retry_backoff_ms` | `KAFKA_RETRY_BACKOFF_MS` | `100` |
| `compression_type` | `KAFKA_COMPRESSION_TYPE` | `snappy` |
| `batch_size` | `KAFKA_BATCH_SIZE` | `16384` |
| `linger_ms` | `KAFKA_LINGER_MS` | `5` |
| `buffer_memory_bytes` | `KAFKA_BUFFER_MEMORY_BYTES` | `33554432` |

### Жизненный цикл

| Поле | Env | По умолчанию |
|---|---|---|
| `shutdown_timeout` | `KAFKA_SHUTDOWN_TIMEOUT` | `30.0` |
| `max_workers` | `KAFKA_MAX_WORKERS`, `KAFKA_PRODUCER_MAX_WORKERS` | `4` |
| `aio_batch_size` | `KAFKA_AIO_BATCH_SIZE`, `KAFKA_PRODUCER_BATCH_SIZE` | `1000` |
| `aio_buffer_timeout` | `KAFKA_AIO_BUFFER_TIMEOUT`, `KAFKA_PRODUCER_BUFFER_TIMEOUT` | `1.0` |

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
- `close()` у обоих продюсеров дожидается доставки накопленных сообщений
  (`flush(timeout=shutdown_timeout)`) и идемпотентен.
- Продюсер не перехватывает сигналы и не регистрирует `atexit`: остановку
  вызывает приложение (lifespan, сигналы воркера) через `close()` или
  `shutdown_default_*()`.

## Health

```python
producer.health()
```

Синхронный продюсер возвращает: `healthy`, `enabled`, `started`, `sent`,
`delivered`, `failed`, `last_error`; асинхронный дополнительно — `pending`
(размер буфера AIOProducer). Значения подходят для health-эндпоинта сервиса.

## Ограничения версии

- `AsyncProducer` не поддерживает `headers`: `AIOProducer` в batch-режиме
  принимает только `key`/`value`. Для заголовков используйте `SyncProducer`.
- Консьюмер, admin-операции и тестовые фейки в версии отсутствуют.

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

## Roadmap

- **0.2** — консьюмер: подписка на топики, ручной коммит, ретраи обработки,
  dead-letter topic, graceful shutdown;
- **0.3** — admin-операции (создание отсутствующих топиков), тестовые фейки;
- публикация на PyPI и подключение сервисов — отдельными задачами.
