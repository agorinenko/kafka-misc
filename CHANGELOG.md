# Changelog

## [0.1.0] — 2026-11-28

### Added

- `KafkaConfig`: конфигурация подключения и продюсера без зависимости от
  веб-фреймворков; `from_object`/`from_mapping` с алиасами env-имен,
  приведением типов и `validate()` (протокол, SSL-файлы, SASL, идемпотентность).
- Сборка конфигурации librdkafka: `build_base_conf`, `build_security_conf`,
  `build_producer_conf`; `buffer_memory_bytes` передается как
  `queue.buffering.max.kbytes` (в килобайтах); несуществующий ключ
  `max.in.flight` не используется.
- `SyncProducer`: ленивый старт, `send` с `key`/`headers`, `send_and_wait` с
  монотонным дедлайном poll-цикла, `flush`, идемпотентный `close`, `health()`.
- `AsyncProducer` на `confluent_kafka.aio.AIOProducer`: `send`,
  `send_and_wait` через delivery-future собственного сообщения (без глобального
  `flush()`), `flush`, `close`, `health()` со счетчиком `pending`.
- Продюсеры по умолчанию: `init_default_producer`, `init_default_sync_producer`,
  `shutdown_default_producer`, `shutdown_default_sync_producer`,
  `asend_message`, `asend_message_with_ask`, `send_message`,
  `send_message_with_ask`.
- Ошибки `KafkaMiscError`, `KafkaConfigError`, `KafkaDeliveryError`,
  `KafkaShutdownError`.
- Публичный API `kafka_misc` (`__all__`), документация (README).
- Каркас проекта: `setup.py`, `pytest.ini`, `.pylintrc`, `LICENSE` (Apache-2.0),
  `.gitignore`.

## [0.0.0] — 2026-11-27

### Added

- Инициализация проекта.
