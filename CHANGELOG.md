# Changelog

## [0.4.0] — 2026-12-07

### Added

- Батч-режим консьюмеров: `KafkaConfig.consumer_batch_size` (по умолчанию `1` —
  прежнее поведение) с историческим алиасом env `KAFKA_CONSUMER_NUM_MESSAGES`
  и каноническим `KAFKA_CONSUMER_BATCH_SIZE`. `SyncConsumer.run()`/
  `AsyncConsumer.run()` читают пачку до `consumer_batch_size` сообщений за
  итерацию `consume()`; сообщения обрабатываются поштучно (ретраи и DLQ на
  сообщение), позиция коммитится один раз после обработки всей пачки.
  Остановка или исключение в середине пачки оставляет ее неподтвержденной.
- Контракт непригодности экземпляра: после выхода из середины пачки
  (позиция librdkafka уже сдвинута за необработанные сообщения) повторные
  `run()`/`commit()` на том же экземпляре завершаются `KafkaShutdownError` —
  требуется `close()` и новый консьюмер, иначе коммит следующей пачки молча
  подтвердил бы пропущенный хвост.
- `validate_consumer()` отклоняет `consumer_batch_size` вне целого диапазона
  `1…1_000_000` (`KafkaConfigError`).
- Обработка ошибок коммита: `KafkaException` из `commit()` и `err` у отдельных
  `TopicPartition` в результате — `KafkaConsumeError` с `code`; счетчик
  `committed` при ошибке не растет.
- Фейки: `FakeConsumer.consume()`/`FakeAIOConsumer.consume()` отдают до
  `num_messages` сообщений, журнал `consume_sizes`; управление коммитом через
  `next_commit_error` (исключение) и `next_commit_results` (список с `.err`).
- Интеграционные тесты батч-режима: коммит позиции без повторной доставки
  (в том числе топик на 2 партиции — один коммит закрывает обе), падение и
  `stop()` посреди пачки → новый экземпляр читает все неподтвержденные.

### Changed

- Консьюмеры вызывают `consume(num_messages=..., timeout=poll_timeout)`
  вместо `poll()`/одиночного `consume`; коммит выполняется по позиции
  (`commit(message=None)`), а не по конкретному сообщению — это покрывает
  все партиции пачки. Счетчик `health()['committed']` теперь считает
  подтвержденные позиции (в батч-режиме — пачки), а не сообщения.
- `_process`/`_handle_failure` не выполняют коммит: единственный коммит —
  в конце разрешенной пачки (инвариант «позицию подтверждает только
  `_run_batch`»).
- Поле `consumer_batch_size` добавлено в конец консьюмерской секции
  `KafkaConfig`: позиционные аргументы конструктора после `max_poll_interval_ms`
  сдвигаются (именованные поля — без изменений).
- `FakeConsumer.poll_timeouts` больше не заполняется при работе `run()`
  (консьюмер вызывает `consume`): используйте `consume_timeouts`/
  `consume_sizes`.

### Fixed

- `AsyncConsumer`: `stop()` во время паузы ретрая при `retry_delay=0` теперь
  останавливает обработку без коммита, как у `SyncConsumer`
  (`asyncio.wait_for(event, 0)` поднимал `TimeoutError` при уже
  установленном событии).

## [0.3.1] — 2026-12-02

### Added

- `KafkaMiscError.code` — символический код ошибки librdkafka (например,
  `UNKNOWN_TOPIC_OR_PART`); `KafkaDeliveryError` из `send()` и `send_and_wait()`
  обоих продюсеров сохраняет исходный код ошибки. Хелпер
  `extract_error_code(error)` достаёт код из `KafkaError.name()`, `code()` или
  `KafkaException.args[0]` и возвращает `None`, если кода нет.
- `FakeSyncProducer.send()` — фейк покрывает отправку без ожидания подтверждения.

### Changed

- `SyncProducer.send()` оборачивает ошибки librdkafka (`KafkaException`,
  `BufferError`) в `KafkaDeliveryError` вместо проброса сырых исключений.

## [0.3.0] — 2026-11-29

### Added

- `KafkaAdmin` (`admin.py`) поверх `confluent_kafka.admin.AdminClient`:
  ленивый старт, `list_topics()` (отсортированные имена топиков),
  `create_topic()` (True/False — уже существовал), `create_topics()` (имена
  фактически созданных), `ensure_topics_exist()` (создает только отсутствующие
  по метаданным кластера), идемпотентный `close()`, `health()` со счетчиками
  created/failed/last_error. Ожидание результата ограничено
  `admin_operation_timeout`; `TOPIC_ALREADY_EXISTS` (в том числе гонка
  процессов) не считается ошибкой, прочие сбои и таймаут — `KafkaAdminError`.
  Дубликаты имен в одном вызове убираются с сохранением порядка, пустое имя —
  `ValueError` до обращения к брокеру. Клиент синхронный: из async-кода
  вызывается через `asyncio.to_thread`.
- Конфигурация админ-клиента в `KafkaConfig`: `topic_num_partitions` и
  `topic_replication_factor` (`-1` — настройки брокера по умолчанию),
  `admin_operation_timeout` (секунды); `build_admin_conf` (подключение,
  security, `request.timeout.ms`); `validate_admin()` — общие проверки
  подключения плюс «-1 или положительное» для параметров топика.
- Ошибка `KafkaAdminError`.
- `kafka_misc.testing` — поставляемые тестовые фейки для сервисов (без брокера):
  `FakeError`, `FakeMessage`, `FakeConsumer`, `FakeAIOConsumer`,
  `FakeAIOProducer`, `FakeSyncProducer`, `FakeAdminClient` (эмулирует
  `TOPIC_ALREADY_EXISTS` на существующие топики), `FakeRequestFuture`,
  `FakeMetadata`/`FakeTopicMetadata`/`FakePartitionMetadata`, `RecordingLogger`.
  Фейки вынесены из `tests/` в пакет и доступны через
  `from kafka_misc.testing import ...`.
- Интеграционные тесты admin-операций (`test_admin_integration.py`): создание
  отсутствующих топиков, идемпотентность, явное число партиций против
  авто-создания брокером.
- Публичный API и документация обновлены под 0.3 (README: admin-секция,
  тестовые фейки, таблица админ-настроек, `validate_admin`).

### Changed

- Тесты библиотеки импортируют фейки из `kafka_misc.testing` вместо локальных
  определений и кросс-импортов между тест-модулями.

## [0.2.0] — 2026-11-29

### Added

- `SyncConsumer` и `AsyncConsumer` (`consumer.py`): подписка на топики с
  `on_assign`/`on_revoke`, блокирующий/корутовый `run(handler)` с ручным
  коммитом offset после успешной обработки (at-least-once), ретраи
  `max_retries` с паузой `retry_delay`, dead-letter topic с исходными
  `value`/`key` и заголовками `orig_topic`/`orig_partition`/`orig_offset`/`error`,
  `stop()`/идемпотентный `close()`, `commit()`, `health()` со счетчиками
  consumed/processed/failed/retried/dead_lettered/committed/last_error.
- Конфигурация консьюмера в `KafkaConfig`: `group_id` (алиас
  `SERVERS_GROUP_ID`), `auto_offset_reset`, `poll_timeout` и `retry_delay`
  (секунды), `max_retries`, `dead_letter_topic`, `heartbeat_interval_ms`,
  `session_timeout_ms`, `max_poll_interval_ms`; `build_consumer_conf`
  (`enable.auto.commit=False`); `validate_consumer()` — общие проверки
  подключения плюс `group_id` без продюсерских проверок идемпотентности.
- `error_cb` у обоих консьюмеров: ошибки librdkafka логируются, фатальные
  (`_AUTHENTICATION`, `_ALL_BROKERS_DOWN`) завершают `run()` исключением
  `KafkaConsumeError`; транзиентная `UNKNOWN_TOPIC_OR_PART` (топик ещё не
  создан) пропускается; без DLQ исчерпанные ретраи дают `KafkaProcessError`
  без коммита offset.
- `AsyncConsumer` на `confluent_kafka.aio.AIOConsumer`: async `subscribe`/`run`/
  `commit`/`close`, sync- и async-handler, синхронные колбэки обертываются;
  DLQ-продюсер `SyncProducer` (AIOProducer не поддерживает headers) вызывается
  в рабочем потоке.
- Ошибки `KafkaConsumeError`, `KafkaProcessError`.
- `serde.encode_json` (и сигнатуры продюсеров): `bytes`/`bytearray`/`str`/`None`
  передаются как есть — DLQ сохраняет исходный payload, `None` — tombstone.
- Публичный API и документация обновлены под 0.2 (README, консьюмер-секции).

### Changed

- Общие проверки подключения в `KafkaConfig.validate()` вынесены в
  `_validate_connection()` и переиспользуются `validate_consumer()`;
  поведение `validate()` не изменилось.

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
