# kafka-misc

Утилитарная библиотека для работы с Apache Kafka в сервисах: единая сборка
конфигурации подключения и продюсеры для синхронного и асинхронного кода.

## Требования

- Python >= 3.13
- confluent-kafka >= 2.13.2,<3 (librdkafka; wheels только `manylinux_2_28`)

## Установка

```bash
python -m pip install -e '.[test]'
```

## Возможности v0.1.0

- `KafkaConfig` — конфигурация подключения и продюсера без зависимости от
  Django/веб-фреймворков; `from_object`/`from_mapping` с алиасами под текущие
  env-переменные сервисов;
- `SyncProducer` — синхронный продюсер (headers, key, подтверждение доставки);
- `AsyncProducer` — асинхронный продюсер на `confluent_kafka.aio` (key/value,
  без headers — ограничение `AIOProducer`);
- единая сборка librdkafka-настроек: SSL/SASL, идемпотентность, таймауты;
- `health()` продюсеров для health-эндпоинтов сервисов.

Разделы «Быстрый старт» и «Конфигурация» заполняются по мере реализации
шагов 2–7.

## Тесты

```bash
python -m pytest -q
```

## Релиз

```bash
python -m pip install --upgrade build twine
python -m build
python -m twine check dist/*
python -m twine upload dist/*
```

## Roadmap

- **0.2** — consumer: ручной коммит, ретраи, dead-letter topic,
  `on_assign`/`on_revoke`;
- **0.3** — admin `ensure_topics`, async consumer, testing-фейки;
- миграция сервисов на библиотеку — отдельными задачами.
