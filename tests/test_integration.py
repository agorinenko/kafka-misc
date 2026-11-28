"""Интеграционные тесты продюсеров против реальной Kafka.

Требуют брокера: KAFKA_MISC_INTEGRATION=1, адрес в KAFKA_MISC_TEST_BOOTSTRAP_SERVERS
(по умолчанию localhost:9092). Топики создаются брокером автоматически, имена
уникальны на тест.
"""
import asyncio
import json
import time
import uuid

import pytest
from confluent_kafka import Consumer, KafkaError

from kafka_misc import AsyncProducer, KafkaConfig, SyncProducer

pytestmark = pytest.mark.integration

CONSUMER_TIMEOUT_SEC = 30.0


def make_config(bootstrap_servers: str, client_id: str) -> KafkaConfig:
    """ Конфигурация продюсера для интеграционного теста """
    return KafkaConfig(
        bootstrap_servers=bootstrap_servers,
        client_id=client_id,
        delivery_timeout_ms=15000,
        linger_ms=0,
    )


def read_one_message(bootstrap_servers: str, topic: str,
                     timeout_sec: float = CONSUMER_TIMEOUT_SEC):
    """ Читает первое сообщение из топика новым консьюмером """
    consumer = Consumer({
        'bootstrap.servers': bootstrap_servers,
        'group.id': f'kafka-misc-test-{uuid.uuid4().hex}',
        'auto.offset.reset': 'earliest',
        'enable.auto.commit': False,
    })
    consumer.subscribe([topic])

    deadline = time.monotonic() + timeout_sec
    try:
        while time.monotonic() < deadline:
            message = consumer.poll(1.0)
            if message is None:
                continue
            if message.error():
                if message.error().code() == KafkaError._PARTITION_EOF:
                    continue
                raise AssertionError(f'ошибка чтения из Kafka: {message.error()}')
            return message
    finally:
        consumer.close()

    raise AssertionError(f'сообщение в топике "{topic}" не получено за {timeout_sec} сек')


def decode_headers(raw_headers) -> dict:
    """ Заголовки сообщения confluent-kafka в плоский dict строк """
    return {
        name: value.decode('utf-8') if isinstance(value, bytes) else value
        for name, value in (raw_headers or [])
    }


def test_sync_send_and_wait__delivered(bootstrap_servers, topic):
    """ Sync: сообщение с key и headers доставлено и прочитано консьюмером """
    producer = SyncProducer(make_config(bootstrap_servers, 'sync-test'))

    try:
        message = producer.send_and_wait(
            topic, {'event': 'created', 'value': 'тест'},
            key='item-1', headers={'request_id': 'req-1'},
        )
        assert message is not None
        health = producer.health()
        assert health['delivered'] == 1
        assert health['failed'] == 0
    finally:
        producer.close()

    received = read_one_message(bootstrap_servers, topic)
    assert received.topic() == topic
    assert received.key().decode('utf-8') == 'item-1'
    assert json.loads(received.value().decode('utf-8')) == {'event': 'created', 'value': 'тест'}
    assert decode_headers(received.headers())['request_id'] == 'req-1'


def test_sync_send__flush_delivers_all(bootstrap_servers, topic):
    """ Sync: fire-and-forget пачки, flush дожидается доставки всех сообщений """
    producer = SyncProducer(make_config(bootstrap_servers, 'sync-flush-test'))

    try:
        for seq in range(5):
            producer.send(topic, {'seq': seq}, key=f'key-{seq}')

        assert producer.flush(timeout=15) == 0

        health = producer.health()
        assert health['sent'] == 5
        assert health['delivered'] == 5
        assert health['failed'] == 0
    finally:
        producer.close()

    received = read_one_message(bootstrap_servers, topic)
    assert json.loads(received.value().decode('utf-8'))['seq'] == 0


async def test_async_send_and_wait__delivered(bootstrap_servers, topic):
    """ Async: сообщение доставлено, подтверждение по собственному delivery-future """
    producer = AsyncProducer(make_config(bootstrap_servers, 'async-test'))

    try:
        message = await producer.send_and_wait(topic, {'event': 'updated', 'seq': 1})
        assert message is not None
        await asyncio.sleep(0)
        health = producer.health()
        assert health['sent'] == 1
        assert health['delivered'] == 1
        assert health['failed'] == 0
    finally:
        await producer.close()

    received = read_one_message(bootstrap_servers, topic)
    assert received.key() is None
    assert json.loads(received.value().decode('utf-8')) == {'event': 'updated', 'seq': 1}


async def test_async_send__flush_delivers_all(bootstrap_servers, topic):
    """ Async: пачка без ожидания, flush и delivery-колбэки фиксируют доставку """
    producer = AsyncProducer(make_config(
        bootstrap_servers, 'async-flush-test',
    ))

    try:
        for seq in range(3):
            await producer.send(topic, {'seq': seq}, key=f'key-{seq}')

        await producer.flush(timeout=15)
        await asyncio.sleep(0.5)

        health = producer.health()
        assert health['sent'] == 3
        assert health['delivered'] == 3
        assert health['failed'] == 0
        assert health['pending'] == 0
    finally:
        await producer.close()

    received = read_one_message(bootstrap_servers, topic)
    assert json.loads(received.value().decode('utf-8'))['seq'] == 0
