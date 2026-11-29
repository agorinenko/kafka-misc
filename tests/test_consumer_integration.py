"""Интеграционные тесты консьюмеров против реальной Kafka.

Требуют брокера: KAFKA_MISC_INTEGRATION=1, адрес в KAFKA_MISC_TEST_BOOTSTRAP_SERVERS
(по умолчанию localhost:9092). Имена топиков и групп уникальны на тест;
SyncConsumer работает в фоновом потоке, AsyncConsumer — в asyncio-таске.
"""
import asyncio
import json
import threading
import time
import uuid

import pytest
from confluent_kafka import Consumer, KafkaError

from kafka_misc import AsyncConsumer, KafkaConfig, SyncConsumer, SyncProducer
from tests.test_integration import (
    decode_headers,
    make_config as make_producer_config,
    read_one_message,
)

pytestmark = pytest.mark.integration

WAIT_TIMEOUT_SEC = 30.0
NO_REDELIVERY_TIMEOUT_SEC = 5.0


@pytest.fixture
def group_id():
    """ Уникальное имя группы консьюмера для теста """
    return f'kafka-misc-test-{uuid.uuid4().hex}'


def make_consumer_config(bootstrap_servers: str, group: str, **kwargs) -> KafkaConfig:
    """ Конфигурация консьюмера с короткими паузами для интеграционных тестов """
    values = {
        'bootstrap_servers': bootstrap_servers,
        'group_id': group,
        'poll_timeout': 1.0,
        'max_retries': 3,
        'retry_delay': 0.1,
    }
    values.update(kwargs)
    return KafkaConfig(**values)


def wait_until(predicate, timeout=WAIT_TIMEOUT_SEC) -> bool:
    """ Ожидание условия с периодической проверкой """
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.1)
    return False


async def await_until(predicate, timeout=WAIT_TIMEOUT_SEC) -> bool:
    """ Асинхронное ожидание условия """
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while loop.time() < deadline:
        if predicate():
            return True
        await asyncio.sleep(0.1)
    return False


def produce_messages(producer: SyncProducer, topic: str, count: int) -> None:
    """ Отправляет count сообщений и дожидается доставки всех """
    for seq in range(count):
        producer.send(topic, {'seq': seq}, key=f'key-{seq}')
    assert producer.flush(timeout=15) == 0


def assert_no_redelivery(bootstrap_servers: str, topic: str, group: str) -> None:
    """ Сообщения не читаются заново с закоммиченной позиции той же группы """
    probe = Consumer({
        'bootstrap.servers': bootstrap_servers,
        'group.id': group,
        'auto.offset.reset': 'earliest',
        'enable.auto.commit': False,
    })
    probe.subscribe([topic])

    deadline = time.monotonic() + NO_REDELIVERY_TIMEOUT_SEC
    received = []
    try:
        while time.monotonic() < deadline:
            message = probe.poll(1.0)
            if message is None:
                continue
            if message.error():
                if message.error().code() == KafkaError._PARTITION_EOF:
                    continue
                raise AssertionError(f'ошибка чтения из Kafka: {message.error()}')
            received.append(message)
    finally:
        probe.close()

    assert received == []


def test_sync__processed_and_committed(bootstrap_servers, topic, group_id):
    """ Sync: каждое сообщение обработано один раз и закоммичено после обработки """
    producer = SyncProducer(make_producer_config(bootstrap_servers, 'int-sync-prod'))
    try:
        produce_messages(producer, topic, 3)
    finally:
        producer.close()

    consumer = SyncConsumer(make_consumer_config(bootstrap_servers, group_id))
    handled = []

    def target():
        consumer.subscribe([topic])
        consumer.run(lambda message: handled.append(json.loads(message.value())))

    thread = threading.Thread(target=target)
    thread.start()
    try:
        # коммит — последнее действие обработки сообщения (consumer.py:249-250):
        # ждем терминальный счетчик, а не append в handler, иначе проверки
        # health ниже могут поймать промежуточное состояние
        assert wait_until(lambda: consumer.health()['committed'] == 3)
        assert sorted(seq['seq'] for seq in handled) == [0, 1, 2]
        health = consumer.health()
        assert health['consumed'] == 3
        assert health['processed'] == 3
        assert health['committed'] == 3
    finally:
        consumer.stop()
        thread.join(timeout=10)
        consumer.close()

    assert not thread.is_alive()


def test_sync__no_redelivery_after_commit(bootstrap_servers, topic, group_id):
    """ At-least-once: та же группа не перечитывает закоммиченные сообщения """
    producer = SyncProducer(make_producer_config(bootstrap_servers, 'int-sync-probe'))
    try:
        produce_messages(producer, topic, 2)
    finally:
        producer.close()

    consumer = SyncConsumer(make_consumer_config(bootstrap_servers, group_id))
    handled = []

    def target():
        consumer.subscribe([topic])
        consumer.run(lambda message: handled.append(message))

    thread = threading.Thread(target=target)
    thread.start()
    try:
        assert wait_until(lambda: len(handled) == 2)
    finally:
        consumer.stop()
        thread.join(timeout=10)
        consumer.close()

    assert consumer.health()['committed'] == 2
    assert_no_redelivery(bootstrap_servers, topic, group_id)


def test_sync__retries_then_success(bootstrap_servers, topic, group_id):
    """ Sync: два неуспешных вызова handler и успех — retried=2, failed=2 """
    producer = SyncProducer(make_producer_config(bootstrap_servers, 'int-sync-retry'))
    try:
        produce_messages(producer, topic, 1)
    finally:
        producer.close()

    consumer = SyncConsumer(make_consumer_config(bootstrap_servers, group_id))
    state = {'calls': 0}

    def target():
        consumer.subscribe([topic])

        def handler(message):
            state['calls'] += 1
            if state['calls'] < 3:
                raise RuntimeError('temporary')

        consumer.run(handler)

    thread = threading.Thread(target=target)
    thread.start()
    try:
        assert wait_until(lambda: consumer.health()['processed'] == 1)
        assert state['calls'] == 3
        health = consumer.health()
        assert health['retried'] == 2
        assert health['failed'] == 2
    finally:
        consumer.stop()
        thread.join(timeout=10)
        consumer.close()


def test_sync__dlq_round_trip(bootstrap_servers, topic, group_id):
    """ Sync: ядовитое сообщение уходит в DLQ с исходным payload и заголовками """
    dlq_topic = f'{topic}-dlq'
    producer = SyncProducer(make_producer_config(bootstrap_servers, 'int-sync-dlq'))
    try:
        produce_messages(producer, topic, 1)
    finally:
        producer.close()

    consumer = SyncConsumer(make_consumer_config(
        bootstrap_servers, group_id, max_retries=0, dead_letter_topic=dlq_topic,
    ))

    def target():
        consumer.subscribe([topic])

        def handler(message):
            raise ValueError('bad payload')

        consumer.run(handler)

    thread = threading.Thread(target=target)
    thread.start()
    try:
        # committed инкрементируется после dead_lettered (consumer.py:272-273):
        # ждем терминальное состояние, чтобы не поймать промежуточный момент
        assert wait_until(lambda: consumer.health()['committed'] == 1)
        health = consumer.health()
        assert health['dead_lettered'] == 1
        assert health['processed'] == 0
        assert health['committed'] == 1
    finally:
        consumer.stop()
        thread.join(timeout=10)
        consumer.close()

    message = read_one_message(bootstrap_servers, dlq_topic)
    assert json.loads(message.value()) == {'seq': 0}
    headers = decode_headers(message.headers())
    assert headers['orig_topic'] == topic
    assert headers['orig_partition'] == '0'
    assert headers['orig_offset'] == '0'
    assert 'bad payload' in headers['error']


def test_sync__graceful_shutdown(bootstrap_servers, topic, group_id):
    """ Sync: stop() завершает run() без ошибок, close() идемпотентен """
    consumer = SyncConsumer(make_consumer_config(bootstrap_servers, group_id))
    errors = []

    def target():
        try:
            consumer.subscribe([topic])
            consumer.run(lambda message: None)
        except Exception as ex:  # pylint: disable=broad-except
            errors.append(ex)

    thread = threading.Thread(target=target)
    thread.start()
    try:
        time.sleep(0.5)
        consumer.stop()
        thread.join(timeout=10)
        assert not thread.is_alive()
        assert errors == []
    finally:
        consumer.close()

    assert consumer.health()['healthy'] is False


async def test_async__processed_and_committed(bootstrap_servers, topic, group_id):
    """ Async: каждое сообщение обработано один раз и закоммичено после обработки """
    producer = SyncProducer(make_producer_config(bootstrap_servers, 'int-async-prod'))
    try:
        produce_messages(producer, topic, 3)
    finally:
        producer.close()

    consumer = AsyncConsumer(make_consumer_config(bootstrap_servers, group_id))
    handled = []

    async def handler(message):
        handled.append(json.loads(message.value()))

    await consumer.subscribe([topic])
    task = asyncio.create_task(consumer.run(handler))
    try:
        assert await await_until(lambda: len(handled) == 3)
        consumer.stop()
        await task

        assert sorted(seq['seq'] for seq in handled) == [0, 1, 2]
        health = consumer.health()
        assert health['consumed'] == 3
        assert health['processed'] == 3
        assert health['committed'] == 3
    finally:
        consumer.stop()
        if not task.done():
            await task
        await consumer.close()


async def test_async__no_redelivery_after_commit(bootstrap_servers, topic, group_id):
    """ Async at-least-once: та же группа не перечитывает закоммиченные сообщения """
    producer = SyncProducer(make_producer_config(bootstrap_servers, 'int-async-probe'))
    try:
        produce_messages(producer, topic, 2)
    finally:
        producer.close()

    consumer = AsyncConsumer(make_consumer_config(bootstrap_servers, group_id))
    handled = []

    async def handler(message):
        handled.append(message)

    await consumer.subscribe([topic])
    task = asyncio.create_task(consumer.run(handler))
    try:
        assert await await_until(lambda: len(handled) == 2)
        consumer.stop()
        await task

        assert consumer.health()['committed'] == 2
    finally:
        consumer.stop()
        if not task.done():
            await task
        await consumer.close()

    assert_no_redelivery(bootstrap_servers, topic, group_id)


async def test_async__retries_then_success(bootstrap_servers, topic, group_id):
    """ Async: два неуспешных вызова handler и успех — retried=2, failed=2 """
    producer = SyncProducer(make_producer_config(bootstrap_servers, 'int-async-retry'))
    try:
        produce_messages(producer, topic, 1)
    finally:
        producer.close()

    consumer = AsyncConsumer(make_consumer_config(bootstrap_servers, group_id))
    state = {'calls': 0}

    async def handler(message):
        state['calls'] += 1
        if state['calls'] < 3:
            raise RuntimeError('temporary')

    await consumer.subscribe([topic])
    task = asyncio.create_task(consumer.run(handler))
    try:
        assert await await_until(lambda: consumer.health()['processed'] == 1)
        consumer.stop()
        await task

        assert state['calls'] == 3
        health = consumer.health()
        assert health['retried'] == 2
        assert health['failed'] == 2
    finally:
        consumer.stop()
        if not task.done():
            await task
        await consumer.close()


async def test_async__dlq_round_trip(bootstrap_servers, topic, group_id):
    """ Async: ядовитое сообщение уходит в DLQ с исходным payload и заголовками """
    dlq_topic = f'{topic}-dlq'
    producer = SyncProducer(make_producer_config(bootstrap_servers, 'int-async-dlq'))
    try:
        produce_messages(producer, topic, 1)
    finally:
        producer.close()

    consumer = AsyncConsumer(make_consumer_config(
        bootstrap_servers, group_id, max_retries=0, dead_letter_topic=dlq_topic,
    ))

    async def handler(message):
        raise ValueError('bad payload')

    await consumer.subscribe([topic])
    task = asyncio.create_task(consumer.run(handler))
    try:
        assert await await_until(lambda: consumer.health()['dead_lettered'] == 1)
        consumer.stop()
        await task

        health = consumer.health()
        assert health['processed'] == 0
        assert health['committed'] == 1
    finally:
        consumer.stop()
        if not task.done():
            await task
        await consumer.close()

    message = read_one_message(bootstrap_servers, dlq_topic)
    assert json.loads(message.value()) == {'seq': 0}
    headers = decode_headers(message.headers())
    assert headers['orig_topic'] == topic
    assert headers['orig_partition'] == '0'
    assert headers['orig_offset'] == '0'
    assert 'bad payload' in headers['error']


async def test_async__graceful_shutdown(bootstrap_servers, topic, group_id):
    """ Async: stop() завершает run() без ошибок, close() идемпотентен """
    consumer = AsyncConsumer(make_consumer_config(bootstrap_servers, group_id))

    await consumer.subscribe([topic])
    task = asyncio.create_task(consumer.run(lambda message: None))
    try:
        await asyncio.sleep(0.5)
        consumer.stop()
        await task
    finally:
        await consumer.close()

    assert consumer.health()['healthy'] is False
