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

from kafka_misc import AsyncConsumer, KafkaAdmin, KafkaConfig, SyncConsumer, SyncProducer
from tests.test_integration import (
    decode_headers,
    make_config as make_producer_config,
    read_one_message,
)

pytestmark = pytest.mark.integration

WAIT_TIMEOUT_SEC = 30.0
NO_REDELIVERY_TIMEOUT_SEC = 5.0


class SimulatedCrash(BaseException):
    """ Сбой процесса, который не перехватывается ретраями handler

    Наследуется от BaseException: библиотека ловит только Exception,
    поэтому падение посреди пачки проверяется без оставшихся коммитов.
    """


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
    """ Сообщения не читаются заново с закоммиченной позиции той же группы

    Сначала дожидается назначения партиций, иначе проверка могла пройти
    вхолостую до первого heartbeat/assignment и не доказать ничего.
    """
    probe = Consumer({
        'bootstrap.servers': bootstrap_servers,
        'group.id': group,
        'auto.offset.reset': 'earliest',
        'enable.auto.commit': False,
    })
    probe.subscribe([topic])

    received = []

    def take() -> None:
        message = probe.poll(0.5)
        if message is None:
            return
        if message.error():
            if message.error().code() == KafkaError._PARTITION_EOF:
                return
            raise AssertionError(f'ошибка чтения из Kafka: {message.error()}')
        received.append(message)

    deadline = time.monotonic() + NO_REDELIVERY_TIMEOUT_SEC
    while time.monotonic() < deadline and not probe.assignment():
        take()
    try:
        assert probe.assignment(), f'probe не получил партиции топика "{topic}"'
        while time.monotonic() < deadline:
            take()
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


def test_sync__batch_position_commit_prevents_redelivery(bootstrap_servers, topic, group_id):
    """ Sync: пачка читается целиком, коммит по позиции исключает повторную доставку """
    producer = SyncProducer(make_producer_config(bootstrap_servers, 'int-sync-batch-prod'))
    try:
        produce_messages(producer, topic, 5)
    finally:
        producer.close()

    consumer = SyncConsumer(make_consumer_config(
        bootstrap_servers, group_id, consumer_batch_size=5,
    ))
    handled = []

    def target():
        consumer.subscribe([topic])
        consumer.run(lambda message: handled.append(json.loads(message.value())['seq']))

    thread = threading.Thread(target=target)
    thread.start()
    try:
        assert wait_until(lambda: len(handled) == 5)
        consumer.stop()
        thread.join(timeout=10)
        assert not thread.is_alive()

        health = consumer.health()
        assert health['consumed'] == 5
        assert health['processed'] == 5
        assert health['committed'] >= 1
    finally:
        consumer.stop()
        if thread.is_alive():
            thread.join(timeout=10)
        consumer.close()

    assert_no_redelivery(bootstrap_servers, topic, group_id)


def test_sync__crash_mid_batch_redelivers_whole_batch(bootstrap_servers, topic, group_id):
    """ Sync: падение посреди пачки не теряет сообщения — неподтвержденная пачка повторяется

    Все 5 сообщений лежат в одной партиции (топик авто-создан с ней) и
    попадают в одну пачку: consume() ждет num_messages до таймаута, а
    produceMessages уже дождались доставки. Значит к моменту краха на втором
    сообщении коммитов не было вовсе — это и проверяется явно.
    """
    producer = SyncProducer(make_producer_config(bootstrap_servers, 'int-sync-batch-crash'))
    try:
        produce_messages(producer, topic, 5)
    finally:
        producer.close()

    consumer = SyncConsumer(make_consumer_config(
        bootstrap_servers, group_id, consumer_batch_size=5,
    ))
    handled = []
    errors = []

    def target():
        consumer.subscribe([topic])

        def handler(message):
            handled.append(json.loads(message.value())['seq'])
            if len(handled) == 2:
                raise SimulatedCrash()

        try:
            consumer.run(handler)
        except SimulatedCrash as ex:
            errors.append(ex)

    thread = threading.Thread(target=target)
    thread.start()
    try:
        assert wait_until(lambda: len(handled) == 2)
        thread.join(timeout=10)
        assert not thread.is_alive()
    finally:
        consumer.stop()
        if thread.is_alive():
            thread.join(timeout=10)
        consumer.close()

    assert len(errors) == 1
    health = consumer.health()
    assert health['committed'] == 0
    assert health['consumed'] == 2

    replay_consumer = SyncConsumer(make_consumer_config(bootstrap_servers, group_id))
    replayed = []

    def replay_target():
        replay_consumer.subscribe([topic])
        replay_consumer.run(lambda message: replayed.append(json.loads(message.value())['seq']))

    replay_thread = threading.Thread(target=replay_target)
    replay_thread.start()
    try:
        assert wait_until(lambda: len(replayed) == 5)
    finally:
        replay_consumer.stop()
        if replay_thread.is_alive():
            replay_thread.join(timeout=10)
        replay_consumer.close()

    assert sorted(replayed) == [0, 1, 2, 3, 4]


def test_sync__batch_multi_partition_commit(bootstrap_servers, topic, group_id):
    """ Sync: один коммит позиции подтверждает все партиции пачки

    Топик на 2 партиции: commit(message=None) обязан закрыть обе, иначе
    probe той же группы повторно прочитает сообщения второй партиции.
    """
    admin = KafkaAdmin(make_consumer_config(bootstrap_servers, f'{group_id}-admin'))
    assert admin.create_topic(topic, num_partitions=2) is True
    admin.close()

    producer = SyncProducer(make_producer_config(bootstrap_servers, 'int-sync-multipart'))
    try:
        produce_messages(producer, topic, 16)
    finally:
        producer.close()

    consumer = SyncConsumer(make_consumer_config(
        bootstrap_servers, group_id, consumer_batch_size=16,
    ))
    handled = []

    def target():
        consumer.subscribe([topic])
        consumer.run(lambda message: handled.append((message.partition(), json.loads(message.value())['seq'])))

    thread = threading.Thread(target=target)
    thread.start()
    try:
        assert wait_until(lambda: len(handled) == 16)
        consumer.stop()
        thread.join(timeout=10)

        assert {partition for partition, _ in handled} == {0, 1}
        assert consumer.health()['processed'] == 16
        assert consumer.health()['committed'] >= 1
    finally:
        consumer.stop()
        if thread.is_alive():
            thread.join(timeout=10)
        consumer.close()

    assert_no_redelivery(bootstrap_servers, topic, group_id)


def test_sync__stop_mid_batch_redelivers_uncommitted(bootstrap_servers, topic, group_id):
    """ Sync: stop() в середине пачки — новый экземпляр читает незакоммиченное """
    producer = SyncProducer(make_producer_config(bootstrap_servers, 'int-sync-batch-stop'))
    try:
        produce_messages(producer, topic, 5)
    finally:
        producer.close()

    consumer = SyncConsumer(make_consumer_config(
        bootstrap_servers, group_id, consumer_batch_size=5,
    ))
    handled = []

    def target():
        consumer.subscribe([topic])

        def handler(message):
            handled.append(json.loads(message.value())['seq'])
            if len(handled) == 2:
                consumer.stop()

        consumer.run(handler)

    thread = threading.Thread(target=target)
    thread.start()
    try:
        assert wait_until(lambda: len(handled) == 2)
        thread.join(timeout=10)
    finally:
        consumer.stop()
        if thread.is_alive():
            thread.join(timeout=10)
        consumer.close()

    assert consumer.health()['committed'] == 0

    replay_consumer = SyncConsumer(make_consumer_config(bootstrap_servers, group_id))
    replayed = []

    def replay_target():
        replay_consumer.subscribe([topic])
        replay_consumer.run(lambda message: replayed.append(json.loads(message.value())['seq']))

    replay_thread = threading.Thread(target=replay_target)
    replay_thread.start()
    try:
        assert wait_until(lambda: len(replayed) == 5)
    finally:
        replay_consumer.stop()
        if replay_thread.is_alive():
            replay_thread.join(timeout=10)
        replay_consumer.close()

    assert sorted(replayed) == [0, 1, 2, 3, 4]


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


async def test_async__crash_mid_batch_redelivers_whole_batch(bootstrap_servers, topic, group_id):
    """ Async: падение посреди пачки не теряет сообщения — неподтвержденная пачка повторяется

    Обоснование детерминизма — как у sync-версии: 5 сообщений в одной
    партиции и одном consume() до коммита.
    """
    producer = SyncProducer(make_producer_config(bootstrap_servers, 'int-async-batch-crash'))
    try:
        produce_messages(producer, topic, 5)
    finally:
        producer.close()

    consumer = AsyncConsumer(make_consumer_config(
        bootstrap_servers, group_id, consumer_batch_size=5,
    ))
    handled = []

    async def handler(message):
        handled.append(json.loads(message.value())['seq'])
        if len(handled) == 2:
            raise SimulatedCrash()

    await consumer.subscribe([topic])
    task = asyncio.create_task(consumer.run(handler))
    try:
        assert await await_until(lambda: len(handled) == 2)
        with pytest.raises(SimulatedCrash):
            await task
    finally:
        consumer.stop()
        if not task.done():
            with pytest.raises(SimulatedCrash):
                await task
        await consumer.close()

    assert consumer.health()['committed'] == 0
    assert consumer.health()['consumed'] == 2

    replay_consumer = AsyncConsumer(make_consumer_config(bootstrap_servers, group_id))
    replayed = []

    async def replay_handler(message):
        replayed.append(json.loads(message.value())['seq'])

    await replay_consumer.subscribe([topic])
    replay_task = asyncio.create_task(replay_consumer.run(replay_handler))
    try:
        assert await await_until(lambda: len(replayed) == 5)
    finally:
        replay_consumer.stop()
        if not replay_task.done():
            await replay_task
        await replay_consumer.close()

    assert sorted(replayed) == [0, 1, 2, 3, 4]


async def test_async__stop_mid_batch_redelivers_uncommitted(bootstrap_servers, topic, group_id):
    """ Async: stop() в середине пачки — новый экземпляр читает незакоммиченное """
    producer = SyncProducer(make_producer_config(bootstrap_servers, 'int-async-batch-stop'))
    try:
        produce_messages(producer, topic, 5)
    finally:
        producer.close()

    consumer = AsyncConsumer(make_consumer_config(
        bootstrap_servers, group_id, consumer_batch_size=5,
    ))
    handled = []

    async def handler(message):
        handled.append(json.loads(message.value())['seq'])
        if len(handled) == 2:
            consumer.stop()

    await consumer.subscribe([topic])
    task = asyncio.create_task(consumer.run(handler))
    try:
        assert await await_until(lambda: len(handled) == 2)
        await task
    finally:
        consumer.stop()
        if not task.done():
            await task
        await consumer.close()

    assert consumer.health()['committed'] == 0

    replay_consumer = AsyncConsumer(make_consumer_config(bootstrap_servers, group_id))
    replayed = []

    async def replay_handler(message):
        replayed.append(json.loads(message.value())['seq'])

    await replay_consumer.subscribe([topic])
    replay_task = asyncio.create_task(replay_consumer.run(replay_handler))
    try:
        assert await await_until(lambda: len(replayed) == 5)
    finally:
        replay_consumer.stop()
        if not replay_task.done():
            await replay_task
        await replay_consumer.close()

    assert sorted(replayed) == [0, 1, 2, 3, 4]


async def test_async__batch_position_commit_prevents_redelivery(bootstrap_servers, topic, group_id):
    """ Async: пачка читается целиком, коммит по позиции исключает повторную доставку """
    producer = SyncProducer(make_producer_config(bootstrap_servers, 'int-async-batch-prod'))
    try:
        produce_messages(producer, topic, 5)
    finally:
        producer.close()

    consumer = AsyncConsumer(make_consumer_config(
        bootstrap_servers, group_id, consumer_batch_size=5,
    ))
    handled = []

    async def handler(message):
        handled.append(json.loads(message.value())['seq'])

    await consumer.subscribe([topic])
    task = asyncio.create_task(consumer.run(handler))
    try:
        assert await await_until(lambda: len(handled) == 5)
        consumer.stop()
        await task

        health = consumer.health()
        assert health['consumed'] == 5
        assert health['processed'] == 5
        assert health['committed'] >= 1
    finally:
        consumer.stop()
        if not task.done():
            await task
        await consumer.close()

    assert_no_redelivery(bootstrap_servers, topic, group_id)


async def test_async__crash_mid_batch_redelivers_whole_batch(bootstrap_servers, topic, group_id):
    """ Async: падение посреди пачки не теряет сообщения — неподтвержденная пачка повторяется """
    producer = SyncProducer(make_producer_config(bootstrap_servers, 'int-async-batch-crash'))
    try:
        produce_messages(producer, topic, 5)
    finally:
        producer.close()

    consumer = AsyncConsumer(make_consumer_config(
        bootstrap_servers, group_id, consumer_batch_size=5,
    ))
    handled = []

    async def handler(message):
        handled.append(json.loads(message.value())['seq'])
        if len(handled) == 2:
            raise SimulatedCrash()

    await consumer.subscribe([topic])
    task = asyncio.create_task(consumer.run(handler))
    try:
        assert await await_until(lambda: len(handled) == 2)
        with pytest.raises(SimulatedCrash):
            await task
    finally:
        consumer.stop()
        if not task.done():
            with pytest.raises(SimulatedCrash):
                await task
        await consumer.close()

    replay_consumer = AsyncConsumer(make_consumer_config(bootstrap_servers, group_id))
    replayed = []

    async def replay_handler(message):
        replayed.append(json.loads(message.value())['seq'])

    await replay_consumer.subscribe([topic])
    replay_task = asyncio.create_task(replay_consumer.run(replay_handler))
    try:
        assert await await_until(lambda: set(handled) | set(replayed) == set(range(5)))
    finally:
        replay_consumer.stop()
        if not replay_task.done():
            await replay_task
        await replay_consumer.close()

    assert set(handled) | set(replayed) == set(range(5))
