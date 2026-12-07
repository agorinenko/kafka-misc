import asyncio
from types import SimpleNamespace

import pytest
from confluent_kafka import KafkaError, KafkaException

from kafka_misc.consumer import AsyncConsumer
from kafka_misc.errors import (
    KafkaConsumeError,
    KafkaConfigError,
    KafkaProcessError,
    KafkaShutdownError,
)
from kafka_misc.testing import (
    FakeAIOConsumer,
    FakeError,
    FakeMessage,
    FakeSyncProducer,
    RecordingLogger,
)
from tests.test_consumer import make_config


@pytest.fixture(autouse=True)
def fake_kafka(mocker):
    """ Подменяет AIOConsumer и SyncProducer, сбрасывает состояние заглушек """
    FakeAIOConsumer.instances = []
    FakeAIOConsumer.next_queue = []
    FakeAIOConsumer.next_commit_error = None
    FakeAIOConsumer.next_commit_results = []
    FakeSyncProducer.instances = []
    FakeSyncProducer.fail_with = None
    mocker.patch('kafka_misc.consumer.AIOConsumer', FakeAIOConsumer)
    mocker.patch('kafka_misc.consumer.SyncProducer', FakeSyncProducer)


async def start_consumer(config, topics=('events',), logger=None):
    """ Создает и подписывает консьюмер, подключает авто-остановку на пустой очереди """
    consumer = AsyncConsumer(config, logger=logger)
    await consumer.subscribe(list(topics))
    instance = FakeAIOConsumer.instances[-1]
    instance.stop_cb = consumer.stop
    return consumer, instance


async def test_start__lazy_one_instance():
    """ Повторная подписка не создает второй клиент librdkafka """
    consumer, instance = await start_consumer(make_config())
    await consumer.subscribe(['other'])

    assert len(FakeAIOConsumer.instances) == 1
    assert consumer.is_started is True
    assert instance.subscribe_calls[1]['topics'] == ['other']


async def test_start__conf_error_cb_and_max_workers():
    """ Консьюмер получает group-конфиг, async error_cb и max_workers из конфига """
    _, instance = await start_consumer(make_config())

    assert instance.conf['group.id'] == 'logs-group'
    assert instance.conf['enable.auto.commit'] is False
    assert asyncio.iscoroutinefunction(instance.conf['error_cb'])
    assert instance.kwargs['max_workers'] == 4


async def test_start__requires_group_id():
    """ Конфигурация без group_id отклоняется при старте """
    consumer = AsyncConsumer(make_config(group_id=''))

    with pytest.raises(KafkaConfigError):
        await consumer.subscribe(['events'])

    assert FakeAIOConsumer.instances == []


async def test_subscribe__empty_topics():
    """ Пустой список топиков — ValueError, консьюмер не запускается """
    consumer = AsyncConsumer(make_config())

    with pytest.raises(ValueError):
        await consumer.subscribe([])

    assert FakeAIOConsumer.instances == []


async def test_run__poll_timeout_seconds():
    """ poll_timeout и consumer_batch_size передаются в consume """
    consumer, instance = await start_consumer(make_config(poll_timeout=0.25, consumer_batch_size=3))

    await consumer.run(lambda message: None)

    assert instance.consume_timeouts[0] == 0.25
    assert instance.consume_sizes[0] == 3


async def test_run__processes_then_commits():
    """ Commit только после успешного handler, по одному сообщению """
    first = FakeMessage(offset=1)
    second = FakeMessage(offset=2)
    FakeAIOConsumer.next_queue = [first, second]
    consumer, instance = await start_consumer(make_config())
    handled = []

    async def handler(message):
        handled.append(message)

    await consumer.run(handler)

    assert handled == [first, second]
    assert [call['message'] for call in instance.commits] == [None, None]
    assert all(call['asynchronous'] is False for call in instance.commits)
    assert FakeSyncProducer.instances == []
    health = consumer.health()
    assert health['consumed'] == 2
    assert health['processed'] == 2
    assert health['committed'] == 2


async def test_run__sync_handler_supported():
    """ Синхронный handler тоже принимается: результат не обязателен awaitable """
    FakeAIOConsumer.next_queue = [FakeMessage()]
    consumer, instance = await start_consumer(make_config())
    handled = []

    await consumer.run(handled.append)

    assert len(handled) == 1
    assert len(instance.commits) == 1


async def test_run__batch_commits_once():
    """ Пачка обрабатывается поштучно, но коммитится одним коммитом позиции """
    FakeAIOConsumer.next_queue = [FakeMessage(offset=1), FakeMessage(offset=2), FakeMessage(offset=3)]
    consumer, instance = await start_consumer(make_config(consumer_batch_size=3))
    handled = []

    async def handler(message):
        handled.append(message)

    await consumer.run(handler)

    assert len(handled) == 3
    assert [call['message'] for call in instance.commits] == [None]
    health = consumer.health()
    assert health['consumed'] == 3
    assert health['processed'] == 3
    assert health['committed'] == 1


async def test_run__batch_stop_mid_batch_no_commit():
    """ stop() в середине пачки оставляет пачку неподтвержденной """
    FakeAIOConsumer.next_queue = [FakeMessage(offset=1), FakeMessage(offset=2), FakeMessage(offset=3)]
    consumer, instance = await start_consumer(make_config(consumer_batch_size=3))
    handled = []

    async def handler(message):
        handled.append(message)
        if len(handled) == 2:
            consumer.stop()

    await consumer.run(handler)

    assert len(handled) == 2
    assert instance.commits == []
    assert consumer.health()['processed'] == 2


async def test_run__batch_error_mid_batch_no_commit():
    """ Ошибка обработки в середине пачки без DLQ — KafkaProcessError без коммита """
    FakeAIOConsumer.next_queue = [FakeMessage(offset=1), FakeMessage(offset=2), FakeMessage(offset=3)]
    consumer, instance = await start_consumer(make_config(consumer_batch_size=3, max_retries=0))
    handled = []

    async def handler(message):
        handled.append(message)
        if len(handled) == 2:
            raise ValueError('bad payload')

    with pytest.raises(KafkaProcessError):
        await consumer.run(handler)

    assert len(handled) == 2
    assert instance.commits == []
    health = consumer.health()
    assert health['processed'] == 1
    assert health['failed'] == 1


async def test_run__batch_dlq_mid_batch_commits_once():
    """ Ядовитое сообщение пачки уходит в DLQ, позиция пачки коммитится один раз """
    poison = FakeMessage(value=b'bad-2', key=b'key-2', partition=1, offset=2)
    FakeAIOConsumer.next_queue = [
        FakeMessage(value=b'ok-1', offset=1), poison, FakeMessage(value=b'ok-3', offset=3),
    ]
    consumer, instance = await start_consumer(make_config(
        consumer_batch_size=3, max_retries=0, dead_letter_topic='logs-dlq',
    ))
    handled = []

    async def handler(message):
        handled.append(message)
        if len(handled) == 2:
            raise ValueError('bad payload')

    await consumer.run(handler)

    producer = FakeSyncProducer.instances[0]
    assert len(producer.calls) == 1
    call = producer.calls[0]
    assert call['topic'] == 'logs-dlq'
    assert call['data'] == b'bad-2'
    assert call['key'] == b'key-2'
    assert call['headers'] == {
        'orig_topic': 'events',
        'orig_partition': '1',
        'orig_offset': '2',
        'error': 'bad payload',
    }
    assert [call['message'] for call in instance.commits] == [None]
    health = consumer.health()
    assert health['processed'] == 2
    assert health['dead_lettered'] == 1
    assert health['committed'] == 1


async def test_run__batch_eof_skipped_within_batch():
    """ EOF-событие внутри пачки пропускается, остальные сообщения обрабатываются """
    FakeAIOConsumer.next_queue = [
        FakeMessage(offset=1),
        FakeMessage(error=FakeError(KafkaError._PARTITION_EOF)),
        FakeMessage(offset=3),
    ]
    consumer, instance = await start_consumer(make_config(consumer_batch_size=3))
    handled = []

    async def handler(message):
        handled.append(message)

    await consumer.run(handler)

    assert len(handled) == 2
    assert [call['message'] for call in instance.commits] == [None]
    assert consumer.health()['consumed'] == 2


async def test_run__batch_only_service_events_no_commit():
    """ Пачка из одних сервисных событий (EOF/UNKNOWN_TOPIC) не коммитится """
    FakeAIOConsumer.next_queue = [
        FakeMessage(error=FakeError(KafkaError._PARTITION_EOF)),
        FakeMessage(error=FakeError(KafkaError.UNKNOWN_TOPIC_OR_PART)),
        FakeMessage(error=FakeError(KafkaError._PARTITION_EOF)),
    ]
    consumer, instance = await start_consumer(make_config(consumer_batch_size=3))
    handled = []

    async def handler(message):
        handled.append(message)

    await consumer.run(handler)

    assert handled == []
    assert instance.commits == []
    assert consumer.health()['consumed'] == 0


async def test_run__batch_partial_commits_once():
    """ Частичная пачка (consume вернул меньше batch_size) обрабатывается и коммитится """
    FakeAIOConsumer.next_queue = [FakeMessage(offset=1), FakeMessage(offset=2)]
    consumer, instance = await start_consumer(make_config(consumer_batch_size=5))
    handled = []

    async def handler(message):
        handled.append(message)

    await consumer.run(handler)

    assert len(handled) == 2
    assert [call['message'] for call in instance.commits] == [None]
    health = consumer.health()
    assert health['consumed'] == 2
    assert health['committed'] == 1


async def test_run__restart_required_after_mid_batch_stop():
    """ Выход из середины пачки делает экземпляр непригодным: run/commit запрещены """
    FakeAIOConsumer.next_queue = [FakeMessage(offset=1), FakeMessage(offset=2)]
    consumer, instance = await start_consumer(make_config(consumer_batch_size=2))
    handled = []

    async def handler(message):
        handled.append(message)
        consumer.stop()

    await consumer.run(handler)

    assert len(handled) == 1
    assert instance.commits == []
    with pytest.raises(KafkaShutdownError):
        await consumer.run(handled.append)
    with pytest.raises(KafkaShutdownError):
        await consumer.commit()


async def test_run__cancel_task_mid_batch_abandons():
    """ Отмена задачи run() в середине пачки: коммита нет, экземпляр непригоден """
    FakeAIOConsumer.next_queue = [FakeMessage(offset=1), FakeMessage(offset=2)]
    consumer, instance = await start_consumer(make_config(consumer_batch_size=2))
    handled = []

    async def handler(message):
        handled.append(message)
        if len(handled) == 1:
            asyncio.current_task().cancel()
            await asyncio.sleep(0)

    task = asyncio.create_task(consumer.run(handler))
    with pytest.raises(asyncio.CancelledError):
        await task

    assert instance.commits == []
    with pytest.raises(KafkaShutdownError):
        await consumer.run(handled.append)


async def test_run__stop_before_retry_zero_delay():
    """ stop() перед ретраем с retry_delay=0 работает как у SyncConsumer: без коммита """
    FakeAIOConsumer.next_queue = [FakeMessage()]
    consumer, instance = await start_consumer(make_config(max_retries=3, retry_delay=0.0))

    async def handler(message):
        consumer.stop()
        raise RuntimeError('temporary')

    await consumer.run(handler)

    assert instance.commits == []
    health = consumer.health()
    assert health['failed'] == 1
    assert health['retried'] == 0
    assert health['processed'] == 0
    assert FakeSyncProducer.instances == []


async def test_commit__partition_error_raises():
    """ per-partition ошибка .err результата commit — KafkaConsumeError без счетчика """
    FakeAIOConsumer.next_commit_results = [
        SimpleNamespace(topic='events', partition=0, err=FakeError(27, 'Invalid session')),
    ]
    consumer, _ = await start_consumer(make_config())

    with pytest.raises(KafkaConsumeError):
        await consumer.commit()

    health = consumer.health()
    assert health['committed'] == 0
    assert 'Invalid session' in health['last_error']


async def test_commit__kafka_exception_wrapped():
    """ KafkaException из commit оборачивается KafkaConsumeError с кодом """
    FakeAIOConsumer.next_commit_error = KafkaException(KafkaError(KafkaError._STATE, 'Wrong state'))
    consumer, _ = await start_consumer(make_config())

    with pytest.raises(KafkaConsumeError) as exc_info:
        await consumer.commit()

    assert consumer.health()['committed'] == 0
    assert exc_info.value.code


async def test_run__retries_then_success():
    """ Ошибки handler повторяются до max_retries ретраев включительно """
    FakeAIOConsumer.next_queue = [FakeMessage()]
    consumer, instance = await start_consumer(make_config(max_retries=2))
    state = {'calls': 0}

    async def handler(message):
        state['calls'] += 1
        if state['calls'] < 3:
            raise RuntimeError('temporary')

    await consumer.run(handler)

    assert state['calls'] == 3
    assert len(instance.commits) == 1
    health = consumer.health()
    assert health['retried'] == 2
    assert health['failed'] == 2
    assert health['processed'] == 1


async def test_run__stop_during_retry_wait():
    """ stop() во время паузы ретрая завершает цикл без коммита offset """
    FakeAIOConsumer.next_queue = [FakeMessage()]
    consumer, instance = await start_consumer(make_config(max_retries=5, retry_delay=10.0))

    async def handler(message):
        consumer.stop()
        raise RuntimeError('temporary')

    await consumer.run(handler)

    assert instance.commits == []
    health = consumer.health()
    assert health['failed'] == 1
    assert health['retried'] == 0
    assert health['processed'] == 0


async def test_run__eof_skipped():
    """ Событие EOF не считается сообщением: ни handler, ни commit """
    FakeAIOConsumer.next_queue = [FakeMessage(error=FakeError(KafkaError._PARTITION_EOF))]
    consumer, instance = await start_consumer(make_config())
    handled = []

    async def handler(message):
        handled.append(message)

    await consumer.run(handler)

    assert handled == []
    assert instance.commits == []
    assert consumer.health()['consumed'] == 0


async def test_run__unknown_topic_skipped():
    """ Транзиентная ошибка отсутствующего топика пропускается до создания топика """
    FakeAIOConsumer.next_queue = [FakeMessage(error=FakeError(KafkaError.UNKNOWN_TOPIC_OR_PART))]
    consumer, instance = await start_consumer(make_config())
    handled = []

    async def handler(message):
        handled.append(message)

    await consumer.run(handler)

    assert handled == []
    assert instance.commits == []
    assert consumer.health()['consumed'] == 0


async def test_run__error_raises_consume_error():
    """ Ошибка чтения из librdkafka — фатальный KafkaConsumeError """
    FakeAIOConsumer.next_queue = [FakeMessage(error=FakeError(8, 'Broker down'))]
    consumer, instance = await start_consumer(make_config())

    with pytest.raises(KafkaConsumeError):
        await consumer.run(lambda message: None)

    assert instance.commits == []


async def test_run__without_subscription():
    """ run() без subscribe — понятная ошибка вместо зависшего цикла """
    consumer = AsyncConsumer(make_config())

    with pytest.raises(KafkaConsumeError):
        await consumer.run(lambda message: None)


async def test_run__raises_without_dlq():
    """ Ретраи исчерпаны, DLQ не настроен — KafkaProcessError без коммита """
    FakeAIOConsumer.next_queue = [FakeMessage(offset=7)]
    consumer, instance = await start_consumer(make_config(max_retries=1))

    async def handler(message):
        raise ValueError('bad payload')

    with pytest.raises(KafkaProcessError):
        await consumer.run(handler)

    assert instance.commits == []
    health = consumer.health()
    assert health['failed'] == 2
    assert health['last_error'] == 'bad payload'


async def test_run__dlq_preserves_message():
    """ После ретраев сообщение уходит в DLQ с key/value и заголовками об источнике """
    message = FakeMessage(value=b'{"a": 1}', key=b'key-1', partition=2, offset=41)
    FakeAIOConsumer.next_queue = [message]
    consumer, instance = await start_consumer(
        make_config(max_retries=1, dead_letter_topic='logs-dlq'),
    )

    async def handler(message_to_process):
        raise ValueError('bad payload')

    await consumer.run(handler)

    producer = FakeSyncProducer.instances[0]
    assert producer.config.enable_idempotence is False
    call = producer.calls[0]
    assert call['topic'] == 'logs-dlq'
    assert call['data'] == b'{"a": 1}'
    assert call['key'] == b'key-1'
    assert call['headers'] == {
        'orig_topic': 'events',
        'orig_partition': '2',
        'orig_offset': '41',
        'error': 'bad payload',
    }
    assert [commit['message'] for commit in instance.commits] == [None]
    health = consumer.health()
    assert health['dead_lettered'] == 1
    assert health['processed'] == 0


async def test_run__dlq_send_failure():
    """ Ошибка отправки в DLQ — KafkaProcessError, offset не коммитится """
    FakeSyncProducer.fail_with = RuntimeError('delivery timeout')
    FakeAIOConsumer.next_queue = [FakeMessage()]
    consumer, instance = await start_consumer(
        make_config(max_retries=0, dead_letter_topic='logs-dlq'),
    )

    async def handler(message):
        raise ValueError('bad payload')

    with pytest.raises(KafkaProcessError):
        await consumer.run(handler)

    assert instance.commits == []
    assert consumer.health()['dead_lettered'] == 0


async def test_run__after_close():
    """ После close запуск цикла запрещен """
    consumer, _ = await start_consumer(make_config())
    await consumer.close()

    with pytest.raises(KafkaShutdownError):
        await consumer.run(lambda message: None)


async def test_commit__after_close():
    """ После close коммит запрещен """
    consumer, _ = await start_consumer(make_config())
    await consumer.close()

    with pytest.raises(KafkaShutdownError):
        await consumer.commit()


async def test_close__idempotent():
    """ close идемпотентен: отписка и закрытие однократны, закрывается DLQ-продюсер """
    consumer, instance = await start_consumer(make_config(dead_letter_topic='logs-dlq'))
    producer = FakeSyncProducer.instances[0]

    await consumer.close()
    await consumer.close()

    assert instance.unsubscribe_calls == 1
    assert instance.close_calls == 1
    assert producer.close_calls == 1
    assert consumer.is_started is False
    assert consumer.health()['healthy'] is False


async def test_close__before_start():
    """ close() до старта просто помечает консьюмер остановленным """
    consumer = AsyncConsumer(make_config())

    await consumer.close()

    assert FakeAIOConsumer.instances == []
    assert consumer.health()['healthy'] is False


async def test_subscribe__default_callbacks_log_partitions():
    """ Дефолтные async on_assign/on_revoke логируют партиции """
    logger = RecordingLogger()
    consumer, instance = await start_consumer(make_config(), logger=logger)
    tp = SimpleNamespace(topic='events', partition=3)

    await instance.subscribe_calls[0]['on_assign'](consumer, [tp])
    await instance.subscribe_calls[0]['on_revoke'](consumer, [tp])

    assert any('Получены партиции: events:3' in msg for level, msg in logger.messages)
    assert any('Отданы партиции: events:3' in msg for level, msg in logger.messages)


async def test_subscribe__sync_custom_callback_wrapped():
    """ Синхронный пользовательский колбэк обертывается в корутину """
    received = []

    def on_assign(consumer, partitions):
        received.append(partitions)

    consumer = AsyncConsumer(make_config())
    await consumer.subscribe(['events'], on_assign=on_assign)

    call = FakeAIOConsumer.instances[0].subscribe_calls[0]
    assert call['on_assign'] is not on_assign
    await call['on_assign'](consumer, [])
    assert received == [[]]


async def test_error_cb__logs_and_sets_last_error():
    """ error_cb логирует ошибку librdkafka и запоминает ее в health """
    logger = RecordingLogger()
    consumer, instance = await start_consumer(make_config(), logger=logger)

    await instance.conf['error_cb'](FakeError(20, 'Group coordinator down'))

    assert any('Group coordinator down' in msg for level, msg in logger.messages)
    assert consumer.health()['last_error'] == 'Group coordinator down'


@pytest.mark.parametrize('code', [KafkaError._AUTHENTICATION, KafkaError._ALL_BROKERS_DOWN])
async def test_error_cb__fatal_code_raises(code):
    """ Фатальные ошибки подключения всплывают из async error_cb """
    _, instance = await start_consumer(make_config())

    with pytest.raises(KafkaConsumeError):
        await instance.conf['error_cb'](FakeError(code, 'fatal error'))


async def test_run__fatal_error_from_consume_raises():
    """ Фатальная ошибка из error_cb завершает run(): raise идет через consume() """
    consumer, instance = await start_consumer(make_config())
    instance.poll_error = FakeError(KafkaError._ALL_BROKERS_DOWN, 'All brokers down')

    with pytest.raises(KafkaConsumeError):
        await consumer.run(lambda message: None)

    assert consumer.health()['last_error'] == 'All brokers down'
    assert instance.commits == []


async def test_health__initial():
    """ health до старта: включен, не запущен, счетчики нулевые """
    consumer = AsyncConsumer(make_config())

    assert consumer.health() == {
        'healthy': True,
        'enabled': True,
        'started': False,
        'consumed': 0,
        'processed': 0,
        'failed': 0,
        'retried': 0,
        'dead_lettered': 0,
        'committed': 0,
        'last_error': None,
    }
