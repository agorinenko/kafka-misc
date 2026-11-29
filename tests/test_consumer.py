from types import SimpleNamespace

import pytest
from confluent_kafka import KafkaError

from kafka_misc.config import KafkaConfig
from kafka_misc.consumer import SyncConsumer
from kafka_misc.errors import (
    KafkaConsumeError,
    KafkaConfigError,
    KafkaProcessError,
    KafkaShutdownError,
)


class FakeError:
    """ Ошибка librdkafka в тестовом сообщении """

    def __init__(self, code, text='error'):
        self._code = code
        self._text = text

    def code(self):
        return self._code

    def __str__(self):
        return self._text


class FakeMessage:
    """ confluent_kafka.Message для тестов """

    def __init__(self, value=b'{"a": 1}', key=b'key-1', topic='events',
                 partition=2, offset=41, error=None):
        self._value = value
        self._key = key
        self._topic = topic
        self._partition = partition
        self._offset = offset
        self._error = error

    def error(self):
        return self._error

    def topic(self):
        return self._topic

    def partition(self):
        return self._partition

    def offset(self):
        return self._offset

    def key(self):
        return self._key

    def value(self):
        return self._value


class FakeConsumer:
    """ Заглушка confluent_kafka.Consumer для тестов

    poll отдает сообщения из queue; на пустой очереди вызывает stop_cb —
    run() завершается детерминированно, без потоков. poll_error имитирует
    вызов error_cb из poll(), как это делает librdkafka.
    """

    instances = []
    next_queue = []

    def __init__(self, conf, **kwargs):
        self.conf = conf
        self.kwargs = kwargs
        self.queue = list(FakeConsumer.next_queue)
        self.subscribe_calls = []
        self.poll_timeouts = []
        self.commits = []
        self.unsubscribe_calls = 0
        self.close_calls = 0
        self.stop_cb = None
        self.poll_error = None
        FakeConsumer.instances.append(self)

    def subscribe(self, topics, on_assign=None, on_revoke=None):
        self.subscribe_calls.append({
            'topics': topics,
            'on_assign': on_assign,
            'on_revoke': on_revoke,
        })

    def poll(self, timeout):
        self.poll_timeouts.append(timeout)
        if self.poll_error is not None:
            self.kwargs['error_cb'](self.poll_error)
        if self.queue:
            return self.queue.pop(0)
        if self.stop_cb is not None:
            self.stop_cb()
        return None

    def commit(self, message=None, asynchronous=False):
        self.commits.append({'message': message, 'asynchronous': asynchronous})

    def unsubscribe(self):
        self.unsubscribe_calls += 1

    def close(self):
        self.close_calls += 1


class FakeSyncProducer:
    """ Заглушка SyncProducer для DLQ """

    instances = []
    fail_with = None

    def __init__(self, config, **kwargs):
        self.config = config
        self.kwargs = kwargs
        self.calls = []
        self.close_calls = 0
        FakeSyncProducer.instances.append(self)

    def send_and_wait(self, topic, data, *, key=None, headers=None, timeout=None):
        if self.fail_with is not None:
            raise self.fail_with
        self.calls.append({
            'topic': topic,
            'data': data,
            'key': key,
            'headers': headers,
        })

    def close(self):
        self.close_calls += 1


class RecordingLogger:
    """ Логгер-заглушка, собирает записи в список """

    def __init__(self):
        self.messages = []

    def _record(self, level, msg, args):
        self.messages.append((level, msg % args if args else msg))

    def debug(self, msg, *args):
        self._record('debug', msg, args)

    def info(self, msg, *args):
        self._record('info', msg, args)

    def error(self, msg, *args):
        self._record('error', msg, args)


@pytest.fixture(autouse=True)
def fake_kafka(mocker):
    """ Подменяет Consumer и SyncProducer, сбрасывает состояние заглушек """
    FakeConsumer.instances = []
    FakeConsumer.next_queue = []
    FakeSyncProducer.instances = []
    FakeSyncProducer.fail_with = None
    mocker.patch('kafka_misc.consumer.Consumer', FakeConsumer)
    mocker.patch('kafka_misc.consumer.SyncProducer', FakeSyncProducer)


def make_config(**kwargs) -> KafkaConfig:
    """ Конфигурация консьюмера с короткими паузами для тестов """
    values = {
        'bootstrap_servers': 'kafka:9092',
        'group_id': 'logs-group',
        'poll_timeout': 0.01,
        'max_retries': 2,
        'retry_delay': 0.0,
    }
    values.update(kwargs)
    return KafkaConfig(**values)


def start_consumer(config: KafkaConfig, topics=('events',), logger=None):
    """ Создает и подписывает консьюмер, подключает авто-остановку на пустой очереди """
    consumer = SyncConsumer(config, logger=logger)
    consumer.subscribe(list(topics))
    instance = FakeConsumer.instances[-1]
    instance.stop_cb = consumer.stop
    return consumer, instance


def test_start__lazy_one_instance():
    """ Повторная подписка не создает второй клиент librdkafka """
    consumer, instance = start_consumer(make_config())
    consumer.subscribe(['other'])

    assert len(FakeConsumer.instances) == 1
    assert consumer.is_started is True
    assert instance.subscribe_calls[1]['topics'] == ['other']


def test_start__conf_and_error_cb():
    """ Консьюмер получает group-конфигурацию и error_cb """
    _, instance = start_consumer(make_config())

    assert instance.conf['group.id'] == 'logs-group'
    assert instance.conf['enable.auto.commit'] is False
    assert callable(instance.kwargs['error_cb'])


def test_start__requires_group_id():
    """ Конфигурация без group_id отклоняется при старте """
    consumer = SyncConsumer(make_config(group_id=''))

    with pytest.raises(KafkaConfigError):
        consumer.subscribe(['events'])

    assert FakeConsumer.instances == []


def test_subscribe__empty_topics():
    """ Пустой список топиков — ValueError, консьюмер не запускается """
    consumer = SyncConsumer(make_config())

    with pytest.raises(ValueError):
        consumer.subscribe([])

    assert FakeConsumer.instances == []


def test_run__poll_timeout_seconds():
    """ poll_timeout передается в poll в секундах """
    consumer, instance = start_consumer(make_config(poll_timeout=0.25))

    consumer.run(lambda message: None)

    assert instance.poll_timeouts[0] == 0.25


def test_run__processes_then_commits():
    """ Commit только после успешного handler, по одному сообщению """
    first = FakeMessage(offset=1)
    second = FakeMessage(offset=2)
    FakeConsumer.next_queue = [first, second]
    consumer, instance = start_consumer(make_config())
    handled = []

    consumer.run(handled.append)

    assert handled == [first, second]
    assert [call['message'] for call in instance.commits] == [first, second]
    assert all(call['asynchronous'] is False for call in instance.commits)
    assert FakeSyncProducer.instances == []
    health = consumer.health()
    assert health['consumed'] == 2
    assert health['processed'] == 2
    assert health['committed'] == 2


def test_run__retries_then_success():
    """ Ошибки handler повторяются до max_retries ретраев включительно """
    FakeConsumer.next_queue = [FakeMessage()]
    consumer, instance = start_consumer(make_config(max_retries=2))
    state = {'calls': 0}

    def handler(message):
        state['calls'] += 1
        if state['calls'] < 3:
            raise RuntimeError('temporary')

    consumer.run(handler)

    assert state['calls'] == 3
    assert len(instance.commits) == 1
    health = consumer.health()
    assert health['retried'] == 2
    assert health['failed'] == 2
    assert health['processed'] == 1


def test_run__stop_during_retry_wait():
    """ stop() во время паузы ретрая завершает цикл без коммита offset """
    FakeConsumer.next_queue = [FakeMessage()]
    consumer, instance = start_consumer(make_config(max_retries=5, retry_delay=10.0))

    def handler(message):
        consumer.stop()
        raise RuntimeError('temporary')

    consumer.run(handler)

    assert instance.commits == []
    health = consumer.health()
    assert health['failed'] == 1
    assert health['retried'] == 0
    assert health['processed'] == 0


def test_run__eof_skipped():
    """ Событие EOF не считается сообщением: ни handler, ни commit """
    FakeConsumer.next_queue = [FakeMessage(error=FakeError(KafkaError._PARTITION_EOF))]
    consumer, instance = start_consumer(make_config())
    handled = []

    consumer.run(handled.append)

    assert handled == []
    assert instance.commits == []
    assert consumer.health()['consumed'] == 0


def test_run__unknown_topic_skipped():
    """ Транзиентная ошибка отсутствующего топика пропускается до создания топика """
    FakeConsumer.next_queue = [FakeMessage(error=FakeError(KafkaError.UNKNOWN_TOPIC_OR_PART))]
    consumer, instance = start_consumer(make_config())
    handled = []

    consumer.run(handled.append)

    assert handled == []
    assert instance.commits == []
    assert consumer.health()['consumed'] == 0


def test_run__error_raises_consume_error():
    """ Ошибка чтения из librdkafka — фатальный KafkaConsumeError """
    FakeConsumer.next_queue = [FakeMessage(error=FakeError(8, 'Broker down'))]
    consumer, instance = start_consumer(make_config())

    with pytest.raises(KafkaConsumeError):
        consumer.run(lambda message: None)

    assert instance.commits == []


def test_run__without_subscription():
    """ run() без subscribe — понятная ошибка вместо зависшего цикла """
    consumer = SyncConsumer(make_config())

    with pytest.raises(KafkaConsumeError):
        consumer.run(lambda message: None)


def test_run__raises_without_dlq():
    """ Ретраи исчерпаны, DLQ не настроен — KafkaProcessError без коммита """
    FakeConsumer.next_queue = [FakeMessage(offset=7)]
    consumer, instance = start_consumer(make_config(max_retries=1))

    def handler(message):
        raise ValueError('bad payload')

    with pytest.raises(KafkaProcessError):
        consumer.run(handler)

    assert instance.commits == []
    health = consumer.health()
    assert health['failed'] == 2
    assert health['last_error'] == 'bad payload'


def test_run__dlq_preserves_message():
    """ После ретраев сообщение уходит в DLQ с key/value и заголовками об источнике """
    message = FakeMessage(value=b'{"a": 1}', key=b'key-1', partition=2, offset=41)
    FakeConsumer.next_queue = [message]
    consumer, instance = start_consumer(make_config(max_retries=1, dead_letter_topic='logs-dlq'))

    def handler(msg):
        raise ValueError('bad payload')

    consumer.run(handler)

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
    assert [commit['message'] for commit in instance.commits] == [message]
    health = consumer.health()
    assert health['dead_lettered'] == 1
    assert health['processed'] == 0
    assert health['committed'] == 1


def test_run__dlq_send_failure():
    """ Ошибка отправки в DLQ — KafkaProcessError, offset не коммитится """
    FakeSyncProducer.fail_with = RuntimeError('delivery timeout')
    FakeConsumer.next_queue = [FakeMessage()]
    consumer, instance = start_consumer(make_config(max_retries=0, dead_letter_topic='logs-dlq'))

    def handler(message):
        raise ValueError('bad payload')

    with pytest.raises(KafkaProcessError):
        consumer.run(handler)

    assert instance.commits == []
    assert consumer.health()['dead_lettered'] == 0


def test_run__after_close():
    """ После close запуск цикла запрещен """
    consumer, _ = start_consumer(make_config())
    consumer.close()

    with pytest.raises(KafkaShutdownError):
        consumer.run(lambda message: None)


def test_commit__after_close():
    """ После close коммит запрещен """
    consumer, _ = start_consumer(make_config())
    consumer.close()

    with pytest.raises(KafkaShutdownError):
        consumer.commit()


def test_close__idempotent():
    """ close идемпотентен: отписка и закрытие однократны, закрывается DLQ-продюсер """
    consumer, instance = start_consumer(make_config(dead_letter_topic='logs-dlq'))
    producer = FakeSyncProducer.instances[0]

    consumer.close()
    consumer.close()

    assert instance.unsubscribe_calls == 1
    assert instance.close_calls == 1
    assert producer.close_calls == 1
    assert consumer.is_started is False
    assert consumer.health()['healthy'] is False


def test_close__before_start():
    """ close() до старта просто помечает консьюмер остановленным """
    consumer = SyncConsumer(make_config())

    consumer.close()

    assert FakeConsumer.instances == []
    assert consumer.health()['healthy'] is False


def test_subscribe__default_callbacks_log_partitions():
    """ Дефолтные on_assign/on_revoke логируют партиции """
    logger = RecordingLogger()
    consumer, instance = start_consumer(make_config(), logger=logger)
    tp = SimpleNamespace(topic='events', partition=3)
    instance.subscribe_calls[0]['on_assign'](consumer, [tp])
    instance.subscribe_calls[0]['on_revoke'](consumer, [tp])

    assert any('Получены партиции: events:3' in msg for level, msg in logger.messages)
    assert any('Отданы партиции: events:3' in msg for level, msg in logger.messages)


def test_subscribe__custom_callbacks_passed_through():
    """ Пользовательские колбэки ребаланса передаются в subscribe """
    def on_assign(consumer, partitions):
        pass

    def on_revoke(consumer, partitions):
        pass

    consumer = SyncConsumer(make_config())
    consumer.subscribe(['events'], on_assign=on_assign, on_revoke=on_revoke)

    call = FakeConsumer.instances[0].subscribe_calls[0]
    assert call['on_assign'] is on_assign
    assert call['on_revoke'] is on_revoke


def test_error_cb__logs_and_sets_last_error():
    """ error_cb логирует ошибку librdkafka и запоминает ее в health """
    logger = RecordingLogger()
    consumer, instance = start_consumer(make_config(), logger=logger)

    instance.kwargs['error_cb'](FakeError(20, 'Group coordinator down'))

    assert any('Group coordinator down' in msg for level, msg in logger.messages)
    assert consumer.health()['last_error'] == 'Group coordinator down'


@pytest.mark.parametrize('code', [KafkaError._AUTHENTICATION, KafkaError._ALL_BROKERS_DOWN])
def test_error_cb__fatal_code_raises(code):
    """ Фатальные ошибки подключения всплывают из error_cb вместо тихого лога """
    _, instance = start_consumer(make_config())

    with pytest.raises(KafkaConsumeError):
        instance.kwargs['error_cb'](FakeError(code, 'fatal error'))


def test_run__fatal_error_from_poll_raises():
    """ Фатальная ошибка из error_cb завершает run(): исключение идет через poll() """
    consumer, instance = start_consumer(make_config())
    instance.poll_error = FakeError(KafkaError._ALL_BROKERS_DOWN, 'All brokers down')

    with pytest.raises(KafkaConsumeError):
        consumer.run(lambda message: None)

    assert consumer.health()['last_error'] == 'All brokers down'
    assert instance.commits == []


def test_health__initial():
    """ health до старта: включен, не запущен, счетчики нулевые """
    consumer = SyncConsumer(make_config())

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
