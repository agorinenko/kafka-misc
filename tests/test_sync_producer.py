from unittest.mock import ANY

import pytest
from confluent_kafka import KafkaError, KafkaException

from kafka_misc.config import KafkaConfig
from kafka_misc.errors import KafkaConfigError, KafkaDeliveryError, KafkaShutdownError
from kafka_misc.producer import (
    DEFAULT_POLL_INTERVAL_SEC,
    SyncProducer,
    init_default_sync_producer,
    send_message,
    send_message_with_ask,
    shutdown_default_sync_producer,
)
from kafka_misc.testing import FakeError, FakeSyncProducer


@pytest.fixture
def fake_producer_class(mocker):
    """ Подменяет confluent_kafka.Producer """
    return mocker.patch('kafka_misc.producer.Producer')


@pytest.fixture
def producer(fake_producer_class):
    """ Синхронный продюсер с валидной конфигурацией """
    return SyncProducer(KafkaConfig(bootstrap_servers='kafka:9092'))


@pytest.fixture(autouse=True)
def cleanup_default_producer():
    """ Сбрасывает продюсер по умолчанию после теста """
    yield
    shutdown_default_sync_producer()


def test_start__lazy(producer, fake_producer_class):
    """ Producer создается при первой отправке и переиспользуется """
    assert fake_producer_class.call_count == 0

    producer.send('events', {'event': 'one'})
    producer.send('events', {'event': 'two'})

    assert fake_producer_class.call_count == 1


def test_start__conf(producer, fake_producer_class):
    """ Producer получает конфигурацию из build_producer_conf """
    producer.send('events', {'event': 'one'})

    conf = fake_producer_class.call_args.args[0]

    assert conf['bootstrap.servers'] == 'kafka:9092'
    assert conf['security.protocol'] == 'PLAINTEXT'
    assert 'queue.buffering.max.kbytes' in conf


def test_start__invalid_config():
    """ Невалидная конфигурация отклоняется при старте """
    producer = SyncProducer(KafkaConfig())

    with pytest.raises(KafkaConfigError):
        producer.start()


def test_send__payload(producer, fake_producer_class):
    """ Сообщение кодируется в JSON/utf-8; key и headers передаются в produce """
    producer.send('events', {'event': 'paid'}, key='key-1', headers={'request_id': 'req-1'})

    fake_producer_class.return_value.produce.assert_called_once_with(
        'events',
        b'{"event": "paid"}',
        key='key-1',
        headers={'request_id': 'req-1'},
        callback=ANY,
    )
    fake_producer_class.return_value.poll.assert_called_once_with(0)


def test_send__empty_topic(producer):
    """ Пустой topic — ошибка значения """
    with pytest.raises(ValueError):
        producer.send('', {'event': 'paid'})


def test_send__after_close(producer):
    """ После close отправка запрещена """
    producer.close()

    with pytest.raises(KafkaShutdownError):
        producer.send('events', {'event': 'paid'})


def test_send__produce_error(producer, fake_producer_class):
    """ Ошибка produce оборачивается в KafkaDeliveryError с кодом KafkaError """
    fake_producer_class.return_value.produce.side_effect = KafkaException(
        KafkaError(KafkaError.UNKNOWN_TOPIC_OR_PART)
    )

    with pytest.raises(KafkaDeliveryError) as ex_info:
        producer.send('events', {'event': 'paid'})

    assert ex_info.value.code == 'UNKNOWN_TOPIC_OR_PART'


def test_send__buffer_error(producer, fake_producer_class):
    """ Переполнение буфера локальной очереди — KafkaDeliveryError без кода """
    fake_producer_class.return_value.produce.side_effect = BufferError('Local: Queue full')

    with pytest.raises(KafkaDeliveryError) as ex_info:
        producer.send('events', {'event': 'paid'})

    assert ex_info.value.code is None


def test_send_and_wait__success(producer, fake_producer_class):
    """ send_and_wait возвращает сообщение после подтверждения доставки """
    message = object()
    fake_producer_class.return_value.produce.side_effect = (
        lambda *args, callback, **kwargs: callback(None, message)
    )

    result = producer.send_and_wait('events', {'event': 'paid'})

    assert result is message
    health = producer.health()
    assert health['sent'] == 1
    assert health['delivered'] == 1
    assert health['failed'] == 0
    assert health['last_error'] is None


def test_send_and_wait__error(producer, fake_producer_class):
    """ Ошибка доставки пробрасывается как KafkaDeliveryError с кодом librdkafka """
    error = FakeError('_ALL_BROKERS_DOWN', 'delivery failed')
    fake_producer_class.return_value.produce.side_effect = (
        lambda *args, callback, **kwargs: callback(error, None)
    )

    with pytest.raises(KafkaDeliveryError) as ex_info:
        producer.send_and_wait('events', {'event': 'paid'})

    assert ex_info.value.code == '_ALL_BROKERS_DOWN'
    health = producer.health()
    assert health['failed'] == 1
    assert 'delivery failed' in health['last_error']


def test_send_and_wait__error_without_code(producer, fake_producer_class):
    """ Ошибка без code(): поле code остаётся None """
    fake_producer_class.return_value.produce.side_effect = (
        lambda *args, callback, **kwargs: callback(RuntimeError('delivery failed'), None)
    )

    with pytest.raises(KafkaDeliveryError) as ex_info:
        producer.send_and_wait('events', {'event': 'paid'})

    assert ex_info.value.code is None


def test_send_and_wait__error_kafka_name(producer, fake_producer_class):
    """ У KafkaError код берётся по символическому имени, а не по номеру """
    error = KafkaError(KafkaError.UNKNOWN_TOPIC_OR_PART)
    fake_producer_class.return_value.produce.side_effect = (
        lambda *args, callback, **kwargs: callback(error, None)
    )

    with pytest.raises(KafkaDeliveryError) as ex_info:
        producer.send_and_wait('events', {'event': 'paid'})

    assert ex_info.value.code == 'UNKNOWN_TOPIC_OR_PART'


def test_send_and_wait__timeout(producer, fake_producer_class):
    """ Без подтверждения ожидание ограничено таймаутом """
    with pytest.raises(KafkaDeliveryError):
        producer.send_and_wait('events', {'event': 'paid'}, timeout=0.01)

    poll_timeout = fake_producer_class.return_value.poll.call_args.args[0]

    assert 0 < poll_timeout <= DEFAULT_POLL_INTERVAL_SEC


def test_close__idempotent(producer, fake_producer_class):
    """ close идемпотентен и отправляет накопленные сообщения с таймаутом """
    producer.send('events', {'event': 'paid'})

    producer.close()
    producer.close()

    fake_producer_class.return_value.flush.assert_called_once_with(timeout=30.0)
    assert producer.is_started is False


def test_health__initial(producer):
    """ health до старта: включен, не запущен, счетчики нулевые """
    assert producer.health() == {
        'healthy': True,
        'enabled': True,
        'started': False,
        'sent': 0,
        'delivered': 0,
        'failed': 0,
        'last_error': None,
    }


def test_health__after_close(producer):
    """ После close health нездоров """
    producer.close()

    health = producer.health()
    assert health['healthy'] is False
    assert health['started'] is False


def test_default__disabled():
    """ Без bootstrap продюсер по умолчанию не создается """
    assert init_default_sync_producer(KafkaConfig()) is None
    assert send_message('events', {'event': 'paid'}) is False
    assert send_message_with_ask('events', {'event': 'paid'}) is False


def test_default__init_idempotent(fake_producer_class):
    """ Повторная инициализация возвращает тот же экземпляр """
    config = KafkaConfig(bootstrap_servers='kafka:9092')

    first = init_default_sync_producer(config)
    second = init_default_sync_producer(config)

    assert first is not None
    assert first is second


def test_default__send(fake_producer_class):
    """ send_message отправляет через продюсер по умолчанию """
    init_default_sync_producer(KafkaConfig(bootstrap_servers='kafka:9092'))

    assert send_message('events', {'event': 'paid'}, key='key-1', headers={'a': 'b'}) is True

    fake_producer_class.return_value.produce.assert_called_once()


def test_default__send_and_wait(fake_producer_class):
    """ send_message_with_ask ждет подтверждения через продюсер по умолчанию """
    message = object()
    fake_producer_class.return_value.produce.side_effect = (
        lambda *args, callback, **kwargs: callback(None, message)
    )
    init_default_sync_producer(KafkaConfig(bootstrap_servers='kafka:9092'))

    assert send_message_with_ask('events', {'event': 'paid'}) is True


def test_default__shutdown(fake_producer_class):
    """ После shutdown отправка через продюсер по умолчанию недоступна """
    init_default_sync_producer(KafkaConfig(bootstrap_servers='kafka:9092'))
    send_message('events', {'event': 'paid'})

    shutdown_default_sync_producer()

    assert send_message('events', {'event': 'paid'}) is False
    fake_producer_class.return_value.flush.assert_called_once_with(timeout=30.0)


def test_fake_sync_producer__send():
    """ FakeSyncProducer.send записывает вызов, fail_with пробрасывается """
    FakeSyncProducer.instances = []
    producer = FakeSyncProducer(None)

    producer.send('events', {'event': 'paid'}, key='key-1', headers={'a': 'b'})

    assert producer.calls == [
        {'topic': 'events', 'data': {'event': 'paid'}, 'key': 'key-1', 'headers': {'a': 'b'}},
    ]

    producer.fail_with = RuntimeError('delivery failed')
    with pytest.raises(RuntimeError, match='delivery failed'):
        producer.send('events', {'event': 'paid'})
