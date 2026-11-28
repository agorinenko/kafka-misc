import asyncio

import pytest

from kafka_misc.config import KafkaConfig
from kafka_misc.errors import KafkaConfigError, KafkaDeliveryError, KafkaShutdownError
from kafka_misc.producer import (
    AsyncProducer,
    asend_message,
    asend_message_with_ask,
    init_default_producer,
    shutdown_default_producer,
)


class FakeAIOProducer:
    """ Заглушка confluent_kafka.aio.AIOProducer для тестов """

    instances = []
    next_message = None
    next_error = None
    next_resolved = True

    def __init__(self, conf, **kwargs):
        self.conf = conf
        self.kwargs = kwargs
        self.produce_calls = []
        self.flush_calls = []
        self.close_calls = 0
        self.pending = 0
        self.last_future = None
        self.message = FakeAIOProducer.next_message
        self.fail_with = FakeAIOProducer.next_error
        self.resolved = FakeAIOProducer.next_resolved
        FakeAIOProducer.instances.append(self)

    async def produce(self, topic, value=None, key=None, **kwargs):
        self.produce_calls.append({
            'topic': topic,
            'value': value,
            'key': key,
            'kwargs': kwargs,
        })
        future = asyncio.get_running_loop().create_future()
        self.last_future = future

        if not self.resolved:
            return future
        if self.fail_with is not None:
            future.set_exception(self.fail_with)
        else:
            future.set_result(self.message)

        return future

    async def flush(self, timeout=-1):
        self.flush_calls.append(timeout)
        return 0

    async def close(self):
        self.close_calls += 1

    def __len__(self):
        return self.pending


@pytest.fixture
def fake_aio_producer(mocker):
    """ Подменяет confluent_kafka.aio.AIOProducer """
    FakeAIOProducer.instances = []
    FakeAIOProducer.next_message = None
    FakeAIOProducer.next_error = None
    FakeAIOProducer.next_resolved = True
    mocker.patch('kafka_misc.producer.AIOProducer', FakeAIOProducer)

    return FakeAIOProducer


@pytest.fixture
def producer(fake_aio_producer):
    """ Асинхронный продюсер с валидной конфигурацией """
    return AsyncProducer(KafkaConfig(bootstrap_servers='kafka:9092'))


@pytest.fixture(autouse=True)
async def cleanup_default_producer():
    """ Сбрасывает асинхронный продюсер по умолчанию после теста """
    yield
    await shutdown_default_producer()


async def test_start__lazy_one_instance(producer, fake_aio_producer):
    """ Конкурентные отправки создают один AIOProducer """
    await asyncio.gather(
        producer.send('events', {'event': 'one'}),
        producer.send('events', {'event': 'two'}),
        producer.send('events', {'event': 'three'}),
    )

    assert len(fake_aio_producer.instances) == 1
    assert producer.is_started is True


async def test_start__conf(producer, fake_aio_producer):
    """ AIOProducer получает конфиг и параметры батча из KafkaConfig """
    await producer.send('events', {'event': 'one'})

    instance = fake_aio_producer.instances[0]
    assert instance.conf['bootstrap.servers'] == 'kafka:9092'
    assert instance.conf['security.protocol'] == 'PLAINTEXT'
    assert instance.kwargs == {
        'max_workers': 4,
        'batch_size': 1000,
        'buffer_timeout': 1.0,
    }


async def test_start__invalid_config():
    """ Невалидная конфигурация отклоняется при старте """
    producer = AsyncProducer(KafkaConfig())

    with pytest.raises(KafkaConfigError):
        await producer.start()


async def test_send__payload(producer, fake_aio_producer):
    """ Сообщение кодируется в JSON/utf-8; topic и key передаются в produce """
    await producer.send('events', {'event': 'paid'}, key='key-1')

    call = fake_aio_producer.instances[0].produce_calls[0]
    assert call['topic'] == 'events'
    assert call['value'] == b'{"event": "paid"}'
    assert call['key'] == 'key-1'
    assert call['kwargs'] == {}


async def test_send__headers_not_supported(producer):
    """ headers отклоняются: AIOProducer их не поддерживает """
    with pytest.raises(ValueError, match='headers'):
        await producer.send('events', {'event': 'paid'}, headers={'request_id': 'req-1'})


async def test_send__empty_topic(producer):
    """ Пустой topic — ошибка значения """
    with pytest.raises(ValueError):
        await producer.send('', {'event': 'paid'})


async def test_send__after_close(producer):
    """ После close отправка запрещена """
    await producer.close()

    with pytest.raises(KafkaShutdownError):
        await producer.send('events', {'event': 'paid'})


async def test_send_and_wait__success(producer, fake_aio_producer):
    """ send_and_wait возвращает сообщение после подтверждения доставки """
    message = object()
    fake_aio_producer.next_message = message

    result = await producer.send_and_wait('events', {'event': 'paid'})
    await asyncio.sleep(0)

    assert result is message
    health = producer.health()
    assert health['sent'] == 1
    assert health['delivered'] == 1
    assert health['failed'] == 0
    assert health['last_error'] is None


async def test_send_and_wait__error(producer, fake_aio_producer):
    """ Ошибка доставки пробрасывается как KafkaDeliveryError """
    fake_aio_producer.next_error = RuntimeError('delivery failed')

    with pytest.raises(KafkaDeliveryError):
        await producer.send_and_wait('events', {'event': 'paid'})

    await asyncio.sleep(0)
    health = producer.health()
    assert health['failed'] == 1
    assert 'delivery failed' in health['last_error']


async def test_send_and_wait__timeout(producer, fake_aio_producer):
    """ Без подтверждения ожидание ограничено таймаутом, future не отменяется """
    fake_aio_producer.next_resolved = False

    with pytest.raises(KafkaDeliveryError):
        await producer.send_and_wait('events', {'event': 'paid'}, timeout=0.01)

    instance = fake_aio_producer.instances[0]
    assert instance.last_future.cancelled() is False


async def test_send_and_wait__late_delivery_counted(producer, fake_aio_producer):
    """ Отчёт о доставке после таймаута ожидания всё равно завершает future и health """
    fake_aio_producer.next_resolved = False

    with pytest.raises(KafkaDeliveryError):
        await producer.send_and_wait('events', {'event': 'paid'}, timeout=0.01)

    instance = fake_aio_producer.instances[0]
    instance.last_future.set_result(object())
    await asyncio.sleep(0)

    health = producer.health()
    assert health['delivered'] == 1
    assert health['failed'] == 0


async def test_flush__timeouts(producer, fake_aio_producer):
    """ flush передает явный таймаут или shutdown_timeout """
    await producer.send('events', {'event': 'paid'})
    instance = fake_aio_producer.instances[0]

    assert await producer.flush(1.5) == 0
    assert await producer.flush() == 0
    assert instance.flush_calls == [1.5, 30.0]


async def test_close__idempotent(producer, fake_aio_producer):
    """ close идемпотентен: flush с shutdown_timeout и однократное закрытие """
    await producer.send('events', {'event': 'paid'})
    instance = fake_aio_producer.instances[0]

    await producer.close()
    await producer.close()

    assert instance.flush_calls == [30.0]
    assert instance.close_calls == 1
    assert producer.is_started is False
    assert producer.health()['healthy'] is False


async def test_health__initial(producer):
    """ health до старта: включен, не запущен, счетчики нулевые """
    assert producer.health() == {
        'healthy': True,
        'enabled': True,
        'started': False,
        'sent': 0,
        'delivered': 0,
        'failed': 0,
        'pending': 0,
        'last_error': None,
    }


async def test_health__pending(producer, fake_aio_producer):
    """ health отдает размер буфера AIOProducer """
    await producer.send('events', {'event': 'paid'})
    fake_aio_producer.instances[0].pending = 3

    assert producer.health()['pending'] == 3


async def test_default__disabled():
    """ Без bootstrap продюсер по умолчанию не создается """
    assert init_default_producer(KafkaConfig()) is None
    assert await asend_message('events', {'event': 'paid'}) is False
    assert await asend_message_with_ask('events', {'event': 'paid'}) is False


async def test_default__init_idempotent(fake_aio_producer):
    """ Повторная инициализация возвращает тот же экземпляр """
    config = KafkaConfig(bootstrap_servers='kafka:9092')

    first = init_default_producer(config)
    second = init_default_producer(config)

    assert first is not None
    assert first is second


async def test_default__produce(fake_aio_producer):
    """ asend_message отправляет через продюсер по умолчанию """
    init_default_producer(KafkaConfig(bootstrap_servers='kafka:9092'))

    assert await asend_message('events', {'event': 'paid'}, key='key-1') is True

    assert len(fake_aio_producer.instances) == 1
    assert fake_aio_producer.instances[0].produce_calls[0]['key'] == 'key-1'


async def test_default__produce_and_wait(fake_aio_producer):
    """ asend_message_with_ask ждет подтверждения через продюсер по умолчанию """
    fake_aio_producer.next_message = object()
    init_default_producer(KafkaConfig(bootstrap_servers='kafka:9092'))

    assert await asend_message_with_ask('events', {'event': 'paid'}) is True


async def test_default__shutdown(fake_aio_producer):
    """ После shutdown отправка через продюсер по умолчанию недоступна """
    init_default_producer(KafkaConfig(bootstrap_servers='kafka:9092'))
    await asend_message('events', {'event': 'paid'})
    instance = fake_aio_producer.instances[0]

    await shutdown_default_producer()

    assert await asend_message('events', {'event': 'paid'}) is False
    assert instance.close_calls == 1
