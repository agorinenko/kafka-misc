"""Продюсеры Kafka: синхронный (confluent_kafka.Producer) и асинхронный (AIOProducer).

Синхронный продюсер работает в блокирующем коде, поддерживает headers и
подтверждение доставки через ограниченный poll-цикл.

Асинхронный продюсер работает в event loop и буферизует сообщения: AIOProducer
сам отправляет накопленный батч по batch_size или buffer_timeout. Подтверждение
доставки конкретного сообщения дает его delivery-future, глобальный flush() для
send_and_wait не требуется. Ограничение AIOProducer: headers не поддерживаются;
для сообщений с заголовками используется SyncProducer.

Сигналы и atexit не перехватываются: остановку выполняет вызывающая сторона
через close().
"""
import asyncio
import logging
import threading
import time
from collections.abc import Callable

from confluent_kafka import KafkaException, Producer
from confluent_kafka.aio import AIOProducer

from kafka_misc.config import KafkaConfig, build_producer_conf
from kafka_misc.errors import (
    KafkaDeliveryError,
    KafkaShutdownError,
    extract_error_code,
)
from kafka_misc.serde import encode_json

DEFAULT_LOGGER = logging.getLogger(__name__)

DEFAULT_POLL_INTERVAL_SEC = 0.1


class SyncProducer:
    """ Синхронный продюсер Kafka с ленивым стартом

    Счетчики health обновляются по delivery-колбэкам; отправка без ожидания
    подтверждения считается принятой librdkafka, но не доставленной.
    """

    def __init__(self, config: KafkaConfig, *, logger: logging.Logger | None = None):
        self.config = config
        self.logger = logger or DEFAULT_LOGGER

        self._lock = threading.Lock()
        self._stats_lock = threading.Lock()
        self._producer: Producer | None = None
        self._closed = False
        self._stats = {
            'sent': 0,
            'delivered': 0,
            'failed': 0,
            'last_error': None,
        }

    @property
    def is_started(self) -> bool:
        """ Создан ли клиент librdkafka """
        return self._producer is not None

    def start(self) -> None:
        """ Ленивая инициализация продюсера """
        with self._lock:
            if self._closed:
                raise KafkaShutdownError('Продюсер остановлен.')
            if self._producer is not None:
                return

            self.config.validate()
            self._producer = Producer(build_producer_conf(self.config))
            self.logger.debug('Синхронный продюсер Kafka инициализирован.')

    def send(self, topic: str, data: dict | list | str | bytes | None, *, key: str | None = None,
             headers: dict | None = None, callback: Callable | None = None) -> None:
        """ Отправка сообщения без ожидания подтверждения

        dict/list сериализуются в JSON; bytes/str/None передаются как есть.
        """
        if not topic:
            raise ValueError('Не задан topic для отправки сообщения.')
        if self._closed:
            raise KafkaShutdownError('Продюсер остановлен.')

        self.start()
        producer = self._producer
        if producer is None:
            raise KafkaShutdownError('Продюсер остановлен.')

        try:
            producer.produce(
                topic,
                encode_json(data),
                key=key,
                headers=headers,
                callback=self._delivery_callback(callback),
            )
        except KafkaException as ex:
            raise KafkaDeliveryError(str(ex), code=extract_error_code(ex)) from ex
        except BufferError as ex:
            raise KafkaDeliveryError(str(ex)) from ex

        producer.poll(0)

        with self._stats_lock:
            self._stats['sent'] += 1

    def send_and_wait(self, topic: str, data: dict | list | str | bytes | None, *,
                      key: str | None = None,
                      headers: dict | None = None, timeout: float | None = None):
        """ Отправка сообщения с ожиданием подтверждения доставки

        Ожидание ограничено timeout (по умолчанию delivery_timeout_sec) и
        монотонным дедлайном: цикл poll не может стать бесконечным.
        """
        timeout_sec = self.config.delivery_timeout_sec if timeout is None else timeout
        deadline = time.monotonic() + timeout_sec
        state = {'done': False, 'error': None, 'code': None, 'message': None}

        def on_delivery(err, message):
            state['done'] = True
            state['message'] = message
            state['error'] = err
            state['code'] = extract_error_code(err)

        self.send(topic, data, key=key, headers=headers, callback=on_delivery)

        producer = self._producer
        if producer is None:
            raise KafkaShutdownError('Продюсер остановлен.')

        while not state['done']:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise KafkaDeliveryError(
                    f'Не дождались подтверждения доставки за {timeout_sec} сек.'
                )
            producer.poll(min(DEFAULT_POLL_INTERVAL_SEC, remaining))

        if state['error'] is not None:
            raise KafkaDeliveryError(str(state['error']), code=state['code'])

        return state['message']

    def flush(self, timeout: float | None = None) -> int:
        """ Дожидается доставки накопленных сообщений """
        producer = self._producer
        if producer is None:
            return 0

        return producer.flush(
            timeout=self.config.shutdown_timeout if timeout is None else timeout,
        )

    def close(self) -> None:
        """ Корректное закрытие: дожидается доставки накопленных сообщений """
        with self._lock:
            if self._closed:
                return

            self._closed = True
            producer, self._producer = self._producer, None

        if producer is not None:
            producer.flush(timeout=self.config.shutdown_timeout)

    def health(self) -> dict:
        """ Состояние продюсера и счетчики доставки """
        with self._stats_lock:
            stats = dict(self._stats)

        return {
            'healthy': not self._closed,
            'enabled': self.config.is_enabled,
            'started': self.is_started,
            **stats,
        }

    def _delivery_callback(self, callback: Callable | None):
        """ Обновляет счетчики health и вызывает пользовательский колбэк """

        def on_delivery(err, message):
            with self._stats_lock:
                if err is not None:
                    self._stats['failed'] += 1
                    self._stats['last_error'] = str(err)
                else:
                    self._stats['delivered'] += 1

            if callback is not None:
                callback(err, message)

        return on_delivery


class AsyncProducer:
    """ Асинхронный продюсер Kafka с ленивым стартом

    Экземпляр привязан к event loop, в котором создан и используется.
    Счетчики health обновляются по delivery-future; отправка без ожидания
    считается принятой AIOProducer, но не доставленной.
    """

    def __init__(self, config: KafkaConfig, *, logger: logging.Logger | None = None):
        self.config = config
        self.logger = logger or DEFAULT_LOGGER

        self._lock = asyncio.Lock()
        self._producer: AIOProducer | None = None
        self._closed = False
        self._stats = {
            'sent': 0,
            'delivered': 0,
            'failed': 0,
            'last_error': None,
        }

    @property
    def is_started(self) -> bool:
        """ Создан ли клиент librdkafka """
        return self._producer is not None

    async def start(self) -> None:
        """ Ленивая инициализация продюсера """
        async with self._lock:
            if self._closed:
                raise KafkaShutdownError('Продюсер остановлен.')
            if self._producer is not None:
                return

            self.config.validate()
            self._producer = AIOProducer(
                build_producer_conf(self.config),
                max_workers=self.config.max_workers,
                batch_size=self.config.aio_batch_size,
                buffer_timeout=self.config.aio_buffer_timeout,
            )
            self.logger.debug('Асинхронный продюсер Kafka инициализирован.')

    async def send(self, topic: str, data: dict | list | str | bytes | None, *,
                   key: str | None = None,
                   headers: dict | None = None) -> asyncio.Future:
        """ Отправка сообщения без ожидания подтверждения

        Возвращает delivery-future AIOProducer. headers не поддерживаются и
        отклоняются с понятной ошибкой.
        """
        if headers:
            raise ValueError(
                'AIOProducer не поддерживает headers; используйте SyncProducer.'
            )
        if not topic:
            raise ValueError('Не задан topic для отправки сообщения.')
        if self._closed:
            raise KafkaShutdownError('Продюсер остановлен.')

        await self.start()
        producer = self._producer
        if producer is None:
            raise KafkaShutdownError('Продюсер остановлен.')

        future = await producer.produce(topic, encode_json(data), key=key)
        future.add_done_callback(self._delivery_callback)
        self._stats['sent'] += 1

        return future

    async def send_and_wait(self, topic: str, data: dict | list | str | bytes | None, *,
                            key: str | None = None,
                            timeout: float | None = None):
        """ Отправка сообщения с ожиданием подтверждения доставки

        Ожидание ограничено timeout (по умолчанию delivery_timeout_sec).
        Глобальный flush() не вызывается: AIOProducer отправляет буфер сам,
        поэтому ожидание не блокирует другие сообщения продюсера.

        Delivery-future не отменяется по таймауту (asyncio.wait вместо
        wait_for): отчёт о доставке может прийти позже и должен корректно
        завершить future и счетчики health.
        """
        future = await self.send(topic, data, key=key)
        timeout_sec = self.config.delivery_timeout_sec if timeout is None else timeout

        done, _ = await asyncio.wait({future}, timeout=timeout_sec)
        if not done:
            raise KafkaDeliveryError(
                f'Не дождались подтверждения доставки за {timeout_sec} сек.'
            )

        try:
            return future.result()
        except Exception as ex:  # pylint: disable=broad-except
            raise KafkaDeliveryError(str(ex), code=extract_error_code(ex)) from ex

    async def flush(self, timeout: float | None = None) -> int:
        """ Дожидается доставки накопленных сообщений """
        producer = self._producer
        if producer is None:
            return 0

        return await producer.flush(
            self.config.shutdown_timeout if timeout is None else timeout,
        )

    async def close(self) -> None:
        """ Корректное закрытие: дожидается доставки накопленных сообщений """
        async with self._lock:
            if self._closed:
                return

            self._closed = True
            producer, self._producer = self._producer, None

        if producer is not None:
            try:
                await producer.flush(timeout=self.config.shutdown_timeout)
            finally:
                await producer.close()

    def health(self) -> dict:
        """ Состояние продюсера и счетчики доставки """
        return {
            'healthy': not self._closed,
            'enabled': self.config.is_enabled,
            'started': self.is_started,
            'sent': self._stats['sent'],
            'delivered': self._stats['delivered'],
            'failed': self._stats['failed'],
            'pending': self._pending(),
            'last_error': self._stats['last_error'],
        }

    def _pending(self) -> int:
        """ Количество сообщений в буфере AIOProducer """
        producer = self._producer
        if producer is None:
            return 0

        try:
            return len(producer)
        except TypeError:
            return 0

    def _delivery_callback(self, future: asyncio.Future) -> None:
        """ Обновляет счетчики health по результату delivery-future """
        try:
            future.result()
        except asyncio.CancelledError:
            self._stats['failed'] += 1
            self._stats['last_error'] = 'cancelled'
        except Exception as ex:  # pylint: disable=broad-except
            self._stats['failed'] += 1
            self._stats['last_error'] = str(ex)
        else:
            self._stats['delivered'] += 1


DEFAULT_SYNC_PRODUCER: SyncProducer | None = None
DEFAULT_ASYNC_PRODUCER: AsyncProducer | None = None
_DEFAULT_LOCK = threading.Lock()


def init_default_sync_producer(config: KafkaConfig) -> SyncProducer | None:
    """ Создает синхронный продюсер по умолчанию; None, если Kafka выключена """
    global DEFAULT_SYNC_PRODUCER  # pylint: disable=global-statement

    with _DEFAULT_LOCK:
        if not config.is_enabled:
            return None
        if DEFAULT_SYNC_PRODUCER is None:
            DEFAULT_SYNC_PRODUCER = SyncProducer(config)

        return DEFAULT_SYNC_PRODUCER


def shutdown_default_sync_producer() -> None:
    """ Закрывает синхронный продюсер по умолчанию """
    global DEFAULT_SYNC_PRODUCER  # pylint: disable=global-statement

    with _DEFAULT_LOCK:
        producer, DEFAULT_SYNC_PRODUCER = DEFAULT_SYNC_PRODUCER, None

    if producer is not None:
        producer.close()


def send_message(topic: str, data: dict | list | str | bytes | None, *,
                 key: str | None = None, headers: dict | None = None) -> bool:
    """ Отправка без ожидания через синхронный продюсер по умолчанию

    Возвращает False, если продюсер не инициализирован (Kafka выключена).
    """
    producer = DEFAULT_SYNC_PRODUCER
    if producer is None:
        return False

    producer.send(topic, data, key=key, headers=headers)
    return True


def send_message_with_ask(topic: str, data: dict | list | str | bytes | None, *,
                          key: str | None = None, headers: dict | None = None,
                          timeout: float | None = None) -> bool:
    """ Отправка с ожиданием подтверждения через синхронный продюсер по умолчанию

    Возвращает False, если продюсер не инициализирован (Kafka выключена).
    """
    producer = DEFAULT_SYNC_PRODUCER
    if producer is None:
        return False

    producer.send_and_wait(topic, data, key=key, headers=headers, timeout=timeout)
    return True


def init_default_producer(config: KafkaConfig) -> AsyncProducer | None:
    """ Создает асинхронный продюсер по умолчанию; None, если Kafka выключена """
    global DEFAULT_ASYNC_PRODUCER  # pylint: disable=global-statement

    with _DEFAULT_LOCK:
        if not config.is_enabled:
            return None
        if DEFAULT_ASYNC_PRODUCER is None:
            DEFAULT_ASYNC_PRODUCER = AsyncProducer(config)

        return DEFAULT_ASYNC_PRODUCER


async def shutdown_default_producer() -> None:
    """ Закрывает асинхронный продюсер по умолчанию """
    global DEFAULT_ASYNC_PRODUCER  # pylint: disable=global-statement

    with _DEFAULT_LOCK:
        producer, DEFAULT_ASYNC_PRODUCER = DEFAULT_ASYNC_PRODUCER, None

    if producer is not None:
        await producer.close()


async def asend_message(topic: str, data: dict, *, key: str | None = None) -> bool:
    """ Отправка без ожидания через асинхронный продюсер по умолчанию

    Возвращает False, если продюсер не инициализирован (Kafka выключена).
    """
    producer = DEFAULT_ASYNC_PRODUCER
    if producer is None:
        return False

    await producer.send(topic, data, key=key)
    return True


async def asend_message_with_ask(topic: str, data: dict, *, key: str | None = None,
                                 timeout: float | None = None) -> bool:
    """ Отправка с ожиданием подтверждения через асинхронный продюсер по умолчанию

    Возвращает False, если продюсер не инициализирован (Kafka выключена).
    """
    producer = DEFAULT_ASYNC_PRODUCER
    if producer is None:
        return False

    await producer.send_and_wait(topic, data, key=key, timeout=timeout)
    return True
