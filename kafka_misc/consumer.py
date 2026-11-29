"""Консьюмеры Kafka: SyncConsumer и AsyncConsumer.

Гарантия обработки at-least-once: offset коммитится вручную, только после
успешной обработки сообщения (или после отправки в dead-letter topic).

При ошибке handler выполняется до max_retries ретраев с паузой retry_delay;
после исчерпания ретраев сообщение отправляется в DLQ, если задан
dead_letter_topic, либо консьюмер останавливается с KafkaProcessError и
offset не коммитится. Фатальные ошибки подключения (аутентификация, полная
недоступность брокеров) завершают run() исключением KafkaConsumeError.

AsyncConsumer построен на AIOConsumer: subscribe(), run() и close() —
корутины; handler и колбэки могут быть синхронными или асинхронными.

Сигналы и atexit не перехватываются: остановку выполняет вызывающая сторона
через stop() (например, из обработчика сигнала) и close().
"""
# pylint: disable=duplicate-code
# health() и отработка ошибок намеренно повторяют структуру продюсеров
import asyncio
import dataclasses
import inspect
import logging
import threading
from collections.abc import Awaitable, Callable, Sequence

from confluent_kafka import Consumer, KafkaError, Message
from confluent_kafka.aio import AIOConsumer

from kafka_misc.config import KafkaConfig, build_consumer_conf
from kafka_misc.errors import (
    KafkaConsumeError,
    KafkaProcessError,
    KafkaShutdownError,
)
from kafka_misc.producer import SyncProducer

DEFAULT_LOGGER = logging.getLogger(__name__)

# librdkafka называет код конца партиции с подчеркиванием — это имя константы,
# а не защищенный атрибут
PARTITION_EOF_CODE = KafkaError._PARTITION_EOF  # pylint: disable=protected-access

# Транзиентная ошибка при подписке на еще не созданный топик: librdkafka
# повторяет запрос метаданных в фоне, поэтому сообщение пропускается.
UNKNOWN_TOPIC_OR_PART_CODE = KafkaError.UNKNOWN_TOPIC_OR_PART

# Ошибки, из которых консьюмер не восстановится сам: аутентификация и полная
# недоступность брокеров. Прочие ошибки (переключения лидера, ретраи запросов)
# librdkafka обрабатывает внутри — они только логируются.
FATAL_ERROR_CODES = (KafkaError._AUTHENTICATION, KafkaError._ALL_BROKERS_DOWN)  # pylint: disable=protected-access


def _build_dlq_config(config: KafkaConfig) -> KafkaConfig:
    """ Конфигурация продюсера DLQ без идемпотентности

    Идемпотентность для DLQ не обязательна и не должна конфликтовать с
    пользовательскими KAFKA_ACKS консьюмерской службы.
    """
    return dataclasses.replace(config, enable_idempotence=False)


def _dlq_headers(message: Message, error: BaseException | None) -> dict:
    """ Заголовки DLQ-сообщения: топик, партиция, offset источника и ошибка """
    return {
        'orig_topic': message.topic(),
        'orig_partition': str(message.partition()),
        'orig_offset': str(message.offset()),
        'error': str(error),
    }


def _format_partitions(partitions) -> str:
    """ Партиции в компактном виде topic:partition """
    return ', '.join(f'{partition.topic}:{partition.partition}' for partition in partitions)


def _fatal_consume_error(err) -> KafkaConsumeError | None:
    """ Фатальная ошибка подключения или None: из неё не восстанавливаются """
    if err.code() in FATAL_ERROR_CODES:
        return KafkaConsumeError(f'Фатальная ошибка подключения: {err}')
    return None


def _as_async_callback(callback: Callable | None) -> Callable | None:
    """ AIOConsumer awaited-вызывает все колбэки: синхронные обертываются """
    if callback is None or asyncio.iscoroutinefunction(callback):
        return callback

    async def wrapper(*args, **kwargs):
        return callback(*args, **kwargs)

    return wrapper


class SyncConsumer:  # pylint: disable=too-many-instance-attributes
    """ Синхронный консьюмер Kafka с ленивым стартом и ручным коммитом

    Экземпляр рассчитан на один поток, выполняющий run(); health() читают
    из других потоков. Ошибки group-координации логируются error_cb.
    """

    def __init__(self, config: KafkaConfig, *, logger: logging.Logger | None = None):
        self.config = config
        self.logger = logger or DEFAULT_LOGGER

        self._lock = threading.Lock()
        self._stats_lock = threading.Lock()
        self._consumer: Consumer | None = None
        self._dlq_producer: SyncProducer | None = None
        self._stop_event = threading.Event()
        self._closed = False
        self._stats = {
            'consumed': 0,
            'processed': 0,
            'failed': 0,
            'retried': 0,
            'dead_lettered': 0,
            'committed': 0,
            'last_error': None,
        }

    @property
    def is_started(self) -> bool:
        """ Создан ли клиент librdkafka """
        return self._consumer is not None

    @property
    def dlq_enabled(self) -> bool:
        """ Настроен ли dead-letter topic """
        return bool(self.config.dead_letter_topic)

    def start(self) -> None:
        """ Ленивая инициализация консьюмера и продюсера DLQ """
        with self._lock:
            if self._closed:
                raise KafkaShutdownError('Консьюмер остановлен.')
            if self._consumer is not None:
                return

            self.config.validate_consumer()
            self._consumer = Consumer(
                build_consumer_conf(self.config),
                error_cb=self._on_error,
            )
            if self.dlq_enabled:
                self._dlq_producer = SyncProducer(_build_dlq_config(self.config))
            self.logger.debug('Консьюмер Kafka инициализирован.')

    def subscribe(self, topics: Sequence[str], *, on_assign: Callable | None = None,
                  on_revoke: Callable | None = None) -> None:
        """ Подписка на топики; колбэки ребаланса по умолчанию логируют партиции """
        if not topics:
            raise ValueError('Не задан список топиков для подписки.')

        self.start()
        consumer = self._require_consumer()
        consumer.subscribe(
            list(topics),
            on_assign=on_assign or self._on_partitions_assigned,
            on_revoke=on_revoke or self._on_partitions_revoked,
        )

    def run(self, handler: Callable[[Message], None]) -> None:
        """ Блокирующий цикл обработки до stop() или фатальной ошибки

        Каждое сообщение: handler(message), затем ручной коммит offset.
        KafkaConsumeError — ошибка чтения из librdkafka (кроме EOF и транзиентной
        ошибки отсутствия топика) и фатальные ошибки подключения из error_cb
        (аутентификация, недоступность брокеров);
        KafkaProcessError — обработка не удалась, DLQ не настроен.
        Счетчики health: consumed — полученные сообщения, failed — неуспешные
        вызовы handler, retried — выполненные повторы, processed и committed —
        обработанные и закоммиченные сообщения, dead_lettered — отправленные
        в DLQ, last_error — текст последней ошибки.
        """
        consumer = self._require_consumer()
        while not self._stop_event.is_set():
            message = consumer.poll(self.config.poll_timeout)
            if message is None:
                continue
            error = message.error()
            if error is not None:
                if error.code() == PARTITION_EOF_CODE:
                    continue
                if error.code() == UNKNOWN_TOPIC_OR_PART_CODE:
                    self.logger.debug('Топик еще не существует: %s', error)
                    continue
                raise KafkaConsumeError(f'Ошибка чтения из Kafka: {error}')
            self._bump('consumed')
            self._process(message, handler)

    def commit(self, message: Message | None = None) -> None:
        """ Ручной коммит offset сообщения (или всей позиции назначения) """
        consumer = self._require_consumer()
        consumer.commit(message=message, asynchronous=False)
        self._bump('committed')

    def stop(self) -> None:
        """ Запрос остановки: run() завершится после текущей итерации """
        self._stop_event.set()

    def close(self) -> None:
        """ Идемпотентная остановка: stop, отписка, закрытие и DLQ-продюсера """
        with self._lock:
            if self._closed:
                return

            self._closed = True
            consumer, self._consumer = self._consumer, None
            dlq, self._dlq_producer = self._dlq_producer, None

        self._stop_event.set()
        if consumer is not None:
            consumer.unsubscribe()
            consumer.close()
        if dlq is not None:
            dlq.close()

    def health(self) -> dict:
        """ Состояние консьюмера и счетчики обработки """
        with self._stats_lock:
            stats = dict(self._stats)

        return {
            'healthy': not self._closed,
            'enabled': self.config.is_enabled,
            'started': self.is_started,
            **stats,
        }

    def _process(self, message: Message, handler: Callable[[Message], None]) -> None:
        """ Обработка сообщения с ретраями; после успеха или DLQ — коммит """
        last_error: Exception | None = None
        for attempt in range(self.config.max_retries + 1):
            if attempt:
                if self._stop_event.wait(self.config.retry_delay):
                    self.logger.info('Остановка во время паузы ретрая: offset не закоммичен.')
                    return
                self._bump('retried')
            try:
                handler(message)
            except Exception as ex:  # pylint: disable=broad-except
                last_error = ex
                self._bump('failed')
                self._set_last_error(str(ex))
                continue

            self._bump('processed')
            self.commit(message)
            return

        self._handle_failure(message, last_error)

    def _handle_failure(self, message: Message, error: Exception | None) -> None:
        """ Ретраи исчерпаны: DLQ с коммитом либо KafkaProcessError без коммита """
        if not self.dlq_enabled:
            raise KafkaProcessError(
                f'Сообщение не обработано в топике "{message.topic()}" после '
                f'{self.config.max_retries} ретраев: {error}'
            ) from error

        try:
            self._send_to_dlq(message, error)
        except Exception as ex:  # pylint: disable=broad-except
            self._set_last_error(str(ex))
            raise KafkaProcessError(
                f'Не удалось отправить сообщение в DLQ '
                f'"{self.config.dead_letter_topic}": {ex}'
            ) from ex

        self._bump('dead_lettered')
        self.commit(message)

    def _send_to_dlq(self, message: Message, error: Exception | None) -> None:
        """ В DLQ уходит исходный value/key и заголовки об источнике сообщения """
        producer = self._dlq_producer
        if producer is None:
            raise KafkaShutdownError('Продюсер DLQ не создан: консьюмер не запущен.')

        producer.send_and_wait(
            self.config.dead_letter_topic or '',
            message.value(),
            key=message.key(),
            headers=_dlq_headers(message, error),
        )

    def _require_consumer(self) -> Consumer:
        """ Запущенный консьюмер или понятная ошибка состояния """
        if self._closed:
            raise KafkaShutdownError('Консьюмер остановлен.')
        consumer = self._consumer
        if consumer is None:
            raise KafkaConsumeError('Подписка не установлена: вызовите subscribe() до run().')
        return consumer

    def _bump(self, name: str) -> None:
        """ Увеличивает счетчик health """
        with self._stats_lock:
            self._stats[name] += 1

    def _set_last_error(self, text: str) -> None:
        """ Запоминает текст последней ошибки для health """
        with self._stats_lock:
            self._stats['last_error'] = text

    def _on_error(self, err) -> None:
        """ error_cb: фатальные ошибки подключения всплывают, прочие логируются

        error_cb вызывается синхронно из poll(), поэтому KafkaConsumeError
        завершает run() — приложение решает, перезапускаться ли.
        """
        self._set_last_error(str(err))

        fatal = _fatal_consume_error(err)
        if fatal is not None:
            raise fatal

        self.logger.error('Ошибка консьюмера Kafka: %s', err)

    def _on_partitions_assigned(self, _consumer, partitions) -> None:
        """ on_assign по умолчанию: логирует полученные партиции """
        self.logger.info('Получены партиции: %s', _format_partitions(partitions))

    def _on_partitions_revoked(self, _consumer, partitions) -> None:
        """ on_revoke по умолчанию: логирует отданные партиции """
        self.logger.info('Отданы партиции: %s', _format_partitions(partitions))


class AsyncConsumer:  # pylint: disable=too-many-instance-attributes
    """ Асинхронный консьюмер Kafka поверх AIOConsumer с ручным коммитом

    Экземпляр привязан к event loop, в котором создан и используется.
    Семантика обработки совпадает с SyncConsumer; handler может быть
    синхронным или асинхронным, колбэки подписки — тоже (AIOConsumer
    awaited-вызывает их, синхронные обертываются).
    """

    def __init__(self, config: KafkaConfig, *, logger: logging.Logger | None = None):
        self.config = config
        self.logger = logger or DEFAULT_LOGGER

        self._lock = asyncio.Lock()
        self._consumer: AIOConsumer | None = None
        self._dlq_producer: SyncProducer | None = None
        self._stop_event = asyncio.Event()
        self._closed = False
        self._stats = {
            'consumed': 0,
            'processed': 0,
            'failed': 0,
            'retried': 0,
            'dead_lettered': 0,
            'committed': 0,
            'last_error': None,
        }

    @property
    def is_started(self) -> bool:
        """ Создан ли клиент librdkafka """
        return self._consumer is not None

    @property
    def dlq_enabled(self) -> bool:
        """ Настроен ли dead-letter topic """
        return bool(self.config.dead_letter_topic)

    async def start(self) -> None:
        """ Ленивая инициализация консьюмера и продюсера DLQ

        AIOConsumer требует запущенный event loop; error_cb передается
        словарем conf — конструктор AIOConsumer не принимает его kwarg'ом.
        """
        async with self._lock:
            if self._closed:
                raise KafkaShutdownError('Консьюмер остановлен.')
            if self._consumer is not None:
                return

            self.config.validate_consumer()
            conf = build_consumer_conf(self.config)
            conf['error_cb'] = self._on_error
            self._consumer = AIOConsumer(conf, max_workers=self.config.max_workers)
            if self.dlq_enabled:
                # DLQ требует headers (orig_topic/offset/error) и подтверждения
                # до коммита: AIOProducer headers не поддерживает, блокирующий
                # send_and_wait уходит в рабочий поток (_send_to_dlq).
                self._dlq_producer = SyncProducer(_build_dlq_config(self.config))
            self.logger.debug('Асинхронный консьюмер Kafka инициализирован.')

    async def subscribe(self, topics: Sequence[str], *, on_assign: Callable | None = None,
                        on_revoke: Callable | None = None) -> None:
        """ Подписка на топики; колбэки ребаланса по умолчанию логируют партиции """
        if not topics:
            raise ValueError('Не задан список топиков для подписки.')

        await self.start()
        consumer = self._require_consumer()
        await consumer.subscribe(
            list(topics),
            on_assign=_as_async_callback(on_assign) or self._on_partitions_assigned,
            on_revoke=_as_async_callback(on_revoke) or self._on_partitions_revoked,
        )

    async def run(self, handler: Callable[[Message], Awaitable[None] | None]) -> None:
        """ Асинхронный цикл обработки до stop() или фатальной ошибки

        Каждое сообщение: await handler(message), затем ручной коммит offset.
        KafkaConsumeError — ошибка чтения (кроме EOF) и фатальные ошибки
        подключения из error_cb; KafkaProcessError — обработка не удалась,
        DLQ не настроен. Счетчики health — как у SyncConsumer.
        """
        consumer = self._require_consumer()
        while not self._stop_event.is_set():
            messages = await consumer.consume(num_messages=1, timeout=self.config.poll_timeout)
            if not messages:
                continue
            message = messages[0]
            error = message.error()
            if error is not None:
                if error.code() == PARTITION_EOF_CODE:
                    continue
                if error.code() == UNKNOWN_TOPIC_OR_PART_CODE:
                    self.logger.debug('Топик еще не существует: %s', error)
                    continue
                raise KafkaConsumeError(f'Ошибка чтения из Kafka: {error}')
            self._bump('consumed')
            await self._process(message, handler)

    async def commit(self, message: Message | None = None) -> None:
        """ Ручной коммит offset сообщения (или всей позиции назначения) """
        consumer = self._require_consumer()
        await consumer.commit(message=message, asynchronous=False)
        self._bump('committed')

    def stop(self) -> None:
        """ Запрос остановки: run() завершится после текущей итерации

        Вызывается из event loop; из другого потока — loop.call_soon_threadsafe.
        """
        self._stop_event.set()

    async def close(self) -> None:
        """ Идемпотентная остановка: stop, отписка, закрытие и DLQ-продюсера """
        async with self._lock:
            if self._closed:
                return

            self._closed = True
            consumer, self._consumer = self._consumer, None
            dlq, self._dlq_producer = self._dlq_producer, None

        self._stop_event.set()
        if consumer is not None:
            await consumer.unsubscribe()
            await consumer.close()
        if dlq is not None:
            await asyncio.to_thread(dlq.close)

    def health(self) -> dict:
        """ Состояние консьюмера и счетчики обработки """
        return {
            'healthy': not self._closed,
            'enabled': self.config.is_enabled,
            'started': self.is_started,
            **self._stats,
        }

    async def _process(self, message: Message, handler: Callable) -> None:
        """ Обработка сообщения с ретраями; после успеха или DLQ — коммит """
        last_error: Exception | None = None
        for attempt in range(self.config.max_retries + 1):
            if attempt:
                if await self._pause_before_retry():
                    self.logger.info('Остановка во время паузы ретрая: offset не закоммичен.')
                    return
                self._bump('retried')
            try:
                result = handler(message)
                if inspect.isawaitable(result):
                    await result
            except Exception as ex:  # pylint: disable=broad-except
                last_error = ex
                self._bump('failed')
                self._set_last_error(str(ex))
                continue

            self._bump('processed')
            await self.commit(message)
            return

        await self._handle_failure(message, last_error)

    async def _pause_before_retry(self) -> bool:
        """ Пауза retry_delay между ретраями; True, если раньше пришла остановка """
        try:
            await asyncio.wait_for(self._stop_event.wait(), timeout=self.config.retry_delay)
        except TimeoutError:
            return False
        return True

    async def _handle_failure(self, message: Message, error: Exception | None) -> None:
        """ Ретраи исчерпаны: DLQ с коммитом либо KafkaProcessError без коммита """
        if not self.dlq_enabled:
            raise KafkaProcessError(
                f'Сообщение не обработано в топике "{message.topic()}" после '
                f'{self.config.max_retries} ретраев: {error}'
            ) from error

        try:
            await self._send_to_dlq(message, error)
        except Exception as ex:  # pylint: disable=broad-except
            self._set_last_error(str(ex))
            raise KafkaProcessError(
                f'Не удалось отправить сообщение в DLQ '
                f'"{self.config.dead_letter_topic}": {ex}'
            ) from ex

        self._bump('dead_lettered')
        await self.commit(message)

    async def _send_to_dlq(self, message: Message, error: Exception | None) -> None:
        """ Блокирующий send_and_wait DLQ-продюсера уходит в рабочий поток """
        producer = self._dlq_producer
        if producer is None:
            raise KafkaShutdownError('Продюсер DLQ не создан: консьюмер не запущен.')

        await asyncio.to_thread(
            producer.send_and_wait,
            self.config.dead_letter_topic or '',
            message.value(),
            key=message.key(),
            headers=_dlq_headers(message, error),
        )

    def _require_consumer(self) -> AIOConsumer:
        """ Запущенный консьюмер или понятная ошибка состояния """
        if self._closed:
            raise KafkaShutdownError('Консьюмер остановлен.')
        consumer = self._consumer
        if consumer is None:
            raise KafkaConsumeError('Подписка не установлена: вызовите subscribe() до run().')
        return consumer

    def _bump(self, name: str) -> None:
        """ Увеличивает счетчик health """
        self._stats[name] += 1

    def _set_last_error(self, text: str) -> None:
        """ Запоминает текст последней ошибки для health """
        self._stats['last_error'] = text

    async def _on_error(self, err) -> None:
        """ error_cb (async по контракту AIOConsumer): фатальные всплывают

        Исключение из error_cb AIOConsumer пробрасывает в ожидающий вызов
        consume()/poll() рабочего потока, поэтому run() завершается здесь же.
        """
        self._set_last_error(str(err))

        fatal = _fatal_consume_error(err)
        if fatal is not None:
            raise fatal

        self.logger.error('Ошибка консьюмера Kafka: %s', err)

    async def _on_partitions_assigned(self, _consumer, partitions) -> None:
        """ on_assign по умолчанию: логирует полученные партиции """
        self.logger.info('Получены партиции: %s', _format_partitions(partitions))

    async def _on_partitions_revoked(self, _consumer, partitions) -> None:
        """ on_revoke по умолчанию: логирует отданные партиции """
        self.logger.info('Отданы партиции: %s', _format_partitions(partitions))
