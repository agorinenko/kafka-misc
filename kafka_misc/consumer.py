"""Консьюмеры Kafka: SyncConsumer и AsyncConsumer.

Гарантия обработки at-least-once: offset коммитится вручную, только после
успешной обработки сообщения (или после отправки в dead-letter topic).
За итерацию run() читается пачка до consumer_batch_size сообщений: они
обрабатываются поштучно, а позиция коммитится один раз после обработки всей
пачки; остановка или ошибка в середине пачки оставляет ее неподтвержденной
(сообщения будут доставлены повторно новым экземпляром консьюмера).

Экземпляр, вышедший из run() с неразрешенным хвостом пачки, переиспользовать
нельзя: позиции librdkafka уже сдвинуты за необработанные сообщения, и
следующий коммит подтвердил бы их молча. Повторные run()/commit() на таком
экземпляре завершаются KafkaShutdownError — требуется close() и новый
консьюмер.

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

from confluent_kafka import Consumer, KafkaError, KafkaException, Message
from confluent_kafka.aio import AIOConsumer

from kafka_misc.config import KafkaConfig, build_consumer_conf
from kafka_misc.errors import (
    KafkaConsumeError,
    KafkaProcessError,
    KafkaShutdownError,
    extract_error_code,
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
    """ AIOConsumer calls all callbacks via await: synchronous ones are wrapped """
    if callback is None or asyncio.iscoroutinefunction(callback):
        return callback

    async def wrapper(*args, **kwargs):
        return callback(*args, **kwargs)

    return wrapper


# Выход из середины пачки сдвигает позицию librdkafka за необработанные
# сообщения; следующий коммит на этом же экземпляре подтвердил бы их молча.
RESTART_REQUIRED = (
    'Консьюмер вышел из середины пачки: экземпляр переиспользовать нельзя, '
    'выполните close() и создайте новый консьюмер.'
)


def _classify_message_error(message: Message, logger: logging.Logger) -> bool:
    """ True — сервисное событие, сообщение пропускается без обработки

    EOF и транзиентная ошибка отсутствия топика — не лог-записи; прочие
    ошибки сообщений фатальны для чтения: KafkaConsumeError.
    """
    error = message.error()
    if error is None:
        return False
    if error.code() == PARTITION_EOF_CODE:
        return True
    if error.code() == UNKNOWN_TOPIC_OR_PART_CODE:
        logger.debug('Топик еще не существует: %s', error)
        return True
    raise KafkaConsumeError(f'Ошибка чтения из Kafka: {error}')


def _commit_error_text(results) -> str | None:
    """ Описание частичного отказа коммита по партициям или None

    commit(asynchronous=False) возвращает TopicPartition с .err на каждую
    партицию; ошибка уровня клиента приходит исключением у вызывающего кода.
    """
    failed = []
    for tp in results or ():
        err = getattr(tp, 'err', None)
        code = err.code() if callable(getattr(err, 'code', None)) else err
        if code:
            failed.append(f'{tp.topic}:{tp.partition}: {err}')
    return 'Ошибка коммита: ' + ', '.join(failed) if failed else None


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
        self._batch_abandoned = False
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

        За итерацию читается пачка до consumer_batch_size сообщений. Каждое
        сообщение обрабатывается поштучно (ретраи/DLQ на сообщение), один
        коммит позиции выполняется после обработки всей пачки; остановка или
        ошибка в середине пачки оставляет ее неподтвержденной, а экземпляр —
        непригодным к переиспользованию (см. commit()).
        KafkaConsumeError — ошибка чтения из librdkafka (кроме EOF и транзиентной
        ошибки отсутствия топика) и фатальные ошибки подключения из error_cb
        (аутентификация, недоступность брокеров);
        KafkaProcessError — обработка не удалась, DLQ не настроен.
        Счетчики health: consumed — сообщения, переданные в обработку (после
        останова в середине пачки — не считаются), failed — неуспешные вызовы
        handler, retried — выполненные повторы, processed — обработанные
        сообщения, committed — подтвержденные позиции (в батч-режиме один
        коммит на пачку), dead_lettered — отправленные в DLQ, last_error —
        текст последней ошибки.
        """
        consumer = self._require_consumer()
        if self._batch_abandoned:
            raise KafkaShutdownError(RESTART_REQUIRED)
        while not self._stop_event.is_set():
            messages = consumer.consume(
                num_messages=self.config.consumer_batch_size,
                timeout=self.config.poll_timeout,
            )
            if not messages:
                continue
            self._run_batch(messages, handler)

    def _run_batch(self, messages: list[Message],
                   handler: Callable[[Message], None]) -> None:
        """ Поштучная обработка пачки и один коммит позиции после нее

        Коммит выполняется, только если все сообщения пачки разрешены (успех
        или DLQ); остановка или исключение в середине пачки оставляет ее
        неподтвержденной и помечает экземпляр непригодным (позиция уже сдвинута
        за необработанные сообщения).
        """
        completed = False
        try:
            resolved = 0
            for message in messages:
                if _classify_message_error(message, self.logger):
                    continue
                if self._stop_event.is_set():
                    return
                self._bump('consumed')
                if not self._process(message, handler):
                    return
                resolved += 1
            if resolved:
                self.commit()
            completed = True
        finally:
            if not completed:
                self._batch_abandoned = True

    def commit(self, message: Message | None = None) -> None:
        """ Ручной коммит offset сообщения (или позиции всех партиций назначения)

        Ошибки коммита (KafkaException или per-partition .err) —
        KafkaConsumeError, счетчик committed не растет. На экземпляре,
        вышедшем из середины пачки, коммит запрещен (KafkaShutdownError):
        позиция уже сдвинута за необработанные сообщения.
        """
        consumer = self._require_consumer()
        if self._batch_abandoned:
            raise KafkaShutdownError(RESTART_REQUIRED)
        try:
            results = consumer.commit(message=message, asynchronous=False)
        except KafkaException as ex:
            self._set_last_error(str(ex))
            raise KafkaConsumeError(
                f'Ошибка коммита: {ex}', code=extract_error_code(ex),
            ) from ex
        error_text = _commit_error_text(results)
        if error_text is not None:
            self._set_last_error(error_text)
            raise KafkaConsumeError(error_text)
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

    def _process(self, message: Message, handler: Callable[[Message], None]) -> bool:
        """ Обработка сообщения с ретраями; True — сообщение разрешено

        Offset не коммитится: позицию подтверждает _run_batch одним коммитом
        после всей пачки. False — остановка во время паузы ретрая, сообщение
        не обработано.
        """
        last_error: Exception | None = None
        for attempt in range(self.config.max_retries + 1):
            if attempt:
                if self._stop_event.wait(self.config.retry_delay):
                    self.logger.info('Остановка во время паузы ретрая: offset не закоммичен.')
                    return False
                self._bump('retried')
            try:
                handler(message)
            except Exception as ex:  # pylint: disable=broad-except
                last_error = ex
                self._bump('failed')
                self._set_last_error(str(ex))
                continue

            self._bump('processed')
            return True

        self._handle_failure(message, last_error)
        return True

    def _handle_failure(self, message: Message, error: Exception | None) -> None:
        """ Ретраи исчерпаны: сообщение в DLQ либо KafkaProcessError без коммита """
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

        error_cb вызывается синхронно из poll()/consume(), поэтому
        KafkaConsumeError завершает run() — приложение решает, перезапускаться
        ли.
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
        self._batch_abandoned = False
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

        За итерацию читается пачка до consumer_batch_size сообщений. Каждое
        сообщение: await handler(message) с ретраями/DLQ на сообщение, один
        коммит позиции выполняется после обработки всей пачки; остановка или
        ошибка в середине пачки оставляет ее неподтвержденной, а экземпляр —
        непригодным к переиспользованию (см. commit()).
        KafkaConsumeError — ошибка чтения (кроме EOF) и фатальные ошибки
        подключения из error_cb; KafkaProcessError — обработка не удалась,
        DLQ не настроен. Счетчики health — как у SyncConsumer.
        """
        consumer = self._require_consumer()
        if self._batch_abandoned:
            raise KafkaShutdownError(RESTART_REQUIRED)
        while not self._stop_event.is_set():
            messages = await consumer.consume(
                num_messages=self.config.consumer_batch_size,
                timeout=self.config.poll_timeout,
            )
            if not messages:
                continue
            await self._run_batch(messages, handler)

    async def _run_batch(self, messages: list[Message],
                         handler: Callable[[Message], Awaitable[None] | None]) -> None:
        """ Поштучная обработка пачки и один коммит позиции после нее

        Коммит выполняется, только если все сообщения пачки разрешены (успех
        или DLQ); остановка или исключение в середине пачки оставляет ее
        неподтвержденной и помечает экземпляр непригодным (позиция уже сдвинута
        за необработанные сообщения).
        """
        completed = False
        try:
            resolved = 0
            for message in messages:
                if _classify_message_error(message, self.logger):
                    continue
                if self._stop_event.is_set():
                    return
                self._bump('consumed')
                if not await self._process(message, handler):
                    return
                resolved += 1
            if resolved:
                await self.commit()
            completed = True
        finally:
            if not completed:
                self._batch_abandoned = True

    async def commit(self, message: Message | None = None) -> None:
        """ Ручной коммит offset сообщения (или позиции всех партиций назначения)

        Ошибки коммита (KafkaException или per-partition .err) —
        KafkaConsumeError, счетчик committed не растет. На экземпляре,
        вышедшем из середины пачки, коммит запрещен (KafkaShutdownError):
        позиция уже сдвинута за необработанные сообщения.
        """
        consumer = self._require_consumer()
        if self._batch_abandoned:
            raise KafkaShutdownError(RESTART_REQUIRED)
        try:
            results = await consumer.commit(message=message, asynchronous=False)
        except KafkaException as ex:
            self._set_last_error(str(ex))
            raise KafkaConsumeError(
                f'Ошибка коммита: {ex}', code=extract_error_code(ex),
            ) from ex
        error_text = _commit_error_text(results)
        if error_text is not None:
            self._set_last_error(error_text)
            raise KafkaConsumeError(error_text)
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

    async def _process(self, message: Message, handler: Callable) -> bool:
        """ Обработка сообщения с ретраями; True — сообщение разрешено

        Offset не коммитится: позицию подтверждает _run_batch одним коммитом
        после всей пачки. False — остановка во время паузы ретрая, сообщение
        не обработано.
        """
        last_error: Exception | None = None
        for attempt in range(self.config.max_retries + 1):
            if attempt:
                if await self._pause_before_retry():
                    self.logger.info('Остановка во время паузы ретрая: offset не закоммичен.')
                    return False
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
            return True

        await self._handle_failure(message, last_error)
        return True

    async def _pause_before_retry(self) -> bool:
        """ Пауза retry_delay между ретраями; True, если раньше пришла остановка

        wait_for(event, 0) при уже установленном stop поднимает TimeoutError
        вместо возврата (Python 3.13), поэтому событие проверяется заранее.
        """
        if self._stop_event.is_set():
            return True
        try:
            await asyncio.wait_for(self._stop_event.wait(), timeout=self.config.retry_delay)
        except TimeoutError:
            return False
        return True

    async def _handle_failure(self, message: Message, error: Exception | None) -> None:
        """ Ретраи исчерпаны: сообщение в DLQ либо KafkaProcessError без коммита """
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
