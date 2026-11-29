"""Admin-операции Kafka поверх confluent_kafka.admin.AdminClient.

Создание топиков (в том числе отсутствующих — ensure_topics_exist) и чтение
метаданных кластера. Операции идемпотентны: уже существующий топик
(TOPIC_ALREADY_EXISTS, в том числе при гонке процессов) не считается ошибкой.

Админ-клиент синхронный: асинхронной версии у confluent-kafka нет, из async-кода
вызывайте методы через asyncio.to_thread. Ожидание результата каждой операции
ограничено admin_operation_timeout.

Сигналы и atexit не перехватываются: остановку выполняет вызывающая сторона
через close().
"""
import logging
import threading
from collections.abc import Sequence
from typing import Any

from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

from kafka_misc.config import KafkaConfig, build_admin_conf
from kafka_misc.errors import KafkaAdminError, KafkaShutdownError

DEFAULT_LOGGER = logging.getLogger(__name__)

# Гонка: топик создан другим процессом между проверкой метаданных и запросом
# создания. Операция считается успешно завершенной, топик не попадает в результат.
TOPIC_ALREADY_EXISTS_CODE = KafkaError.TOPIC_ALREADY_EXISTS


def _is_already_exists(ex: KafkaException) -> bool:
    """ Относится ли KafkaException к ошибке TOPIC_ALREADY_EXISTS """
    error = ex.args[0] if ex.args else None
    return isinstance(error, KafkaError) and error.code() == TOPIC_ALREADY_EXISTS_CODE


def _topic_names(topics: Sequence[str]) -> list[str]:
    """ Уникальные непустые имена топиков для операции

    Дубликаты убираются с сохранением порядка: повторный NewTopic с тем же
    именем в одном CreateTopics-запросе ломает разбор ответа брокера
    (_BAD_MSG) при фактически успешном создании. Пустое имя отклоняется
    до обращения к брокеру.
    """
    names = list(dict.fromkeys(topics))
    if not names:
        raise ValueError('Не задан список топиков для операции.')
    if any(not name for name in names):
        raise ValueError('Имя топика не может быть пустым.')

    return names


class KafkaAdmin:
    """ Админ-клиент Kafka с ленивым стартом

    Методы блокируют вызывающий поток до получения результата операции.
    Счетчики health: created — фактически созданные топики, failed —
    ошибочные операции, last_error — текст последней ошибки.
    """

    def __init__(self, config: KafkaConfig, *, logger: logging.Logger | None = None):
        self.config = config
        self.logger = logger or DEFAULT_LOGGER

        self._lock = threading.Lock()
        self._stats_lock = threading.Lock()
        self._client: AdminClient | None = None
        self._closed = False
        self._stats = {
            'created': 0,
            'failed': 0,
            'last_error': None,
        }

    @property
    def is_started(self) -> bool:
        """ Создан ли клиент librdkafka """
        return self._client is not None

    def start(self) -> None:
        """ Ленивая инициализация админ-клиента """
        with self._lock:
            if self._closed:
                raise KafkaShutdownError('Админ-клиент остановлен.')
            if self._client is not None:
                return

            self.config.validate_admin()
            self._client = AdminClient(build_admin_conf(self.config))
            self.logger.debug('Админ-клиент Kafka инициализирован.')

    def list_topics(self) -> list[str]:
        """ Отсортированные имена топиков кластера """
        client = self._require_client()
        try:
            metadata = client.list_topics(timeout=self.config.admin_operation_timeout)
        except KafkaException as ex:
            raise self._fail(f'Не удалось получить список топиков Kafka: {ex}') from ex

        return sorted(metadata.topics)

    def create_topic(self, topic: str, *, num_partitions: int | None = None,
                     replication_factor: int | None = None) -> bool:
        """ Создать один топик

        Возвращает True, если топик создан, и False, если он уже существовал.
        """
        return bool(self.create_topics(
            [topic], num_partitions=num_partitions, replication_factor=replication_factor,
        ))

    def create_topics(self, topics: Sequence[str], *, num_partitions: int | None = None,
                      replication_factor: int | None = None) -> list[str]:
        """ Создать топики и дождаться результатов

        Дубликаты имен убираются, пустое имя — ValueError до сетевого запроса.
        Параметры None берутся из KafkaConfig (-1 — настройки брокера по
        умолчанию). Возвращает имена фактически созданных топиков: уже
        существующие не считаются ошибкой и в результат не попадают.
        """
        names = _topic_names(topics)
        partitions = self.config.topic_num_partitions if num_partitions is None else num_partitions
        factor = (self.config.topic_replication_factor
                  if replication_factor is None else replication_factor)

        client = self._require_client()
        new_topics = [
            NewTopic(name, num_partitions=partitions, replication_factor=factor)
            for name in names
        ]
        try:
            futures = client.create_topics(new_topics)
        except KafkaException as ex:
            raise self._fail(f'Не удалось отправить запрос создания топиков Kafka: {ex}') from ex

        created = self._await_create(futures)
        if created:
            self.logger.info('Созданы топики Kafka: %s', ', '.join(created))

        return created

    def ensure_topics_exist(self, topics: Sequence[str]) -> list[str]:
        """ Создать отсутствующие топики

        Топики сверяются с метаданными кластера и создаются только недостающие,
        существующие не затрагиваются. Возвращает имена созданных топиков.
        """
        names = _topic_names(topics)
        existing = set(self.list_topics())
        missing = [name for name in names if name not in existing]
        if not missing:
            return []

        return self.create_topics(missing)

    def close(self) -> None:
        """ Идемпотентная остановка: у AdminClient явного close нет """
        with self._lock:
            self._closed = True
            self._client = None

    def health(self) -> dict:
        """ Состояние админ-клиента и счетчики операций """
        with self._stats_lock:
            stats = dict(self._stats)

        return {
            **stats,
            'healthy': not self._closed,
            'enabled': self.config.is_enabled,
            'started': self.is_started,
        }

    def _require_client(self) -> AdminClient:
        """ Ленивый старт и получение клиента """
        self.start()
        client = self._client
        if client is None:
            raise KafkaShutdownError('Админ-клиент остановлен.')

        return client

    def _await_create(self, futures: dict[str, Any]) -> list[str]:
        """ Дождаться future создания: имена успешно созданных топиков """
        created: list[str] = []
        try:
            for name, future in futures.items():
                try:
                    future.result(self.config.admin_operation_timeout)
                except KafkaException as ex:
                    if _is_already_exists(ex):
                        self.logger.debug('Топик Kafka уже существует: %s', name)
                        continue
                    raise self._fail(f'Не удалось создать топик Kafka {name}: {ex}') from ex
                except TimeoutError as ex:
                    raise self._fail(
                        f'Не дождались создания топика Kafka {name} '
                        f'за {self.config.admin_operation_timeout} сек.'
                    ) from ex
                created.append(name)
        finally:
            if created:
                with self._stats_lock:
                    self._stats['created'] += len(created)

        return created

    def _fail(self, message: str) -> KafkaAdminError:
        """ Запоминает ошибку в health и возвращает исключение """
        with self._stats_lock:
            self._stats['failed'] += 1
            self._stats['last_error'] = message

        return KafkaAdminError(message)
