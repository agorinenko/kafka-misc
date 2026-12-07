"""Конфигурация подключения, продюсера, консьюмера и админ-клиента Kafka
и сборка librdkafka-настроек.

Модуль не зависит от веб-фреймворков: настройки передаются объектом настроек
сервиса (Django settings, pydantic settings или mapping) либо создаются напрямую.
Сборка конфигурации общая для продюсера и консьюмера: security-блок описывается
один раз.
"""
import dataclasses
import os
from collections.abc import Mapping
from typing import Any

from kafka_misc.errors import KafkaConfigError

SECURITY_PROTOCOLS = ('PLAINTEXT', 'SSL', 'SASL_PLAINTEXT', 'SASL_SSL')
SSL_PROTOCOLS = ('SSL', 'SASL_SSL')
SASL_PROTOCOLS = ('SASL_PLAINTEXT', 'SASL_SSL')

# Верхняя граница пачки консьюмера: больше 1 000 000 confluent-kafka отклоняет
# ValueError'ом, такие значения — ошибка конфигурации, а не ошибка Kafka.
CONSUMER_BATCH_SIZE_MAX = 1_000_000

# Исторические имена env-переменных сервисов: проверяются после канонических
# KAFKA_* и перед «голыми» именами полей.
DEFAULT_ALIASES: dict[str, tuple[str, ...]] = {
    'security_protocol': ('SECURITY_PROTOCOL',),
    'ssl_ca_location': ('KAFKA_SSL_CA_FILENAME',),
    'ssl_certificate_location': ('KAFKA_SSL_CERTIFICATE_FILENAME',),
    'ssl_key_location': ('KAFKA_SSL_KEY_FILENAME',),
    'sasl_mechanism': ('SASL_MECHANISM',),
    'sasl_username': ('SASL_PLAIN_USERNAME',),
    'sasl_password': ('SASL_PLAIN_PASSWORD',),
    'client_id': ('SERVER_ID',),
    'group_id': ('SERVERS_GROUP_ID',),
    'consumer_batch_size': ('KAFKA_CONSUMER_NUM_MESSAGES',),
    'max_workers': ('KAFKA_PRODUCER_MAX_WORKERS',),
    'aio_batch_size': ('KAFKA_PRODUCER_BATCH_SIZE',),
    'aio_buffer_timeout': ('KAFKA_PRODUCER_BUFFER_TIMEOUT',),
}


def _coerce(value: Any, default: Any) -> Any:  # pylint: disable=too-many-return-statements
    """ Приводит значение из mapping к типу поля конфигурации """
    if value is None:
        return default
    if isinstance(default, bool):
        if isinstance(value, str):
            return value.strip().lower() in ('1', 'true', 'yes', 'on')
        return bool(value)
    if isinstance(default, int) and not isinstance(default, bool):
        try:
            return int(value)
        except (TypeError, ValueError):
            return default
    if isinstance(default, float):
        try:
            return float(value)
        except (TypeError, ValueError):
            return default
    return value


def _expand_alias(name: str) -> tuple[str, str]:
    """ Имя алиаса в исходном и нижнем регистре (для pydantic settings) """
    return name, name.lower()


def _candidate_names(field_name: str, prefix: str,
                     aliases: Mapping[str, tuple[str, ...]] | None,
                     *, mapping: bool) -> tuple[str, ...]:
    """ Имена настроек для поля в порядке приоритета

    Порядок: явные алиасы пользователя, канонические KAFKA_*, исторические
    алиасы, «голые» имена полей. Дубликаты убираются.
    """
    names: list[str] = []

    if aliases:
        for alias in aliases.get(field_name, ()):
            names.extend(_expand_alias(alias))

    names.append(f'{prefix}{field_name.upper()}')
    names.append(f'{(prefix + field_name).lower()}')

    for alias in DEFAULT_ALIASES.get(field_name, ()):
        names.extend(_expand_alias(alias))

    if mapping:
        names.append(field_name.upper())
    names.append(field_name)

    return tuple(dict.fromkeys(names))


@dataclasses.dataclass(frozen=True)
class KafkaConfig:  # pylint: disable=too-many-instance-attributes
    """ Параметры подключения, продюсера, консьюмера и админ-клиента Kafka

    Значения по умолчанию ориентированы на рабочие настройки сервисов:
    идемпотентный продюсер с acks=all, snappy и подтверждением доставки;
    консьюмер с ручным коммитом, ретраями обработки и DLQ.
    Без bootstrap_servers интеграция считается выключенной (is_enabled=False).
    """
    # Подключение
    bootstrap_servers: str = ''
    security_protocol: str = 'PLAINTEXT'
    ssl_ca_location: str | None = None
    ssl_certificate_location: str | None = None
    ssl_key_location: str | None = None
    ssl_key_password: str | None = None
    ssl_endpoint_identification_algorithm: str | None = None
    ssl_enabled_protocols: str | None = None
    ssl_cipher_suites: str | None = None
    certificate_verification: bool = False
    sasl_mechanism: str | None = 'PLAIN'
    sasl_username: str | None = None
    sasl_password: str | None = None

    # Продюсер
    client_id: str = ''
    request_timeout_ms: int = 40000
    delivery_timeout_ms: int = 120000
    enable_idempotence: bool = True
    retries: int = 2147483647
    acks: str = 'all'
    max_in_flight_requests_per_connection: int = 5
    retry_backoff_ms: int = 100
    compression_type: str = 'snappy'
    batch_size: int = 16384
    linger_ms: int = 5
    buffer_memory_bytes: int = 33554432

    # Консьюмер
    group_id: str = ''
    auto_offset_reset: str = 'earliest'
    poll_timeout: float = 1.0
    max_retries: int = 3
    retry_delay: float = 1.0
    dead_letter_topic: str | None = None
    heartbeat_interval_ms: int = 3000
    session_timeout_ms: int = 45000
    max_poll_interval_ms: int = 300000
    consumer_batch_size: int = 1

    # Админ-клиент
    topic_num_partitions: int = -1
    topic_replication_factor: int = -1
    admin_operation_timeout: float = 30.0

    # Жизненный цикл
    shutdown_timeout: float = 30.0
    max_workers: int = 4
    aio_batch_size: int = 1000
    aio_buffer_timeout: float = 1.0

    def __post_init__(self):
        """ Нормализует строковые значения настроек """
        if self.bootstrap_servers:
            object.__setattr__(self, 'bootstrap_servers', self.bootstrap_servers.strip())
        if self.security_protocol:
            object.__setattr__(self, 'security_protocol', self.security_protocol.strip().upper())
        if self.acks:
            object.__setattr__(self, 'acks', self.acks.strip().lower())
        if self.compression_type:
            object.__setattr__(self, 'compression_type', self.compression_type.strip().lower())
        if self.group_id:
            object.__setattr__(self, 'group_id', self.group_id.strip())
        if self.auto_offset_reset:
            object.__setattr__(self, 'auto_offset_reset', self.auto_offset_reset.strip().lower())
        if self.dead_letter_topic:
            object.__setattr__(self, 'dead_letter_topic', self.dead_letter_topic.strip())

    @property
    def is_enabled(self) -> bool:
        """ Включена ли интеграция: без bootstrap_servers Kafka не используется """
        return bool(self.bootstrap_servers)

    @property
    def delivery_timeout_sec(self) -> float:
        """ Таймаут доставки в секундах (librdkafka принимает миллисекунды) """
        return self.delivery_timeout_ms / 1000.0

    @classmethod
    def from_object(cls, obj: Any, prefix: str = 'KAFKA_',
                    aliases: Mapping[str, tuple[str, ...]] | None = None) -> 'KafkaConfig':
        """ Создает конфигурацию из объекта настроек (Django settings, pydantic settings) """
        values = {}
        for field in dataclasses.fields(cls):
            for name in _candidate_names(field.name, prefix, aliases, mapping=False):
                if hasattr(obj, name):
                    values[field.name] = _coerce(getattr(obj, name), field.default)
                    break

        return cls(**values)

    @classmethod
    def from_mapping(cls, data: Mapping[str, Any], prefix: str = 'KAFKA_',
                     aliases: Mapping[str, tuple[str, ...]] | None = None) -> 'KafkaConfig':
        """ Создает конфигурацию из mapping (например, os.environ) с приведением типов """
        values = {}
        for field in dataclasses.fields(cls):
            for name in _candidate_names(field.name, prefix, aliases, mapping=True):
                if name in data:
                    values[field.name] = _coerce(data[name], field.default)
                    break

        return cls(**values)

    def validate(self) -> None:
        """ Проверяет конфигурацию перед запуском продюсера """
        self._validate_connection()

        if not self.enable_idempotence:
            return

        if self.acks not in ('all', '-1'):
            raise KafkaConfigError(
                f'KAFKA_ACKS="{self.acks}" несовместим с KAFKA_ENABLE_IDEMPOTENCE=True; '
                'укажите "all".'
            )

        if self.max_in_flight_requests_per_connection > 5:
            raise KafkaConfigError(
                'KAFKA_MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION не может быть больше 5 '
                'при KAFKA_ENABLE_IDEMPOTENCE=True.'
            )

    def validate_consumer(self) -> None:
        """ Проверяет конфигурацию перед запуском консьюмера """
        self._validate_connection()

        if not self.group_id:
            raise KafkaConfigError('Не задан KAFKA_GROUP_ID.')

        if (not isinstance(self.consumer_batch_size, int) or isinstance(self.consumer_batch_size, bool)
                or not 1 <= self.consumer_batch_size <= CONSUMER_BATCH_SIZE_MAX):
            raise KafkaConfigError(
                f'KAFKA_CONSUMER_BATCH_SIZE/KAFKA_CONSUMER_NUM_MESSAGES="{self.consumer_batch_size}" '
                f'должен быть целым числом от 1 до {CONSUMER_BATCH_SIZE_MAX}.'
            )

    def validate_admin(self) -> None:
        """ Проверяет конфигурацию перед запуском админ-клиента

        -1 у параметров топика означает настройки брокера по умолчанию.
        """
        self._validate_connection()

        for name, value in (
            ('KAFKA_TOPIC_NUM_PARTITIONS', self.topic_num_partitions),
            ('KAFKA_TOPIC_REPLICATION_FACTOR', self.topic_replication_factor),
        ):
            if value != -1 and value < 1:
                raise KafkaConfigError(
                    f'{name}="{value}" должен быть -1 (настройка брокера) '
                    'или положительным числом.'
                )

    def _validate_connection(self) -> None:
        """ Общие проверки подключения для продюсера и консьюмера """
        if not self.bootstrap_servers:
            raise KafkaConfigError('Не задан KAFKA_BOOTSTRAP_SERVERS.')

        if not self.security_protocol:
            raise KafkaConfigError('Не задан KAFKA_SECURITY_PROTOCOL.')

        if self.security_protocol not in SECURITY_PROTOCOLS:
            raise KafkaConfigError(
                f'Неподдерживаемый KAFKA_SECURITY_PROTOCOL "{self.security_protocol}". '
                f'Допустимые значения: {", ".join(SECURITY_PROTOCOLS)}.'
            )

        if self.security_protocol in SSL_PROTOCOLS:
            self._validate_ssl_files()

        if self.security_protocol in SASL_PROTOCOLS and not self.sasl_mechanism:
            raise KafkaConfigError('Для SASL не задан SASL_MECHANISM.')

    def _validate_ssl_files(self) -> None:
        """ Проверяет наличие файлов SSL: CA, клиентский сертификат и ключ """
        files = (
            ('CA-сертификат', self.ssl_ca_location),
            ('клиентский сертификат', self.ssl_certificate_location),
            ('приватный ключ', self.ssl_key_location),
        )
        for title, path in files:
            if not path:
                raise KafkaConfigError(f'Для SSL не задан {title}.')
            if not os.path.exists(path):
                raise KafkaConfigError(f'Не найден {title} "{path}".')


def build_security_conf(config: KafkaConfig) -> dict:
    """ Возвращает SSL/SASL-ключи согласно протоколу безопасности """
    conf = {}

    if config.security_protocol in SSL_PROTOCOLS:
        conf.update(_build_ssl_conf(config))

    if config.security_protocol in SASL_PROTOCOLS:
        conf.update(_build_sasl_conf(config))

    return conf


def build_base_conf(config: KafkaConfig) -> dict:
    """ Базовая конфигурация подключения, общая для продюсера и консьюмера """
    conf = {
        'bootstrap.servers': config.bootstrap_servers,
        'security.protocol': config.security_protocol,
    }
    if config.client_id:
        conf['client.id'] = config.client_id

    conf.update(build_security_conf(config))

    return conf


def build_producer_conf(config: KafkaConfig) -> dict:
    """ Полная конфигурация продюсера: подключение, security и настройки доставки """
    conf = build_base_conf(config)
    conf.update({
        'request.timeout.ms': config.request_timeout_ms,
        'delivery.timeout.ms': config.delivery_timeout_ms,
        'enable.idempotence': config.enable_idempotence,
        'retries': config.retries,
        'acks': config.acks,
        'max.in.flight.requests.per.connection': config.max_in_flight_requests_per_connection,
        'retry.backoff.ms': config.retry_backoff_ms,
        'compression.type': config.compression_type,
        'batch.size': config.batch_size,
        'linger.ms': config.linger_ms,
        # в librdkafka размер буфера задан в килобайтах
        'queue.buffering.max.kbytes': config.buffer_memory_bytes // 1024,
    })

    return conf


def build_consumer_conf(config: KafkaConfig) -> dict:
    """ Полная конфигурация консьюмера: подключение, security и настройки группы

    Коммит только ручной (enable.auto.commit=False): смещение подтверждается
    после успешной обработки сообщения, ошибки группы логируются error_cb.
    """
    conf = build_base_conf(config)
    conf.update({
        'group.id': config.group_id,
        'auto.offset.reset': config.auto_offset_reset,
        'enable.auto.commit': False,
        'heartbeat.interval.ms': config.heartbeat_interval_ms,
        'session.timeout.ms': config.session_timeout_ms,
        'max.poll.interval.ms': config.max_poll_interval_ms,
    })

    return conf


def build_admin_conf(config: KafkaConfig) -> dict:
    """ Конфигурация админ-клиента: подключение, security и таймаут запросов

    Продюсерские и консьюмерские настройки не передаются: админ-клиент
    отправляет запросы сам, ожидание результата ограничено
    admin_operation_timeout на уровне клиента.
    """
    conf = build_base_conf(config)
    conf['request.timeout.ms'] = config.request_timeout_ms

    return conf


def _build_ssl_conf(config: KafkaConfig) -> dict:
    """ Настройки SSL/TLS: сертификаты и параметры проверки """
    conf = {
        'enable.ssl.certificate.verification': config.certificate_verification,
    }

    files = (
        ('ssl.ca.location', config.ssl_ca_location),
        ('ssl.certificate.location', config.ssl_certificate_location),
        ('ssl.key.location', config.ssl_key_location),
    )
    for key, value in files:
        if value:
            conf[key] = value

    optional = (
        ('ssl.key.password', config.ssl_key_password),
        ('ssl.endpoint.identification.algorithm', config.ssl_endpoint_identification_algorithm),
        ('ssl.enabled.protocols', config.ssl_enabled_protocols),
        ('ssl.cipher.suites', config.ssl_cipher_suites),
    )
    for key, value in optional:
        if value:
            conf[key] = value

    return conf


def _build_sasl_conf(config: KafkaConfig) -> dict:
    """ Настройки SASL: mechanism и учетные данные """
    conf = {}

    optional = (
        ('sasl.mechanism', config.sasl_mechanism),
        ('sasl.username', config.sasl_username),
        ('sasl.password', config.sasl_password),
    )
    for key, value in optional:
        if value:
            conf[key] = value

    return conf
