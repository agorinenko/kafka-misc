"""Конфигурация подключения и продюсера Kafka без привязки к веб-фреймворкам.

Настройки передаются объектом настроек сервиса (Django settings, pydantic settings
или обычный mapping): пакет не импортирует Django и не знает, откуда они взялись.
"""
import dataclasses
import os
from collections.abc import Mapping
from typing import Any

from kafka_misc.errors import KafkaConfigError

SECURITY_PROTOCOLS = ('PLAINTEXT', 'SSL', 'SASL_PLAINTEXT', 'SASL_SSL')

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
    """ Параметры подключения и продюсера Kafka

    Значения по умолчанию ориентированы на рабочие настройки сервисов:
    идемпотентный продюсер с acks=all, snappy и подтверждением доставки.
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
        if not self.bootstrap_servers:
            raise KafkaConfigError('Не задан KAFKA_BOOTSTRAP_SERVERS.')

        if not self.security_protocol:
            raise KafkaConfigError('Не задан KAFKA_SECURITY_PROTOCOL.')

        if self.security_protocol not in SECURITY_PROTOCOLS:
            raise KafkaConfigError(
                f'Неподдерживаемый KAFKA_SECURITY_PROTOCOL "{self.security_protocol}". '
                f'Допустимые значения: {", ".join(SECURITY_PROTOCOLS)}.'
            )

        if self.security_protocol in ('SSL', 'SASL_SSL'):
            self._validate_ssl_files()

        if self.security_protocol in ('SASL_PLAINTEXT', 'SASL_SSL') and not self.sasl_mechanism:
            raise KafkaConfigError('Для SASL не задан SASL_MECHANISM.')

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
