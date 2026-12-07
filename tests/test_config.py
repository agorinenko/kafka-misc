import dataclasses
from types import SimpleNamespace

import pytest

from kafka_misc.config import KafkaConfig
from kafka_misc.errors import KafkaConfigError


def test_defaults():
    """ Значения по умолчанию: PLAINTEXT, Kafka выключена без bootstrap, таймаут в секундах """
    config = KafkaConfig()

    assert config.security_protocol == 'PLAINTEXT'
    assert config.is_enabled is False
    assert config.enable_idempotence is True
    assert config.acks == 'all'
    assert config.max_in_flight_requests_per_connection == 5
    assert config.buffer_memory_bytes == 33554432
    assert config.delivery_timeout_sec == 120.0


def test_is_enabled__bootstrap():
    """ Конфиг считается включенным, если задан bootstrap_servers """
    assert KafkaConfig(bootstrap_servers='localhost:9092').is_enabled is True


def test_config_frozen():
    """ Конфигурация неизменяема """
    config = KafkaConfig()

    with pytest.raises(dataclasses.FrozenInstanceError):
        config.retries = 1


@pytest.mark.parametrize('timeout_ms, expected', [(1000, 1.0), (120000, 120.0), (0, 0.0)])
def test_delivery_timeout_sec(timeout_ms, expected):
    """ Таймаут доставки в секундах вычисляется из миллисекунд """
    assert KafkaConfig(delivery_timeout_ms=timeout_ms).delivery_timeout_sec == expected


def test_post_init__protocol_normalized():
    """ Протокол приводится к верхнему регистру при создании """
    assert KafkaConfig(security_protocol='sasl_ssl').security_protocol == 'SASL_SSL'


def test_from_mapping__coercion():
    """ from_mapping приводит строки к типам полей из mapping """
    config = KafkaConfig.from_mapping({
        'KAFKA_BOOTSTRAP_SERVERS': 'kafka:9092',
        'KAFKA_ENABLE_IDEMPOTENCE': 'False',
        'KAFKA_RETRIES': '10',
        'KAFKA_LINGER_MS': '0',
        'KAFKA_SHUTDOWN_TIMEOUT': '2.5',
        'KAFKA_AIO_BUFFER_TIMEOUT': '0.25',
        'KAFKA_POLL_TIMEOUT': '0.5',
        'KAFKA_MAX_RETRIES': '5',
        'KAFKA_RETRY_DELAY': '2.5',
        'KAFKA_SESSION_TIMEOUT_MS': '60000',
    })

    assert config.bootstrap_servers == 'kafka:9092'
    assert config.enable_idempotence is False
    assert config.retries == 10
    assert config.linger_ms == 0
    assert config.shutdown_timeout == 2.5
    assert config.aio_buffer_timeout == 0.25
    assert config.poll_timeout == 0.5
    assert config.max_retries == 5
    assert config.retry_delay == 2.5
    assert config.session_timeout_ms == 60000


def test_from_mapping__bare_names():
    """ from_mapping читает имена без префикса: field.upper() и field """
    config = KafkaConfig.from_mapping({'BOOTSTRAP_SERVERS': 'localhost:9092', 'retries': '3'})

    assert config.bootstrap_servers == 'localhost:9092'
    assert config.retries == 3


@pytest.mark.parametrize('mapping, field, expected', [
    ({'SECURITY_PROTOCOL': 'SASL_SSL'}, 'security_protocol', 'SASL_SSL'),
    ({'KAFKA_SSL_CA_FILENAME': '/tmp/ca.pem'}, 'ssl_ca_location', '/tmp/ca.pem'),
    ({'KAFKA_SSL_CA_LOCATION': '/tmp/ca.pem'}, 'ssl_ca_location', '/tmp/ca.pem'),
    ({'KAFKA_SSL_CERTIFICATE_FILENAME': '/tmp/client.crt'}, 'ssl_certificate_location', '/tmp/client.crt'),
    ({'KAFKA_SSL_KEY_FILENAME': '/tmp/client.key'}, 'ssl_key_location', '/tmp/client.key'),
    ({'SASL_MECHANISM': 'SCRAM-SHA-512'}, 'sasl_mechanism', 'SCRAM-SHA-512'),
    ({'SASL_PLAIN_USERNAME': 'user'}, 'sasl_username', 'user'),
    ({'SASL_PLAIN_PASSWORD': 'secret'}, 'sasl_password', 'secret'),
    ({'SERVER_ID': 'service-1'}, 'client_id', 'service-1'),
    ({'SERVERS_GROUP_ID': 'logs-group'}, 'group_id', 'logs-group'),
    ({'KAFKA_CONSUMER_NUM_MESSAGES': '5'}, 'consumer_batch_size', 5),
    ({'KAFKA_CONSUMER_BATCH_SIZE': '4'}, 'consumer_batch_size', 4),
    ({'KAFKA_PRODUCER_MAX_WORKERS': '8'}, 'max_workers', 8),
    ({'KAFKA_PRODUCER_BATCH_SIZE': '500'}, 'aio_batch_size', 500),
    ({'KAFKA_PRODUCER_BUFFER_TIMEOUT': '0.5'}, 'aio_buffer_timeout', 0.5),
])
def test_from_mapping__aliases(mapping, field, expected):
    """ from_mapping понимает исторические имена env-переменных сервисов """
    config = KafkaConfig.from_mapping(mapping)

    assert getattr(config, field) == expected


def test_from_mapping__canonical_precedes_default_alias():
    """ Каноническое имя KAFKA_* приоритетнее исторического алиаса """
    config = KafkaConfig.from_mapping({
        'KAFKA_SECURITY_PROTOCOL': 'SASL_SSL',
        'SECURITY_PROTOCOL': 'PLAINTEXT',
    })

    assert config.security_protocol == 'SASL_SSL'


def test_from_mapping__user_alias_first():
    """ Явно переданный алиас проверяется раньше канонического имени """
    config = KafkaConfig.from_mapping(
        {'MY_PROTOCOL': 'SSL', 'KAFKA_SECURITY_PROTOCOL': 'PLAINTEXT'},
        aliases={'security_protocol': ('MY_PROTOCOL',)},
    )

    assert config.security_protocol == 'SSL'


def test_from_object__django_settings():
    """ from_object читает Django settings с KAFKA_* и SERVER_ID """
    settings = SimpleNamespace(
        KAFKA_BOOTSTRAP_SERVERS='kafka:9092',
        KAFKA_SECURITY_PROTOCOL='SASL_SSL',
        SERVER_ID='service-1',
        KAFKA_PRODUCER_BATCH_SIZE=500,
    )

    config = KafkaConfig.from_object(settings)

    assert config.bootstrap_servers == 'kafka:9092'
    assert config.security_protocol == 'SASL_SSL'
    assert config.client_id == 'service-1'
    assert config.aio_batch_size == 500


def test_from_object__pydantic_settings():
    """ from_object читает pydantic settings с именами в нижнем регистре """
    settings = SimpleNamespace(
        kafka_bootstrap_servers='kafka:9092',
        security_protocol='SASL_PLAINTEXT',
        sasl_mechanism='PLAIN',
        sasl_plain_username='user',
        kafka_producer_max_workers='6',
    )

    config = KafkaConfig.from_object(settings)

    assert config.bootstrap_servers == 'kafka:9092'
    assert config.security_protocol == 'SASL_PLAINTEXT'
    assert config.sasl_username == 'user'
    assert config.max_workers == 6


def test_from_object__coerces_string_values():
    """ from_object приводит строковые значения настроек к типам полей """
    settings = SimpleNamespace(
        KAFKA_CERTIFICATE_VERIFICATION='false',
        KAFKA_RETRIES='7',
    )

    config = KafkaConfig.from_object(settings)

    assert config.certificate_verification is False
    assert config.retries == 7


def test_validate__plaintext():
    """ PLAINTEXT не требует сертификатов и SASL """
    KafkaConfig(bootstrap_servers='localhost:9092').validate()


def test_validate__empty_bootstrap():
    """ Без bootstrap_servers конфигурация невалидна """
    with pytest.raises(KafkaConfigError):
        KafkaConfig().validate()


@pytest.mark.parametrize('protocol', ['', 'PLAINTEXT2'])
def test_validate__invalid_protocol(protocol):
    """ Пустой или неизвестный протокол безопасности отклоняется """
    with pytest.raises(KafkaConfigError):
        KafkaConfig(bootstrap_servers='localhost:9092', security_protocol=protocol).validate()


def test_validate__ssl_files(tmp_path):
    """ SSL-конфигурация валидна, если CA, сертификат и ключ существуют """
    ca = tmp_path / 'ca.pem'
    certificate = tmp_path / 'client.crt'
    key = tmp_path / 'client.key'
    ca.write_text('ca')
    certificate.write_text('certificate')
    key.write_text('key')

    config = KafkaConfig(
        bootstrap_servers='localhost:9092',
        security_protocol='SSL',
        ssl_ca_location=str(ca),
        ssl_certificate_location=str(certificate),
        ssl_key_location=str(key),
    )
    config.validate()


def test_validate__ssl_file_missing(tmp_path):
    """ Отсутствующий файл сертификата — ошибка конфигурации """
    config = KafkaConfig(
        bootstrap_servers='localhost:9092',
        security_protocol='SSL',
        ssl_ca_location=str(tmp_path / 'missing-ca.pem'),
        ssl_certificate_location=str(tmp_path / 'client.crt'),
        ssl_key_location=str(tmp_path / 'client.key'),
    )

    with pytest.raises(KafkaConfigError):
        config.validate()


def test_validate__sasl_requires_mechanism():
    """ Для SASL обязателен mechanism """
    config = KafkaConfig(
        bootstrap_servers='localhost:9092',
        security_protocol='SASL_PLAINTEXT',
        sasl_mechanism=None,
    )

    with pytest.raises(KafkaConfigError):
        config.validate()


def test_validate__idempotence_acks():
    """ enable_idempotence требует acks=all """
    config = KafkaConfig(bootstrap_servers='localhost:9092', acks='1')

    with pytest.raises(KafkaConfigError):
        config.validate()


def test_validate__idempotence_max_in_flight():
    """ enable_idempotence требует max.in.flight не больше 5 """
    config = KafkaConfig(
        bootstrap_servers='localhost:9092',
        max_in_flight_requests_per_connection=6,
    )

    with pytest.raises(KafkaConfigError):
        config.validate()


def test_validate__idempotence_disabled():
    """ Без идемпотентности допустимы acks=1 и большее число in-flight """
    config = KafkaConfig(
        bootstrap_servers='localhost:9092',
        enable_idempotence=False,
        acks='1',
        max_in_flight_requests_per_connection=10,
    )
    config.validate()


def test_defaults__consumer():
    """ Консьюмер по умолчанию: earliest, ручной коммит, ретраи, DLQ выключен """
    config = KafkaConfig()

    assert config.group_id == ''
    assert config.auto_offset_reset == 'earliest'
    assert config.poll_timeout == 1.0
    assert config.max_retries == 3
    assert config.retry_delay == 1.0
    assert config.dead_letter_topic is None
    assert config.heartbeat_interval_ms == 3000
    assert config.session_timeout_ms == 45000
    assert config.max_poll_interval_ms == 300000


def test_defaults__admin():
    """ Админ по умолчанию: настройки брокера для топиков, ожидание 30 секунд """
    config = KafkaConfig()

    assert config.topic_num_partitions == -1
    assert config.topic_replication_factor == -1
    assert config.admin_operation_timeout == 30.0


def test_post_init__consumer_normalized():
    """ Строки консьюмера нормализуются: group_id и DLQ в strip, offset reset в нижний регистр """
    config = KafkaConfig(
        group_id=' logs-group ',
        auto_offset_reset='Earliest',
        dead_letter_topic=' logs-dlq ',
    )

    assert config.group_id == 'logs-group'
    assert config.auto_offset_reset == 'earliest'
    assert config.dead_letter_topic == 'logs-dlq'


def test_validate_consumer__plaintext():
    """ PLAINTEXT-конфигурация консьюмера с group_id валидна """
    KafkaConfig(bootstrap_servers='localhost:9092', group_id='logs-group').validate_consumer()


def test_validate_consumer__empty_bootstrap():
    """ Без bootstrap_servers конфигурация консьюмера невалидна """
    with pytest.raises(KafkaConfigError):
        KafkaConfig(group_id='logs-group').validate_consumer()


def test_validate_consumer__requires_group_id():
    """ Без group_id конфигурация консьюмера невалидна """
    with pytest.raises(KafkaConfigError):
        KafkaConfig(bootstrap_servers='localhost:9092').validate_consumer()


@pytest.mark.parametrize('batch_size', [0, -1, 2.5, True, 1_000_001])
def test_validate_consumer__invalid_batch_size(batch_size):
    """ consumer_batch_size вне целого диапазона 1…1_000_000 отклоняется """
    config = KafkaConfig(
        bootstrap_servers='localhost:9092',
        group_id='logs-group',
        consumer_batch_size=batch_size,
    )

    with pytest.raises(KafkaConfigError):
        config.validate_consumer()


def test_consumer_batch_size__default_single():
    """ По умолчанию пачка — одно сообщение (совместимость с 0.3.x) """
    assert KafkaConfig().consumer_batch_size == 1


def test_validate_consumer__invalid_protocol():
    """ Консьюмер отклоняет неизвестный протокол безопасности """
    config = KafkaConfig(
        bootstrap_servers='localhost:9092',
        group_id='logs-group',
        security_protocol='PLAINTEXT2',
    )

    with pytest.raises(KafkaConfigError):
        config.validate_consumer()


def test_validate_consumer__ssl_file_missing(tmp_path):
    """ Консьюмер проверяет наличие SSL-файлов как продюсер """
    config = KafkaConfig(
        bootstrap_servers='localhost:9092',
        group_id='logs-group',
        security_protocol='SSL',
        ssl_ca_location=str(tmp_path / 'missing-ca.pem'),
        ssl_certificate_location=str(tmp_path / 'client.crt'),
        ssl_key_location=str(tmp_path / 'client.key'),
    )

    with pytest.raises(KafkaConfigError):
        config.validate_consumer()


def test_validate_consumer__sasl_requires_mechanism():
    """ Для SASL консьюмер требует mechanism как продюсер """
    config = KafkaConfig(
        bootstrap_servers='localhost:9092',
        group_id='logs-group',
        security_protocol='SASL_PLAINTEXT',
        sasl_mechanism=None,
    )

    with pytest.raises(KafkaConfigError):
        config.validate_consumer()


def test_validate_consumer__producer_checks_not_applied():
    """ Идемпотентность продюсера не применяется к консьюмеру: acks='1' допустим """
    config = KafkaConfig(
        bootstrap_servers='localhost:9092',
        group_id='logs-group',
        enable_idempotence=True,
        acks='1',
        max_in_flight_requests_per_connection=10,
    )

    config.validate_consumer()


def test_from_mapping__admin_fields():
    """ from_mapping читает админ-настройки с приведением типов """
    config = KafkaConfig.from_mapping({
        'KAFKA_TOPIC_NUM_PARTITIONS': '3',
        'KAFKA_TOPIC_REPLICATION_FACTOR': '2',
        'KAFKA_ADMIN_OPERATION_TIMEOUT': '5.5',
    })

    assert config.topic_num_partitions == 3
    assert config.topic_replication_factor == 2
    assert config.admin_operation_timeout == 5.5


def test_validate_admin__plaintext():
    """ PLAINTEXT-конфигурация админа с дефолтами брокера валидна """
    KafkaConfig(bootstrap_servers='localhost:9092').validate_admin()


def test_validate_admin__empty_bootstrap():
    """ Без bootstrap_servers конфигурация админа невалидна """
    with pytest.raises(KafkaConfigError):
        KafkaConfig().validate_admin()


def test_validate_admin__invalid_protocol():
    """ Админ отклоняет неизвестный протокол безопасности """
    config = KafkaConfig(bootstrap_servers='localhost:9092', security_protocol='PLAINTEXT2')

    with pytest.raises(KafkaConfigError):
        config.validate_admin()


@pytest.mark.parametrize('field, value', [
    ('topic_num_partitions', 0),
    ('topic_num_partitions', -2),
    ('topic_replication_factor', 0),
    ('topic_replication_factor', -7),
])
def test_validate_admin__invalid_topic_params(field, value):
    """ Партиции и реплики допускают только -1 (настройка брокера) или положительное число """
    config = KafkaConfig(bootstrap_servers='localhost:9092', **{field: value})

    with pytest.raises(KafkaConfigError):
        config.validate_admin()


def test_validate_admin__positive_values():
    """ Явные положительные партиции и реплики валидны """
    config = KafkaConfig(
        bootstrap_servers='localhost:9092',
        topic_num_partitions=6,
        topic_replication_factor=3,
    )

    config.validate_admin()
